/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.connector

import java.io.File
import java.util
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path}

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.analysis.{NoSuchTableException, UnresolvedAttribute}
import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, BoundReference, EqualTo, Expression, GreaterThan, GreaterThanOrEqual, In, LessThan, LessThanOrEqual, Literal, Not, Predicate => CatalystPredicate, UnsafeProjection}
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, Column, Identifier, MetadataColumn, SupportsMetadataColumns, SupportsRead, Table, TableCapability, TableCatalog, TableChange}
import org.apache.spark.sql.connector.expressions.{Expressions, LiteralValue, NamedReference, Transform}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.{FileBatch, FileScan, FileSet, FilterableFileSet, Scan, ScanBuilder, Statistics, SupportsPushDownRequiredColumns, SupportsPushDownV2Filters, SupportsReportStatistics, SupportsRuntimeV2Filtering}
import org.apache.spark.sql.execution.datasources.{FileFormat, FileIndex, FileStatusWithMetadata, PartitionDirectory, PartitionedFile}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.functions.{col, count, lit, max, min}
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.{IntegralType, LongType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * An in-tree test connector whose scans are [[FileScan]]s over Parquet files.
 *
 * A table is a list of snapshots. Each snapshot is a list of Parquet data files with their
 * partition values, and a set of deleted rows (row indexes in a file). A table loaded from the
 * catalog is pinned to one snapshot: the latest, or the version of a time-travel query. The
 * test helpers of the companion object create a table, and commit new snapshots: append rows,
 * remove files, and delete rows.
 *
 * The connector is written from the contract of [[FileScan]], so that the tests can check each
 * clause:
 *  - The scan builder accepts the predicates that reference only partition columns as fully
 *    pushed. It enforces them with exact partition pruning in the file index.
 *  - The file index prunes partitions exactly, and skips files with the minimum and maximum of
 *    the column `id`, if the table has that column.
 *  - The file format applies the deleted rows of the snapshot with the row index of each row.
 *  - The read schema contains the partition columns, unless the table says otherwise.
 */
class FileScanTestCatalog extends TableCatalog {
  import FileScanTestCatalog._

  private var catalogName: String = _

  override def name(): String = catalogName

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    catalogName = name
  }

  override def listTables(namespace: Array[String]): Array[Identifier] = {
    tables.keySet().asScala.map(n => Identifier.of(Array.empty, n)).toArray
  }

  override def loadTable(ident: Identifier): Table = {
    val state = tableState(ident)
    newTable(state, state.latest)
  }

  protected def newTable(
      state: FileScanTestTableState,
      snapshot: FileScanTestSnapshot): Table = new FileScanTestTable(state, snapshot)

  override def loadTable(ident: Identifier, version: String): Table = {
    val state = tableState(ident)
    val snapshot = state.snapshots.find(_.version == version.toLong).getOrElse {
      throw new NoSuchTableException(ident)
    }
    newTable(state, snapshot)
  }

  private def tableState(ident: Identifier): FileScanTestTableState = {
    Option(tables.get(ident.name())).getOrElse(throw new NoSuchTableException(ident))
  }

  override def alterTable(ident: Identifier, changes: TableChange*): Table = {
    throw new UnsupportedOperationException("alterTable")
  }

  override def dropTable(ident: Identifier): Boolean = tables.remove(ident.name()) != null

  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit = {
    throw new UnsupportedOperationException("renameTable")
  }
}

/** A Parquet data file of a test table, with its partition values and statistics. */
case class FileScanTestDataFile(
    status: FileStatus,
    partitionValues: Seq[Any],
    numRows: Long,
    minId: Option[Long],
    maxId: Option[Long]) {
  def path: String = status.getPath.toString
}

/**
 * One state of a test table: its data files, its deleted rows (file path to row indexes), and
 * the values of `id` of its deleted rows (equality deletes).
 */
case class FileScanTestSnapshot(
    version: Long,
    files: Seq[FileScanTestDataFile],
    deletes: Map[String, Set[Long]],
    deletedIds: Set[Long] = Set.empty)

/**
 * The flags of a test table. They change the behavior of the connector for one test.
 *
 * @param pushPartitionFilters whether the scan builder accepts partition predicates as fully
 *                             pushed.
 * @param dataSkipping whether the file index skips files with the statistics of `id`.
 * @param extraMetadataColumn whether the table has a metadata column other than `_metadata`.
 * @param keepPartitionColumns whether the scan builder keeps the partition columns in the read
 *                             schema when Spark does not request them.
 * @param fileSetPerFile whether the scan has one file set for each data file, instead of one file
 *                       set for all data files.
 * @param pushIdFilters whether the scan builder accepts the predicates `id > v` as fully pushed.
 *                      The scan enforces them with the row filter of each file set.
 * @param runtimeFilterColumns if not empty, the scan implements [[SupportsRuntimeV2Filtering]]
 *                             and reports these columns as its filter attributes.
 */
case class FileScanTestTableOptions(
    pushPartitionFilters: Boolean = true,
    dataSkipping: Boolean = true,
    extraMetadataColumn: Boolean = false,
    keepPartitionColumns: Boolean = true,
    fileSetPerFile: Boolean = false,
    pushIdFilters: Boolean = false,
    runtimeFilterColumns: Seq[String] = Nil)

/** A test table: its schema, its partition columns, its flags, and its snapshots. */
class FileScanTestTableState(
    val name: String,
    val schema: StructType,
    val partitionColumns: Seq[String],
    val dir: File,
    val options: FileScanTestTableOptions) {

  def pushPartitionFilters: Boolean = options.pushPartitionFilters
  def dataSkipping: Boolean = options.dataSkipping
  def extraMetadataColumn: Boolean = options.extraMetadataColumn
  def keepPartitionColumns: Boolean = options.keepPartitionColumns
  def fileSetPerFile: Boolean = options.fileSetPerFile
  def pushIdFilters: Boolean = options.pushIdFilters
  def runtimeFilterColumns: Seq[String] = options.runtimeFilterColumns

  @volatile var snapshots: Vector[FileScanTestSnapshot] =
    Vector(FileScanTestSnapshot(0, Nil, Map.empty))

  def latest: FileScanTestSnapshot = snapshots.last

  /** The partition schema of the index, with the names of `partitionColumns`. */
  def partitionSchema: StructType = StructType(partitionColumns.map { c =>
    schema.find(_.name.equalsIgnoreCase(c)).get.copy(name = c)
  })

  def commit(
      files: Seq[FileScanTestDataFile],
      deletes: Map[String, Set[Long]],
      deletedIds: Set[Long] = latest.deletedIds): FileScanTestSnapshot = synchronized {
    val snapshot = FileScanTestSnapshot(latest.version + 1, files, deletes, deletedIds)
    snapshots = snapshots :+ snapshot
    snapshot
  }
}

object FileScanTestCatalog {
  private val tables = new ConcurrentHashMap[String, FileScanTestTableState]()
  private val fileCounter = new AtomicLong()

  /** The number of calls of [[SupportsRuntimeV2Filtering.filter]], for tests. */
  val runtimeFilterCalls = new AtomicLong()

  /** The calls of [[FileIndex.listFiles]], for tests. */
  val listFilesCalls: mutable.Buffer[(String, Seq[Expression], Seq[Expression])] =
    mutable.ArrayBuffer.empty[(String, Seq[Expression], Seq[Expression])]

  /** The standard file-source metadata column of the test tables. */
  val fileMetadataColumn: MetadataColumn = new MetadataColumn {
    override def name(): String = FileFormat.METADATA_NAME
    override def dataType(): org.apache.spark.sql.types.DataType =
      new ParquetFileFormat().createFileMetadataCol().dataType
    override def isNullable: Boolean = false
    override def metadataInJSON(): String = """{"__file_source_metadata_col":true}"""
  }

  /** A metadata column that a file scan does not support. */
  val extraMetadataColumn: MetadataColumn = new MetadataColumn {
    override def name(): String = "_row_id"
    override def dataType(): org.apache.spark.sql.types.DataType = LongType
  }

  def reset(): Unit = {
    tables.clear()
    runtimeFilterCalls.set(0)
    listFilesCalls.synchronized(listFilesCalls.clear())
  }

  def table(name: String): FileScanTestTableState = tables.get(name)

  /** Registers a table with no rows. */
  def register(state: FileScanTestTableState): Unit = tables.put(state.name, state)

  /** Creates a table with the schema of `df`, and commits the rows of `df` as version 1. */
  def createTable(
      spark: SparkSession,
      name: String,
      df: DataFrame,
      partitionColumns: Seq[String],
      dir: File,
      options: FileScanTestTableOptions): FileScanTestTableState = {
    val state = new FileScanTestTableState(name, df.schema, partitionColumns, dir, options)
    tables.put(name, state)
    append(spark, name, df)
    state
  }

  /** Commits a new snapshot with the files of the latest snapshot and new files for `df`. */
  def append(spark: SparkSession, name: String, df: DataFrame): FileScanTestSnapshot = {
    val state = tables.get(name)
    val files = writeFiles(spark, state, df)
    state.commit(state.latest.files ++ files, state.latest.deletes)
  }

  /** Commits a new snapshot without the files that `remove` selects. */
  def removeFiles(name: String)(remove: FileScanTestDataFile => Boolean): FileScanTestSnapshot = {
    val state = tables.get(name)
    val (removed, kept) = state.latest.files.partition(remove)
    state.commit(kept, state.latest.deletes -- removed.map(_.path))
  }

  /** Commits a new snapshot in which the rows `rowIndexes` of the file `path` are deleted. */
  def deleteRows(name: String, path: String, rowIndexes: Set[Long]): FileScanTestSnapshot = {
    val state = tables.get(name)
    val deletes = state.latest.deletes
    val updated = deletes + (path -> (deletes.getOrElse(path, Set.empty[Long]) ++ rowIndexes))
    state.commit(state.latest.files, updated)
  }

  /**
   * Commits a new snapshot in which the rows whose `id` is in `ids` are deleted. The scan gives
   * these deletes to Spark as the row filter of each file set.
   */
  def deleteIds(name: String, ids: Set[Long]): FileScanTestSnapshot = {
    val state = tables.get(name)
    state.commit(state.latest.files, state.latest.deletes, state.latest.deletedIds ++ ids)
  }

  /**
   * Writes the rows of `df` as Parquet files, one file for each partition. The files contain the
   * data columns only.
   */
  private def writeFiles(
      spark: SparkSession,
      state: FileScanTestTableState,
      df: DataFrame): Seq[FileScanTestDataFile] = {
    val resolver = spark.sessionState.conf.resolver
    val dataColumns = df.columns.filterNot(c => state.partitionColumns.exists(resolver(_, c)))
    val groups: Seq[Row] = if (state.partitionColumns.isEmpty) {
      Seq(Row())
    } else {
      df.select(state.partitionColumns.map(col): _*).distinct().collect().toSeq
    }
    val hadoopConf = spark.sessionState.newHadoopConf()
    groups.flatMap { group =>
      val condition = state.partitionColumns.zipWithIndex.map { case (c, i) =>
        if (group.isNullAt(i)) col(c).isNull else col(c) === lit(group.get(i))
      }.reduceOption(_ && _).getOrElse(lit(true))
      val rows = df.where(condition).select(dataColumns.map(col).toIndexedSeq: _*)
      val out = new File(state.dir, s"file-${fileCounter.incrementAndGet()}")
      rows.coalesce(1).write.parquet(out.getCanonicalPath)
      out.listFiles().filter(_.getName.endsWith(".parquet")).map { file =>
        val partitionValues = state.partitionColumns.zipWithIndex.map { case (c, i) =>
          CatalystTypeConverters.convertToCatalyst(group.get(i))
        }
        dataFile(spark, hadoopConf, file, partitionValues)
      }.toSeq
    }
  }

  private def dataFile(
      spark: SparkSession,
      hadoopConf: Configuration,
      file: File,
      partitionValues: Seq[Any]): FileScanTestDataFile = {
    val path = new Path(file.toURI)
    val status = path.getFileSystem(hadoopConf).getFileStatus(path)
    val data = spark.read.parquet(file.getCanonicalPath)
    val hasId = data.schema.find(_.name == "id").exists(_.dataType.isInstanceOf[IntegralType])
    if (hasId) {
      val stats = data.agg(count(lit(1)), min(col("id").cast("long")), max(col("id").cast("long")))
        .head()
      def long(i: Int): Option[Long] = Option(stats.get(i)).map(_.asInstanceOf[Long])
      FileScanTestDataFile(status, partitionValues, stats.getLong(0), long(1), long(2))
    } else {
      FileScanTestDataFile(status, partitionValues, data.count(), None, None)
    }
  }

  private[connector] def recordListFiles(
      table: String,
      partitionFilters: Seq[Expression],
      dataFilters: Seq[Expression]): Unit = listFilesCalls.synchronized {
    listFilesCalls += ((table, partitionFilters, dataFilters))
  }
}

/** A test table, pinned to one snapshot. */
class FileScanTestTable(val state: FileScanTestTableState, val snapshot: FileScanTestSnapshot)
  extends Table with SupportsRead with SupportsMetadataColumns {

  override def name(): String = state.name

  override def columns(): Array[Column] = CatalogV2Util.structTypeToV2Columns(state.schema)

  override def partitioning(): Array[Transform] =
    state.partitionColumns.map(c => Expressions.identity(c): Transform).toArray

  override def capabilities(): util.Set[TableCapability] =
    util.EnumSet.of(TableCapability.BATCH_READ)

  override def metadataColumns(): Array[MetadataColumn] = {
    if (state.extraMetadataColumn) {
      Array(FileScanTestCatalog.fileMetadataColumn, FileScanTestCatalog.extraMetadataColumn)
    } else {
      Array(FileScanTestCatalog.fileMetadataColumn)
    }
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
    new FileScanTestScanBuilder(this, options.asCaseSensitiveMap().asScala.toMap)
}

/**
 * The scan builder of a test table. It accepts the predicates that reference only partition
 * columns as fully pushed, and keeps the partition columns in the read schema.
 */
class FileScanTestScanBuilder(table: FileScanTestTable, options: Map[String, String])
  extends ScanBuilder with SupportsPushDownV2Filters with SupportsPushDownRequiredColumns {

  private var requiredSchema: StructType = table.state.schema
  private var pushed: Array[Predicate] = Array.empty
  private var idLowerBounds: Seq[Long] = Nil

  private def isPartitionColumn(name: String): Boolean =
    table.state.partitionColumns.exists(_.equalsIgnoreCase(name))

  override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
    val (accepted, rejected) = predicates.partition { p =>
      val partitionOnly = p.references().nonEmpty && p.references().forall { r =>
        r.fieldNames().length == 1 && isPartitionColumn(r.fieldNames()(0))
      }
      (table.state.pushPartitionFilters && partitionOnly) || idLowerBound(p).isDefined
    }
    pushed = accepted
    idLowerBounds = accepted.flatMap(idLowerBound).toSeq
    rejected
  }

  /** The value `v` of a predicate `id > v` that the builder accepts. */
  private def idLowerBound(p: Predicate): Option[Long] = {
    if (!table.state.pushIdFilters || p.name() != ">") return None
    p.children() match {
      case Array(r: NamedReference, l: LiteralValue[_])
          if r.fieldNames().sameElements(Seq("id")) && l.value != null =>
        Some(l.value.asInstanceOf[Number].longValue())
      case _ => None
    }
  }

  override def pushedPredicates(): Array[Predicate] = pushed

  override def pruneColumns(requiredSchema: StructType): Unit = {
    this.requiredSchema = requiredSchema
  }

  override def build(): Scan = buildTestScan()

  def buildTestScan(): FileScanTestScan = {
    // The column of the row filter is always read.
    val rowFilterColumns = if (table.snapshot.deletedIds.nonEmpty || idLowerBounds.nonEmpty) {
      Seq(table.state.schema("id"))
    } else {
      Nil
    }
    val kept = if (table.state.keepPartitionColumns) table.state.partitionSchema.toSeq else Nil
    val missing = (kept ++ rowFilterColumns).filterNot { f =>
      requiredSchema.exists(_.name.equalsIgnoreCase(f.name))
    }
    val readSchema = StructType(requiredSchema ++ missing)
    if (table.state.runtimeFilterColumns.isEmpty) {
      new FileScanTestScan(table, readSchema, options, pushed.nonEmpty, idLowerBounds)
    } else {
      new FileScanTestRuntimeFilteringScan(table, readSchema, options, pushed.nonEmpty,
        idLowerBounds)
    }
  }
}

/** The file scan of a test table: one file set for its snapshot. */
class FileScanTestScan(
    val table: FileScanTestTable,
    override val readSchema: StructType,
    options: Map[String, String],
    hasPushedPredicates: Boolean = false,
    idLowerBounds: Seq[Long] = Nil)
  extends FileScan with SupportsReportStatistics {

  private def snapshot = table.snapshot

  override def description(): String =
    s"FileScanTestScan(${table.name()}, version ${snapshot.version})"

  override def toBatch: FileBatch = new FileBatch {
    override def planFileSets(): Array[FileSet] = {
      fileSets.toArray
    }
  }

  /** The file sets of the scan: one for all files, or one for each file. */
  def fileSets: Seq[FileSet] = if (table.state.fileSetPerFile) {
    snapshot.files.map(f => fileSetOf(Seq(f)))
  } else {
    Seq(fileSetOf(snapshot.files))
  }

  /** The file set of all files, without row filters. Only the stub scans of the tests use it. */
  def fileSet: FileScanTestFileSet = FileScanTestFileSet(
    FileScanTestFileIndex(table.name(), snapshot.version, table.state.partitionSchema,
      snapshot.files, table.state.dataSkipping),
    new FileScanTestParquetFormat(snapshot.deletes),
    options.asJava)

  private def fileSetOf(files: Seq[FileScanTestDataFile]): FileSet = {
    val index = FileScanTestFileIndex(table.name(), snapshot.version, table.state.partitionSchema,
      files, table.state.dataSkipping)
    val format = new FileScanTestParquetFormat(snapshot.deletes)
    val id = UnresolvedAttribute("id")
    val deleted = if (snapshot.deletedIds.isEmpty) {
      Nil
    } else {
      Seq(Not(In(id, snapshot.deletedIds.toSeq.sorted.map(Literal(_)))))
    }
    val pushed = idLowerBounds.map(v => GreaterThan(id, Literal(v)))
    (deleted ++ pushed).reduceOption(And) match {
      case None => FileScanTestFileSet(index, format, options.asJava)
      case Some(rowFilter) =>
        FileScanTestFilterableFileSet(index, format, options.asJava, rowFilter)
    }
  }

  /** The statistics of the whole table state, or unknown if the builder pushed a predicate. */
  override def estimateStatistics(): Statistics = {
    if (hasPushedPredicates) {
      return new Statistics {
        override def sizeInBytes(): java.util.OptionalLong = java.util.OptionalLong.empty()
        override def numRows(): java.util.OptionalLong = java.util.OptionalLong.empty()
      }
    }
    val files = snapshot.files
    val deleted = snapshot.deletes.values.map(_.size.toLong).sum
    new Statistics {
      override def sizeInBytes(): java.util.OptionalLong =
        java.util.OptionalLong.of(files.map(_.status.getLen).sum)
      override def numRows(): java.util.OptionalLong =
        java.util.OptionalLong.of(
          math.max(0L, files.map(_.numRows).sum - deleted - snapshot.deletedIds.size))
    }
  }
}

/**
 * A file scan that reports runtime filter attributes. Spark must not call [[filter]] on a file
 * scan; the calls are counted for the tests.
 */
class FileScanTestRuntimeFilteringScan(
    table: FileScanTestTable,
    readSchema: StructType,
    options: Map[String, String],
    hasPushedPredicates: Boolean,
    idLowerBounds: Seq[Long])
  extends FileScanTestScan(table, readSchema, options, hasPushedPredicates, idLowerBounds)
  with SupportsRuntimeV2Filtering {

  override def filterAttributes(): Array[NamedReference] =
    table.state.runtimeFilterColumns.map(c => Expressions.column(c): NamedReference).toArray

  override def filter(predicates: Array[Predicate]): Unit = {
    FileScanTestCatalog.runtimeFilterCalls.incrementAndGet()
  }
}

case class FileScanTestFileSet(
    index: FileScanTestFileIndex,
    format: FileFormat,
    options: util.Map[String, String]) extends FileSet

case class FileScanTestFilterableFileSet(
    index: FileScanTestFileIndex,
    format: FileFormat,
    options: util.Map[String, String],
    rowFilter: Expression) extends FilterableFileSet

/**
 * The file index of a test snapshot. It prunes partitions exactly and skips files with the
 * statistics of `id`. Equal snapshots give equal indexes.
 */
case class FileScanTestFileIndex(
    tableName: String,
    version: Long,
    partitionSchema: StructType,
    files: Seq[FileScanTestDataFile],
    dataSkipping: Boolean) extends FileIndex {

  override def rootPaths: Seq[Path] = files.map(_.status.getPath.getParent).distinct

  override def listFiles(
      partitionFilters: Seq[Expression],
      dataFilters: Seq[Expression]): Seq[PartitionDirectory] = {
    FileScanTestCatalog.recordListFiles(tableName, partitionFilters, dataFilters)
    val partitionPredicate = partitionFilters.reduceOption(And).map { filter =>
      CatalystPredicate.createInterpreted(filter.transform {
        case a: AttributeReference =>
          // Exact names: Spark gives the filters the names of the partition schema.
          val i = partitionSchema.indexWhere(_.name == a.name)
          BoundReference(i, partitionSchema(i).dataType, nullable = true)
      })
    }
    val selected = files.filter { f =>
      partitionPredicate.forall(_.eval(InternalRow.fromSeq(f.partitionValues))) &&
        (!dataSkipping || dataFilters.forall(mayMatch(f, _)))
    }
    val partitionValues = selected.map(_.partitionValues).distinct
    partitionValues.map { values =>
      PartitionDirectory(InternalRow.fromSeq(values),
        selected.filter(_.partitionValues == values).map(f => FileStatusWithMetadata(f.status)))
    }
  }

  /** Whether a row of `file` can satisfy `filter`, from the minimum and maximum of `id`. */
  private def mayMatch(file: FileScanTestDataFile, filter: Expression): Boolean = {
    def isId(a: AttributeReference): Boolean = a.name.equalsIgnoreCase("id")
    def long(v: Any): Long = v.asInstanceOf[Number].longValue()
    (file.minId, file.maxId) match {
      case (Some(lo), Some(hi)) => filter match {
        case GreaterThan(a: AttributeReference, Literal(v, _)) if isId(a) && v != null =>
          hi > long(v)
        case GreaterThanOrEqual(a: AttributeReference, Literal(v, _)) if isId(a) && v != null =>
          hi >= long(v)
        case LessThan(a: AttributeReference, Literal(v, _)) if isId(a) && v != null =>
          lo < long(v)
        case LessThanOrEqual(a: AttributeReference, Literal(v, _)) if isId(a) && v != null =>
          lo <= long(v)
        case EqualTo(a: AttributeReference, Literal(v, _)) if isId(a) && v != null =>
          lo <= long(v) && long(v) <= hi
        case _ => true
      }
      case _ => true
    }
  }

  override def inputFiles: Array[String] = files.map(_.status.getPath.toUri.toString).toArray

  override def refresh(): Unit = {}

  override def sizeInBytes: Long = files.map(_.status.getLen).sum
}

/**
 * The Parquet format of a test snapshot. It drops the deleted rows of each file, with the row
 * index of each row. A snapshot without deleted rows reads as the plain Parquet format.
 */
class FileScanTestParquetFormat(val deletes: Map[String, Set[Long]]) extends ParquetFileFormat {

  override def equals(other: Any): Boolean = other match {
    case f: FileScanTestParquetFormat => f.deletes == deletes
    case _ => false
  }

  override def hashCode(): Int = deletes.hashCode()

  override def toString: String = s"FileScanTestParquet(deleted files: ${deletes.size})"

  override def supportBatch(sparkSession: SparkSession, schema: StructType): Boolean =
    deletes.isEmpty && super.supportBatch(sparkSession, schema)

  override def supportsStorageFilterPushdown(sparkSession: SparkSession): Boolean =
    deletes.isEmpty && super.supportsStorageFilterPushdown(sparkSession)

  override def buildReaderWithPartitionValues(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      options: Map[String, String],
      hadoopConf: Configuration): PartitionedFile => Iterator[InternalRow] = {
    if (deletes.isEmpty) {
      return super.buildReaderWithPartitionValues(sparkSession, dataSchema, partitionSchema,
        requiredSchema, filters, options, hadoopConf)
    }
    val rowIndexName = ParquetFileFormat.ROW_INDEX_TEMPORARY_COLUMN_NAME
    val existing = requiredSchema.getFieldIndex(rowIndexName)
    val readSchema = existing.map(_ => requiredSchema).getOrElse(
      requiredSchema.add(StructField(rowIndexName, LongType, nullable = true)))
    val rowIndexOrdinal = existing.getOrElse(requiredSchema.length)
    val reader = super.buildReaderWithPartitionValues(sparkSession, dataSchema, partitionSchema,
      readSchema, filters, options, hadoopConf)
    val inputTypes = (readSchema ++ partitionSchema).map(_.dataType)
    val outputOrdinals = if (existing.isDefined) {
      inputTypes.indices
    } else {
      inputTypes.indices.filterNot(_ == rowIndexOrdinal)
    }
    val deletedRows = deletes
    (file: PartitionedFile) => {
      val deleted = deletedRows.getOrElse(file.toPath.toString, Set.empty[Long])
      val projection = UnsafeProjection.create(
        outputOrdinals.map(i => BoundReference(i, inputTypes(i), nullable = true)))
      reader(file).filter(row => !deleted.contains(row.getLong(rowIndexOrdinal))).map(projection)
    }
  }
}
