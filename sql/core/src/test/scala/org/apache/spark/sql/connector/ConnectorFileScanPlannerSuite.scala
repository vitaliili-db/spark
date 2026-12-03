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

import java.util

import org.apache.spark.SparkException
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, DynamicPruning, DynamicPruningExpression, EqualTo, Expression, GreaterThan, In, InSet, Literal, Not, PredicateHelper}
import org.apache.spark.sql.connector.catalog.{SupportsRowLevelOperations, Table}
import org.apache.spark.sql.connector.expressions.{Expression => V2Expression, Expressions, NullOrdering, SortDirection, SortOrder}
import org.apache.spark.sql.connector.read.{FileBatch, FileScan, FileSet, LocalScan, Scan, ScanBuilder, SupportsReportOrdering, SupportsReportPartitioning}
import org.apache.spark.sql.connector.read.partitioning.{KeyGroupedPartitioning, Partitioning}
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, RowLevelOperation, RowLevelOperationBuilder, RowLevelOperationInfo, RowLevelOperationTable, WriteBuilder}
import org.apache.spark.sql.execution.{FileSourceScanExec, FilterExec, LocalTableScanExec, UnionExec}
import org.apache.spark.sql.execution.datasources.{FileFormat, FileIndex}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.v2.{ConnectorFileScanPlanner, DataSourceV2ScanRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.DataSourceV2Test

/**
 * Planner tests of the [[FileScan]] bridge: the shape of the plan, the placement of the filters,
 * and the checks that fail planning.
 */
@DataSourceV2Test
class ConnectorFileScanPlannerSuite extends FileScanQueryTest with PredicateHelper {

  private def filterConditions(df: org.apache.spark.sql.DataFrame): Seq[Expression] = {
    collectWithSubqueries(df.queryExecution.executedPlan) {
      case f: FilterExec => splitConjunctivePredicates(f.condition)
    }.flatten
  }

  test("a file scan is planned with the file-source scan node") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    val df = spark.table("fs.t")
    val scans = fileSourceScans(df)
    assert(scans.length === 1)
    val relation = scans.head.relation
    assert(relation.location.isInstanceOf[FileScanTestFileIndex])
    assert(relation.fileFormat.isInstanceOf[FileScanTestParquetFormat])
    assert(relation.bucketSpec.isEmpty)
    assert(relation.partitionSchema.fieldNames.toSeq === Seq("p"))
    assert(relation.dataSchema.fieldNames.toSeq === Seq("id", "s"))
    checkAnswer(df, testData(0, 10))
  }

  test("the data schema of the file relation has all table data columns") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    // A format can map file columns by position in the data schema, so a pruned query still
    // gives the full data schema; the reader reads only the required columns.
    val df = spark.table("fs.t").select("s")
    val scan = fileSourceScans(df).head
    assert(scan.relation.dataSchema.fieldNames.toSeq === Seq("id", "s"))
    assert(scan.requiredSchema.fieldNames.toSeq === Seq("s"))
    checkAnswer(df, testData(0, 10).select("s"))
  }

  test("fully pushed partition filters go to the index and are not evaluated again") {
    createTable("t", testData(0, 30), partitionColumns = Seq("p"))
    val df = spark.table("fs.t").where("p = 1 AND id > 10")
    val scan = fileSourceScans(df).head
    assert(scan.partitionFilters.exists(_.references.map(_.name).toSet == Set("p")))
    assert(scan.dataFilters.exists(_.references.map(_.name).toSet == Set("id")))
    val conditions = filterConditions(df)
    assert(!conditions.exists(_.references.exists(_.name == "p")))
    assert(conditions.exists(_.references.map(_.name).toSet == Set("id")))
    checkAnswer(df, testData(0, 30).where("p = 1 AND id > 10"))
  }

  test("partition filters that the builder does not push still prune partitions") {
    createTable("t", testData(0, 30), partitionColumns = Seq("p"), pushPartitionFilters = false)
    val df = spark.table("fs.t").where("p = 2")
    val scan = fileSourceScans(df).head
    assert(scan.partitionFilters.exists(_.references.map(_.name).toSet == Set("p")))
    assert(scan.relation.location.listFiles(scan.partitionFilters, Nil).length === 1)
    checkAnswer(df, testData(0, 30).where("p = 2"))
  }

  test("a partition column whose name differs in case from the table column") {
    createTable("t", testData(0, 30), partitionColumns = Seq("P"))
    val df = spark.table("fs.t").where("p = 2")
    val scan = fileSourceScans(df).head
    // The file relation keeps the partition schema of the index, and the index (which matches
    // names exactly) receives the filter with its own name.
    assert(scan.relation.partitionSchema.fieldNames.toSeq === Seq("P"))
    assert(scan.partitionFilters.flatMap(_.references.map(_.name)).toSet === Set("P"))
    assert(scan.relation.location.listFiles(scan.partitionFilters, Nil).length === 1)
    checkAnswer(df, testData(0, 30).where("p = 2"))
    checkAnswer(spark.table("fs.t").select("P", "id"), testData(0, 30).select("p", "id"))
  }

  test("a deterministic filter after a non-deterministic one does not prune") {
    createTable("t", testData(0, 30), partitionColumns = Seq("p"), pushPartitionFilters = false)
    // The optimizer cannot push p = 1 below the non-deterministic filter.
    val df = spark.table("fs.t").where("monotonically_increasing_id() >= 0").where("p = 1")
    val scan = fileSourceScans(df).head
    assert(scan.partitionFilters.isEmpty)
    assert(collectWithSubqueries(df.queryExecution.executedPlan) {
      case f: FilterExec => f.condition.references.map(_.name)
    }.flatten.contains("p"))
    checkAnswer(df, testData(0, 30).where("p = 1"))
  }

  test("a non-deterministic filter stays above the deterministic filters") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    // A non-deterministic filter that is always true and that the optimizer does not remove.
    val df = spark.table("fs.t").where("id > 2").where("monotonically_increasing_id() >= 0")
    val plan = df.queryExecution.executedPlan
    val scan = fileSourceScans(plan).head
    assert(scan.dataFilters.nonEmpty && scan.dataFilters.forall(_.deterministic))
    assert(scan.partitionFilters.forall(_.deterministic))
    // The non-deterministic filter is above the filter of the deterministic one.
    val upper = collectWithSubqueries(plan) {
      case f: FilterExec if !f.condition.deterministic => f
    }
    assert(upper.length === 1)
    assert(upper.head.child.collect {
      case f: FilterExec if f.condition.references.exists(_.name == "id") => f
    }.nonEmpty)
    checkAnswer(df, testData(0, 10).where("id > 2"))
  }

  test("column pruning and nested column pruning reach the reader") {
    val df = spark.range(10).selectExpr("id", "CAST(id % 2 AS INT) AS p",
      "named_struct('x', id, 'y', CONCAT('y', CAST(id AS STRING))) AS st")
    createTable("t", df, partitionColumns = Seq("p"))
    val query = spark.table("fs.t").select("st.x")
    val scan = fileSourceScans(query).head
    assert(scan.requiredSchema.catalogString === "struct<st:struct<x:bigint>>")
    checkAnswer(query, spark.range(10).toDF("x"))
  }

  test("LocalScan wins over FileScan") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    FileScanStubCatalog.scanFactory = base => new FileScanTestLocalStubScan(base)
    val df = spark.table("fsstub.t")
    val plan = df.queryExecution.executedPlan
    assert(collectWithSubqueries(plan) { case l: LocalTableScanExec => l }.nonEmpty)
    assert(fileSourceScans(plan).isEmpty)
    checkAnswer(df, Nil)
  }

  test("no file sets give an empty result") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    FileScanStubCatalog.scanFactory = base => new FileScanTestStubScan(base, () => Array.empty)
    val df = spark.table("fsstub.t").where("id > 1").select("s")
    assert(fileSourceScans(df).isEmpty)
    checkAnswer(df, Nil)
  }

  test("an unsupported metadata column fails planning also with no file sets") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"), extraMetadataColumn = true)
    FileScanStubCatalog.scanFactory = base => new FileScanTestStubScan(base, () => Array.empty)
    val e = intercept[SparkException] {
      spark.table("fsstub.t").select("id", "_row_id").queryExecution.executedPlan
    }
    assert(e.getMessage.contains("the metadata column _row_id is not supported"), e.getMessage)
  }

  test("a partition column that the read schema does not contain is read from the partitions") {
    createTable("t", testData(0, 30), partitionColumns = Seq("p"), keepPartitionColumns = false)
    val count = spark.table("fs.t").selectExpr("count(*)")
    assert(fileSourceScans(count).head.output.map(_.name) === Seq("p"))
    checkAnswer(count, Row(30L))
    val df = spark.table("fs.t").where("p = 1 AND id > 4").select("s")
    val scan = fileSourceScans(df).head
    assert(scan.partitionFilters.exists(_.references.map(_.name).toSet == Set("p")))
    checkAnswer(df, testData(0, 30).where("p = 1 AND id > 4").select("s"))
    checkAnswer(spark.table("fs.t").select("s"), testData(0, 30).select("s"))
    checkAnswer(spark.table("fs.t"), testData(0, 30))
  }

  test("a file set whose index lists no files gives an empty result") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    FileScanStubCatalog.scanFactory = base => new FileScanTestStubScan(base, () => {
      val set = base.fileSet
      Array(set.copy(index = set.index.copy(files = Nil)))
    })
    val df = spark.table("fsstub.t")
    assert(fileSourceScans(df).length === 1)
    checkAnswer(df, Nil)
  }

  test("the options of a file set are copied at planning time") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    val options = new util.HashMap[String, String]()
    options.put("k", "v")
    FileScanStubCatalog.scanFactory = base => new FileScanTestStubScan(base, () => {
      Array(base.fileSet.copy(options = options))
    })
    val df = spark.table("fsstub.t")
    val relation = fileSourceScans(df).head.relation
    options.put("k", "changed")
    options.put("k2", "v2")
    assert(relation.options === Map("k" -> "v"))
  }

  test("the read options of the query reach the file relation") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    val df = spark.read.option("mergeSchema", "false").table("fs.t")
    assert(fileSourceScans(df).head.relation.options.get("mergeSchema") === Some("false"))
  }

  private def checkPlanningError(scanFactory: FileScanTestScan => Scan, reason: String): Unit = {
    FileScanStubCatalog.scanFactory = scanFactory
    val e = intercept[SparkException] {
      spark.table("fsstub.t").queryExecution.executedPlan
    }
    assert(e.getCondition === "INTERNAL_ERROR")
    assert(e.getMessage.contains(reason), e.getMessage)
  }

  test("invalid file sets fail planning") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    def withSet(f: FileScanTestFileSet => FileSet): FileScanTestScan => Scan =
      base => new FileScanTestStubScan(base, () => Array(f(base.fileSet)))
    val cases: Seq[(FileScanTestScan => Scan, String)] = Seq(
      (base => new FileScanTestStubScan(base, () => null, batchIsNull = true),
        "toBatch() returns null"),
      (base => new FileScanTestStubScan(base, () => null), "planFileSets() returns null"),
      (base => new FileScanTestStubScan(base, () => Array(null)), "file set 0 is null"),
      (withSet(s => FileScanTestNullableFileSet(null, s.format, s.options)),
        "the index of file set 0 is null"),
      (withSet(s => FileScanTestNullableFileSet(s.index, null, s.options)),
        "the format of file set 0 is null"),
      (withSet(s => FileScanTestNullableFileSet(s.index, s.format, null)),
        "the options of file set 0 are null"),
      (withSet(s => FileScanTestFilterableFileSet(s.index, s.format, s.options, null)),
        "the row filter of file set 0 is null"),
      (withSet(s => FileScanTestFilterableFileSet(s.index, s.format, s.options,
        EqualTo(UnresolvedAttribute("nope"), Literal(1L)))),
        "the row filter of file set 0 references the column nope"),
      (withSet(s => FileScanTestFilterableFileSet(s.index, s.format, s.options,
        Add(UnresolvedAttribute("id"), Literal(1L)))),
        "the row filter of file set 0 is not a resolved boolean expression"),
      (base => new FileScanTestStubScan(base, () => Array(base.fileSet, null)),
        "file set 1 is null"),
      (withSet(s => s.copy(index = s.index.copy(partitionSchema =
        s.index.partitionSchema.add("q", IntegerType)))),
        "the partition column q is not a column of the table"),
      (withSet(s => s.copy(index = s.index.copy(partitionSchema = null))),
        "the partition schema of the index of file set 0 is null"),
      (base => new FileScanTestOrderedStubScan(base), "it reports an ordering"),
      (base => new FileScanTestKeyGroupedStubScan(base), "it reports a key-grouped partitioning"))
    cases.foreach { case (scanFactory, reason) =>
      checkPlanningError(scanFactory, reason)
    }
  }

  test("a reported ordering or partitioning fails planning when the query prunes its columns") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"), keepPartitionColumns = false)
    Seq[(FileScanTestScan => Scan, String)](
      (base => new FileScanTestOrderedStubScan(base), "it reports an ordering"),
      (base => new FileScanTestKeyGroupedStubScan(base), "it reports a key-grouped partitioning")
    ).foreach { case (scanFactory, reason) =>
      FileScanStubCatalog.scanFactory = scanFactory
      val e = intercept[SparkException] {
        spark.table("fsstub.t").select("s").queryExecution.executedPlan
      }
      assert(e.getMessage.contains(reason), e.getMessage)
    }
  }

  test("a metadata field that the format does not provide fails planning") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    FileScanStubCatalog.scanFactory = base => new FileScanTestStubScan(base, () => {
      Array(base.fileSet.copy(format = new ParquetFileFormat {
        override def metadataSchemaFields: Seq[StructField] =
          FileFormat.BASE_METADATA_FIELDS.filterNot(_.name == FileFormat.FILE_SIZE)
      }))
    })
    val e = intercept[SparkException] {
      spark.table("fsstub.t").select("_metadata.file_size").queryExecution.executedPlan
    }
    assert(e.getCondition === "INTERNAL_ERROR")
    assert(e.getMessage.contains("the format does not provide the field file_size"), e.getMessage)
    // A query that does not read the field plans.
    val df = spark.table("fsstub.t").select("_metadata.file_name").distinct()
    assert(fileSourceScans(df).length === 1)
    assert(df.count() === 3)
  }

  test("a metadata column other than _metadata fails planning") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"), extraMetadataColumn = true)
    val e = intercept[SparkException] {
      spark.table("fs.t").select("id", "_row_id").queryExecution.executedPlan
    }
    assert(e.getCondition === "INTERNAL_ERROR")
    assert(e.getMessage.contains("the metadata column _row_id is not supported"), e.getMessage)
    checkAnswer(spark.table("fs.t").select("id"), spark.range(10).toDF())
  }

  test("more than one file set is planned as a union of file relations") {
    createTable("t", testData(0, 6), partitionColumns = Seq("p"), fileSetPerFile = true)
    FileScanTestCatalog.append(spark, "t", testData(6, 12))
    val df = spark.table("fs.t")
    val plan = df.queryExecution.executedPlan
    assert(collectWithSubqueries(plan) { case u: UnionExec => u }.length === 1)
    assert(fileSourceScans(plan).length === 6)
    checkAnswer(df, testData(0, 12))
    checkAnswer(spark.table("fs.t").selectExpr("id + 1 AS x", "s").where("p = 1"),
      testData(0, 12).where("p = 1").selectExpr("id + 1 AS x", "s"))
  }

  test("over a union, deterministic filters go to each branch and others stay above") {
    createTable("t", testData(0, 6), partitionColumns = Seq("p"), fileSetPerFile = true)
    FileScanTestCatalog.append(spark, "t", testData(6, 12))
    val df = spark.table("fs.t")
      .where("p = 1 AND id > 3")
      .where("monotonically_increasing_id() >= 0")
    val plan = df.queryExecution.executedPlan
    val scans = fileSourceScans(plan)
    assert(scans.nonEmpty)
    scans.foreach { scan =>
      assert(scan.partitionFilters.nonEmpty &&
        scan.partitionFilters.forall(_.references.map(_.name).toSet == Set("p")))
      assert(scan.dataFilters.nonEmpty &&
        scan.dataFilters.forall(_.references.map(_.name).toSet == Set("id")))
    }
    val union = collectWithSubqueries(plan) { case u: UnionExec => u }.head
    assert(union.collect { case f: FilterExec if !f.condition.deterministic => f }.isEmpty)
    assert(collectWithSubqueries(plan) {
      case f: FilterExec if !f.condition.deterministic => f
    }.length === 1)
    checkAnswer(df, testData(0, 12).where("p = 1 AND id > 3"))
  }

  test("over a union, a deterministic filter after a non-deterministic one stays above") {
    createTable("t", testData(0, 6), partitionColumns = Seq("p"), fileSetPerFile = true,
      pushPartitionFilters = false)
    FileScanTestCatalog.append(spark, "t", testData(6, 12))
    val df = spark.table("fs.t").where("monotonically_increasing_id() >= 0").where("p = 1")
    val plan = df.queryExecution.executedPlan
    assert(fileSourceScans(plan).forall(_.partitionFilters.isEmpty))
    val union = collectWithSubqueries(plan) { case u: UnionExec => u }.head
    assert(union.collect { case f: FilterExec => f }.isEmpty)
    checkAnswer(df, testData(0, 12).where("p = 1"))
  }

  test("the row filter of a file set selects its rows") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    FileScanTestCatalog.deleteIds("t", Set(2L, 5L))
    val df = spark.table("fs.t").select("s")
    // The row filter column stays in the read schema although the query does not read it.
    val scan = fileSourceScans(df).head
    assert(scan.requiredSchema.fieldNames.contains("id"))
    checkAnswer(df, testData(0, 10).where("id NOT IN (2, 5)").select("s"))
    // The row filter NOT (id IN (2, 5)) is evaluated above the scan.
    assert(collectWithSubqueries(df.queryExecution.executedPlan) {
      case f: FilterExec => splitConjunctivePredicates(f.condition)
    }.flatten.exists {
      case Not(In(a: AttributeReference, values)) => a.name == "id" && values.length == 2
      case Not(InSet(a: AttributeReference, values)) => a.name == "id" && values.size == 2
      case _ => false
    })
  }

  test("the _metadata column over a union") {
    createTable("t", testData(0, 6), fileSetPerFile = true)
    FileScanTestCatalog.append(spark, "t", testData(6, 12))
    val df = spark.table("fs.t").select("id", "_metadata.file_name", "_metadata.row_index")
    assert(collectWithSubqueries(df.queryExecution.executedPlan) { case u: UnionExec => u }
      .length === 1)
    assert(fileSourceScans(df).length === 2)
    val rows = df.collect()
    assert(rows.length === 12)
    assert(rows.map(_.getString(1)).distinct.length === 2)
    assert(rows.map(_.getLong(2)).sorted.toSeq === (0L until 6L).flatMap(i => Seq(i, i)))
    // Each file has the rows of one append, in the order of id.
    rows.groupBy(_.getString(1)).values.foreach { fileRows =>
      val ids = fileRows.map(_.getLong(0)).sorted.toSeq
      assert(ids === (ids.head until ids.head + 6))
      assert(fileRows.forall(r => r.getLong(2) === r.getLong(0) - ids.head))
    }
  }

  test("the names of a row filter resolve with the resolver of the session") {
    createTable("t", testData(0, 12), partitionColumns = Seq("p"))
    FileScanStubCatalog.scanFactory = base => new FileScanTestStubScan(base, () => {
      val set = base.fileSet
      Array(FileScanTestFilterableFileSet(set.index, set.format, set.options,
        GreaterThan(UnresolvedAttribute("ID"), Literal(5L))))
    })
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkAnswer(spark.table("fsstub.t"), testData(6, 12))
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      val e = intercept[SparkException] {
        spark.table("fsstub.t").queryExecution.executedPlan
      }
      assert(e.getMessage.contains("references the column ID"), e.getMessage)
    }
  }

  test("a row filter on partition columns is a partition filter of the file set") {
    createTable("t", testData(0, 12), partitionColumns = Seq("p"))
    FileScanStubCatalog.scanFactory = base => new FileScanTestStubScan(base, () => {
      val set = base.fileSet
      Array(FileScanTestFilterableFileSet(set.index, set.format, set.options,
        Not(EqualTo(UnresolvedAttribute("p"), Literal(1)))))
    })
    val df = spark.table("fsstub.t")
    val scan = fileSourceScans(df).head
    assert(scan.partitionFilters.exists(_.references.map(_.name).toSet == Set("p")))
    checkAnswer(df, testData(0, 12).where("p != 1"))
  }

  test("the scan relation keeps the statistics of the scan") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    val df = spark.table("fs.t")
    val state = FileScanTestCatalog.table("t")
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val stats = df.queryExecution.optimizedPlan.stats
      assert(stats.rowCount === Some(BigInt(10)))
      assert(stats.sizeInBytes === BigInt(state.latest.files.map(_.status.getLen).sum))
    }
  }

  test("the read of a row-level operation keeps no dynamic pruning filter") {
    // A table with a partition whose value is null.
    val data = spark.range(9).selectExpr("id",
      "CASE WHEN id % 3 = 0 THEN NULL ELSE CAST(id % 3 AS INT) END AS p")
    createTable("t", data, partitionColumns = Seq("p"))
    val relation = spark.table("fs.t").queryExecution.optimizedPlan.collectFirst {
      case r: DataSourceV2ScanRelation => r
    }.get
    val scan = relation.scan.asInstanceOf[FileScan]
    val p = relation.output.find(_.name == "p").get
    // The group filter of a row-level operation has this shape; IN is not true for a null value.
    val groupFilter = DynamicPruningExpression(In(p, Seq(Literal(1))))
    def plannedScan(r: DataSourceV2ScanRelation): FileSourceScanExec = {
      fileSourceScans(ConnectorFileScanPlanner.plan(spark, r.output, Nil, Seq(groupFilter), r,
        scan, None)).head
    }
    // A join-derived filter on a plain read prunes partitions.
    val plain = plannedScan(relation)
    assert(plain.partitionFilters.exists(_.isInstanceOf[DynamicPruning]))
    // The read of a row-level operation must read the null partition too.
    val rowLevelTable = RowLevelOperationTable(
      new FileScanTestTable(FileScanTestCatalog.table("t"), FileScanTestCatalog.table("t").latest)
        with SupportsRowLevelOperations {
        override def newRowLevelOperationBuilder(
            info: RowLevelOperationInfo): RowLevelOperationBuilder = {
          throw new UnsupportedOperationException("newRowLevelOperationBuilder")
        }
      },
      new RowLevelOperation {
        override def command(): RowLevelOperation.Command = RowLevelOperation.Command.DELETE
        override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
          throw new UnsupportedOperationException("newScanBuilder")
        }
        override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
          throw new UnsupportedOperationException("newWriteBuilder")
        }
      })
    val rowLevel = plannedScan(
      relation.copy(relation = relation.relation.copy(table = rowLevelTable)))
    assert(!rowLevel.partitionFilters.exists(_.exists(_.isInstanceOf[DynamicPruning])))
    val listed = rowLevel.relation.location.listFiles(rowLevel.partitionFilters, Nil)
    assert(listed.exists(_.values.isNullAt(0)))
    assert(listed.length === 3)
  }
}

/** A file set whose values can be null. */
case class FileScanTestNullableFileSet(
    index: FileIndex,
    format: FileFormat,
    options: util.Map[String, String]) extends FileSet

/**
 * The tables of [[FileScanTestCatalog]], with the scan that [[FileScanStubCatalog.scanFactory]]
 * makes from the scan of the test connector.
 */
class FileScanStubCatalog extends FileScanTestCatalog {
  override protected def newTable(
      state: FileScanTestTableState,
      snapshot: FileScanTestSnapshot): Table = {
    new FileScanTestTable(state, snapshot) {
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
        val table = this
        new FileScanTestScanBuilder(table, Map.empty) {
          override def build(): Scan = FileScanStubCatalog.scanFactory(buildTestScan())
        }
      }
    }
  }
}

object FileScanStubCatalog {
  @volatile var scanFactory: FileScanTestScan => Scan = identity

  def reset(): Unit = {
    scanFactory = identity
  }
}

/** A file scan with the read schema of `base` and the file sets of `fileSets`. */
class FileScanTestStubScan(
    base: FileScanTestScan,
    fileSets: () => Array[FileSet],
    batchIsNull: Boolean = false) extends FileScan {
  override def readSchema(): StructType = base.readSchema
  override def description(): String = "FileScanTestStubScan"
  override def toBatch: FileBatch = if (batchIsNull) {
    null
  } else {
    new FileBatch {
      override def planFileSets(): Array[FileSet] = fileSets()
    }
  }
}

class FileScanTestLocalStubScan(base: FileScanTestScan)
  extends FileScanTestStubScan(base, () => Array(base.fileSet)) with LocalScan {
  override def rows(): Array[InternalRow] = Array.empty
}

class FileScanTestOrderedStubScan(base: FileScanTestScan)
  extends FileScanTestStubScan(base, () => Array(base.fileSet)) with SupportsReportOrdering {
  override def outputOrdering(): Array[SortOrder] = Array(Expressions.sort(
    Expressions.column("id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
}

class FileScanTestKeyGroupedStubScan(base: FileScanTestScan)
  extends FileScanTestStubScan(base, () => Array(base.fileSet)) with SupportsReportPartitioning {
  override def outputPartitioning(): Partitioning =
    new KeyGroupedPartitioning(Array[V2Expression](Expressions.identity("p")), 3)
}
