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

package org.apache.spark.sql.execution.datasources.v2

import java.util.Locale

import scala.jdk.CollectionConverters._

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeMap, AttributeReference, AttributeSeq, AttributeSet, BloomFilterMightContain, DynamicPruning, Expression, ExpressionSet, FileSourceMetadataAttribute, MetadataAttribute, MetadataAttributeWithLogicalName, NamedExpression, PredicateHelper}
import org.apache.spark.sql.catalyst.optimizer.PerPartitionRuntimeFilterSubquery
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.connector.read.{FileScan => ConnectorFileScan, FileSet, FilterableFileSet, SupportsReportOrdering, SupportsReportPartitioning}
import org.apache.spark.sql.connector.read.partitioning.KeyGroupedPartitioning
import org.apache.spark.sql.connector.write.RowLevelOperationTable
import org.apache.spark.sql.execution.{FilterExec, LocalTableScanExec, ProjectExec, SparkPlan, UnionExec}
import org.apache.spark.sql.execution.datasources.{FileFormat, FileSourceStrategy, HadoopFsRelation}
import org.apache.spark.sql.types.{BooleanType, StructType}

/**
 * Plans a file scan (`org.apache.spark.sql.connector.read.FileScan`) with the file-source
 * operators.
 *
 * The scan stays a [[DataSourceV2ScanRelation]] in the logical plan. In physical planning, each
 * file set of the scan becomes a [[HadoopFsRelation]], and `FileSourceStrategy.planFileScan`
 * plans it as it plans a file relation of a file-based table. There is no other physical plan of
 * a file scan: an invalid file set fails the query.
 *
 * The planner checks the values that it can check: no null value, no reported ordering or
 * key-grouped partitioning, only the standard `_metadata` metadata column with fields that the
 * format of each file set provides, partition columns that resolve to columns of the table, and
 * a row filter that resolves to a boolean predicate over the scan output.
 *
 * The result of the scan is the union of the rows of its file sets: zero file sets give an empty
 * result, one file set is planned as one file relation with the filters and the projection above
 * the scan, and more file sets are planned as a union of file relations. The deterministic
 * filters above the scan that come before the first non-deterministic filter are planned in each
 * branch of the union, so that each file relation can prune with them. The filters from the first
 * non-deterministic filter on are evaluated once, above the union.
 */
object ConnectorFileScanPlanner extends PredicateHelper {

  /**
   * Plans `scan`, the scan of `relation`.
   *
   * @param projects the projection above the scan.
   * @param stayUpFilters the filters that are evaluated above the scan, after `filters`.
   * @param filters the filters above the scan that Spark evaluates. The filters that the scan
   *                builder fully pushed are not in this list; they are in
   *                [[DataSourceV2ScanRelation.pushedFilters]].
   * @param relation the scan relation.
   * @param session the session.
   * @param scan the file scan of `relation`.
   * @param tableIdentifier the identifier of the table, for the plan description.
   */
  def plan(
      session: SparkSession,
      projects: Seq[NamedExpression],
      stayUpFilters: Seq[Expression],
      filters: Seq[Expression],
      relation: DataSourceV2ScanRelation,
      scan: ConnectorFileScan,
      tableIdentifier: Option[TableIdentifier]): SparkPlan = {
    // The scan is checked, not the relation: the optimizer drops a reported ordering or
    // partitioning whose columns are not in the scan output.
    scan match {
      case s: SupportsReportOrdering if s.outputOrdering() == null =>
        throw invalidScan(scan, "outputOrdering() returns null")
      case s: SupportsReportOrdering if s.outputOrdering().nonEmpty =>
        throw invalidScan(scan, "it reports an ordering")
      case _ =>
    }
    scan match {
      case s: SupportsReportPartitioning if s.outputPartitioning() == null =>
        throw invalidScan(scan, "outputPartitioning() returns null")
      case s: SupportsReportPartitioning
          if s.outputPartitioning().isInstanceOf[KeyGroupedPartitioning] =>
        throw invalidScan(scan, "it reports a key-grouped partitioning")
      case _ =>
    }
    checkMetadataColumnNames(scan, relation.output)
    val fileSets = planFileSets(scan)
    fileSets match {
      case Array() =>
        LocalTableScanExec(projects.map(_.toAttribute), Nil, None)
      case Array(fileSet) =>
        // As over a union: the filters from the first non-deterministic filter on are evaluated
        // after the scan, and do not prune.
        val (scanFilters, laterFilters) = filters.span(_.deterministic)
        planFileSet(session, relation.output, projects,
          withoutOptionalFilters(laterFilters ++ stayUpFilters, relation), scanFilters, relation,
          scan, fileSet, 0, tableIdentifier)
      case _ =>
        planUnion(session, projects, stayUpFilters, filters, relation, scan, fileSets,
          tableIdentifier)
    }
  }

  /**
   * Plans more than one file set as a union. Each branch reads the scan output with new
   * attributes. The deterministic filters before the first non-deterministic filter go into each
   * branch, rewritten to its attributes. The other filters, the stay-up filters, and the
   * projection go above the union.
   */
  private def planUnion(
      session: SparkSession,
      projects: Seq[NamedExpression],
      stayUpFilters: Seq[Expression],
      filters: Seq[Expression],
      relation: DataSourceV2ScanRelation,
      scan: ConnectorFileScan,
      fileSets: Array[FileSet],
      tableIdentifier: Option[TableIdentifier]): SparkPlan = {
    val output = relation.output
    // The filters before the first non-deterministic filter go into each branch, so that the
    // filters keep their order of evaluation.
    val (deterministicFilters, unionFilters) = filters.span(_.deterministic)
    val branches = fileSets.toSeq.zipWithIndex.map { case (fileSet, i) =>
      val branchOutput = output.map(_.newInstance())
      val rewrite = AttributeMap(output.zip(branchOutput))
      def rewritten(e: Expression): Expression = e.transform {
        case a: Attribute => rewrite.getOrElse(a, a)
      }
      val branchRelation = relation.copy(
        output = branchOutput,
        pushedFilters = relation.pushedFilters.map(rewritten))
      planFileSet(session, branchOutput, branchOutput, Nil, deterministicFilters.map(rewritten),
        branchRelation, scan, fileSet, i, tableIdentifier)
    }
    // The union output has the attributes of the first branch. Map them back to the scan output.
    val union = UnionExec(branches)
    val unionOutput = union.output.zip(output).map { case (u, o) =>
      Alias(u, o.name)(exprId = o.exprId, explicitMetadata = Some(o.metadata))
    }
    val aboveUnion = withoutOptionalFilters(unionFilters ++ stayUpFilters, relation)
    val withFilters = aboveUnion.foldLeft[SparkPlan](
        ProjectExec(unionOutput, union)) { (plan, condition) =>
      FilterExec(condition, plan)
    }
    ProjectExec(projects, withFilters)
  }

  /** Calls the scan to get its file sets, and checks that no value is null. */
  private def planFileSets(scan: ConnectorFileScan): Array[FileSet] = {
    val batch = scan.toBatch
    if (batch == null) {
      throw invalidScan(scan, "toBatch() returns null")
    }
    val fileSets = batch.planFileSets()
    if (fileSets == null) {
      throw invalidScan(scan, "planFileSets() returns null")
    }
    fileSets.zipWithIndex.foreach { case (fileSet, i) =>
      if (fileSet == null) {
        throw invalidScan(scan, s"file set $i is null")
      }
      if (fileSet.index() == null) {
        throw invalidScan(scan, s"the index of file set $i is null")
      }
      if (fileSet.format() == null) {
        throw invalidScan(scan, s"the format of file set $i is null")
      }
      if (fileSet.options() == null) {
        throw invalidScan(scan, s"the options of file set $i are null")
      }
      fileSet match {
        case f: FilterableFileSet if f.rowFilter() == null =>
          throw invalidScan(scan, s"the row filter of file set $i is null")
        case _ =>
      }
    }
    fileSets
  }

  /**
   * Plans one file set as a file relation whose output is `output`, the output of `relation`.
   * The filters of the file relation are `filters`, the row filter of the set, and the fully
   * pushed filters of `relation` that reference only the partition columns of the set.
   */
  private def planFileSet(
      session: SparkSession,
      output: Seq[AttributeReference],
      projects: Seq[NamedExpression],
      stayUpFilters: Seq[Expression],
      filters: Seq[Expression],
      relation: DataSourceV2ScanRelation,
      scan: ConnectorFileScan,
      fileSet: FileSet,
      fileSetIndex: Int,
      tableIdentifier: Option[TableIdentifier]): SparkPlan = {
    val index = fileSet.index()
    val format = fileSet.format()
    checkMetadataFields(scan, output, format)

    val resolver = session.sessionState.conf.resolver
    def isColumn(a: Attribute): Boolean = !MetadataAttribute.isValid(a.metadata)
    val columns = output.filter(isColumn)
    val partitionSchema = index.partitionSchema
    if (partitionSchema == null) {
      throw invalidScan(scan,
        s"the partition schema of the index of file set $fileSetIndex is null")
    }
    // A partition column that the read schema does not contain is taken from the table: the
    // query does not read it, so column pruning removed it. The file relation reads it from the
    // partition values, and the projection above the scan removes it.
    lazy val tableColumns = relation.relation.output.filter(isColumn)
    val partitionColumns = partitionSchema.map { field =>
      columns.find(a => resolver(a.name, field.name))
        .orElse(tableColumns.find(a => resolver(a.name, field.name)))
        .getOrElse {
          throw invalidScan(scan, s"the partition column ${field.name} is not a column of the " +
            s"table ${tableColumns.map(_.name).mkString("[", ", ", "]")}")
        }
    }
    // The file relation keeps the partition schema of the index. The partition attributes get the
    // names of its fields, so that the partition filters that the index receives, which the
    // file-source planning normalizes to the attribute names, use the names of the index.
    val renamed = AttributeMap(partitionColumns.zip(partitionSchema).collect {
      case (column, field) if column.name != field.name => column -> column.withName(field.name)
    })
    val partitionSet = AttributeSet(partitionColumns)
    val prunedPartitionColumns = partitionColumns.filterNot(AttributeSet(columns).contains)
    // The data schema is the table columns without the partition columns, as for a file-based
    // table: a format can map the columns of a file by position in the data schema. The columns
    // that the query does not read are added to the output, and the projection removes them.
    val tableDataColumns = tableColumns.filterNot(a =>
      partitionColumns.exists(p => resolver(p.name, a.name)))
    val dataSchema = DataTypeUtils.fromAttributes(tableDataColumns)
    val prunedDataColumns = tableDataColumns.filterNot(a =>
      columns.exists(c => resolver(c.name, a.name)))

    val fsRelation = HadoopFsRelation(
      location = index,
      partitionSchema = partitionSchema,
      dataSchema = dataSchema,
      bucketSpec = None,
      fileFormat = format,
      options = fileSet.options().asScala.toMap)(session)

    val rowFilter = fileSet match {
      case f: FilterableFileSet =>
        val resolved = resolveRowFilter(session, scan, f.rowFilter(), output, fileSetIndex)
        splitConjunctivePredicates(resolved)
      case _ => Nil
    }

    // The row filter comes first in the condition of the file relation: the file-source planning
    // keeps the order of the filters, and a conjunction evaluates its left side first. Whole-stage
    // code generation can evaluate null checks of columns earlier.
    FileSourceStrategy.planFileScan(
      fsRelation,
      (output ++ prunedDataColumns ++ prunedPartitionColumns).map(a => renamed.getOrElse(a, a)),
      stream = None,
      tableIdentifier,
      projects,
      stayUpFilters,
      rowFilter ++ branchFilters(filters, relation, partitionSet),
      markedForSingleTaskExecution = false)
  }

  /**
   * Whether `filter` is a runtime filter that the planner removes. Runtime filters are optional,
   * because the join that a runtime filter comes from applies it too: a dynamic pruning filter,
   * a per-partition bloom filter placeholder (only a batch scan can apply it), and a runtime bloom
   * filter on a read that must see each row of its groups (a group-based row-level operation) or
   * whose scan has a pushdown that selects rows (the file source would offer the bloom filter to
   * the reader as a storage filter, ahead of that pushdown).
   */
  private def isOptionalRuntimeFilter(
      filter: Expression,
      relation: DataSourceV2ScanRelation): Boolean = filter match {
    case _: DynamicPruning => true
    case _: PerPartitionRuntimeFilterSubquery => true
    case _: BloomFilterMightContain =>
      relation.isGroupBasedRead || !relation.onlyRowWisePushdowns
    case _ => false
  }

  /**
   * Whether `relation` is the read of a row-level operation, which replaces groups or writes row
   * changes.
   */
  private def isRowLevelOperationRead(relation: DataSourceV2ScanRelation): Boolean =
    relation.relation.table.isInstanceOf[RowLevelOperationTable]

  /** Removes the optional runtime filters from each condition of `conditions`. */
  private def withoutOptionalFilters(
      conditions: Seq[Expression],
      relation: DataSourceV2ScanRelation): Seq[Expression] = {
    conditions.flatMap { condition =>
      splitConjunctivePredicates(condition)
        .filterNot(isOptionalRuntimeFilter(_, relation))
        .reduceOption(And)
    }
  }

  /**
   * Resolves each column reference of a row filter by name against `output`, and checks that the
   * result is a resolved boolean expression over `output`.
   */
  private def resolveRowFilter(
      session: SparkSession,
      scan: ConnectorFileScan,
      rowFilter: Expression,
      output: Seq[AttributeReference],
      fileSetIndex: Int): Expression = {
    val resolver = session.sessionState.conf.resolver
    val attributes = AttributeSeq.fromNormalOutput(output)
    def unresolvable(name: String): Throwable = invalidScan(scan, s"the row filter of file set " +
      s"$fileSetIndex references the column $name, which is not a column of the read schema")
    def resolve(nameParts: Seq[String], name: String): Expression =
      attributes.resolve(nameParts, resolver).map(trimAlias).getOrElse(throw unresolvable(name))
    val resolved = rowFilter.transformUp {
      case u: UnresolvedAttribute => resolve(u.nameParts, u.name)
      case a: AttributeReference => resolve(a.name :: Nil, a.name)
    }
    if (!resolved.resolved || resolved.dataType != BooleanType) {
      throw invalidScan(scan, s"the row filter of file set $fileSetIndex is not a resolved " +
        s"boolean expression: ${rowFilter.sql}")
    }
    resolved
  }

  private def trimAlias(e: NamedExpression): Expression = e match {
    case Alias(child, _) => child
    case other => other
  }

  /**
   * The filters to plan the file relation with: the filters above the scan, and the fully pushed
   * filters that reference only partition columns. The file-source planning gives the second
   * group to the index as partition filters, which the index applies exactly.
   *
   * A dynamic partition pruning filter that references only partition columns of the file set is
   * kept as a partition filter of the file relation: at execution, the file-source scan evaluates
   * it on the partition values of the listed partition directories. The read of a row-level
   * operation keeps no dynamic pruning filter: the operation must read each row that it can copy
   * unchanged, and its group filter is not true for a partition with a null value. The other
   * optional runtime filters (see `isOptionalRuntimeFilter`) are removed, here and from the
   * stay-up filters and the filters above a union, because a filter there cannot prune
   * partitions.
   */
  private def branchFilters(
      filters: Seq[Expression],
      relation: DataSourceV2ScanRelation,
      partitionSet: AttributeSet): Seq[Expression] = {
    val scanFilters = filters.filter {
      case d: DynamicPruning =>
        !isRowLevelOperationRead(relation) && d.references.nonEmpty &&
          d.references.subsetOf(partitionSet)
      case f => !isOptionalRuntimeFilter(f, relation)
    }
    val known = ExpressionSet(scanFilters)
    val pushedPartitionFilters = relation.pushedFilters.filter { f =>
      f.references.nonEmpty && f.references.subsetOf(partitionSet) && !known.contains(f)
    }
    scanFilters ++ pushedPartitionFilters
  }

  /** The standard `_metadata` column of the file source, with its struct type. */
  private object FileMetadataColumn {
    def unapply(a: AttributeReference): Option[StructType] = a match {
      case FileSourceMetadataAttribute(MetadataAttributeWithLogicalName(
          AttributeReference(_, struct: StructType, _, _), FileFormat.METADATA_NAME)) =>
        Some(struct)
      case _ => None
    }
  }

  /**
   * Checks that the only metadata column of the scan output is the standard `_metadata` column
   * of the file source.
   */
  private def checkMetadataColumnNames(
      scan: ConnectorFileScan,
      output: Seq[AttributeReference]): Unit = {
    output.foreach {
      case FileMetadataColumn(_) =>
      case a if MetadataAttribute.isValid(a.metadata) =>
        throw invalidScan(scan, s"the metadata column ${a.name} is not supported; only the " +
          s"file-source metadata column ${FileFormat.METADATA_NAME} is supported")
      case _ =>
    }
  }

  /** Checks that the format provides each field of the `_metadata` column of the scan output. */
  private def checkMetadataFields(
      scan: ConnectorFileScan,
      output: Seq[AttributeReference],
      format: FileFormat): Unit = {
    lazy val formatFields =
      format.metadataSchemaFields.map(_.name.toLowerCase(Locale.ROOT)).toSet
    output.foreach {
      case a @ FileMetadataColumn(struct) =>
        struct.fields.foreach { field =>
          if (!formatFields.contains(field.name.toLowerCase(Locale.ROOT))) {
            throw invalidScan(scan, s"the format does not provide the field ${field.name} " +
              s"of the metadata column ${a.name}")
          }
        }
      case _ =>
    }
  }

  private def invalidScan(scan: ConnectorFileScan, reason: String): Throwable = {
    SparkException.internalError(
      s"Cannot plan the file scan ${scan.description()}: $reason.")
  }
}
