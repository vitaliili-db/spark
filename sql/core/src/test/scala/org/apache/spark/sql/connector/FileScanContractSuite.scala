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

import java.sql.{Date, Timestamp}

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, BoundReference, DynamicPruning, DynamicPruningExpression, DynamicPruningSubquery, Expression, Literal, PlanExpression, Predicate}
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.read.FileScan
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DateType, DecimalType, IntegerType, LongType, StringType, StructField, StructType, TimestampType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.DataSourceV2Test

/**
 * Contract tests of the [[FileScan]] bridge, one group for each rule of the contract, against
 * the in-tree Parquet test connector [[FileScanTestCatalog]]. The oracle of each test is the
 * data that the test wrote.
 */
@DataSourceV2Test
class FileScanContractSuite extends FileScanQueryTest {

  private def loadTable(name: String): FileScanTestTable = {
    val catalog = new FileScanTestCatalog
    catalog.initialize("fs", CaseInsensitiveStringMap.empty())
    catalog.loadTable(Identifier.of(Array.empty, name)).asInstanceOf[FileScanTestTable]
  }

  /** The number of files that the index of the scan of `df` lists for the filters of the scan. */
  private def numFilesListed(df: DataFrame): Int = {
    val scan = fileSourceScans(df).head
    scan.relation.location.listFiles(scan.partitionFilters, scan.dataFilters)
      .map(_.files.length).sum
  }

  // Pinned table state.

  test("a file scan reads the table state of the time it is planned") {
    createTable("t", testData(0, 12), partitionColumns = Seq("p"))
    val df = spark.table("fs.t")
    df.queryExecution.executedPlan
    // Commits after planning: add files, remove a file, rewrite a file, delete a row.
    FileScanTestCatalog.append(spark, "t", testData(100, 103))
    val removed = FileScanTestCatalog.table("t").latest.files.head
    FileScanTestCatalog.removeFiles("t")(_ == removed)
    val rewritten = FileScanTestCatalog.table("t").latest.files.head
    FileScanTestCatalog.removeFiles("t")(_ == rewritten)
    FileScanTestCatalog.append(spark, "t",
      testData(0, 12).where(s"p = ${rewritten.partitionValues.head}").selectExpr("id",
        "p", "'rewritten' AS s"))
    val other = FileScanTestCatalog.table("t").latest.files.head
    FileScanTestCatalog.deleteRows("t", other.path, Set(0L))
    checkAnswer(df, testData(0, 12))
    // A new query reads the new state.
    assert(spark.table("fs.t").count() === 12 + 3 - removed.numRows - 1)
    assert(spark.table("fs.t").where("s = 'rewritten'").count() === rewritten.numRows)
  }

  test("planFileSets and listFiles give equal answers for equal inputs") {
    createTable("t", testData(0, 12), partitionColumns = Seq("p"))
    val scan = loadTable("t").newScanBuilder(CaseInsensitiveStringMap.empty()).build()
      .asInstanceOf[FileScan]
    FileScanTestCatalog.append(spark, "t", testData(100, 103))
    val first = scan.toBatch.planFileSets()
    val second = scan.toBatch.planFileSets()
    assert(first.toSeq === second.toSeq)
    // Two indexes from two calls list the same files, after the commit.
    assert(first.head.index().listFiles(Nil, Nil) === second.head.index().listFiles(Nil, Nil))
    assert(first.head.index().listFiles(Nil, Nil).flatMap(_.files).length === 3)
  }

  // Exact partition pruning.

  private val partitionedSchema = StructType(Seq(
    StructField("id", LongType),
    StructField("ps", StringType),
    StructField("pd", DateType),
    StructField("pt", TimestampType),
    StructField("pdec", DecimalType(5, 2))))

  private val partitionedRows = Seq(
    Row(1L, "a", Date.valueOf("2024-01-01"), Timestamp.valueOf("2024-01-01 10:00:00"),
      BigDecimal("1.50").bigDecimal),
    Row(2L, "b", Date.valueOf("2024-01-02"), Timestamp.valueOf("2024-01-02 10:00:00"),
      BigDecimal("2.50").bigDecimal),
    Row(3L, "c", Date.valueOf("2024-01-03"), Timestamp.valueOf("2024-01-03 10:00:00"),
      BigDecimal("3.50").bigDecimal),
    Row(4L, null, null, null, null),
    Row(5L, "a", Date.valueOf("2024-01-02"), Timestamp.valueOf("2024-01-03 10:00:00"),
      BigDecimal("1.50").bigDecimal))

  test("listFiles returns no file whose partition values fail a partition filter") {
    val data = spark.createDataFrame(spark.sparkContext.parallelize(partitionedRows, 1),
      partitionedSchema)
    createTable("t", data, partitionColumns = Seq("ps", "pd", "pt", "pdec"))
    val predicates = Seq(
      "ps = 'a'", "ps > 'a'", "ps IN ('a', 'c')", "ps IS NULL", "ps IS NOT NULL",
      "pd = DATE'2024-01-02'", "pd >= DATE'2024-01-02'", "pd IS NULL",
      "pt < TIMESTAMP'2024-01-02 12:00:00'", "pt IN (TIMESTAMP'2024-01-03 10:00:00')",
      "pdec = 1.50", "pdec BETWEEN 2 AND 4", "pdec IS NULL",
      "ps = 'a' AND pd = DATE'2024-01-01'", "ps = 'b' OR pdec = 3.50")
    predicates.foreach { predicate =>
      val df = spark.table("fs.t").where(predicate)
      val expected = data.where(predicate)
      checkAnswer(df, expected)
      // Each partition that listFiles returns satisfies the predicate.
      val scan = fileSourceScans(df).head
      val partitionSchema = scan.relation.partitionSchema
      val filters = scan.partitionFilters.filterNot(_.references.isEmpty)
      assert(filters.nonEmpty, predicate)
      val bound = filters.reduceOption(And).map { f =>
        Predicate.createInterpreted(f.transform {
          case a: AttributeReference =>
            val i = partitionSchema.fieldNames.indexOf(a.name)
            BoundReference(i, partitionSchema(i).dataType, nullable = true)
        })
      }
      val directories = scan.relation.location.listFiles(filters, Nil)
      directories.foreach { d =>
        assert(bound.forall(_.eval(d.values)), s"$predicate: partition ${d.values} is returned")
      }
      val expectedPartitions = expected.select("ps", "pd", "pt", "pdec").distinct().count()
      assert(directories.length === expectedPartitions, predicate)
    }
  }

  // Sound data pruning.

  test("listFiles drops a file only if no row of the file can match the data filters") {
    createTable("t", testData(0, 10))
    FileScanTestCatalog.append(spark, "t", testData(10, 20))
    FileScanTestCatalog.append(spark, "t", testData(20, 30))
    // Each file has the rows of one range of id. The contract permits more files; the expected
    // counts are the pruning of the test index, which drops every file that cannot match.
    Seq("id > 15" -> 2, "id = 25" -> 1, "id < 0" -> 0, "id > 15 OR s = 's1'" -> 3,
        "s = 's1'" -> 3).foreach { case (predicate, files) =>
      val df = spark.table("fs.t").where(predicate)
      checkAnswer(df, testData(0, 30).where(predicate))
      assert(numFilesListed(df) === files, predicate)
    }
    // An index that does not skip files gives the same rows.
    createTable("u", testData(0, 10), dataSkipping = false)
    FileScanTestCatalog.append(spark, "u", testData(10, 20))
    val noSkipping = spark.table("fs.u").where("id > 15")
    checkAnswer(noSkipping, testData(16, 20))
    assert(numFilesListed(noSkipping) === 2)
    // At execution, Spark passes the data filters to the index.
    FileScanTestCatalog.listFilesCalls.synchronized(FileScanTestCatalog.listFilesCalls.clear())
    spark.table("fs.t").where("id > 15").collect()
    assert(FileScanTestCatalog.listFilesCalls.synchronized {
      FileScanTestCatalog.listFilesCalls.exists(_._3.exists(_.references.exists(_.name == "id")))
    })
  }

  test("data filters are evaluated again after the scan") {
    createTable("t", testData(0, 10))
    val df = spark.table("fs.t").where("id > 3")
    checkAnswer(df, testData(4, 10))
    assert(fileSourceScans(df).head.dataFilters.nonEmpty)
    assert(collectWithSubqueries(df.queryExecution.executedPlan) {
      case f: org.apache.spark.sql.execution.FilterExec => f.condition.references.map(_.name)
    }.flatten.contains("id"))
  }

  // Fully pushed predicates.

  test("a fully pushed partition filter is enforced by the file set alone") {
    createTable("t", testData(0, 30), partitionColumns = Seq("p"))
    val df = spark.table("fs.t").where("p = 1")
    // The builder reported the filter as fully pushed, so no Spark filter evaluates it.
    val plan = df.queryExecution.executedPlan
    assert(collectWithSubqueries(plan) {
      case f: org.apache.spark.sql.execution.FilterExec => f
    }.isEmpty)
    checkAnswer(df, testData(0, 30).where("p = 1"))
    // The same query on a table whose builder pushes nothing gives the same rows.
    createTable("u", testData(0, 30), partitionColumns = Seq("p"), pushPartitionFilters = false)
    checkAnswer(spark.table("fs.u").where("p = 1"), testData(0, 30).where("p = 1"))
  }

  test("a predicate that the builder does not push stays with Spark") {
    createTable("t", testData(0, 30), partitionColumns = Seq("p"))
    val df = spark.table("fs.t").where("p = 1 AND s LIKE 's1%'")
    checkAnswer(df, testData(0, 30).where("p = 1 AND s LIKE 's1%'"))
    val references = collectWithSubqueries(df.queryExecution.executedPlan) {
      case f: org.apache.spark.sql.execution.FilterExec => f.condition.references.map(_.name)
    }.flatten
    assert(references.contains("s") && !references.contains("p"))
  }

  // More than one file set.

  test("each row is read once over more than one file set") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"), fileSetPerFile = true)
    FileScanTestCatalog.append(spark, "t", testData(10, 20))
    FileScanTestCatalog.deleteIds("t", Set(3L, 13L))
    val expected = testData(0, 20).where("id NOT IN (3, 13)")
    checkAnswer(spark.table("fs.t"), expected)
    checkAnswer(spark.table("fs.t").groupBy("id").count().where("count != 1"), Nil)
    checkAnswer(spark.table("fs.t").where("p = 2 AND id > 4"), expected.where("p = 2 AND id > 4"))
    checkAnswer(spark.table("fs.t").selectExpr("count(*)"), Row(18L))
  }

  // The placement of a non-deterministic filter above the union is checked in
  // ConnectorFileScanPlannerSuite.

  test("a fully pushed data predicate is enforced by the file sets") {
    // The builder accepts id > v as fully pushed, and enforces it with the row filter of each
    // file set.
    createTable("t", testData(0, 20), partitionColumns = Seq("p"), fileSetPerFile = true,
      pushIdFilters = true)
    val df = spark.table("fs.t").where("id > 12").select("s")
    // The optimized plan has no filter above the scan: the builder pushed the predicate.
    assert(df.queryExecution.optimizedPlan.collect {
      case f: org.apache.spark.sql.catalyst.plans.logical.Filter => f
    }.isEmpty)
    checkAnswer(df, testData(0, 20).where("id > 12").select("s"))
    checkAnswer(spark.table("fs.t").where("id > 12 AND p = 0"),
      testData(0, 20).where("id > 12 AND p = 0"))
  }

  // Partition schema.

  test("partition columns in a different order than the table schema") {
    val data = spark.range(12).selectExpr("CAST(id % 2 AS INT) AS p1", "id",
      "CONCAT('s', CAST(id AS STRING)) AS s", "CAST(id % 3 AS STRING) AS p2")
    createTable("t", data, partitionColumns = Seq("p2", "p1"))
    checkAnswer(spark.table("fs.t"), data)
    checkAnswer(spark.table("fs.t").where("p2 = '1' AND p1 = 0"), data.where("p2 = '1' AND p1 = 0"))
    checkAnswer(spark.table("fs.t").select("p2", "id"), data.select("p2", "id"))
    val relation = fileSourceScans(spark.table("fs.t")).head.relation
    assert(relation.partitionSchema.fieldNames.toSeq === Seq("p2", "p1"))
  }

  test("a null partition value is read and pruned") {
    val data = spark.range(6).selectExpr("id",
      "CASE WHEN id % 2 = 0 THEN NULL ELSE CAST(id % 3 AS INT) END AS p")
    createTable("t", data, partitionColumns = Seq("p"))
    checkAnswer(spark.table("fs.t"), data)
    checkAnswer(spark.table("fs.t").where("p IS NULL"), data.where("p IS NULL"))
  }

  test("the read schema keeps a partition column that the query does not read") {
    createTable("t", testData(0, 12), partitionColumns = Seq("p"))
    val df = spark.table("fs.t").select("s")
    checkAnswer(df, testData(0, 12).select("s"))
    // The connector keeps p in the read schema: the scan relation outputs it.
    val relationOutput = df.queryExecution.optimizedPlan.collect {
      case r: org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation =>
        r.output.map(_.name)
    }.flatten
    assert(relationOutput.contains("p"))
    assert(fileSourceScans(df).head.relation.partitionSchema.fieldNames.toSeq === Seq("p"))
  }

  // Read schema.

  test("files with a missing column, reordered columns, and a widened type") {
    val schema = StructType(Seq(
      StructField("id", LongType), StructField("s", StringType), StructField("b", IntegerType)))
    val first = spark.range(0, 5).selectExpr("CAST(id AS INT) AS id", "CAST(id AS STRING) AS s")
    val state = new FileScanTestTableState("t", schema, Nil,
      org.apache.spark.util.Utils.createTempDir(), FileScanTestTableOptions())
    FileScanTestCatalog.register(state)
    FileScanTestCatalog.append(spark, "t", first)
    FileScanTestCatalog.append(spark, "t",
      spark.range(5, 10).selectExpr("CAST(id AS INT) AS b", "CAST(id AS STRING) AS s", "id"))
    val expected = spark.range(0, 10).selectExpr("id", "CAST(id AS STRING) AS s",
      "CASE WHEN id < 5 THEN NULL ELSE CAST(id AS INT) END AS b")
    Seq("true", "false").foreach { vectorized =>
      withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized) {
        checkAnswer(spark.table("fs.t"), expected)
        checkAnswer(spark.table("fs.t").where("b IS NULL").select("id"),
          spark.range(0, 5).toDF())
      }
    }
  }

  test("nested column pruning reaches the reader of a file scan") {
    val data = spark.range(6).selectExpr("id",
      "named_struct('x', id, 'y', named_struct('z', CONCAT('z', CAST(id AS STRING)))) AS st")
    createTable("t", data)
    val df = spark.table("fs.t").select("st.y.z")
    checkAnswer(df, data.select("st.y.z"))
    assert(fileSourceScans(df).head.requiredSchema.catalogString ===
      "struct<st:struct<y:struct<z:string>>>")
  }

  // Metadata columns.

  test("_metadata fields are projected and filtered") {
    createTable("t", testData(0, 6), partitionColumns = Seq("p"))
    val files = FileScanTestCatalog.table("t").latest.files
    val df = spark.table("fs.t").select("id", "_metadata.file_path", "_metadata.row_index")
    val rows = df.collect()
    def localPath(uri: String): String = new java.net.URI(uri).getPath
    assert(rows.map(r => localPath(r.getString(1))).toSet ===
      files.map(f => localPath(f.status.getPath.toUri.toString)).toSet)
    // The rows of each file have the row indexes 0 to n - 1.
    rows.groupBy(_.getString(1)).values.foreach { fileRows =>
      assert(fileRows.map(_.getLong(2)).sorted.toSeq === fileRows.indices.map(_.toLong))
    }
    val name = new org.apache.hadoop.fs.Path(files.head.path).getName
    val filtered = spark.table("fs.t").where(s"_metadata.file_name = '$name'")
    assert(filtered.count() === files.head.numRows)
    checkAnswer(spark.table("fs.t").select("_metadata.file_size").distinct(),
      files.map(f => Row(f.status.getLen)).distinct)
  }

  // Row-level deletes.

  test("deleted rows are not read, with filters and with column pruning") {
    createTable("t", testData(0, 10))
    val file = FileScanTestCatalog.table("t").latest.files.head
    // The data was written with one file, in the order of id.
    FileScanTestCatalog.deleteRows("t", file.path, Set(1L, 4L, 9L))
    val remaining = testData(0, 10).where("id NOT IN (1, 4, 9)")
    checkAnswer(spark.table("fs.t"), remaining)
    checkAnswer(spark.table("fs.t").where("id > 2"), remaining.where("id > 2"))
    checkAnswer(spark.table("fs.t").select("s"), remaining.select("s"))
    checkAnswer(spark.table("fs.t").selectExpr("count(*)"), Row(7L))
    // The row index of a remaining row does not change.
    checkAnswer(spark.table("fs.t").select("id", "_metadata.row_index"),
      remaining.selectExpr("id", "id AS row_index"))
  }

  test("deletes given as a row filter, with filters and with column pruning") {
    createTable("t", testData(0, 10), partitionColumns = Seq("p"))
    FileScanTestCatalog.deleteIds("t", Set(0L, 7L))
    val remaining = testData(0, 10).where("id NOT IN (0, 7)")
    checkAnswer(spark.table("fs.t"), remaining)
    checkAnswer(spark.table("fs.t").where("p = 1"), remaining.where("p = 1"))
    checkAnswer(spark.table("fs.t").select("s"), remaining.select("s"))
    checkAnswer(spark.table("fs.t").selectExpr("count(*)"), Row(8L))
  }

  test("a filter of the query does not see the rows that a row filter removes") {
    // With ANSI mode, 10 / (id - 2) fails on the deleted row id = 2.
    Seq(false, true).foreach { perFile =>
      createTable("t", testData(0, 10), fileSetPerFile = perFile)
      FileScanTestCatalog.append(spark, "t", testData(10, 12))
      FileScanTestCatalog.deleteIds("t", Set(2L))
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        checkAnswer(spark.table("fs.t").where("10 / (id - 2) > 0").select("id"),
          testData(3, 12).select("id"))
      }
      FileScanTestCatalog.reset()
    }
  }

  // Runtime filters.

  /**
   * Runs a join of the partitioned fact table `fs.t` with the dimension table `dim`, with a
   * selective filter on `dim`, with dynamic partition pruning on and off.
   */
  private def checkRuntimePartitionPruning(
      expectPruning: Boolean,
      fileSetPerFile: Boolean = false,
      runtimeFilterColumns: Seq[String] = Seq("p"),
      partitionColumn: String = "p",
      joinColumn: String = "p",
      broadcast: Boolean = true): Unit = {
    // Without a broadcast to reuse, Spark plans the dynamic pruning filter as a placeholder that
    // is always true.
    val threshold = if (broadcast) "10485760" else "-1"
    createTable("t", testData(0, 30), partitionColumns = Seq(partitionColumn),
      fileSetPerFile = fileSetPerFile, runtimeFilterColumns = runtimeFilterColumns)
    withTable("dim") {
      spark.range(3).selectExpr("CAST(id AS INT) AS k", "CONCAT('v', CAST(id AS STRING)) AS v")
        .write.format("parquet").saveAsTable("dim")
      val query = s"SELECT t.id, t.s, d.v FROM fs.t t JOIN dim d ON t.$joinColumn = d.k " +
        "WHERE d.v = 'v1'"
      val expected = testData(0, 30).where(s"$joinColumn = 1").selectExpr("id", "s", "'v1' AS v")
      Seq("true", "false").foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> threshold,
            SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "false") {
          checkAnswer(sql(query), expected)
        }
        FileScanTestCatalog.listFilesCalls.synchronized(FileScanTestCatalog.listFilesCalls.clear())
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> threshold,
            SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
            SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
            SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true") {
          val df = sql(query)
          // The optimizer inserts a dynamic pruning filter for each filter attribute of the join.
          val inserted = df.queryExecution.optimizedPlan.exists(_.expressions.exists(
            _.exists(_.isInstanceOf[DynamicPruningSubquery])))
          assert(inserted === runtimeFilterColumns.nonEmpty, s"AQE $aqe")
          checkAnswer(df, expected)
          val scans = fileSourceScans(df)
            .filter(_.relation.location.isInstanceOf[FileScanTestFileIndex])
          assert(scans.nonEmpty)
          if (!broadcast) {
            // The filter is planned as a placeholder that is always true.
            assert(scans.forall(_.partitionFilters.contains(
              DynamicPruningExpression(Literal.TrueLiteral))), s"AQE $aqe")
          }
          scans.foreach { scan =>
            val dynamic = scan.partitionFilters.exists {
              case DynamicPruningExpression(Literal.TrueLiteral) => false
              case _: DynamicPruningExpression => true
              case _ => false
            }
            assert(dynamic === expectPruning, s"AQE $aqe: ${scan.partitionFilters}")
          }
          // The scan evaluates the runtime filter on the listed partitions; the index does not
          // receive it.
          // A placeholder that is always true can reach the index.
          def isRuntimeFilter(e: Expression): Boolean = e.exists {
            case DynamicPruningExpression(Literal.TrueLiteral) => false
            case _: DynamicPruning | _: PlanExpression[_] => true
            case _ => false
          }
          FileScanTestCatalog.listFilesCalls.synchronized {
            assert(FileScanTestCatalog.listFilesCalls.nonEmpty, s"AQE $aqe")
            assert(!FileScanTestCatalog.listFilesCalls.exists(c =>
              c._2.exists(isRuntimeFilter) || c._3.exists(isRuntimeFilter)), s"AQE $aqe")
          }
          // A dynamic pruning filter that the file relation cannot use is removed, not evaluated.
          assert(!collectWithSubqueries(df.queryExecution.executedPlan) {
            case f: org.apache.spark.sql.execution.FilterExec => f.condition
          }.exists(_.exists(_.isInstanceOf[DynamicPruning])), s"AQE $aqe")
          val partitionsRead = scans.map(_.metrics("numPartitions").value).sum
          assert(partitionsRead === (if (expectPruning) 1 else 3), s"AQE $aqe")
        }
      }
      assert(FileScanTestCatalog.runtimeFilterCalls.get() === 0)
    }
  }

  test("a runtime partition filter prunes the partitions of a file scan") {
    checkRuntimePartitionPruning(expectPruning = true)
  }

  test("a runtime partition filter over more than one file set") {
    checkRuntimePartitionPruning(expectPruning = true, fileSetPerFile = true)
  }

  test("a scan without runtime filter attributes gets no runtime filter") {
    checkRuntimePartitionPruning(expectPruning = false, runtimeFilterColumns = Nil)
  }

  test("a runtime filter on a data column is not given to the file relation") {
    checkRuntimePartitionPruning(expectPruning = false, runtimeFilterColumns = Seq("id"),
      joinColumn = "id")
  }

  test("without a broadcast to reuse, the runtime filter is a placeholder") {
    checkRuntimePartitionPruning(expectPruning = false, broadcast = false)
  }

  test("runtime partition pruning with a partition column whose name differs in case") {
    checkRuntimePartitionPruning(expectPruning = true, partitionColumn = "P")
  }

  // Statistics.

  test("the statistics of the scan describe the whole scan") {
    createTable("t", testData(0, 10))
    val file = FileScanTestCatalog.table("t").latest.files.head
    FileScanTestCatalog.deleteRows("t", file.path, Set(0L, 1L))
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val stats = spark.table("fs.t").queryExecution.optimizedPlan.stats
      assert(stats.rowCount === Some(BigInt(8)))
    }
  }

  // Identity.

  test("two scans of two table states do not reuse an exchange") {
    createTable("t", testData(0, 10))
    FileScanTestCatalog.append(spark, "t", testData(10, 20))
    withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      val query = "SELECT a.id, b.id FROM fs.t VERSION AS OF %d a " +
        "JOIN fs.t VERSION AS OF %d b ON a.p = b.p"
      val different = sql(query.format(1, 2))
      checkAnswer(different, testData(0, 10).as("a").join(testData(0, 20).as("b"), "p")
        .select("a.id", "b.id"))
      assert(collectWithSubqueries(different.queryExecution.executedPlan) {
        case r: ReusedExchangeExec => r
      }.isEmpty)
      val same = sql(query.format(2, 2))
      assert(collectWithSubqueries(same.queryExecution.executedPlan) {
        case r: ReusedExchangeExec => r
      }.nonEmpty)
      checkAnswer(same, testData(0, 20).as("a").join(testData(0, 20).as("b"), "p")
        .select("a.id", "b.id"))
    }
  }

  test("equal table states give equal indexes and formats") {
    createTable("t", testData(0, 10))
    FileScanTestCatalog.deleteRows("t", FileScanTestCatalog.table("t").latest.files.head.path,
      Set(1L))
    def fileSet(): org.apache.spark.sql.connector.read.FileSet = loadTable("t")
      .newScanBuilder(CaseInsensitiveStringMap.empty()).build().asInstanceOf[FileScan]
      .toBatch.planFileSets().head
    val (a, b) = (fileSet(), fileSet())
    assert(a.index() === b.index() && a.index().hashCode() === b.index().hashCode())
    assert(a.format() === b.format() && a.format().hashCode() === b.format().hashCode())
    FileScanTestCatalog.deleteRows("t", FileScanTestCatalog.table("t").latest.files.head.path,
      Set(2L))
    val c = fileSet()
    assert(a.index() !== c.index())
    assert(a.format() !== c.format())
  }
}
