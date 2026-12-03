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

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, QueryTest}
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.util.Utils

/**
 * A base for the tests of the [[org.apache.spark.sql.connector.read.FileScan]] bridge. The
 * catalog `fs` holds the tables of [[FileScanTestCatalog]], and the catalog `fsstub` holds the
 * same tables with the scans of [[FileScanStubCatalog]].
 */
abstract class FileScanQueryTest
  extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.fs", classOf[FileScanTestCatalog].getName)
    .set("spark.sql.catalog.fsstub", classOf[FileScanStubCatalog].getName)

  override def afterEach(): Unit = {
    try {
      FileScanTestCatalog.reset()
      FileScanStubCatalog.reset()
    } finally {
      super.afterEach()
    }
  }

  /** Creates a test table in a new temporary directory. */
  protected def createTable(
      name: String,
      df: DataFrame,
      partitionColumns: Seq[String] = Nil,
      pushPartitionFilters: Boolean = true,
      dataSkipping: Boolean = true,
      extraMetadataColumn: Boolean = false,
      keepPartitionColumns: Boolean = true,
      fileSetPerFile: Boolean = false,
      pushIdFilters: Boolean = false,
      runtimeFilterColumns: Seq[String] = Nil): FileScanTestTableState = {
    FileScanTestCatalog.createTable(spark, name, df, partitionColumns, Utils.createTempDir(),
      FileScanTestTableOptions(pushPartitionFilters, dataSkipping, extraMetadataColumn,
        keepPartitionColumns, fileSetPerFile, pushIdFilters, runtimeFilterColumns))
  }

  /** The rows id, p = id % 3, and s = 's' || id, for id in [start, end). */
  protected def testData(start: Long, end: Long): DataFrame = {
    spark.range(start, end)
      .selectExpr("id", "CAST(id % 3 AS INT) AS p", "CONCAT('s', CAST(id AS STRING)) AS s")
  }

  /** The file-source scan nodes of the plan of `df`. Fails if the plan has a batch scan node. */
  protected def fileSourceScans(df: DataFrame): Seq[FileSourceScanExec] = {
    fileSourceScans(df.queryExecution.executedPlan)
  }

  protected def fileSourceScans(plan: SparkPlan): Seq[FileSourceScanExec] = {
    val batchScans = collectWithSubqueries(plan) { case b: BatchScanExec => b }
    assert(batchScans.isEmpty, s"A file scan must not be planned as a batch scan:\n$plan")
    collectWithSubqueries(plan) { case s: FileSourceScanExec => s }
  }
}
