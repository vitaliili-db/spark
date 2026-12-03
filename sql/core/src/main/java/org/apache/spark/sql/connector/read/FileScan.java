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

package org.apache.spark.sql.connector.read;

import java.util.Map;

import org.apache.spark.SparkUnsupportedOperationException;
import org.apache.spark.annotation.Unstable;

/**
 * A {@link Scan} that Spark executes with its file-source operators. The connector describes the
 * files to read; Spark plans and runs the read with the same code as a file-based data source
 * table: the vectorized readers, file splitting, the {@code _metadata} column, and the file-source
 * metrics.
 *
 * <p>A file scan is a fixed set of rows: the rows of one table state, after the operations that
 * the {@link ScanBuilder} accepted. {@link FileBatch#planFileSets()}, and each call of
 * {@code FileIndex.listFiles} on an index that it returns, must answer from that state. Spark can
 * call them more than once for one scan, and equal inputs must give equal answers. If the table
 * state has row-level deletes, the file sets must apply them exactly once.
 *
 * <p>The returned file sets must produce the complete scan result, including the operations
 * accepted during pushdown. Spark plans the file sets only with its file-source operators. Invalid
 * file sets fail planning: Spark does not plan the scan as a {@link Batch} instead. If a scan also
 * implements {@link V1Scan} or {@link LocalScan}, Spark uses that interface instead.
 *
 * <p>Predicates:
 * <ul>
 *   <li>The file sets must enforce each predicate that the scan builder reports as fully pushed.
 *     Spark does not evaluate a fully pushed predicate after the scan, except when the
 *     statistics of the scan say that they do not reflect the pushed predicates
 *     ({@link SupportsReportStatistics#reflectsFullyPushedDownFilters()}).</li>
 *   <li>Spark passes each deterministic predicate that references only the partition columns
 *     of a file set, fully pushed or not, to its index as a partition filter. A runtime filter
 *     is the exception, see below. For a partition filter, {@code FileIndex.listFiles} must
 *     return no file whose partition values fail the filter. Spark does not evaluate partition
 *     filters after the scan. A predicate that comes after a non-deterministic predicate in the
 *     filters of the query is evaluated after the scan instead, and does not prune. The column
 *     references of a partition filter have the names of the fields of the partition schema of
 *     the index.</li>
 *   <li>Spark evaluates each other predicate that the scan builder did not fully push after the
 *     scan, and can pass the deterministic ones to {@code FileIndex.listFiles} as data filters. For
 *     a data filter, {@code FileIndex.listFiles} may drop a file only if no row of the file that
 *     belongs to the scan can satisfy the filter.</li>
 * </ul>
 *
 * <p>Each file set must be readable as {@link #readSchema()}. The format and the options of a file
 * set handle a missing column, a reordered column, a renamed column, and a type change. The data
 * schema of the file relation is the table columns without the partition columns, as for a
 * file-based table. Spark uses the read schema, including its nested-pruned types, to select the
 * columns and the nested fields that the reader reads. A column that can be absent in a file must
 * be nullable in the read schema, unless the format supplies a value.
 *
 * <p>If the scan output includes the standard {@code _metadata} column, the connector's
 * {@link org.apache.spark.sql.connector.catalog.MetadataColumn#metadataInJSON()} must set
 * {@code __file_source_metadata_col} to {@code true}, and each field of the column must be a field
 * of the metadata of each file set's format. Other metadata columns are not supported, so a scan
 * that must return another metadata column, for example for a row-level operation, cannot be a
 * file scan. Row-level operations are not a goal of this interface: for the read of a group-based
 * row-level operation, Spark does not report the operation metrics that it takes from a batch
 * scan, such as the number of deleted rows.
 *
 * <p>Runtime partition pruning: a file scan that wants it implements
 * {@link SupportsRuntimeV2Filtering} and reports partition columns of its file sets in
 * {@link SupportsRuntimeV2Filtering#filterAttributes()}. Spark plans each dynamic partition
 * pruning filter that references only partition columns of a file set as a partition filter of
 * its file relation. At execution, the file-source scan evaluates the filter on the partition
 * values of the partition directories that the index listed, and reads only the selected
 * partitions. The index does not receive the filter. If the filter can only reuse a broadcast
 * and there is none to reuse, Spark replaces it with a placeholder that is always true, and the
 * index can receive that placeholder. Spark removes the other dynamic pruning filters,
 * because the join that a filter comes from also applies it. The read of a row-level operation
 * gets no dynamic pruning filter. Spark does not call
 * {@code SupportsRuntimeV2Filtering.filter} on a file scan.
 *
 * <p>Statistics that the scan reports with {@link SupportsReportStatistics} describe the whole
 * scan after pushdown.
 *
 * <p>A scan that reports an ordering or a key-grouped partitioning cannot be a file scan, and
 * Spark fails the query. A scan builder that accepted an aggregate, join, top-N, sample, or offset
 * pushdown, or a limit that it reports as fully pushed, must not return a file scan; Spark does
 * not check this.
 *
 * <p>This interface is for batch reads. A streaming read of the same table uses
 * {@link #toMicroBatchStream(String)} of the scan, as for any other scan.
 *
 * @since 4.5.0
 */
@Unstable
public interface FileScan extends Scan {

  /**
   * Returns the file-source batch representation of this scan.
   *
   * <p>Spark calls this method when it plans the scan with file-source execution. The returned
   * batch must return all file sets of the scan. This method must not return null.
   *
   * @throws UnsupportedOperationException if the scan does not support batch reads
   */
  @Override
  default FileBatch toBatch() {
    throw new SparkUnsupportedOperationException(
      "DATA_SOURCE_BATCH_SCAN_NOT_SUPPORTED", Map.of("description", description()));
  }
}
