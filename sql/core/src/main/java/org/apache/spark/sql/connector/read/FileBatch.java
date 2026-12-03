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
 * The batch form of a {@link FileScan}: the {@link FileSet}s of the scan.
 *
 * <p>Unlike a plain {@link Batch}, this interface does not plan Spark input partitions or reader
 * factories, and Spark never calls these methods. Instead, it returns file sets that Spark plans
 * with its file-source code. Each file set becomes one file relation, and the result of the scan
 * is the union of the rows of its file sets. The rows of different file sets must be disjoint.
 *
 * @since 4.5.0
 */
@Unstable
public interface FileBatch extends Batch {

  /**
   * Returns the file sets to scan.
   *
   * <p>This method must not return null, and the array must not contain null file sets. A scan
   * with no files to read can return an empty array or a file set whose index lists no files.
   * Both give an empty result. Spark can call this method more than once for one scan, and each
   * call must return equal file sets.
   */
  FileSet[] planFileSets();

  @Override
  default InputPartition[] planInputPartitions() {
    throw new SparkUnsupportedOperationException(
      "UNSUPPORTED_CALL.WITHOUT_SUGGESTION",
      Map.of("className", getClass().getName(), "methodName", "planInputPartitions"));
  }

  @Override
  default PartitionReaderFactory createReaderFactory() {
    throw new SparkUnsupportedOperationException(
      "UNSUPPORTED_CALL.WITHOUT_SUGGESTION",
      Map.of("className", getClass().getName(), "methodName", "createReaderFactory"));
  }
}
