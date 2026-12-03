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

import org.apache.spark.annotation.Unstable;
import org.apache.spark.sql.execution.datasources.FileFormat;
import org.apache.spark.sql.execution.datasources.FileIndex;

/**
 * The values that Spark needs to build one file relation of a {@link FileScan}: a file index, a
 * file format, and read options.
 *
 * <p>{@link FileIndex} and {@link FileFormat} are internal types of Spark. They are not a stable
 * API and can change in any release. A connector that implements this interface accepts that its
 * index and format classes can need changes for a new Spark release.
 *
 * <p>A file set does not describe bucketing. Spark plans each set as a relation without buckets.
 *
 * <p>The file index defines the partition schema of the set. Each field must resolve, with the
 * resolver of the session, to a top-level column of the table with the same type. If the read
 * schema does not contain the column, because the query does not read it, Spark reads it from the
 * partition values only. The order of the fields must match the order of the partition values in
 * each partition directory that the index lists, and the values must equal the column values of
 * each row of the files.
 *
 * <p>Spark uses the index and the format to decide whether two scans produce the same rows, for
 * example to reuse an exchange or a subquery. The {@code equals} and {@code hashCode} methods of
 * the index and of the format must make two instances equal only if they produce the same rows:
 * the same table state, the same pushed operations, and the same options.
 *
 * @since 4.5.0
 */
@Unstable
public interface FileSet {

  /** The non-null file index that lists the files of this set. */
  FileIndex index();

  /** The non-null file format that reads the files of this set. */
  FileFormat format();

  /**
   * The non-null read options of the file relation of this set. Spark copies the options when it
   * plans the scan. The options can appear in plan descriptions, so they must not contain a
   * secret.
   */
  Map<String, String> options();
}
