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

import org.apache.spark.annotation.Unstable;
import org.apache.spark.sql.catalyst.expressions.Expression;

/**
 * A {@link FileSet} whose rows are a subset of the rows of its files: the rows for which the row
 * filter is true.
 *
 * <p>The row filter lets a connector describe the rows of a file set more precisely than the
 * files alone, for example to remove the rows that a later commit deleted or replaced. Spark
 * evaluates the row filter on the rows that it reads from the file set, and can also use it to
 * prune files and row groups.
 *
 * <p>The row filter is a Catalyst expression. Spark resolves each column reference in it by name
 * against the output of the scan (the columns of {@link FileScan#readSchema()} and the
 * metadata column), so the read schema must contain each column that the row filter
 * references. Other parts of the expression, such as functions,
 * must be resolved already. Spark fails the query if it cannot resolve the row filter or if the
 * type is not boolean. The row filter must be deterministic; Spark does not check this.
 *
 * <p>A conjunct of the row filter that references only partition columns of the file set is a
 * partition filter: Spark gives it to the index and does not evaluate it on each row, so the index
 * must apply it exactly. In the filter that Spark evaluates on each row after the scan, the row
 * filter is the first conjunct, so a filter of the query that can fail, for example a division in
 * ANSI mode, is not evaluated there on a row that the row filter removes. Partition pruning, file
 * skipping, and filters that a format evaluates while it reads are outside this order, and
 * generated code can evaluate null checks of columns earlier.
 *
 * <p>Catalyst expressions are internal to Spark and can change in any release.
 *
 * @since 4.5.0
 */
@Unstable
public interface FilterableFileSet extends FileSet {

  /** Returns the non-null row filter that selects the rows of this file set. */
  Expression rowFilter();
}
