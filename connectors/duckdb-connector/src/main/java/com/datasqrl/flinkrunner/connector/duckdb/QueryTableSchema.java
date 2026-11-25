/*
 * Copyright © 2026 DataSQRL (contact@datasqrl.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datasqrl.flinkrunner.connector.duckdb;

import java.io.Serial;
import java.io.Serializable;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.RowType;

/**
 * The physical columns of a {@code duckdb-query} table and the role of each: {@value #QUERY} is the
 * query to run, {@value #OUTPUT_PATH} the optional export path, and any other column is a lookup
 * key or a result column.
 */
record QueryTableSchema(RowType columns, int queryIndex, int outputPathIndex)
    implements Serializable {

  @Serial private static final long serialVersionUID = 1L;

  static final String QUERY = "query";
  static final String OUTPUT_PATH = "output_path";

  static QueryTableSchema of(RowType columns) {
    var schema =
        new QueryTableSchema(columns, indexOf(columns, QUERY), indexOf(columns, OUTPUT_PATH));
    if (schema.queryIndex < 0) {
      throw new ValidationException(
          "A duckdb-query table needs a '" + QUERY + "' column that holds the query to run");
    }
    schema.requireString(schema.queryIndex);
    if (schema.outputPathIndex >= 0) {
      schema.requireString(schema.outputPathIndex);
    }
    return schema;
  }

  int size() {
    return columns.getFieldCount();
  }

  String name(int index) {
    return columns.getFieldNames().get(index);
  }

  /** Index of the column with this name, ignoring case, or -1. */
  int indexOf(String name) {
    return indexOf(columns, name);
  }

  LogicalType logicalType(int index) {
    return columns.getTypeAt(index);
  }

  /** Whether the column is filled from the query result when it is not a lookup key. */
  boolean isResultColumn(int index) {
    return index != queryIndex && index != outputPathIndex;
  }

  private void requireString(int index) {
    if (!logicalType(index).is(LogicalTypeFamily.CHARACTER_STRING)) {
      throw new ValidationException(
          "Column '" + name(index) + "' must be STRING but is " + logicalType(index));
    }
  }

  private static int indexOf(RowType columns, String name) {
    var names = columns.getFieldNames();
    for (int i = 0; i < names.size(); i++) {
      if (names.get(i).equalsIgnoreCase(name)) {
        return i;
      }
    }
    return -1;
  }
}
