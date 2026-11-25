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

import java.util.regex.Pattern;

/** Small helpers for building DuckDB SQL text. */
final class Sql {

  private static final Pattern TRAILING_SEMICOLONS = Pattern.compile("[\\s;]+$");

  private Sql() {}

  /** A DuckDB string literal, with single quotes doubled. */
  static String literal(String value) {
    return "'" + value.replace("'", "''") + "'";
  }

  /** Removes trailing semicolons and whitespace, so the query can be nested in parentheses. */
  static String stripTrailingSemicolons(String query) {
    return TRAILING_SEMICOLONS.matcher(query).replaceAll("");
  }
}
