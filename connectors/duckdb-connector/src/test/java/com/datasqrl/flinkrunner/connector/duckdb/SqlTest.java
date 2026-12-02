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

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.DriverManager;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class SqlTest {

  static Stream<Arguments> queriesAndBodies() {
    return Stream.of(
        Arguments.of("SELECT 1", "SELECT 1"),
        Arguments.of("  SELECT 1 ;\n", "SELECT 1"),
        Arguments.of("SELECT 1;;\t; ", "SELECT 1"),
        Arguments.of(";SELECT 1", "SELECT 1"),
        Arguments.of(" SELECT 1 ", "SELECT 1"),
        Arguments.of("-- first\n-- second\r\nSELECT 1", "SELECT 1"),
        Arguments.of("/* a */ /* b */SELECT 1", "SELECT 1"),
        Arguments.of("/* a /* nested */ SELECT 0 */ SELECT 1", "SELECT 1"),
        Arguments.of("SELECT 1 -- done", "SELECT 1"),
        Arguments.of("SELECT 1; -- done", "SELECT 1"),
        Arguments.of("SELECT 1; /* done */ ;", "SELECT 1"),
        Arguments.of("SELECT 1 /* a */ -- b\n; -- c", "SELECT 1"),
        Arguments.of("SELECT 1 -- a\n+ 2 /* b */ + 3;", "SELECT 1 -- a\n+ 2 /* b */ + 3"),
        Arguments.of("SELECT 1; SELECT 2;", "SELECT 1; SELECT 2"),
        Arguments.of("SELECT 8/2*3", "SELECT 8/2*3"),
        Arguments.of("SELECT 1 - -1", "SELECT 1 - -1"),
        // Literals and identifiers keep what looks like a comment or the end of the query.
        Arguments.of("SELECT '; -- a';", "SELECT '; -- a'"),
        Arguments.of("SELECT 'it''s; /* a';", "SELECT 'it''s; /* a'"),
        Arguments.of("SELECT E'a\\'; -- b';", "SELECT E'a\\'; -- b'"),
        Arguments.of("SELECT e'\\\\'; -- b", "SELECT e'\\\\'"),
        Arguments.of("SELECT 'a\\'; -- b", "SELECT 'a\\'"),
        Arguments.of("SELECT x LIKE'a\\'; -- b", "SELECT x LIKE'a\\'"),
        Arguments.of("SELECT 1 AS \"a\"\"; -- b\";", "SELECT 1 AS \"a\"\"; -- b\""),
        Arguments.of("SELECT $$a; -- b$$;", "SELECT $$a; -- b$$"),
        Arguments.of("SELECT $t$a; $$ -- b$t$; -- c", "SELECT $t$a; $$ -- b$t$"),
        Arguments.of("SELECT $1, $name; -- b", "SELECT $1, $name"),
        Arguments.of("SELECT a$b$, 1; -- $b$", "SELECT a$b$, 1"),
        // What never ends stays in the query, for DuckDB to report.
        Arguments.of("SELECT 1 /* open; ", "SELECT 1 /* open; "),
        Arguments.of("SELECT 'open; -- a", "SELECT 'open; -- a"),
        Arguments.of("SELECT $$open; -- a", "SELECT $$open; -- a"),
        Arguments.of("", ""),
        Arguments.of(" ;\n-- only a comment\n/* and another */", ""));
  }

  @ParameterizedTest
  @MethodSource("queriesAndBodies")
  void givenQuery_whenBodyIsTaken_thenSurroundingCommentsAndSemicolonsAreDropped(
      String query, String body) {
    assertThat(Sql.body(query)).isEqualTo(body);
  }

  // Each of these returns 2 only when DuckDB reads the query the way Sql.body() does.
  @ParameterizedTest
  @ValueSource(
      strings = {
        "/* a /* nested */ SELECT 0 */ SELECT 2",
        "SELECT length('--') -- '",
        "SELECT length(E'\\'-') /* ' */",
        "SELECT length('\\') + 1 -- ')",
        "SELECT length(\"-- a\"\"\") - 2 FROM (SELECT 'abcd' AS \"-- a\"\"\"); -- \"",
        "SELECT length($$--$$) -- $$",
        "SELECT length($t$$$$t$); -- $t$",
        "SELECT a$b$ + 1 FROM (SELECT 1 AS a$b$); -- $b$"
      })
  void givenQuery_whenItsBodyIsNestedInParentheses_thenDuckDbReadsItTheSameWay(String query)
      throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:duckdb:");
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT * FROM (" + Sql.body(query) + ")")) {
      assertThat(result.next()).isTrue();
      assertThat(result.getInt(1)).isEqualTo(2);
    }
  }
}
