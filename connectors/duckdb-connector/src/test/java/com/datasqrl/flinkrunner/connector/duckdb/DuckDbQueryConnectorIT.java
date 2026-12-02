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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Runs lookup joins through Flink's planner, which finds the connector through its SPI file. */
class DuckDbQueryConnectorIT {

  private static final String EXECUTION =
      "query_execution ROW<timeMs BIGINT, numRecords BIGINT, numFiles BIGINT, fileSizeBytes"
          + " BIGINT, errorMsg STRING> METADATA FROM 'execution'";

  @TempDir Path tempDir;

  private TableEnvironment tEnv;

  @BeforeEach
  void setUp() {
    tEnv = newEnvironment();
  }

  @Test
  void givenQueriesInAStream_whenLookupJoined_thenResultRowsAndExecutionRowsAreReturned()
      throws Exception {
    tEnv.executeSql(
        """
        CREATE TABLE duck (
          query STRING,
          output_path STRING,
          %s,
          id BIGINT,
          name STRING
        ) WITH (
          'connector' = 'duckdb-query',
          'duckdb.threads' = '2',
          'duckdb.memory_limit' = '512MB',
          'query.max-rows' = '10',
          'init-sql' = 'CREATE MACRO greet(x) AS ''hi '' || x'
        )"""
            .formatted(EXECUTION));
    tEnv.executeSql(
        """
        CREATE VIEW requests AS
        SELECT q, PROCTIME() AS pt FROM (VALUES
          ('SELECT 1 AS id, greet(''a'') AS name UNION ALL SELECT 2, ''b'' ORDER BY id'),
          ('SELECT nope'),
          ('SELECT range AS id FROM range(11)')
        ) AS t(q)""");

    var rows =
        collect(
            """
            SELECT q.q, r.id, r.name, r.query_execution.numRecords, r.query_execution.errorMsg
            FROM requests q
            JOIN duck FOR SYSTEM_TIME AS OF q.pt AS r
              ON r.query = q.q AND r.output_path = ''""");

    var first = "SELECT 1 AS id, greet('a') AS name UNION ALL SELECT 2, 'b' ORDER BY id";
    assertThat(rows)
        .hasSize(5)
        .contains(
            Row.of(first, 1L, "hi a", null, null),
            Row.of(first, 2L, "b", null, null),
            Row.of(first, null, null, 2L, null),
            Row.of(
                "SELECT range AS id FROM range(11)",
                null,
                null,
                0L,
                "The query returned more than 10 rows (query.max-rows)"));
    assertThat(rows)
        .filteredOn(row -> "SELECT nope".equals(row.getField(0)))
        .singleElement()
        .satisfies(row -> assertThat((String) row.getField(4)).startsWith("Binder Error"));
  }

  @Test
  void givenOutputPathKey_whenLookupJoined_thenResultIsExportedToThePath() throws Exception {
    tEnv.executeSql(
        "CREATE TABLE duck (query STRING, output_path STRING, %s) WITH ('connector' ="
                .formatted(EXECUTION)
            + " 'duckdb-query')");
    var output = tempDir.resolve("exports/q1");
    tEnv.executeSql(
        "CREATE VIEW requests AS SELECT 'SELECT * FROM range(5)' AS q, '%s' AS path, PROCTIME() AS pt"
            .formatted(output));

    var rows =
        collect(
            """
            SELECT r.query_execution.numRecords, r.query_execution.numFiles,
                   r.query_execution.errorMsg
            FROM requests q
            JOIN duck FOR SYSTEM_TIME AS OF q.pt AS r ON r.query = q.q AND r.output_path = q.path""");

    assertThat(rows).containsExactly(Row.of(5L, 1L, null));
    try (var files = Files.list(output)) {
      assertThat(files)
          .map(file -> file.getFileName().toString())
          .containsExactly(DuckDbQueryLookupFunction.OUTPUT_FILE_NAME);
    }
  }

  @Test
  void givenExecutionColumnThatIsNotSelected_whenAQueryFails_thenJobKeepsRunning()
      throws Exception {
    tEnv.executeSql(
        "CREATE TABLE duck (query STRING, id BIGINT, %s) WITH ('connector' = 'duckdb-query')"
            .formatted(EXECUTION));
    tEnv.executeSql(
        "CREATE VIEW requests AS SELECT q, PROCTIME() AS pt FROM (VALUES ('SELECT 7 AS id'),"
            + " ('SELECT nope')) AS t(q)");

    var rows = collect(joinOnQuery());

    // The failed query does not fail the job. Each query has its execution row, with no id.
    assertThat(rows)
        .containsExactlyInAnyOrder(Row.of(7L), Row.of((Object) null), Row.of((Object) null));
  }

  @Test
  void givenCompiledPlan_whenRunInANewEnvironment_thenExecutionRowsAreReturned() throws Exception {
    tEnv.executeSql(
        "CREATE TABLE duck (query STRING, id BIGINT, %s) WITH ('connector' = 'duckdb-query')"
            .formatted(EXECUTION));
    tEnv.executeSql(
        "CREATE VIEW requests AS SELECT q, PROCTIME() AS pt FROM (VALUES ('SELECT 7 AS id'),"
            + " ('SELECT nope')) AS t(q)");
    tEnv.executeSql(
        "CREATE TABLE results (q STRING, id BIGINT, num_records BIGINT, error_msg STRING) WITH"
            + " ('connector' = 'collecting')");
    var plan =
        tEnv.compilePlanSql(
                """
                INSERT INTO results
                SELECT q.q, r.id, r.query_execution.numRecords, r.query_execution.errorMsg
                FROM requests q
                JOIN duck FOR SYSTEM_TIME AS OF q.pt AS r ON r.query = q.q""")
            .asJsonString();
    CollectingSinkFactory.ROWS.clear();

    // The runner executes a plan file in an environment without the tables: Flink creates the
    // source from the plan and has to apply the metadata column to it again.
    newEnvironment().executePlan(PlanReference.fromJsonString(plan)).await();

    assertThat(CollectingSinkFactory.ROWS)
        .hasSize(3)
        .contains(
            Row.of("SELECT 7 AS id", 7L, null, null), Row.of("SELECT 7 AS id", null, 1L, null));
    assertThat(CollectingSinkFactory.ROWS)
        .filteredOn(row -> "SELECT nope".equals(row.getField(0)))
        .singleElement()
        .satisfies(row -> assertThat((String) row.getField(3)).startsWith("Binder Error"));
  }

  @Test
  void givenTableWithoutExecutionColumn_whenAQueryFails_thenJobFails() {
    tEnv.executeSql(
        "CREATE TABLE duck (query STRING, id BIGINT) WITH ('connector' = 'duckdb-query')");
    tEnv.executeSql("CREATE VIEW requests AS SELECT 'SELECT nope' AS q, PROCTIME() AS pt");

    assertThatThrownBy(() -> collect(joinOnQuery()))
        .rootCause()
        .hasMessageContaining("Binder Error");
  }

  @Test
  void givenUnknownMetadataKey_whenLookupJoinIsPlanned_thenRejected() {
    tEnv.executeSql(
        "CREATE TABLE duck (query STRING, id BIGINT, stats STRING METADATA FROM 'statistics')"
            + " WITH ('connector' = 'duckdb-query')");
    tEnv.executeSql("CREATE VIEW requests AS SELECT 'SELECT 1 AS id' AS q, PROCTIME() AS pt");

    // The planner checks metadata keys and their types.
    assertThatThrownBy(() -> collect(joinOnQuery()))
        .hasMessageContaining("Invalid metadata key 'statistics'")
        .hasMessageContaining("execution");
  }

  @Test
  void givenMaxAgeWithoutTimestampKey_whenLookupJoinIsPlanned_thenRejected() {
    tEnv.executeSql(
        "CREATE TABLE duck (query STRING, query_timestamp_millis BIGINT, id BIGINT) WITH"
            + " ('connector' = 'duckdb-query', 'query.max-age' = '2 h')");
    tEnv.executeSql("CREATE VIEW requests AS SELECT 'SELECT 1 AS id' AS q, PROCTIME() AS pt");

    assertThatThrownBy(() -> collect(joinOnQuery()))
        .rootCause()
        .hasMessageContaining("query.max-age")
        .hasMessageContaining("equality condition");
  }

  @Test
  void givenMaxAgeWithoutExecutionColumn_whenLookupJoinIsPlanned_thenRejected() {
    tEnv.executeSql(
        "CREATE TABLE duck (query STRING, query_timestamp_millis BIGINT, id BIGINT) WITH"
            + " ('connector' = 'duckdb-query', 'query.max-age' = '2 h')");
    tEnv.executeSql(
        "CREATE VIEW requests AS SELECT 'SELECT 1 AS id' AS q, CAST(1000 AS BIGINT) AS ts,"
            + " PROCTIME() AS pt");

    assertThatThrownBy(
            () ->
                collect(
                    "SELECT r.id FROM requests q JOIN duck FOR SYSTEM_TIME AS OF q.pt AS r"
                        + " ON r.query = q.q AND r.query_timestamp_millis = q.ts"))
        .rootCause()
        .hasMessageContaining("query.max-age needs the metadata column 'execution'");
  }

  @Test
  void givenMaxAgeWithNonBigintTimestamp_whenLookupJoinIsPlanned_thenRejected() {
    tEnv.executeSql(
        "CREATE TABLE duck (query STRING, query_timestamp_millis STRING, id BIGINT) WITH"
            + " ('connector' = 'duckdb-query', 'query.max-age' = '2 h')");
    tEnv.executeSql(
        "CREATE VIEW requests AS SELECT 'SELECT 1 AS id' AS q, CAST('1000' AS STRING) AS ts,"
            + " PROCTIME() AS pt");

    assertThatThrownBy(
            () ->
                collect(
                    "SELECT r.id FROM requests q JOIN duck FOR SYSTEM_TIME AS OF q.pt AS r"
                        + " ON r.query = q.q AND r.query_timestamp_millis = q.ts"))
        .rootCause()
        .hasMessageContaining("query.max-age needs column 'query_timestamp_millis' as BIGINT");
  }

  @Test
  void givenInvalidTablesAndOptions_whenLookupJoinIsPlanned_thenRejected() {
    record Case(String columns, String options, String message) {}
    tEnv.executeSql("CREATE VIEW requests AS SELECT 'SELECT 1 AS id' AS q, PROCTIME() AS pt");

    for (var invalid :
        List.of(
            new Case(
                "id BIGINT", ", 'query.max-rows' = '-1'", "query.max-rows must not be negative"),
            new Case(
                "id BIGINT",
                ", 'query.max-concurrent' = '0'",
                "query.max-concurrent must be at least 1"),
            new Case(
                "id BIGINT",
                ", 'query.cancel-memory-percent' = '150'",
                "query.cancel-memory-percent must be between 0 and 100"),
            new Case("id BIGINT", ", 'duckdb.threads; DROP' = '1'", "Invalid DuckDB setting name"),
            new Case("id BIGINT", ", 'database' = ' '", "database must not be empty"),
            new Case("id BIGINT, output_path INT", "", "'output_path' must be STRING"),
            new Case("id MULTISET<INT>", "", "cannot read from a DuckDB result"),
            new Case("id BIGINT NOT NULL", "", "Column 'id' must be nullable"),
            new Case(
                "id BIGINT, PRIMARY KEY (query, id) NOT ENFORCED",
                "",
                "Column 'id' must be nullable"))) {
      tEnv.executeSql("DROP TABLE IF EXISTS duck");
      tEnv.executeSql(
          "CREATE TABLE duck (query STRING, %s) WITH ('connector' = 'duckdb-query'%s)"
              .formatted(invalid.columns(), invalid.options()));

      assertThatThrownBy(() -> collect(joinOnQuery()))
          .as(invalid.message())
          .hasStackTraceContaining(invalid.message());
    }
  }

  @Test
  void givenUnknownOptions_whenLookupJoinIsPlanned_thenRejected() {
    tEnv.executeSql(
        "CREATE TABLE duck (query STRING, id BIGINT) WITH ('connector' = 'duckdb-query',"
            + " 'query.timeout.seconds' = '300')");
    tEnv.executeSql("CREATE VIEW requests AS SELECT 'SELECT 1 AS id' AS q, PROCTIME() AS pt");

    assertThatThrownBy(() -> collect(joinOnQuery()))
        .rootCause()
        .hasMessageContaining("Unsupported options")
        .hasMessageContaining("query.timeout.seconds");
  }

  @Test
  void givenTableWithoutQueryColumn_whenLookupJoinIsPlanned_thenRejected() {
    tEnv.executeSql(
        "CREATE TABLE duck (stmt STRING, id BIGINT) WITH ('connector' = 'duckdb-query')");
    tEnv.executeSql("CREATE VIEW requests AS SELECT 'SELECT 1 AS id' AS q, PROCTIME() AS pt");

    assertThatThrownBy(
            () ->
                collect(
                    "SELECT r.id FROM requests q JOIN duck FOR SYSTEM_TIME AS OF q.pt AS r ON"
                        + " r.stmt = q.q"))
        .rootCause()
        .hasMessageContaining("needs a 'query' column");
  }

  @Test
  void givenJoinWithoutQueryKey_whenLookupJoinIsPlanned_thenRejected() {
    tEnv.executeSql(
        "CREATE TABLE duck (query STRING, id BIGINT) WITH ('connector' = 'duckdb-query')");
    tEnv.executeSql("CREATE VIEW requests AS SELECT 1 AS k, PROCTIME() AS pt");

    assertThatThrownBy(
            () ->
                collect(
                    "SELECT r.id FROM requests q JOIN duck FOR SYSTEM_TIME AS OF q.pt AS r ON"
                        + " r.id = q.k"))
        .rootCause()
        .hasMessageContaining("equality condition on column 'query'");
  }

  private static TableEnvironment newEnvironment() {
    var environment = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
    environment.getConfig().set("parallelism.default", "1");
    environment.getConfig().set("table.exec.async-lookup.timeout", "1 min");
    return environment;
  }

  private static String joinOnQuery() {
    return "SELECT r.id FROM requests q JOIN duck FOR SYSTEM_TIME AS OF q.pt AS r ON r.query = q.q";
  }

  private List<Row> collect(String sql) throws Exception {
    var rows = new ArrayList<Row>();
    try (CloseableIterator<Row> iterator = tEnv.executeSql(sql).collect()) {
      iterator.forEachRemaining(rows::add);
    }
    return rows;
  }
}
