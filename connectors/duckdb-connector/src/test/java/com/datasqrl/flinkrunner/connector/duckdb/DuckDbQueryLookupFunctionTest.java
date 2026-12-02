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
import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DuckDbQueryLookupFunctionTest {

  // The physical columns. The execution metadata column follows them in every row.
  private static final QueryTableSchema SCHEMA =
      schema(
          DataTypes.FIELD("query", DataTypes.STRING()),
          DataTypes.FIELD("output_path", DataTypes.STRING()),
          DataTypes.FIELD("record_id", DataTypes.STRING()),
          DataTypes.FIELD("data", DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING())),
          DataTypes.FIELD("query_timestamp_millis", DataTypes.BIGINT()));
  private static final int RECORD_ID = 2;
  private static final int DATA = 3;
  private static final int EXECUTION = 5;
  private static final int EXECUTION_FIELD_COUNT = 5;
  private static final int[] KEYS = {0, 1};

  // Fails after several row groups of the output file have been written.
  private static final String FAILS_HALF_WAY =
      "SELECT CASE WHEN r < 500000 THEN r ELSE CAST(error('boom') AS BIGINT) END AS id"
          + " FROM range(1000000) t(r)";

  private static final String ENDLESS_QUERY =
      "SELECT count(*)::VARCHAR AS record_id FROM range(1000000) a CROSS JOIN range(1000000) b"
          + " WHERE (a.range * b.range) % 7 = 3";

  private static final String TWO_ROWS =
      "SELECT * FROM (VALUES ('r1', map(['k'], ['v1'])), ('r2', map(['k'], ['v2'])))"
          + " AS t(record_id, data)";

  @TempDir Path tempDir;

  private final List<DuckDbQueryLookupFunction> functions = new ArrayList<>();

  @AfterEach
  void tearDown() throws Exception {
    for (var function : functions) {
      function.close();
    }
  }

  @Test
  void givenLookupKey_whenKeyValueIsReadByName_thenCaseIsIgnored() throws Exception {
    var function = function();
    var key = key("SELECT 1", "out");

    assertThat(function.keyValue(key, "QUERY")).isEqualTo(StringData.fromString("SELECT 1"));
    assertThat(function.keyValue(key, "output_path")).isEqualTo(StringData.fromString("out"));
    // A column that is not a key of the join, and one the table does not have.
    assertThat(function.keyValue(key, "record_id")).isNull();
    assertThat(function.keyValue(key, "missing")).isNull();
    var withNull = GenericRowData.of(StringData.fromString("SELECT 1"), null);
    assertThat(function.keyValue(withNull, "output_path")).isNull();
  }

  @Test
  void givenQuery_whenLookedUp_thenResultRowsAndAnExecutionRowAreReturned() throws Exception {
    var rows = lookup(function(), key(TWO_ROWS));

    assertThat(rows).hasSize(3);
    assertThat(rows.get(0).getString(RECORD_ID)).hasToString("r1");
    assertThat(rows.get(0).getString(1)).hasToString("");
    assertThat(rows.get(0).getMap(DATA).keyArray().getString(0)).hasToString("k");
    assertThat(rows.get(0).getMap(DATA).valueArray().getString(0)).hasToString("v1");
    assertThat(rows.get(0).isNullAt(EXECUTION)).isTrue();
    assertThat(rows.get(1).getString(RECORD_ID)).hasToString("r2");

    var executionRow = rows.get(2);
    assertThat(executionRow.getString(0)).hasToString(TWO_ROWS);
    assertThat(executionRow.isNullAt(RECORD_ID)).isTrue();
    var execution = execution(executionRow);
    assertThat(execution.getLong(0)).isNotNegative();
    assertThat(execution.getLong(1)).isEqualTo(2);
    assertThat(execution.getLong(2)).isZero();
    assertThat(execution.getLong(3)).isZero();
    assertThat(execution.isNullAt(4)).isTrue();
  }

  @Test
  void givenResultColumnsInAnotherCase_whenLookedUp_thenTheyMatchByName() throws Exception {
    var rows =
        lookup(function(), key("SELECT 'r1' AS RECORD_ID, 'x' AS unused, 'r2' AS record_id"));

    assertThat(rows).hasSize(2);
    assertThat(rows.get(0).getString(RECORD_ID)).as("first of duplicate names").hasToString("r1");
    assertThat(rows.get(0).isNullAt(DATA)).as("column missing from the result").isTrue();
  }

  @Test
  void givenQueryOverMaxRows_whenLookedUp_thenOnlyAFailedExecutionRowIsReturned() throws Exception {
    var rows = lookup(function(2), key(TWO_ROWS + " UNION ALL SELECT 'r3', NULL"));

    assertThat(rows).hasSize(1);
    assertThat(rows.get(0).isNullAt(RECORD_ID)).isTrue();
    assertThat(execution(rows.get(0)).getLong(1)).isZero();
    assertThat(error(rows.get(0)))
        .isEqualTo("The query returned more than 2 rows (query.max-rows)");
  }

  @Test
  void givenLongQueryOverMaxRows_whenLookedUp_thenItStopsBeforeItFinishes() throws Exception {
    long start = System.nanoTime();
    var rows =
        lookup(function(100), key("SELECT i::VARCHAR AS record_id FROM range(10000000000) t(i)"));

    assertThat(error(rows.get(0))).contains("more than 100 rows");
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
  }

  @Test
  void givenQueryThatDuckDbRejects_whenLookedUp_thenErrorIsReported() throws Exception {
    var rows = lookup(function(), key("SELECT folder_id FROM (SELECT 'r1' AS record_id) t"));

    assertThat(rows).hasSize(1);
    assertThat(error(rows.get(0))).startsWith("Binder Error").contains("folder_id");
  }

  @Test
  void givenEmptyQuery_whenLookedUp_thenErrorIsReportedWithoutRunning() throws Exception {
    var rows = lookup(function(), key("  "));

    assertThat(error(rows.get(0))).isEqualTo("The lookup key 'query' is empty");
    assertThat(execution(rows.get(0)).getLong(0)).isZero();
  }

  // With and without the LIMIT of query.max-rows.
  @ParameterizedTest
  @ValueSource(longs = {100_000, 0})
  void givenQueryWithOrderBy_whenLookedUp_thenOrderIsKept(long maxRows) throws Exception {
    var rows =
        lookup(
            function(maxRows),
            key("SELECT i::VARCHAR AS record_id FROM range(100000) t(i) ORDER BY i DESC"));

    assertThat(rows).hasSize(100000 + 1);
    for (int i = 0; i < 100000; i++) {
      assertThat(rows.get(i).getString(RECORD_ID)).hasToString(String.valueOf(99999 - i));
    }
  }

  @Test
  void givenCollectQuery_whenMaterialized_thenItIsWrappedInAMaterializedCte() {
    var expected =
        """
        WITH __lookup_result AS MATERIALIZED (
        SELECT * FROM (
        SELECT 1
        ) LIMIT 11
        )
        SELECT * EXCLUDE (__lookup_row) FROM (
        SELECT *, row_number() OVER () AS __lookup_row FROM __lookup_result
        ) ORDER BY __lookup_row""";
    assertThat(DuckDbQueryLookupFunction.materialized("SELECT 1", 10)).isEqualTo(expected);
    assertThat(DuckDbQueryLookupFunction.materialized("  SELECT 1 ;\n", 10)).isEqualTo(expected);
    assertThat(DuckDbQueryLookupFunction.materialized("-- a\n/* b */ SELECT 1; -- c", 10))
        .isEqualTo(expected);
    assertThat(DuckDbQueryLookupFunction.materialized("SELECT 1", 0))
        .doesNotContain("LIMIT")
        .contains("MATERIALIZED (\nSELECT 1\n)");
    assertThat(DuckDbQueryLookupFunction.materialized("PRAGMA version", 10))
        .isEqualTo("PRAGMA version");
    assertThat(DuckDbQueryLookupFunction.materialized("-- a\nPRAGMA version; -- b", 10))
        .isEqualTo("-- a\nPRAGMA version; -- b");
  }

  @Test
  void givenEveryStatementShape_whenMaterialized_thenItRuns() throws Exception {
    var config =
        TestDuckDbConfig.named(
            "statement-shapes", Map.of(), "CREATE VIEW one AS SELECT 'r1' AS record_id, 1 AS n");
    var function = open(function(config));
    for (var query :
        List.of(
            "SELECT 'r1' AS record_id",
            "WITH t AS (SELECT 'r1' AS record_id) SELECT * FROM t",
            "FROM (SELECT 'r1' AS record_id)",
            "VALUES ('r1')",
            "(SELECT 'r1' AS record_id)",
            "TABLE one",
            "PIVOT one ON n USING count(*)",
            "pivot_wider one ON n USING count(*)",
            "UNPIVOT one ON n INTO NAME name VALUE value",
            "PIVOT_LONGER one ON n INTO NAME name VALUE value",
            "select 'r1' AS record_id -- trailing comment",
            "SELECT 'r1' AS record_id;\n",
            "-- leading comment\nSELECT 'r1' AS record_id",
            "/* leading /* nested */ comment */ SELECT 'r1' AS record_id",
            "SELECT 'r1' AS record_id; -- comment after the semicolon",
            "SELECT 'r1' AS record_id; /* comment after the semicolon */ ;")) {
      // Only the wrapped query has the wrapper's ORDER BY as its last operator.
      assertThat(DuckDbQueryLookupFunction.materialized(query, 100))
          .as(query)
          .endsWith("ORDER BY __lookup_row");
      var rows = lookup(function, key(query));
      assertThat(rows).as(query).hasSize(2);
      assertThat(error(rows.get(1))).as(query).isNull();
    }
  }

  @Test
  void givenOutputPath_whenLookedUp_thenOneParquetFileIsWrittenAndOnlyTheExecutionRowReturned()
      throws Exception {
    var output = tempDir.resolve("out/q1");
    var rows =
        lookup(
            function(),
            key("-- leading\nSELECT 1 AS id UNION ALL SELECT 2; -- comment", output + "/"));

    assertThat(rows).hasSize(1);
    var execution = execution(rows.get(0));
    assertThat(execution.getLong(1)).isEqualTo(2);
    assertThat(execution.getLong(2)).isEqualTo(1);
    assertThat(execution.getLong(3)).isPositive();
    assertThat(execution.isNullAt(4)).isTrue();
    try (var files = Files.list(output)) {
      assertThat(files)
          .map(Path::getFileName)
          .map(Path::toString)
          .containsExactly("data_0.parquet");
    }

    // The file holds the result.
    var check =
        lookup(
            function(),
            key("SELECT count(*)::VARCHAR AS record_id FROM '" + output + "/*.parquet'"));
    assertThat(check.get(0).getString(RECORD_ID)).hasToString("2");
  }

  @Test
  void givenExportThatFails_whenLookedUp_thenNoFileIsLeft() throws Exception {
    var output = tempDir.resolve("out/q2");
    var rows = lookup(function(), key(FAILS_HALF_WAY, output.toString()));

    assertThat(error(rows.get(0))).contains("boom");
    assertThat(output.resolve(DuckDbQueryLookupFunction.OUTPUT_FILE_NAME)).doesNotExist();
  }

  @Test
  void givenEarlierExport_whenExportedAgain_thenFileIsReplacedAndAFailedExportKeepsIt()
      throws Exception {
    var output = tempDir.resolve("out/q3").toString();
    var function = function();
    var count = key("SELECT count(*)::VARCHAR AS record_id FROM '" + output + "/*.parquet'");

    lookup(function, key("SELECT * FROM range(3)", output));
    lookup(function, key("SELECT * FROM range(5)", output));
    assertThat(lookup(function, count).get(0).getString(RECORD_ID)).hasToString("5");

    assertThat(error(lookup(function, key(FAILS_HALF_WAY, output)).get(0))).contains("boom");
    assertThat(lookup(function, count).get(0).getString(RECORD_ID)).hasToString("5");
  }

  @Test
  void givenAnotherDefaultFileSystem_whenExported_thenLocalDirectoryIsCreated() throws Exception {
    // Flink resolves a path without a scheme against fs.default-scheme; DuckDB writes to the disk.
    var flinkConfig = new Configuration();
    flinkConfig.setString("fs.default-scheme", "nope://elsewhere/");
    FileSystem.initialize(flinkConfig, null);
    try {
      var output = tempDir.resolve("out/q4");

      var rows = lookup(function(), key("SELECT 1 AS id", output.toString()));

      assertThat(error(rows.get(0))).isNull();
      assertThat(output.resolve(DuckDbQueryLookupFunction.OUTPUT_FILE_NAME)).exists();
    } finally {
      FileSystem.initialize(new Configuration(), null);
    }
  }

  @Test
  void givenFatalDuckDbError_whenLookedUp_thenLookupFailsAndNextFunctionGetsANewDatabase()
      throws Exception {
    // A debug setting of DuckDB aborts the checkpoint of the INSERT with a fatal error. After a
    // fatal error DuckDB refuses every query on the database.
    var config =
        TestDuckDbConfig.withInitSql(
            "CREATE TABLE t (i INTEGER); SET GLOBAL wal_autocheckpoint = '1B';"
                + " SET GLOBAL debug_checkpoint_abort = 'IN_MEMORY_CHECKPOINT'");
    var function = open(function(config));

    assertThatThrownBy(() -> lookup(function, key("INSERT INTO t SELECT range FROM range(10)")))
        .hasMessageContaining("FATAL Error");
    assertThatThrownBy(() -> lookup(function, key("SELECT 'r1' AS record_id")))
        .hasMessageContaining("database has been invalidated");

    // A restarted task opens its function again, while the first one still holds the database.
    var reopened = open(function(config));
    assertThat(lookup(reopened, key("SELECT 'r1' AS record_id")).get(0).getString(RECORD_ID))
        .hasToString("r1");
  }

  @Test
  void givenTableWithoutExecutionColumn_whenQueryFails_thenLookupFails() throws Exception {
    var schema =
        schema(
            DataTypes.FIELD("query", DataTypes.STRING()),
            DataTypes.FIELD("record_id", DataTypes.STRING()));
    var function =
        open(
            new DuckDbQueryLookupFunction(
                schema, new int[] {0}, false, TestDuckDbConfig.defaults(), 100, Map.of()));

    assertThat(
            function
                .asyncLookup(GenericRowData.of(StringData.fromString("SELECT 'r1' AS record_id")))
                .get(10, TimeUnit.SECONDS))
        .singleElement()
        .satisfies(row -> assertThat(row.getString(1)).hasToString("r1"));
    assertThatThrownBy(
            () ->
                function
                    .asyncLookup(GenericRowData.of(StringData.fromString("SELECT * FROM missing")))
                    .get(10, TimeUnit.SECONDS))
        .isInstanceOf(ExecutionException.class)
        .hasMessageContaining("missing");
  }

  // With and without the execution column. Flink fails the task when a lookup fails.
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void givenLookupsInFlight_whenFunctionCloses_thenTheyEndWithoutRows(boolean execution)
      throws Exception {
    var function =
        open(
            new DuckDbQueryLookupFunction(
                SCHEMA, KEYS, execution, TestDuckDbConfig.withMaxConcurrent(1), 100, Map.of()));
    // One query thread: the first lookup runs and the second waits in the queue.
    var running = function.asyncLookup(key(ENDLESS_QUERY));
    var queued = function.asyncLookup(key(ENDLESS_QUERY));
    Thread.sleep(500);
    assertThat(running).isNotDone();

    function.close();
    functions.remove(function);

    assertThat(running.get(10, TimeUnit.SECONDS)).isEmpty();
    assertThat(queued.get(10, TimeUnit.SECONDS)).isEmpty();
  }

  @Test
  void givenLookupThatIsDone_whenItsResultIsRead_thenReadingStops() throws Exception {
    var function = function(0);
    var key = key("SELECT i::VARCHAR AS record_id FROM range(100000) t(i)");
    // The lookup is done once three rows have been read, as after a timeout.
    var polls = new AtomicInteger();

    try (var connection = DriverManager.getConnection("jdbc:duckdb:");
        var statement = connection.createStatement()) {
      assertThatThrownBy(
              () ->
                  function.collect(
                      key,
                      key.getString(0).toString(),
                      new AtomicLong(),
                      statement,
                      () -> polls.incrementAndGet() > 3))
          .isInstanceOf(CancellationException.class);
    }

    assertThat(polls).hasValue(4);
  }

  @Test
  void givenKeysOfAnyType_whenLookedUp_thenKeysAreCopiedToEveryRow() throws Exception {
    var schema =
        schema(
            DataTypes.FIELD("tenant", DataTypes.INT()),
            DataTypes.FIELD("query", DataTypes.STRING()),
            DataTypes.FIELD("since", DataTypes.TIMESTAMP(3)),
            DataTypes.FIELD("active", DataTypes.BOOLEAN()),
            DataTypes.FIELD("value", DataTypes.DOUBLE()));
    var function =
        open(
            new DuckDbQueryLookupFunction(
                schema, new int[] {1, 0, 2, 3}, false, TestDuckDbConfig.defaults(), 100, Map.of()));
    var since = TimestampData.fromEpochMillis(1_700_000_000_000L);

    var rows =
        new ArrayList<>(
            function
                .asyncLookup(
                    GenericRowData.of(
                        StringData.fromString("SELECT 1.5 AS value, 99 AS tenant"), 7, since, true))
                .get(10, TimeUnit.SECONDS));

    assertThat(rows).singleElement();
    var row = rows.get(0);
    assertThat(row.getInt(0)).as("key wins over a result column").isEqualTo(7);
    assertThat(row.getTimestamp(2, 3)).isEqualTo(since);
    assertThat(row.getBoolean(3)).isTrue();
    assertThat(row.getDouble(4)).isEqualTo(1.5);
  }

  @Test
  void givenSameDatabaseName_whenFunctionsOpen_thenTheyShareOneDatabase() throws Exception {
    int before = DuckDbDatabases.openDatabaseCount();
    var first = function();
    // What may differ between the tables of one database: query.max-rows and the enterprise
    // options that apply per query.
    var second =
        open(
            new DuckDbQueryLookupFunction(
                SCHEMA,
                KEYS,
                true,
                TestDuckDbConfig.defaults(),
                5,
                Map.of("query.timeout", "1 min", "query.max-age", "2 h")));
    assertThat(DuckDbDatabases.openDatabaseCount()).isEqualTo(before + 1);

    var other = open(function(TestDuckDbConfig.named("other", Map.of("threads", "1"))));
    assertThat(DuckDbDatabases.openDatabaseCount()).isEqualTo(before + 2);

    first.close();
    assertThat(DuckDbDatabases.openDatabaseCount()).isEqualTo(before + 2);
    second.close();
    other.close();
    functions.removeAll(List.of(first, second, other));
    assertThat(DuckDbDatabases.openDatabaseCount()).isEqualTo(before);
  }

  @Test
  void givenSameDatabaseNameWithOtherOptions_whenFunctionOpens_thenRefused() throws Exception {
    int before = DuckDbDatabases.openDatabaseCount();
    var first =
        open(
            function(
                TestDuckDbConfig.named("shared", Map.of("threads", "2", "memory_limit", "1GB"))));
    var conflicting =
        function(TestDuckDbConfig.named("shared", Map.of("threads", "1", "memory_limit", "1GB")));

    assertThatThrownBy(conflicting::open)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("The DuckDB database 'shared' is already open")
        .hasMessageContaining("different values of the options duckdb.threads.")
        .hasMessageContaining("another 'database' name");
    // No second database was opened, and the first one still runs queries.
    assertThat(DuckDbDatabases.openDatabaseCount()).isEqualTo(before + 1);
    assertThat(lookup(first, key("SELECT 'r1' AS record_id")).get(0).getString(RECORD_ID))
        .hasToString("r1");

    // Once the database is closed, the name is free for other options.
    first.close();
    functions.remove(first);
    open(conflicting);
    assertThat(lookup(conflicting, key("SELECT current_setting('threads')::VARCHAR AS record_id")))
        .first()
        .satisfies(row -> assertThat(row.getString(RECORD_ID)).hasToString("1"));
  }

  private DuckDbQueryLookupFunction function() throws Exception {
    return function(100_000);
  }

  private DuckDbQueryLookupFunction function(long maxRows) throws Exception {
    return open(
        new DuckDbQueryLookupFunction(
            SCHEMA, KEYS, true, TestDuckDbConfig.defaults(), maxRows, Map.of()));
  }

  private static DuckDbQueryLookupFunction function(DuckDbConfig config) {
    return new DuckDbQueryLookupFunction(SCHEMA, KEYS, true, config, 100, Map.of());
  }

  private DuckDbQueryLookupFunction open(DuckDbQueryLookupFunction function) throws Exception {
    function.open();
    functions.add(function);
    return function;
  }

  private static QueryTableSchema schema(DataTypes.Field... columns) {
    return QueryTableSchema.of((RowType) DataTypes.ROW(columns).getLogicalType());
  }

  private static List<RowData> lookup(DuckDbQueryLookupFunction function, RowData key)
      throws Exception {
    return new ArrayList<>(function.asyncLookup(key).get(30, TimeUnit.SECONDS));
  }

  private static RowData key(String query) {
    return key(query, "");
  }

  private static RowData key(String query, String outputPath) {
    return GenericRowData.of(StringData.fromString(query), StringData.fromString(outputPath));
  }

  private static RowData execution(RowData row) {
    assertThat(row.isNullAt(EXECUTION)).as("execution is set").isFalse();
    return row.getRow(EXECUTION, EXECUTION_FIELD_COUNT);
  }

  private static String error(RowData row) {
    var execution = execution(row);
    return execution.isNullAt(4) ? null : execution.getString(4).toString();
  }
}
