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
package com.datasqrl.flinkrunner.stdlib.cel;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Runs the pattern "versioned policy, temporal join, CEL evaluation" end-to-end on a MiniCluster:
 * each reading gets the policy of its rule set that is in force at its event time, and {@link
 * cel_evaluate} evaluates that policy against the reading.
 */
@ExtendWith(MiniClusterExtension.class)
class CelEvaluateIT {

  private static final TypeInformation<Row> POLICY_TYPE =
      Types.ROW_NAMED(
          new String[] {"rule_set", "policy", "updated_at"},
          Types.STRING,
          Types.STRING,
          Types.INSTANT);

  private static final TypeInformation<Row> READING_TYPE =
      Types.ROW_NAMED(
          new String[] {
            "device", "rule_set", "temp", "status", "installed_on", "opens_at", "read_at"
          },
          Types.STRING,
          Types.STRING,
          Types.INT,
          Types.STRING,
          Types.LOCAL_DATE,
          Types.LOCAL_TIME,
          Types.INSTANT);

  private static final TypeInformation<Row> STOCK_TYPE =
      Types.ROW_NAMED(
          new String[] {"product_id", "stock", "reorder_level", "policy"},
          Types.STRING,
          Types.INT,
          Types.INT,
          Types.STRING);

  private static final String REORDER_POLICY = "stock < reorder_level";

  private StreamExecutionEnvironment env;
  private StreamTableEnvironment tEnv;

  @BeforeEach
  void setUp() {
    env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    tEnv = StreamTableEnvironment.create(env);
    tEnv.createTemporarySystemFunction("cel_evaluate", cel_evaluate.class);
    tEnv.createTemporarySystemFunction("cel_check", cel_check.class);
  }

  private static Instant at(String time) {
    return Instant.parse("2026-01-01T" + time + ":00Z");
  }

  /** Registers an append stream whose event time is the given Instant field. */
  private void createStreamView(
      String viewName, TypeInformation<Row> rowType, int timeFieldIndex, List<Row> rows) {
    var stream =
        env.fromData(rowType, rows.toArray(Row[]::new))
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Row>forMonotonousTimestamps()
                    .withTimestampAssigner(
                        (row, previousTimestamp) ->
                            ((Instant) row.getField(timeFieldIndex)).toEpochMilli()));
    tEnv.createTemporaryView(
        viewName,
        stream,
        Schema.newBuilder()
            .columnByMetadata("event_time", DataTypes.TIMESTAMP_LTZ(3), "rowtime")
            .watermark("event_time", "SOURCE_WATERMARK()")
            .build());
  }

  private static Row stock(RowKind kind, String productId, Integer stock) {
    return Row.ofKind(kind, productId, stock, 10, REORDER_POLICY);
  }

  /** The kind, the product, the stock and the policy result of each output row, in order. */
  private List<String> evaluateStockChanges() throws Exception {
    return collect(
            """
            SELECT product_id, stock, cel_output, cel_error FROM cel_evaluate(
              input  => TABLE stock_levels,
              policy => DESCRIPTOR(policy))""")
        .stream()
        .map(
            row ->
                "%s %s %s %s"
                    .formatted(
                        row.getKind().shortString(),
                        row.getField(0),
                        row.getField(1),
                        row.getField(2)))
        .toList();
  }

  private List<Row> collect(String query) throws Exception {
    var rows = new ArrayList<Row>();
    try (CloseableIterator<Row> iterator = tEnv.executeSql(query).collect()) {
      iterator.forEachRemaining(rows::add);
    }
    return rows;
  }

  @Test
  void givenVersionedPolicies_whenEvaluatedAtEventTime_thenEachReadingUsesThePolicyInForce()
      throws Exception {
    createStreamView(
        "policy_events",
        POLICY_TYPE,
        2,
        List.of(
            Row.of("sensors", "temp > 80 && status == \"ACTIVE\"", at("10:00")),
            Row.of("sensors", "temp > 75 && status == \"ACTIVE\"", at("12:00")),
            Row.of("unguarded", "temp > 80", at("10:00")),
            Row.of("broken", "temp >", at("10:00")),
            Row.of("dates", "installed_on < timestamp(\"2025-06-01T00:00:00Z\")", at("10:00")),
            Row.of("times", "opens_at == null", at("10:00"))));
    createStreamView(
        "readings",
        READING_TYPE,
        6,
        List.of(
            Row.of(
                "d1",
                "sensors",
                78,
                "ACTIVE",
                LocalDate.parse("2025-05-01"),
                LocalTime.parse("08:30"),
                at("11:00")),
            Row.of(
                "d2",
                "sensors",
                78,
                "ACTIVE",
                LocalDate.parse("2025-05-01"),
                LocalTime.parse("08:30"),
                at("13:00")),
            Row.of(
                "d3",
                "sensors",
                90,
                "OFF",
                LocalDate.parse("2025-05-01"),
                LocalTime.parse("08:30"),
                at("13:30")),
            Row.of(
                "d4",
                "unguarded",
                null,
                "ACTIVE",
                LocalDate.parse("2025-05-01"),
                LocalTime.parse("08:30"),
                at("14:00")),
            Row.of(
                "d5",
                "broken",
                90,
                "ACTIVE",
                LocalDate.parse("2025-05-01"),
                LocalTime.parse("08:30"),
                at("14:30")),
            Row.of(
                "d6",
                "dates",
                90,
                "ACTIVE",
                LocalDate.parse("2025-05-01"),
                LocalTime.parse("08:30"),
                at("15:00")),
            Row.of(
                "d7",
                "unknown",
                90,
                "ACTIVE",
                LocalDate.parse("2025-05-01"),
                LocalTime.parse("08:30"),
                at("15:30")),
            Row.of(
                "d8",
                "times",
                90,
                "ACTIVE",
                LocalDate.parse("2025-05-01"),
                LocalTime.parse("08:30"),
                at("16:00"))));

    // The latest policy per rule set, as a versioned table (event-time deduplication).
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW policy_versions AS
        SELECT rule_set, policy, event_time FROM (
          SELECT *, ROW_NUMBER() OVER (PARTITION BY rule_set ORDER BY event_time DESC) AS row_num
          FROM policy_events)
        WHERE row_num = 1""");
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW readings_with_policy AS
        SELECT r.device, r.temp, r.status, r.installed_on, r.opens_at, r.event_time, p.policy
        FROM readings r
        LEFT JOIN policy_versions FOR SYSTEM_TIME AS OF r.event_time AS p
          ON p.rule_set = r.rule_set""");

    var resultsByDevice =
        collect(
                """
                SELECT device, cel_output, cel_error, rowtime = event_time AS keeps_event_time
                FROM cel_evaluate(
                  input   => TABLE readings_with_policy,
                  policy  => DESCRIPTOR(policy),
                  on_time => DESCRIPTOR(event_time))""")
            .stream()
            .collect(Collectors.toMap(row -> (String) row.getField(0), row -> row));

    assertThat(resultsByDevice).hasSize(8);
    assertThat(resultsByDevice.values())
        .allSatisfy(row -> assertThat(row.getField(3)).isEqualTo(true));

    // d1 and d2 have the same values: the policy of 12:00 lowers the threshold from 80 to 75.
    assertOutput(resultsByDevice, "d1", false);
    assertOutput(resultsByDevice, "d2", true);
    assertOutput(resultsByDevice, "d3", false);

    // A DATE column is a timestamp at midnight UTC: 2025-05-01 is before 2025-06-01.
    assertOutput(resultsByDevice, "d6", true);

    // A NULL column without a null check, a syntax error, and a TIME column fail per row.
    assertError(resultsByDevice, "d4", "No matching overload for function '_>_'");
    assertError(resultsByDevice, "d5", "mismatched input '<EOF>'");
    assertError(resultsByDevice, "d8", "Column 'opens_at' has the type TIME");

    // No policy version for the rule set: the LEFT JOIN gives a NULL policy.
    var withoutPolicy = resultsByDevice.get("d7");
    assertThat(withoutPolicy.getField(1)).isNull();
    assertThat(withoutPolicy.getField(2)).isNull();
  }

  @Test
  void givenSubmittedPolicies_whenChecked_thenOnlyValidPoliciesAreAccepted() throws Exception {
    createStreamView(
        "policy_submissions",
        POLICY_TYPE,
        2,
        List.of(
            Row.of("sensors", "temp > 75 && status == \"ACTIVE\"", at("10:00")),
            Row.of("sensors", "tmp > 75", at("10:01")),
            Row.of("sensors", "temp >", at("10:02")),
            Row.of("sensors", "temp > \"high\"", at("10:03"))));

    var checkedPolicies =
        collect(
            """
            SELECT policy,
                   cel_check(policy, 'ROW<device STRING, temp INT, status STRING>') AS policy_error,
                   cel_check(policy) AS grammar_error
            FROM policy_submissions""");

    var errorsByPolicy =
        checkedPolicies.stream()
            .collect(
                Collectors.toMap(
                    row -> (String) row.getField(0), row -> String.valueOf(row.getField(1))));
    assertThat(errorsByPolicy).hasSize(4);
    assertThat(errorsByPolicy.get("temp > 75 && status == \"ACTIVE\"")).isEqualTo("null");
    assertThat(errorsByPolicy.get("tmp > 75")).contains("undeclared reference to 'tmp'");
    assertThat(errorsByPolicy.get("temp >")).contains("mismatched input '<EOF>'");
    assertThat(errorsByPolicy.get("temp > \"high\""))
        .contains("found no matching overload for '_>_'");

    // The grammar-only form refuses only the broken grammar.
    var grammarErrorsByPolicy =
        checkedPolicies.stream()
            .collect(
                Collectors.toMap(
                    row -> (String) row.getField(0), row -> String.valueOf(row.getField(2))));
    assertThat(grammarErrorsByPolicy.get("tmp > 75")).isEqualTo("null");
    assertThat(grammarErrorsByPolicy.get("temp > \"high\"")).isEqualTo("null");
    assertThat(grammarErrorsByPolicy.get("temp >")).contains("mismatched input '<EOF>'");
  }

  @Test
  void givenStringAndMapOutputTypes_whenEvaluated_thenOutputIsThePolicyResult() throws Exception {
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW readings_with_message_policy AS
        SELECT * FROM (VALUES
          ('d1', 90, 'temp > 80 ? "too hot" : "ok"'),
          ('d2', 70, 'temp > 80 ? "too hot" : "ok"'),
          ('d3', 90, 'temp > 80')) AS readings(device, temp, policy)""");
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW readings_with_alert_policy AS
        SELECT device, temp,
               '{"device": device, "severity": temp > 80 ? "high" : "low"}' AS policy
        FROM readings_with_message_policy""");

    var messagesByDevice =
        collect(
                """
                SELECT device, cel_output, cel_error FROM cel_evaluate(
                  input       => TABLE readings_with_message_policy,
                  policy      => DESCRIPTOR(policy),
                  output_type => 'STRING')""")
            .stream()
            .collect(Collectors.toMap(row -> (String) row.getField(0), row -> row));
    var alerts =
        collect(
            """
            SELECT cel_output FROM cel_evaluate(
              input       => TABLE readings_with_alert_policy,
              policy      => DESCRIPTOR(policy),
              output_type => 'MAP<STRING, STRING>')""");

    assertOutput(messagesByDevice, "d1", "too hot");
    assertOutput(messagesByDevice, "d2", "ok");
    assertError(messagesByDevice, "d3", "expected type 'string' but found 'bool'");
    assertThat(alerts)
        .extracting(row -> row.getField(0))
        .containsExactlyInAnyOrder(
            Map.of("device", "d1", "severity", "high"),
            Map.of("device", "d2", "severity", "low"),
            Map.of("device", "d3", "severity", "high"));
  }

  @Test
  void givenCompiledPlan_whenLoadedAndExecuted_thenPoliciesAreEvaluated() throws Exception {
    tEnv.executeSql(
        """
        CREATE TABLE generated_readings (
          temp INT,
          status STRING
        ) WITH ('connector' = 'datagen', 'number-of-rows' = '20', 'fields.temp.min' = '0',
                'fields.temp.max' = '100')""");
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW generated_readings_with_policy AS
        SELECT temp, status, 'temp > 50 ? "high" : "low"' AS policy FROM generated_readings""");
    tEnv.executeSql(
        "CREATE TABLE evaluated (cel_output STRING, cel_error STRING) WITH ('connector' = 'blackhole')");

    var compiledPlan =
        tEnv.compilePlanSql(
                """
                INSERT INTO evaluated
                SELECT cel_output, cel_error FROM cel_evaluate(
                  input       => TABLE generated_readings_with_policy,
                  policy      => DESCRIPTOR(policy),
                  output_type => 'STRING')""")
            .asJsonString();

    assertThat(compiledPlan).contains("\"systemName\" : \"cel_evaluate\"");
    tEnv.loadPlan(PlanReference.fromJsonString(compiledPlan)).execute().await();
  }

  @Test
  void givenTableThatChanges_whenEvaluated_thenEachOutputRowKeepsTheChangeKindOfItsInputRow()
      throws Exception {
    var changes =
        env.fromData(
            STOCK_TYPE,
            stock(RowKind.INSERT, "P1", 40),
            stock(RowKind.INSERT, "P2", 30),
            stock(RowKind.UPDATE_BEFORE, "P1", 40),
            stock(RowKind.UPDATE_AFTER, "P1", 5),
            stock(RowKind.DELETE, "P2", 30));
    tEnv.createTemporaryView("stock_levels", tEnv.fromChangelogStream(changes));

    // P1 falls below its reorder level, and P2 leaves the table.
    assertThat(evaluateStockChanges())
        .containsExactly(
            "+I P1 40 false", "+I P2 30 false", "-U P1 40 false", "+U P1 5 true", "-D P2 30 false");
  }

  @Test
  void givenUpsertTableWithKeyOnlyDeletes_whenEvaluated_thenUpdatesAndDeletesCarryTheFullRow()
      throws Exception {
    var changes =
        env.fromData(
            STOCK_TYPE,
            stock(RowKind.INSERT, "P1", 40),
            stock(RowKind.UPDATE_AFTER, "P1", 5),
            Row.ofKind(RowKind.DELETE, "P1", null, null, null));
    tEnv.createTemporaryView(
        "stock_levels",
        tEnv.fromChangelogStream(
            changes,
            Schema.newBuilder()
                .column("product_id", DataTypes.STRING().notNull())
                .column("stock", DataTypes.INT())
                .column("reorder_level", DataTypes.INT())
                .column("policy", DataTypes.STRING())
                .primaryKey("product_id")
                .build(),
            ChangelogMode.upsert(true)));

    // Each row that removes a row matches the earlier output row, so a reader can retract it.
    assertThat(evaluateStockChanges())
        .containsExactly("+I P1 40 false", "-U P1 40 false", "+U P1 5 true", "-D P1 5 true");
  }

  private static void assertOutput(
      Map<String, Row> resultsByDevice, String device, Object expectedOutput) {
    var result = resultsByDevice.get(device);
    assertThat(result.getField(1)).as("cel_output of %s", device).isEqualTo(expectedOutput);
    assertThat(result.getField(2)).as("error of %s", device).isNull();
  }

  private static void assertError(
      Map<String, Row> resultsByDevice, String device, String expectedError) {
    var result = resultsByDevice.get(device);
    assertThat(result.getField(1)).as("cel_output of %s", device).isNull();
    assertThat((String) result.getField(2)).as("error of %s", device).contains(expectedError);
  }
}
