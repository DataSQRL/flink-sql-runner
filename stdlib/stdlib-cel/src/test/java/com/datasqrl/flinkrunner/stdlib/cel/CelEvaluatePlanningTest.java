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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;
import org.apache.flink.util.ExceptionUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Type inference and planning-time validation of {@link cel_evaluate} in the real planner. */
class CelEvaluatePlanningTest {

  private TableEnvironment tEnv;

  @BeforeEach
  void setUp() {
    tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
    tEnv.executeSql(
        "CREATE TEMPORARY FUNCTION cel_evaluate AS '" + cel_evaluate.class.getName() + "'");
    tEnv.executeSql(
        """
        CREATE TABLE readings (
          device STRING NOT NULL,
          temp INT,
          status STRING,
          founded DATE,
          opens_at TIME,
          code INT,
          event_time TIMESTAMP_LTZ(3),
          WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND
        ) WITH ('connector' = 'datagen')""");
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW readings_with_policy AS
        SELECT device, temp, status, founded, opens_at, code, event_time,
               'temp > 80' AS policy
        FROM readings""");
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW readings_without_time_columns AS
        SELECT device, temp, opens_at FROM readings""");
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW readings_without_time AS
        SELECT device, temp, CAST(event_time AS TIMESTAMP_LTZ(3)) AS ts, 'temp > 80' AS policy
        FROM readings""");
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW max_temp_by_device AS
        SELECT device, MAX(temp) AS temp, 'temp > 80' AS policy
        FROM readings_without_time GROUP BY device""");
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW latest_reading_by_device AS
        SELECT device, temp, event_time, 'temp > 80' AS policy FROM (
          SELECT *, ROW_NUMBER() OVER (PARTITION BY device ORDER BY event_time DESC) AS row_num
          FROM readings)
        WHERE row_num = 1""");
  }

  private ResolvedSchema schema(String arguments) {
    return tEnv.sqlQuery("SELECT * FROM cel_evaluate(" + arguments + ")").getResolvedSchema();
  }

  @Test
  void givenInputWithEventTime_whenPlanned_thenOutputIsInputColumnsMatchedErrorAndRowtime() {
    var schema =
        schema(
            """
            input => TABLE readings_with_policy,
            policy => DESCRIPTOR(policy),
            on_time => DESCRIPTOR(event_time)""");

    assertThat(schema.getColumnNames())
        .containsExactly(
            "device",
            "temp",
            "status",
            "founded",
            "opens_at",
            "code",
            "event_time",
            "policy",
            "cel_output",
            "cel_error",
            "rowtime");
    assertThat(schema.getColumn("cel_output").orElseThrow().getDataType().toString())
        .isEqualTo("BOOLEAN");
    assertThat(schema.getColumn("cel_error").orElseThrow().getDataType().toString())
        .isEqualTo("STRING");
    var rowtime = schema.getColumn("rowtime").orElseThrow();
    assertThat(LogicalTypeChecks.isRowtimeAttribute(rowtime.getDataType().getLogicalType()))
        .isTrue();
    var eventTime = schema.getColumn("event_time").orElseThrow();
    assertThat(eventTime.getDataType().toString()).isEqualTo("TIMESTAMP_LTZ(3)");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          STRING              | STRING
          MAP<STRING, STRING> | MAP<STRING, STRING>
          INT NOT NULL        | INT
          """)
  void givenOutputType_whenPlanned_thenOutputColumnHasThatType(
      String outputType, String expectedColumnType) {
    var schema =
        schema(
            "input => TABLE readings_without_time, policy => DESCRIPTOR(policy), output_type => '"
                + outputType
                + "'");

    assertThat(schema.getColumn("cel_output").orElseThrow().getDataType().toString())
        .isEqualTo(expectedColumnType);
  }

  @Test
  void givenOutputTypeThatIsNotALiteral_whenPlanned_thenValidationFails() {
    assertThatThrownBy(
            () ->
                schema(
                    "input => TABLE readings_without_time, policy => DESCRIPTOR(policy),"
                        + " output_type => CAST(CURRENT_TIMESTAMP AS STRING)"))
        .satisfies(
            error ->
                assertThat(stackTrace(error))
                    .contains("`output_type`: the output type must be a string literal"));
  }

  @Test
  void givenInputWithoutEventTime_whenPlanned_thenNoOnTimeIsNeeded() {
    var schema = schema("input => TABLE readings_without_time, policy => DESCRIPTOR(policy)");

    assertThat(schema.getColumnNames())
        .endsWith("cel_output", "cel_error")
        .doesNotContain("rowtime");
  }

  @Test
  void givenColumnWithoutCelType_whenPlanCompiledTwice_thenOneWarningNamesTheColumnAndItsType() {
    // The column name is used only here, because each warning is logged once per JVM.
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW readings_with_closing_time AS
        SELECT device, temp, CAST(opens_at AS TIME(0)) AS closes_at, 'temp > 80' AS policy
        FROM readings_without_time_columns""");
    tEnv.executeSql(
        "CREATE TABLE evaluated (cel_output BOOLEAN, cel_error STRING) WITH ('connector' = 'blackhole')");
    var insert =
        "INSERT INTO evaluated SELECT cel_output, cel_error FROM cel_evaluate("
            + "input => TABLE readings_with_closing_time, policy => DESCRIPTOR(policy))";

    try (var logs = LogCapture.of(cel_evaluate.class)) {
      tEnv.compilePlanSql(insert);
      tEnv.compilePlanSql(insert);

      assertThat(logs.messages())
          .containsExactly(
              "cel_evaluate: policies cannot read these columns, because CEL has no type for them:"
                  + " closes_at (TIME(0)). Convert them in SQL before cel_evaluate to make them"
                  + " readable.");
    }
  }

  @Test
  void givenColumnNameThatIsNotACelIdentifier_whenPlanCompiledTwice_thenOneWarningNamesTheColumn() {
    // The column name is used only here, because each warning is logged once per JVM.
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW readings_with_hyphen_name AS
        SELECT device, temp AS `max-temp`, 'temp > 80' AS policy
        FROM readings_without_time_columns""");
    tEnv.executeSql(
        "CREATE TABLE evaluated_hyphen (cel_output BOOLEAN, cel_error STRING)"
            + " WITH ('connector' = 'blackhole')");
    var insert =
        "INSERT INTO evaluated_hyphen SELECT cel_output, cel_error FROM cel_evaluate("
            + "input => TABLE readings_with_hyphen_name, policy => DESCRIPTOR(policy))";

    try (var logs = LogCapture.of(cel_evaluate.class)) {
      tEnv.compilePlanSql(insert);
      tEnv.compilePlanSql(insert);

      assertThat(logs.messages())
          .containsExactly(
              "cel_evaluate: policies cannot read these columns, because their names are not CEL"
                  + " identifiers: max-temp. Rename them in SQL before cel_evaluate, for example"
                  + " `my-col` AS my_col.");
    }
  }

  @Test
  void givenOnlyColumnsWithCelType_whenPlanned_thenNoWarningIsLogged() {
    try (var logs = LogCapture.of(cel_evaluate.class)) {
      tEnv.explainSql(
          "SELECT * FROM cel_evaluate(input => TABLE readings_without_time, "
              + "policy => DESCRIPTOR(policy))");

      assertThat(logs.messages()).isEmpty();
    }
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          missing column    | policy => DESCRIPTOR(nope)         | `policy => DESCRIPTOR(nope)`: column 'nope' does not exist in the input table
          two columns       | policy => DESCRIPTOR(policy, status) | `policy => DESCRIPTOR(policy, status)`: exactly one policy column is required, but 2 were given
          not a string      | policy => DESCRIPTOR(code)         | `policy => DESCRIPTOR(code)`: column 'code' must hold the CEL policy as a STRING, but its type is INT
          on_time omitted   | policy => DESCRIPTOR(policy)       | the input has the event-time attribute 'event_time', so `on_time => DESCRIPTOR(event_time)` must be supplied
          output not valid  | policy => DESCRIPTOR(policy), output_type => 'STRNG'      | `output_type`: 'STRNG' is not a valid Flink type
          output a row      | policy => DESCRIPTOR(policy), output_type => 'ROW<a INT>' | `output_type`: a policy cannot return the type ROW<`a` INT>
          """)
  void givenInvalidCall_whenPlanned_thenValidationFails(
      String name, String arguments, String expectedMessage) {
    var onTime = name.equals("on_time omitted") ? "" : ", on_time => DESCRIPTOR(event_time)";
    var call = "input => TABLE readings_with_policy, " + arguments + onTime;

    assertThatThrownBy(() -> schema(call))
        .isInstanceOf(ValidationException.class)
        .satisfies(error -> assertThat(stackTrace(error)).contains(expectedMessage));
  }

  @Test
  void givenInputWithAnAppendedColumnName_whenPlanned_thenValidationFails() {
    tEnv.executeSql(
        "CREATE TEMPORARY VIEW clashing AS "
            + "SELECT device, 'temp > 80' AS policy, TRUE AS cel_output FROM readings_without_time");

    assertThatThrownBy(() -> schema("input => TABLE clashing, policy => DESCRIPTOR(policy)"))
        .satisfies(
            error ->
                assertThat(stackTrace(error))
                    .contains("the input already contains the column(s) [cel_output]"));
  }

  @Test
  void givenInsertOnlyInput_whenPlanned_thenOutputIsInsertOnly() {
    assertThat(functionChangelogMode("readings_without_time")).isEqualTo("[I]");
  }

  @Test
  void givenInputThatChanges_whenPlanned_thenOutputIsARetractionChangelogWithTheInputColumns() {
    var schema = schema("input => TABLE max_temp_by_device, policy => DESCRIPTOR(policy)");

    assertThat(functionChangelogMode("max_temp_by_device")).isEqualTo("[I,UB,UA,D]");
    assertThat(schema.getColumnNames())
        .containsExactly("device", "temp", "policy", "cel_output", "cel_error");
  }

  @Test
  void givenInputThatChangesWithEventTime_whenOnTimeIsOmitted_thenTheErrorNamesTheCast() {
    assertThatThrownBy(
            () -> schema("input => TABLE latest_reading_by_device, policy => DESCRIPTOR(policy)"))
        .satisfies(
            error ->
                assertThat(stackTrace(error))
                    .contains(
                        "If the input is not insert-only, `on_time` is not available: cast the"
                            + " column instead, for example CAST(event_time AS TIMESTAMP_LTZ(3))."));
  }

  @Test
  void givenInputThatChangesWithEventTime_whenOnTimeIsGiven_thenTheFrameworkRejectsIt() {
    assertThatThrownBy(
            () ->
                tEnv.explainSql(
                    "SELECT * FROM cel_evaluate(input => TABLE latest_reading_by_device,"
                        + " policy => DESCRIPTOR(policy), on_time => DESCRIPTOR(event_time))"))
        .satisfies(
            error ->
                assertThat(stackTrace(error))
                    .contains(
                        "Time operations using the `on_time` argument are currently not"
                            + " supported for PTFs that consume or produce updates."));
  }

  @Test
  void givenInputThatChangesWithCastEventTime_whenPlanned_thenOutputIsARetractionChangelog() {
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW latest_reading_without_time AS
        SELECT device, temp, CAST(event_time AS TIMESTAMP_LTZ(3)) AS event_time, policy
        FROM latest_reading_by_device""");

    assertThat(functionChangelogMode("latest_reading_without_time")).isEqualTo("[I,UB,UA,D]");
  }

  @Test
  void givenInputWithProcessingTime_whenPlanned_thenTheErrorNamesTheCast() {
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW readings_with_processing_time AS
        SELECT device, temp, PROCTIME() AS processed_at, 'temp > 80' AS policy
        FROM readings_without_time""");

    assertThatThrownBy(
            () ->
                schema(
                    "input => TABLE readings_with_processing_time, policy => DESCRIPTOR(policy)"))
        .satisfies(
            error ->
                assertThat(stackTrace(error))
                    .contains(
                        "`input => TABLE ...`: the column 'processed_at' is a processing-time"
                            + " attribute, which cel_evaluate cannot copy into the output. Cast it"
                            + " before cel_evaluate, for example CAST(processed_at AS"
                            + " TIMESTAMP_LTZ(3))."));
  }

  @Test
  void givenInputWithCastProcessingTime_whenPlanned_thenTheColumnIsARegularTimestamp() {
    tEnv.executeSql(
        """
        CREATE TEMPORARY VIEW readings_with_cast_processing_time AS
        SELECT device, temp, CAST(PROCTIME() AS TIMESTAMP_LTZ(3)) AS processed_at,
               'temp > 80' AS policy
        FROM readings_without_time""");

    var schema =
        schema("input => TABLE readings_with_cast_processing_time, policy => DESCRIPTOR(policy)");

    assertThat(schema.getColumn("processed_at").orElseThrow().getDataType().toString())
        .isEqualTo("TIMESTAMP_LTZ(3) NOT NULL");
  }

  /**
   * The changelog mode of the cel_evaluate operator in the optimized plan of a call on the view.
   */
  private String functionChangelogMode(String viewName) {
    var plan =
        tEnv.explainSql(
            "SELECT * FROM cel_evaluate(input => TABLE "
                + viewName
                + ", policy => DESCRIPTOR(policy))",
            ExplainDetail.CHANGELOG_MODE);
    var physicalPlan = plan.substring(plan.indexOf("== Optimized Physical Plan =="));
    var functionLine =
        physicalPlan.lines().filter(line -> line.startsWith("ProcessTableFunction(")).findFirst();
    assertThat(functionLine).isPresent();
    var changelogModeStart =
        functionLine.get().lastIndexOf("changelogMode=") + "changelogMode=".length();
    return functionLine.get().substring(changelogModeStart, functionLine.get().lastIndexOf(')'));
  }

  private static String stackTrace(Throwable error) {
    return ExceptionUtils.stringifyException(error);
  }
}
