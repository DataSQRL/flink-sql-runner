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
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.util.ExceptionUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Checking policies with {@link cel_check}, directly and in the real planner. */
class CelCheckTest {

  private static final String READING_VARIABLES =
      "ROW<device STRING NOT NULL, temp INT, status STRING, opens_at TIME(0)>";

  private final cel_check function = new cel_check();

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          comparison        | temp > 80 && status == "ACTIVE"
          null check        | temp != null && temp > 80
          not null column   | device.startsWith("d")
          """)
  void givenValidPolicy_whenChecked_thenResultIsNull(String name, String policy) {
    assertThat(function.eval(policy, READING_VARIABLES)).isNull();
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          syntax error      | temp >             | mismatched input '<EOF>'
          unknown column    | tmp > 80           | undeclared reference to 'tmp'
          wrong type        | temp > "abc"       | found no matching overload for '_>_' applied to '(wrapper(int), string)'
          not a boolean     | temp + 1           | expected type 'bool' but found 'int'
          no clock          | now() > timestamp("2026-01-01T00:00:00Z") | undeclared reference to 'now'
          """)
  void givenInvalidPolicy_whenChecked_thenResultIsTheCompileError(
      String name, String policy, String expectedError) {
    assertThat(function.eval(policy, READING_VARIABLES)).contains(expectedError);
  }

  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          STRING              | temp > 80 ? "too hot" : "ok"               |
          MAP<STRING, STRING> | {"msg": "too hot", "status": status}       |
          BOOLEAN             | temp > 80                                  |
          STRING              | temp > 80                                  | expected type 'string' but found 'bool'
          ARRAY<INT>          | [temp, 1].size() > 1                       | expected type 'list(wrapper(int))' but found 'bool'
          """)
  void givenOutputType_whenChecked_thenResultIsNullOrTheResultTypeError(
      String outputType, String policy, String expectedError) {
    var checkResult = function.eval(policy, READING_VARIABLES, outputType);

    if (expectedError == null) {
      assertThat(checkResult).isNull();
    } else {
      assertThat(checkResult).contains(expectedError);
    }
  }

  /**
   * CEL has no nullable flag, so INT is wrapper(int) and INT NOT NULL is int. The result of the
   * check depends on the NOT NULL markers in the variables type, so they must match the input of
   * cel_evaluate.
   */
  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          ROW<temp INT>                            | temp == null          |
          ROW<temp INT NOT NULL>                   | temp == null          | found no matching overload for '_==_' applied to '(int, null)'
          ROW<tags ARRAY<STRING>>                  | tags.exists(t, t > 5) |
          ROW<tags ARRAY<STRING> NOT NULL>         | tags.exists(t, t > 5) | found no matching overload for '_>_' applied to '(wrapper(string), int)'
          """)
  void givenNotNullMarker_whenChecked_thenTheResultDependsOnIt(
      String variablesType, String policy, String expectedError) {
    var checkResult = function.eval(policy, variablesType);

    if (expectedError == null) {
      assertThat(checkResult).isNull();
    } else {
      assertThat(checkResult).contains(expectedError);
    }
  }

  /** A ROW variable is a struct, so cel_check rejects a wrong field name before it is in force. */
  @Test
  void givenPolicyReadingAnUnknownRowField_whenChecked_thenResultIsTheCompileError() {
    var itemVariables = "ROW<item ROW<impact_amount DOUBLE, currency STRING>>";

    assertThat(function.eval("item.impact_amount > 100.0", itemVariables)).isNull();
    assertThat(function.eval("item.amount > 100.0", itemVariables))
        .contains("undefined field 'amount'");
  }

  @Test
  void givenPolicyReadingColumnWithoutCelType_whenChecked_thenErrorNamesTheColumnType() {
    assertThat(function.eval("opens_at == null", READING_VARIABLES))
        .startsWith(
            "Column 'opens_at' has the type TIME(0), which a CEL policy cannot read. Convert it in"
                + " SQL before cel_evaluate, for example to a STRING.");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          valid comparison     | temp > 75
          unknown column       | tmp > 75
          not a boolean        | temp + 1
          macro                | [1, 2].exists(x, x > 1)
          """)
  void givenValidGrammar_whenCheckedWithoutVariables_thenResultIsNull(String name, String policy) {
    assertThat(function.eval(policy))
        .as("the grammar-only form does not know the columns or the result type")
        .isNull();
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          two words            | hello world      | extraneous input 'world'
          open comparison      | temp >           | mismatched input '<EOF>'
          semicolon            | temp > 80 ;      | token recognition error at: ';'
          SQL                  | SELECT * FROM t  | extraneous input 't'
          """)
  void givenBrokenGrammar_whenCheckedWithoutVariables_thenResultIsTheParseError(
      String name, String policy, String expectedError) {
    assertThat(function.eval(policy)).contains(expectedError);
  }

  @Test
  void givenEmptyPolicy_whenCheckedWithoutVariables_thenResultIsTheParseError() {
    assertThat(function.eval("")).contains("mismatched input '<EOF>'");
    assertThat(function.eval((String) null)).isNull();
  }

  @Test
  void givenNullPolicy_whenChecked_thenResultIsNull() {
    assertThat(function.eval(null, READING_VARIABLES)).isNull();
  }

  @Test
  void givenInvalidVariablesType_whenParsed_thenValidationFails() {
    assertThatThrownBy(() -> cel_check.variablesRowType("ROW<temp INTT>"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("'ROW<temp INTT>' is not a valid Flink type");
    assertThatThrownBy(() -> cel_check.variablesRowType("ROW<temp INT"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("'ROW<temp INT' is not a valid Flink type");
    assertThatThrownBy(() -> cel_check.variablesRowType("INT"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("'INT' must be a ROW type that lists the policy variables");
  }

  @Test
  void givenLiteralVariablesType_whenPlanned_thenResultIsANullableString() {
    var tEnv = plannerWithPolicies();

    var schema =
        tEnv.sqlQuery("SELECT cel_check(policy, '" + READING_VARIABLES + "') AS error FROM p")
            .getResolvedSchema();

    assertThat(schema.getColumn("error").orElseThrow().getDataType().toString())
        .isEqualTo("STRING");
  }

  @Test
  void givenLiteralOutputType_whenPlanned_thenResultIsANullableString() {
    var tEnv = plannerWithPolicies();

    var schema =
        tEnv.sqlQuery(
                "SELECT cel_check(policy, '" + READING_VARIABLES + "', 'STRING') AS error FROM p")
            .getResolvedSchema();

    assertThat(schema.getColumn("error").orElseThrow().getDataType().toString())
        .isEqualTo("STRING");
  }

  @Test
  void givenOneArgument_whenPlanned_thenResultIsANullableStringWithoutTypeCheck() {
    var tEnv = plannerWithPolicies();

    var schema = tEnv.sqlQuery("SELECT cel_check(policy) AS error FROM p").getResolvedSchema();

    assertThat(schema.getColumn("error").orElseThrow().getDataType().toString())
        .isEqualTo("STRING");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '"',
      textBlock =
          """
          column, not literal | cel_check(policy, policy)           | the second argument must be a string literal with the ROW type
          null literal        | cel_check(policy, NULL)             | the second argument must be a string literal with the ROW type
          invalid type        | cel_check(policy, 'ROW<temp INTT>') | 'ROW<temp INTT>' is not a valid Flink type
          not a row           | cel_check(policy, 'INT')            | 'INT' must be a ROW type that lists the policy variables
          output column       | cel_check(policy, 'ROW<temp INT>', policy)       | the third argument must be a string literal with the output type
          output null         | cel_check(policy, 'ROW<temp INT>', NULL)         | the third argument must be a string literal with the output type
          output invalid      | cel_check(policy, 'ROW<temp INT>', 'STRNG')      | 'STRNG' is not a valid Flink type
          output a row        | cel_check(policy, 'ROW<temp INT>', 'ROW<a INT>') | a policy cannot return the type ROW<`a` INT>
          """)
  void givenInvalidVariablesArgument_whenPlanned_thenValidationFails(
      String name, String call, String expectedMessage) {
    var tEnv = plannerWithPolicies();

    assertThatThrownBy(() -> tEnv.sqlQuery("SELECT " + call + " FROM p"))
        .isInstanceOf(ValidationException.class)
        .satisfies(
            error ->
                assertThat(ExceptionUtils.stringifyException(error)).contains(expectedMessage));
  }

  private static TableEnvironment plannerWithPolicies() {
    var tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
    tEnv.executeSql("CREATE TEMPORARY FUNCTION cel_check AS '" + cel_check.class.getName() + "'");
    tEnv.executeSql("CREATE TABLE p (policy STRING) WITH ('connector' = 'datagen')");
    return tEnv;
  }
}
