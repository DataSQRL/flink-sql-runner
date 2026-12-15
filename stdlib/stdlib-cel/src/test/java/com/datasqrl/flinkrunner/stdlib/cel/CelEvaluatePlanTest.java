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

import com.datasqrl.flinkrunner.stdlib.cel.CelEvaluatePlan.PolicyVariable;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

/** Which input columns {@link CelEvaluatePlan} makes policy variables, and which it cannot. */
class CelEvaluatePlanTest {

  /** device, temp, the policy column, a TIME column, a DATE column and a ROW column. */
  private static final RowType INPUT_TYPE =
      (RowType)
          DataTypes.ROW(
                  DataTypes.FIELD("device", DataTypes.STRING().notNull()),
                  DataTypes.FIELD("temp", DataTypes.INT()),
                  DataTypes.FIELD("policy", DataTypes.STRING()),
                  DataTypes.FIELD("opens_at", DataTypes.TIME()),
                  DataTypes.FIELD("installed_on", DataTypes.DATE()),
                  DataTypes.FIELD(
                      "address", DataTypes.ROW(DataTypes.FIELD("city", DataTypes.STRING()))))
              .getLogicalType();

  private static final int POLICY_COLUMN_INDEX = 2;

  @Test
  void givenPolicyColumn_whenVariablesAreDerived_thenItIsNotAVariable() {
    assertThat(CelEvaluatePlan.policyVariables(INPUT_TYPE, POLICY_COLUMN_INDEX))
        .extracting(PolicyVariable::name)
        .containsExactly("device", "temp", "installed_on", "address");
  }

  @Test
  void givenNoPolicyColumn_whenVariablesAreDerived_thenEveryColumnWithACelTypeIsAVariable() {
    assertThat(CelEvaluatePlan.policyVariables(INPUT_TYPE, CelEvaluatePlan.NO_POLICY_COLUMN))
        .extracting(PolicyVariable::name)
        .containsExactly("device", "temp", "policy", "installed_on", "address");
  }

  @Test
  void givenVariables_whenDerived_thenEachKeepsItsColumnIndexAndFlinkType() {
    var temp = CelEvaluatePlan.policyVariables(INPUT_TYPE, POLICY_COLUMN_INDEX).get(1);

    assertThat(temp.columnIndex()).isEqualTo(1);
    assertThat(temp.columnType()).isEqualTo(DataTypes.INT().getLogicalType());
  }

  @Test
  void givenColumnsWithoutCelType_whenCollected_thenTheyKeepInputOrderAndTypeName() {
    var inputWithTwoUnsupportedColumns =
        (RowType)
            DataTypes.ROW(
                    DataTypes.FIELD("closes_at", DataTypes.TIME()),
                    DataTypes.FIELD("temp", DataTypes.INT()),
                    DataTypes.FIELD(
                        "warranty", DataTypes.INTERVAL(DataTypes.YEAR(), DataTypes.MONTH())))
                .getLogicalType();

    assertThat(CelEvaluatePlan.unsupportedColumnTypes(inputWithTwoUnsupportedColumns))
        .containsExactly(
            Map.entry("closes_at", "TIME(0)"), Map.entry("warranty", "INTERVAL YEAR(2) TO MONTH"));
  }

  @Test
  void givenColumnNamesThatAreNotCelIdentifiers_whenDerived_thenTheyAreListedAndAreNotVariables() {
    var inputWithNonIdentifierNames =
        (RowType)
            DataTypes.ROW(
                    DataTypes.FIELD("my-col", DataTypes.INT()),
                    DataTypes.FIELD("temp", DataTypes.INT()),
                    DataTypes.FIELD("in", DataTypes.INT()),
                    DataTypes.FIELD("policy text", DataTypes.STRING()),
                    DataTypes.FIELD("1st", DataTypes.INT()))
                .getLogicalType();
    var policyColumnIndex = 3;

    assertThat(CelEvaluatePlan.policyVariables(inputWithNonIdentifierNames, policyColumnIndex))
        .extracting(PolicyVariable::name)
        .containsExactly("temp");
    assertThat(
            CelEvaluatePlan.nonIdentifierColumnNames(
                inputWithNonIdentifierNames, policyColumnIndex))
        .containsExactly("my-col", "in", "1st");
  }

  /** Names that are and are not CEL identifiers, and every literal and reserved word of CEL. */
  static Stream<String> columnNames() {
    return Stream.of(
        "temp",
        "Temp",
        "_temp",
        "temp_2",
        "has",
        "size",
        "int",
        "dyn",
        "type",
        "my-col",
        "my col",
        "1st",
        "EXPR$0",
        "ümlaut",
        " temp",
        "temp ",
        "temp//comment",
        "true",
        "false",
        "null",
        "in",
        "as",
        "break",
        "const",
        "continue",
        "else",
        "for",
        "function",
        "if",
        "import",
        "let",
        "loop",
        "package",
        "namespace",
        "return",
        "var",
        "void",
        "while");
  }

  /**
   * Checks {@link PolicyEvaluator#isCelIdentifier} against a real policy: a policy can read a
   * column exactly when the check accepts its name.
   */
  @ParameterizedTest
  @MethodSource("columnNames")
  void givenColumnName_whenAPolicyReadsIt_thenItWorksExactlyForCelIdentifiers(String columnName) {
    var columnAtIndexZero =
        new PolicyVariable(columnName, 0, DataTypes.INT().notNull().getLogicalType());
    var policyEvaluator =
        new PolicyEvaluator(
            List.of(columnAtIndexZero), Map.of(), DataTypes.BOOLEAN().getLogicalType());

    var policyResult = policyEvaluator.evaluate(columnName + " == 7", Row.of(7));

    assertThat(Boolean.TRUE.equals(policyResult.output()))
        .as("a policy reads the column '%s': %s", columnName, policyResult.error())
        .isEqualTo(PolicyEvaluator.isCelIdentifier(columnName));
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          BOOLEAN NOT NULL               | BOOLEAN
          STRING                         | STRING
          DECIMAL(10, 2)                 | DECIMAL(10, 2)
          ARRAY<INT NOT NULL>            | ARRAY<INT NOT NULL>
          MAP<STRING, ARRAY<DOUBLE>>     | MAP<STRING, ARRAY<DOUBLE>>
          TIMESTAMP_LTZ(3)               | TIMESTAMP_LTZ(3)
          BYTES                          | BYTES
          ARRAY<STRING>                  | ARRAY<STRING>
          """)
  void givenSupportedOutputType_whenParsed_thenTheColumnTypeIsNullable(
      String outputType, String expectedColumnType) {
    assertThat(CelEvaluatePlan.parseOutputType(outputType, "test").asSummaryString())
        .isEqualTo(expectedColumnType);
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '"',
      textBlock =
          """
          ROW<a INT>           | a policy cannot return the type ROW<`a` INT>
          DATE                 | a policy cannot return the type DATE
          ARRAY<DATE>          | a policy cannot return the type ARRAY<DATE>
          MAP<DOUBLE, STRING>  | a policy cannot return the type MAP<DOUBLE, STRING>
          TIME                 | a policy cannot return the type TIME(0)
          STRNG                | 'STRNG' is not a valid Flink type
          VARCHAR(5)           | a policy cannot return the type VARCHAR(5), because VARCHAR(5) has a length limit. Use STRING or BYTES
          CHAR(3)              | because CHAR(3) has a length limit
          BINARY(2)            | because BINARY(2) has a length limit
          VARBINARY(10)        | because VARBINARY(10) has a length limit
          ARRAY<VARCHAR(5)>    | a policy cannot return the type ARRAY<VARCHAR(5)>, because VARCHAR(5) has a length limit
          """)
  void givenUnsupportedOutputType_whenParsed_thenValidationFails(
      String outputType, String expectedMessage) {
    assertThatThrownBy(() -> CelEvaluatePlan.parseOutputType(outputType, "test"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining(expectedMessage);
  }
}
