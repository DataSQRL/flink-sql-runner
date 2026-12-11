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

import com.datasqrl.flinkrunner.stdlib.cel.CelEvaluatePlan.PolicyVariable;
import java.util.Map;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;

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
}
