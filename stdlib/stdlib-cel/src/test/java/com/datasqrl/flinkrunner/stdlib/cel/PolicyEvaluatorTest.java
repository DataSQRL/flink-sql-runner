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
import com.datasqrl.flinkrunner.stdlib.cel.PolicyEvaluator.PolicyResult;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Compiling, caching and evaluating policies in {@link PolicyEvaluator}. */
class PolicyEvaluatorTest {

  /** The variables of a reading: the input row has the policy at index 0, so they start at 1. */
  private static final List<PolicyVariable> READING_VARIABLES =
      List.of(
          new PolicyVariable("device", 1, DataTypes.STRING().notNull().getLogicalType()),
          new PolicyVariable("temp", 2, DataTypes.INT().getLogicalType()),
          new PolicyVariable("status", 3, DataTypes.STRING().getLogicalType()),
          new PolicyVariable("amount", 4, DataTypes.DOUBLE().notNull().getLogicalType()),
          new PolicyVariable("tags", 5, DataTypes.ARRAY(DataTypes.STRING()).getLogicalType()),
          new PolicyVariable(
              "address",
              6,
              DataTypes.ROW(DataTypes.FIELD("city", DataTypes.STRING())).getLogicalType()),
          new PolicyVariable(
              "event_time", 7, DataTypes.TIMESTAMP_LTZ(3).notNull().getLogicalType()),
          new PolicyVariable("installed_on", 8, DataTypes.DATE().getLogicalType()),
          new PolicyVariable(
              "wait_time",
              9,
              DataTypes.INTERVAL(DataTypes.DAY(), DataTypes.SECOND(3)).getLogicalType()));

  /** The column at index 10 is a TIME, which has no CEL type. */
  private static final Map<String, String> UNSUPPORTED_COLUMN_TYPES = Map.of("opens_at", "TIME(0)");

  private PolicyEvaluator policyEvaluator;

  @BeforeEach
  void setUp() {
    policyEvaluator = new PolicyEvaluator(READING_VARIABLES, UNSUPPORTED_COLUMN_TYPES);
  }

  /** A reading of device d1. The policy column (index 0) is not read by the evaluator. */
  private static Row reading(Integer temp, String status) {
    return Row.of(
        null,
        "d1",
        temp,
        status,
        150.5,
        new String[] {"lab", "eu"},
        Row.of("Berlin"),
        Instant.parse("2026-01-01T12:00:00Z"),
        LocalDate.parse("2025-05-01"),
        Duration.ofHours(2),
        LocalTime.parse("08:30"));
  }

  private PolicyResult evaluate(String policy, Row input) {
    return policyEvaluator.evaluate(policy, input);
  }

  @ParameterizedTest(name = "{0} -> {1}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          temp > 80 && status == "ACTIVE"                         | true
          temp > 95                                               | false
          device == "d1"                                          | true
          amount >= 100                                           | true
          amount > 100.5 && amount < 200                          | true
          "eu" in tags                                            | true
          tags.exists(tag, tag.startsWith("la"))                  | true
          address.city == "Berlin"                                | true
          event_time > timestamp("2026-01-01T00:00:00Z")          | true
          event_time - duration("1h") > timestamp("2026-01-01T10:30:00Z") | true
          status in ["OFF", "ERROR"]                              | false
          installed_on == timestamp("2025-05-01T00:00:00Z")       | true
          installed_on < event_time - duration("24h")             | true
          wait_time > duration("1h30m")                           | true
          event_time + wait_time > timestamp("2026-01-01T13:00:00Z") | true
          """)
  void givenValidPolicy_whenEvaluated_thenMatchedIsThePolicyResult(
      String policy, boolean expectedMatched) {
    assertThat(evaluate(policy, reading(90, "ACTIVE")))
        .isEqualTo(new PolicyResult(expectedMatched, null));
  }

  @Test
  void givenNullColumn_whenPolicyTestsForNull_thenPolicyMatches() {
    assertThat(evaluate("temp == null", reading(null, "ACTIVE")))
        .isEqualTo(new PolicyResult(true, null));
    assertThat(evaluate("temp != null && temp > 80", reading(null, "ACTIVE")))
        .isEqualTo(new PolicyResult(false, null));
  }

  @Test
  void givenNullColumn_whenPolicyComparesItWithoutNullCheck_thenErrorIsReported() {
    var policyResult = evaluate("temp > 80", reading(null, "ACTIVE"));

    assertThat(policyResult.matched()).isNull();
    assertThat(policyResult.error()).contains("No matching overload for function '_>_'");
  }

  @Test
  void givenNullPolicy_whenEvaluated_thenMatchedAndErrorAreNull() {
    assertThat(evaluate(null, reading(90, "ACTIVE"))).isEqualTo(PolicyResult.NO_POLICY);
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          unknown column        | tmp > 80                | undeclared reference to 'tmp'
          wrong type            | temp > "abc"            | found no matching overload for '_>_' applied to '(wrapper(int), string)'
          not a boolean         | temp + 1                | expected type 'bool' but found 'int'
          syntax error          | temp >                  | mismatched input '<EOF>'
          no clock              | now() > event_time      | undeclared reference to 'now'
          """)
  void givenInvalidPolicy_whenEvaluated_thenCompileErrorIsReported(
      String name, String policy, String expectedError) {
    var policyResult = evaluate(policy, reading(90, "ACTIVE"));

    assertThat(policyResult.matched()).isNull();
    assertThat(policyResult.error()).contains(expectedError);
  }

  @Test
  void givenColumnWithoutCelType_whenPolicyReadsIt_thenErrorNamesTheColumnType() {
    var policyResult = evaluate("opens_at == null", reading(90, "ACTIVE"));

    assertThat(policyResult.matched()).isNull();
    assertThat(policyResult.error())
        .startsWith(
            "Column 'opens_at' has the type TIME(0), which a CEL policy cannot read. Convert it in"
                + " SQL before cel_evaluate, for example to a STRING.\n")
        .contains("undeclared reference to 'opens_at'");
  }

  @Test
  void givenUnknownName_whenPolicyReadsIt_thenErrorIsTheCelError() {
    var policyResult = evaluate("missing_column == null", reading(90, "ACTIVE"));

    assertThat(policyResult.error())
        .startsWith("ERROR: <input>:1:1: undeclared reference to 'missing_column'");
  }

  @Test
  void givenDynColumn_whenPolicyReturnsNoBoolean_thenErrorIsReported() {
    var policyResult = evaluate("address.city", reading(90, "ACTIVE"));

    assertThat(policyResult.matched()).isNull();
    assertThat(policyResult.error())
        .isEqualTo("The policy returned String, but it must return a boolean.");
  }

  @Test
  void givenSamePolicyTwice_whenCompiled_thenTheCachedCompilationIsReused() {
    var validPolicy = "temp > 80";
    var invalidPolicy = "tmp > 80";

    assertThat(policyEvaluator.compiledPolicy(validPolicy))
        .isSameAs(policyEvaluator.compiledPolicy(validPolicy));
    assertThat(policyEvaluator.compiledPolicy(invalidPolicy))
        .as("a compile error is cached too, so a bad policy does not compile again for each row")
        .isSameAs(policyEvaluator.compiledPolicy(invalidPolicy));
  }

  @Test
  void givenMorePoliciesThanTheCacheHolds_whenCompiled_thenTheLeastRecentlyUsedIsEvicted() {
    var firstPolicy = "temp > 0";
    var firstCompilation = policyEvaluator.compiledPolicy(firstPolicy);
    for (var threshold = 1; threshold <= PolicyEvaluator.COMPILED_POLICY_CACHE_SIZE; threshold++) {
      policyEvaluator.compiledPolicy("temp > " + threshold);
    }

    assertThat(policyEvaluator.compiledPolicy(firstPolicy)).isNotSameAs(firstCompilation);
  }
}
