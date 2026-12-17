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
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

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

  private static final LogicalType BOOLEAN_OUTPUT = DataTypes.BOOLEAN().getLogicalType();

  private PolicyEvaluator policyEvaluator;

  @BeforeEach
  void setUp() {
    policyEvaluator =
        new PolicyEvaluator(READING_VARIABLES, UNSUPPORTED_COLUMN_TYPES, BOOLEAN_OUTPUT);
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
          tags.exists_one(tag, tag.size() == 2)                   | true
          tags.existsOne(tag, tag.size() > 1)                     | false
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

    assertThat(policyResult.output()).isNull();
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

    assertThat(policyResult.output()).isNull();
    assertThat(policyResult.error()).contains(expectedError);
  }

  @Test
  void givenColumnWithoutCelType_whenPolicyReadsIt_thenErrorNamesTheColumnType() {
    var policyResult = evaluate("opens_at == null", reading(90, "ACTIVE"));

    assertThat(policyResult.output()).isNull();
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
    var policyResult = evaluate("tags[0]", reading(90, "ACTIVE"));

    assertThat(policyResult.output()).isNull();
    assertThat(policyResult.error())
        .isEqualTo("The policy returned a string, but the output type is BOOLEAN.");
  }

  /** A ROW column is a struct, so CEL checks its fields when the policy compiles. */
  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          unknown field         | address.ctiy == "Berlin" | undefined field 'ctiy'
          wrong field type      | address.city > 5         | found no matching overload for '_>_' applied to '(wrapper(string), int)'
          field is no boolean   | address.city             | expected type 'bool' but found 'wrapper(string)'
          """)
  void givenRowColumn_whenPolicyMisusesAField_thenCompileErrorIsReported(
      String name, String policy, String expectedError) {
    var policyResult = evaluate(policy, reading(90, "ACTIVE"));

    assertThat(policyResult.output()).isNull();
    assertThat(policyResult.error()).contains(expectedError);
  }

  /**
   * A nullable ARRAY is a CEL dyn and a nullable ROW is a struct. A policy can test both with
   * {@code == null}.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          address == null                                 | true
          address != null && address.city == "Berlin"    | false
          tags == null                                    | true
          tags != null && tags.exists(tag, tag == "lab") | false
          """)
  void givenNullArrayAndRow_whenPolicyTestsThemForNull_thenItEvaluates(
      String policy, boolean expectedMatched) {
    var readingWithoutTagsAndAddress = reading(90, "ACTIVE");
    readingWithoutTagsAndAddress.setField(5, null);
    readingWithoutTagsAndAddress.setField(6, null);

    assertThat(evaluate(policy, readingWithoutTagsAndAddress))
        .isEqualTo(PolicyResult.of(expectedMatched));
  }

  /** A ROW inside an ARRAY is a struct too, so CEL also checks the fields of each element. */
  @Test
  void givenArrayOfRows_whenPolicyReadsTheElementFields_thenTheFieldsAreChecked() {
    var stops =
        new PolicyVariable(
            "stops",
            0,
            DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD("city", DataTypes.STRING())))
                .notNull()
                .getLogicalType());
    var stopsEvaluator = new PolicyEvaluator(List.of(stops), Map.of(), BOOLEAN_OUTPUT);
    var route = Row.of((Object) new Row[] {Row.of("Hamburg"), Row.of("Berlin")});

    assertThat(stopsEvaluator.evaluate("stops.exists(stop, stop.city == \"Berlin\")", route))
        .isEqualTo(PolicyResult.of(true));
    assertThat(
            stopsEvaluator.evaluate("stops.exists(stop, stop.ctiy == \"Berlin\")", route).error())
        .contains("undefined field 'ctiy'");
  }

  @Test
  void givenNestedMacrosAboveTheIterationLimit_whenEvaluated_thenErrorIsReported() {
    // Six nested macros over ten elements each run 10^6 iterations, ten times the limit.
    var millionIterations = "true";
    for (var loopVariable : List.of("a", "b", "c", "d", "e", "f")) {
      millionIterations =
          "[0, 1, 2, 3, 4, 5, 6, 7, 8, 9].all(%s, %s)".formatted(loopVariable, millionIterations);
    }

    var policyResult = evaluate(millionIterations, reading(90, "ACTIVE"));

    assertThat(policyResult.output()).isNull();
    assertThat(policyResult.error())
        .contains("Iteration budget exceeded: " + PolicyEvaluator.MAX_COMPREHENSION_ITERATIONS);
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          wait_time < duration("0s")              | true
          wait_time > duration("-2s")             | true
          string(wait_time) == "-1.500s"          | true
          """)
  void givenNegativeIntervalWithFractionalSecond_whenPolicyReadsIt_thenItEvaluates(
      String policy, boolean expectedMatched) {
    var earlyReading = reading(90, "ACTIVE");
    earlyReading.setField(9, Duration.ofMillis(-1500));

    assertThat(evaluate(policy, earlyReading)).isEqualTo(PolicyResult.of(expectedMatched));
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

  private static PolicyResult evaluate(String outputType, String policy) {
    return evaluateOutputType(outputType, policy, reading(90, "ACTIVE"));
  }

  private static PolicyResult evaluateOutputType(String outputType, String policy, Row input) {
    var outputTypeEvaluator =
        new PolicyEvaluator(
            READING_VARIABLES,
            UNSUPPORTED_COLUMN_TYPES,
            CelEvaluatePlan.parseOutputType(outputType, "test"));
    return outputTypeEvaluator.evaluate(policy, input);
  }

  static Stream<Arguments> outputTypes() {
    return Stream.of(
        Arguments.of("STRING", "temp > 80 ? \"too hot\" : \"ok\"", "too hot"),
        Arguments.of("BIGINT", "temp * 2", 180L),
        Arguments.of("INT", "temp * 2", 180),
        Arguments.of("DOUBLE", "amount * 2.0", 301.0),
        Arguments.of("DECIMAL(10, 2)", "amount / 3.0", new BigDecimal("50.17")),
        Arguments.of("BYTES", "b\"ab\"", new byte[] {'a', 'b'}),
        Arguments.of(
            "TIMESTAMP_LTZ(3)",
            "event_time + duration(\"1h\")",
            Instant.parse("2026-01-01T13:00:00Z")),
        Arguments.of(
            "TIMESTAMP(3)",
            "event_time + duration(\"1h\")",
            LocalDateTime.parse("2026-01-01T13:00:00")),
        Arguments.of("INTERVAL DAY TO SECOND(3)", "duration(\"-1.5s\")", Duration.ofMillis(-1500)),
        Arguments.of("FLOAT", "amount * 2.0", 301.0f),
        Arguments.of(
            "TIMESTAMP(3)",
            "timestamp(\"2026-01-01T00:00:00.123456789Z\")",
            LocalDateTime.parse("2026-01-01T00:00:00.123")),
        Arguments.of(
            "TIMESTAMP_LTZ(0)",
            "timestamp(\"2026-01-01T00:00:00.9Z\")",
            Instant.parse("2026-01-01T00:00:00Z")),
        Arguments.of("INTERVAL DAY TO SECOND(0)", "duration(\"-1.5s\")", Duration.ofSeconds(-1)),
        Arguments.of("ARRAY<STRING>", "tags.filter(tag, tag != \"eu\")", new String[] {"lab"}),
        Arguments.of("ARRAY<INT>", "[temp, 1]", new Integer[] {90, 1}),
        Arguments.of(
            "MAP<STRING, STRING>",
            "temp > 80 ? {\"msg\": \"too hot\", \"severity\": \"high\"} : {}",
            Map.of("msg", "too hot", "severity", "high")),
        Arguments.of("MAP<STRING, INT>", "{\"temp\": temp}", Map.of("temp", 90)));
  }

  @ParameterizedTest(name = "{0}: {1}")
  @MethodSource("outputTypes")
  void givenOutputType_whenPolicyReturnsThatType_thenOutputIsTheFlinkValue(
      String outputType, String policy, Object expectedOutput) {
    var policyResult = evaluate(outputType, policy);

    assertThat(policyResult.error()).isNull();
    assertThat(policyResult.output()).isEqualTo(expectedOutput);
  }

  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          STRING              | temp > 80                        | expected type 'string' but found 'bool'
          STRING              | null                             | expected type 'string' but found 'null'
          MAP<STRING, STRING> | {"msg": temp}                    | expected type 'map(string, wrapper(string))' but found 'map(string, wrapper(int))'
          INT                 | temp * 100000000                 | The policy returned 9000000000, which is out of range for the output type INT.
          FLOAT               | 1e300                            | The policy returned 1.0E300, which is out of range for the output type FLOAT.
          ARRAY<INT>          | [temp, "x"]                      | The policy returned a string, but the output type is INT.
          STRING              | tags[0] == "lab" ? tags : "none" | The policy returned a list, but the output type is STRING.
          """)
  void givenOutputType_whenPolicyReturnsAnotherType_thenErrorIsReported(
      String outputType, String policy, String expectedError) {
    var policyResult = evaluate(outputType, policy);

    assertThat(policyResult.output()).isNull();
    assertThat(policyResult.error()).contains(expectedError);
  }

  /** A NULL output without an error means "no policy", so a null result is an error. */
  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          BOOLEAN | tags[0] | The policy returned null, but the output type is BOOLEAN.
          STRING  | tags[0] | The policy returned null, but the output type is STRING.
          """)
  void givenNullFromAColumn_whenItIsThePolicyResult_thenErrorIsReported(
      String outputType, String policy, String expectedError) {
    var readingWithNullTag = reading(90, "ACTIVE");
    readingWithNullTag.setField(5, new String[] {null});

    var policyResult = evaluateOutputType(outputType, policy, readingWithNullTag);

    assertThat(policyResult).isEqualTo(PolicyResult.failed(expectedError));
  }

  @Test
  void givenNullElement_whenThePolicyReturnsTheArray_thenTheNullElementIsKept() {
    var readingWithNullTag = reading(90, "ACTIVE");
    readingWithNullTag.setField(5, new String[] {null});

    var policyResult = evaluateOutputType("ARRAY<STRING>", "tags", readingWithNullTag);

    assertThat(policyResult.error()).isNull();
    assertThat(policyResult.output()).isEqualTo(new String[] {null});
  }

  /** An exception that the evaluator does not expect gives an error row, not a failed job. */
  @Test
  void givenValueOfTheWrongJavaClass_whenEvaluated_thenErrorIsReported() {
    var readingWithTextTemperature = reading(90, "ACTIVE");
    readingWithTextTemperature.setField(2, "hot");

    var policyResult = evaluate("temp > 80", readingWithTextTemperature);

    assertThat(policyResult.output()).isNull();
    assertThat(policyResult.error()).startsWith("Internal error: java.lang.ClassCastException");
  }

  /**
   * A ROW value is a struct, so {@code has()} is false for a NULL field, as for a protobuf message.
   * A NULL field still reads as null, so {@code == null} works too.
   */
  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          Berlin  | has(address.city)                                  | true
          Berlin  | has(address.city) && address.city.startsWith("B")  | true
          NULL    | has(address.city)                                  | false
          NULL    | has(address.city) && address.city.startsWith("B")  | false
          NULL    | address.city == null                               | true
          NULL    | address.city != null && address.city.startsWith("B") | false
          """)
  void givenRowField_whenPolicyTestsItWithHasOrNull_thenTheResultFollowsTheFieldValue(
      String city, String policy, boolean expectedOutput) {
    var reading = reading(90, "ACTIVE");
    reading.setField(6, Row.of(city.equals("NULL") ? null : city));

    assertThat(evaluate(policy, reading)).isEqualTo(PolicyResult.of(expectedOutput));
  }

  @Test
  void givenArrayOfRowsWithANullField_whenPolicyUsesHas_thenTheNullFieldIsNotSet() {
    var stops =
        new PolicyVariable(
            "stops",
            0,
            DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD("city", DataTypes.STRING())))
                .notNull()
                .getLogicalType());
    var stopsEvaluator = new PolicyEvaluator(List.of(stops), Map.of(), BOOLEAN_OUTPUT);
    var route = Row.of((Object) new Row[] {Row.of((Object) null), Row.of("Berlin")});

    assertThat(stopsEvaluator.evaluate("stops.filter(stop, has(stop.city)).size() == 1", route))
        .isEqualTo(PolicyResult.of(true));
  }

  /**
   * {@code has()} on a ROW field is true when the field is not NULL. Unlike proto3, a zero, an
   * empty string and an empty array count as set, because they are real values in SQL.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          has(item.zip)                                | true
          has(item.name)                               | true
          has(item.tags)                               | true
          has(item.detail)                             | false
          has(item.detail) && has(item.detail.a)       | false
          item.detail == null                          | true
          """)
  void givenRowWithZeroEmptyAndNullFields_whenPolicyUsesHas_thenOnlyNullIsNotSet(
      String policy, boolean expectedOutput) {
    var item =
        new PolicyVariable(
            "item",
            0,
            DataTypes.ROW(
                    DataTypes.FIELD("zip", DataTypes.INT().notNull()),
                    DataTypes.FIELD("name", DataTypes.STRING()),
                    DataTypes.FIELD("tags", DataTypes.ARRAY(DataTypes.STRING())),
                    DataTypes.FIELD("detail", DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT()))))
                .notNull()
                .getLogicalType());
    var itemEvaluator = new PolicyEvaluator(List.of(item), Map.of(), BOOLEAN_OUTPUT);
    var itemWithZeroEmptyAndNullFields = Row.of(Row.of(0, "", new String[0], null));

    assertThat(itemEvaluator.evaluate(policy, itemWithZeroEmptyAndNullFields))
        .isEqualTo(PolicyResult.of(expectedOutput));
  }

  /** A NULL ROW field has no fields, so reading a field of it is an error, as for a null value. */
  @Test
  void givenNullNestedRow_whenPolicyReadsItsFieldWithoutAGuard_thenErrorIsReported() {
    var item =
        new PolicyVariable(
            "item",
            0,
            DataTypes.ROW(
                    DataTypes.FIELD("detail", DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT()))))
                .notNull()
                .getLogicalType());
    var itemEvaluator = new PolicyEvaluator(List.of(item), Map.of(), BOOLEAN_OUTPUT);

    var policyResult = itemEvaluator.evaluate("has(item.detail.a)", Row.of(Row.of((Object) null)));

    assertThat(policyResult.output()).isNull();
    assertThat(policyResult.error()).contains("Error resolving field 'a'");
  }
}
