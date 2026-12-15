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

import com.google.protobuf.ByteString;
import com.google.protobuf.NullValue;
import com.google.protobuf.Timestamp;
import dev.cel.common.types.CelType;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.NullableType;
import dev.cel.common.types.SimpleType;
import dev.cel.common.types.StructType;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** The Flink-to-CEL type and value mapping of {@link CelTypeMapping}. */
class CelTypeMappingTest {

  private static LogicalType notNull(DataType dataType) {
    return dataType.notNull().getLogicalType();
  }

  private static LogicalType nullable(DataType dataType) {
    return dataType.nullable().getLogicalType();
  }

  static Stream<Arguments> notNullTypes() {
    return Stream.of(
        Arguments.of(DataTypes.CHAR(3), SimpleType.STRING),
        Arguments.of(DataTypes.STRING(), SimpleType.STRING),
        Arguments.of(DataTypes.BOOLEAN(), SimpleType.BOOL),
        Arguments.of(DataTypes.TINYINT(), SimpleType.INT),
        Arguments.of(DataTypes.SMALLINT(), SimpleType.INT),
        Arguments.of(DataTypes.INT(), SimpleType.INT),
        Arguments.of(DataTypes.BIGINT(), SimpleType.INT),
        Arguments.of(DataTypes.FLOAT(), SimpleType.DOUBLE),
        Arguments.of(DataTypes.DOUBLE(), SimpleType.DOUBLE),
        Arguments.of(DataTypes.DECIMAL(12, 2), SimpleType.DOUBLE),
        Arguments.of(DataTypes.BYTES(), SimpleType.BYTES),
        Arguments.of(DataTypes.TIMESTAMP(3), SimpleType.TIMESTAMP),
        Arguments.of(DataTypes.TIMESTAMP_LTZ(3), SimpleType.TIMESTAMP),
        Arguments.of(DataTypes.DATE(), SimpleType.TIMESTAMP),
        Arguments.of(DataTypes.INTERVAL(DataTypes.DAY(), DataTypes.SECOND(3)), SimpleType.DURATION),
        Arguments.of(
            DataTypes.ARRAY(DataTypes.STRING().notNull()), ListType.create(SimpleType.STRING)),
        Arguments.of(
            DataTypes.MAP(DataTypes.STRING().notNull(), DataTypes.INT().notNull()),
            MapType.create(SimpleType.STRING, SimpleType.INT)),
        Arguments.of(
            DataTypes.ROW(DataTypes.FIELD("my-city", DataTypes.STRING())),
            MapType.create(SimpleType.STRING, SimpleType.DYN)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("notNullTypes")
  void givenNotNullType_whenMapped_thenCelTypeIsThePlainType(DataType flinkType, CelType celType) {
    assertThat(CelTypeMapping.celType(notNull(flinkType))).contains(celType);
  }

  @Test
  void givenNullableScalar_whenMapped_thenCelTypeIsTheWrapperType() {
    assertThat(CelTypeMapping.celType(nullable(DataTypes.INT())))
        .contains(NullableType.create(SimpleType.INT));
    assertThat(CelTypeMapping.celType(nullable(DataTypes.STRING())))
        .contains(NullableType.create(SimpleType.STRING));
    assertThat(CelTypeMapping.celType(nullable(DataTypes.TIMESTAMP_LTZ(3))))
        .contains(NullableType.create(SimpleType.TIMESTAMP));
  }

  @Test
  void givenNullableArrayMapOrRowWithoutIdentifierFields_whenMapped_thenCelTypeIsDyn() {
    assertThat(CelTypeMapping.celType(nullable(DataTypes.ARRAY(DataTypes.STRING()))))
        .contains(SimpleType.DYN);
    assertThat(CelTypeMapping.celType(nullable(DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()))))
        .contains(SimpleType.DYN);
    assertThat(
            CelTypeMapping.celType(
                nullable(DataTypes.ROW(DataTypes.FIELD("my-city", DataTypes.STRING())))))
        .contains(SimpleType.DYN);
  }

  /** The struct of a ROW has the field types, and leaves out the fields without a CEL type. */
  @Test
  void givenRow_whenMapped_thenCelTypeIsAStructWithTypedFields() {
    var addressType =
        DataTypes.ROW(
            DataTypes.FIELD("city", DataTypes.STRING()),
            DataTypes.FIELD("floor", DataTypes.INT().notNull()),
            DataTypes.FIELD("opens_at", DataTypes.TIME()));

    for (var flinkType : List.of(notNull(addressType), nullable(addressType))) {
      var celType = CelTypeMapping.celType(flinkType).orElseThrow();

      assertThat(celType).isInstanceOf(StructType.class);
      var structType = (StructType) celType;
      assertThat(structType.name())
          .isEqualTo("ROW<`city` STRING, `floor` INT NOT NULL, `opens_at` TIME(0)>");
      assertThat(structType.fieldNames()).containsExactly("city", "floor");
      assertThat(structType.findField("city").orElseThrow().type())
          .isEqualTo(NullableType.create(SimpleType.STRING));
      assertThat(structType.findField("floor").orElseThrow().type()).isEqualTo(SimpleType.INT);
    }
  }

  @Test
  void givenStructsInsideListsAndStructs_whenProvided_thenTheProviderFindsEachStruct() {
    var stopType = DataTypes.ROW(DataTypes.FIELD("city", DataTypes.STRING()));
    var routeType =
        notNull(
            DataTypes.ROW(
                DataTypes.FIELD("stops", DataTypes.ARRAY(stopType)),
                DataTypes.FIELD("origin", stopType)));

    var typeProvider =
        CelTypeMapping.structTypeProvider(
            List.of(CelTypeMapping.celType(routeType).orElseThrow(), SimpleType.INT));

    assertThat(typeProvider.types()).hasSize(2);
    assertThat(typeProvider.findType("ROW<`city` STRING>")).isPresent();
    assertThat(typeProvider.findType(routeType.copy(true).asSummaryString())).isPresent();
  }

  @Test
  void givenArrayWithNullableElements_whenMapped_thenElementTypeIsTheWrapperType() {
    assertThat(CelTypeMapping.celType(notNull(DataTypes.ARRAY(DataTypes.INT().nullable()))))
        .contains(ListType.create(NullableType.create(SimpleType.INT)));
  }

  @Test
  void givenTypeWithoutCelEquivalent_whenMapped_thenCelTypeIsEmpty() {
    assertThat(CelTypeMapping.celType(notNull(DataTypes.TIME()))).isEmpty();
    assertThat(
            CelTypeMapping.celType(
                notNull(DataTypes.INTERVAL(DataTypes.YEAR(), DataTypes.MONTH()))))
        .as("a CEL duration has no months")
        .isEmpty();
    assertThat(CelTypeMapping.celType(notNull(DataTypes.ARRAY(DataTypes.TIME().notNull()))))
        .isEmpty();
    assertThat(
            CelTypeMapping.celType(
                notNull(DataTypes.MAP(DataTypes.DOUBLE().notNull(), DataTypes.STRING()))))
        .isEmpty();
  }

  @Test
  void givenNull_whenConverted_thenValueIsTheCelNull() {
    assertThat(CelTypeMapping.celValue(null, nullable(DataTypes.INT())))
        .isEqualTo(NullValue.NULL_VALUE);
  }

  @Test
  void givenScalars_whenConverted_thenValuesHaveTheCelJavaTypes() {
    assertThat(CelTypeMapping.celValue("abc", notNull(DataTypes.STRING()))).isEqualTo("abc");
    assertThat(CelTypeMapping.celValue(true, notNull(DataTypes.BOOLEAN()))).isEqualTo(true);
    assertThat(CelTypeMapping.celValue((byte) 1, notNull(DataTypes.TINYINT()))).isEqualTo(1L);
    assertThat(CelTypeMapping.celValue((short) 2, notNull(DataTypes.SMALLINT()))).isEqualTo(2L);
    assertThat(CelTypeMapping.celValue(3, notNull(DataTypes.INT()))).isEqualTo(3L);
    assertThat(CelTypeMapping.celValue(4L, notNull(DataTypes.BIGINT()))).isEqualTo(4L);
    assertThat(CelTypeMapping.celValue(1.5f, notNull(DataTypes.FLOAT()))).isEqualTo(1.5);
    assertThat(CelTypeMapping.celValue(2.5, notNull(DataTypes.DOUBLE()))).isEqualTo(2.5);
    assertThat(CelTypeMapping.celValue(new BigDecimal("12.25"), notNull(DataTypes.DECIMAL(12, 2))))
        .isEqualTo(12.25);
    assertThat(CelTypeMapping.celValue(new byte[] {'a', 'b'}, notNull(DataTypes.BYTES())))
        .isEqualTo(ByteString.copyFromUtf8("ab"));
  }

  @Test
  void givenTimestamps_whenConverted_thenValuesAreProtobufTimestampsInUtc() {
    var expected = Timestamp.newBuilder().setSeconds(1767225600L).setNanos(5_000_000).build();
    assertThat(
            CelTypeMapping.celValue(
                Instant.parse("2026-01-01T00:00:00.005Z"), notNull(DataTypes.TIMESTAMP_LTZ(3))))
        .isEqualTo(expected);
    assertThat(
            CelTypeMapping.celValue(
                LocalDateTime.parse("2026-01-01T00:00:00.005"), notNull(DataTypes.TIMESTAMP(3))))
        .isEqualTo(expected);
  }

  @Test
  void givenDate_whenConverted_thenValueIsATimestampAtMidnightUtc() {
    var midnightUtc = Timestamp.newBuilder().setSeconds(1746057600L).build();

    assertThat(CelTypeMapping.celValue(LocalDate.parse("2025-05-01"), notNull(DataTypes.DATE())))
        .isEqualTo(midnightUtc);
  }

  @Test
  void givenDayTimeInterval_whenConverted_thenValueIsAProtobufDuration() {
    var twoHoursAndAHalfSecond =
        com.google.protobuf.Duration.newBuilder().setSeconds(7200L).setNanos(500_000_000).build();

    assertThat(
            CelTypeMapping.celValue(
                Duration.ofHours(2).plusMillis(500),
                notNull(DataTypes.INTERVAL(DataTypes.DAY(), DataTypes.SECOND(3)))))
        .isEqualTo(twoHoursAndAHalfSecond);
  }

  @Test
  void givenNegativeIntervalWithFractionalSecond_whenConverted_thenBothFieldsAreNegative() {
    var minusOneAndAHalfSecond =
        com.google.protobuf.Duration.newBuilder().setSeconds(-1L).setNanos(-500_000_000).build();

    assertThat(
            CelTypeMapping.celValue(
                Duration.ofMillis(-1500),
                notNull(DataTypes.INTERVAL(DataTypes.DAY(), DataTypes.SECOND(3)))))
        .isEqualTo(minusOneAndAHalfSecond);
  }

  @Test
  void givenNestedArrayMapAndRow_whenConverted_thenValuesAreCelListsAndMaps() {
    var rowType =
        DataTypes.ROW(
            DataTypes.FIELD("city", DataTypes.STRING()),
            DataTypes.FIELD("zip", DataTypes.INT()),
            DataTypes.FIELD("opens_at", DataTypes.TIME()),
            DataTypes.FIELD("tags", DataTypes.ARRAY(DataTypes.STRING())));

    assertThat(
            CelTypeMapping.celValue(
                new Integer[] {1, null}, notNull(DataTypes.ARRAY(DataTypes.INT().nullable()))))
        .isEqualTo(Arrays.asList(1L, NullValue.NULL_VALUE));
    assertThat(
            CelTypeMapping.celValue(
                Map.of(7, "seven"),
                notNull(DataTypes.MAP(DataTypes.INT().notNull(), DataTypes.STRING()))))
        .isEqualTo(Map.of(7L, "seven"));
    var rowValue =
        (RowValue)
            CelTypeMapping.celValue(
                Row.of("Berlin", null, null, new String[] {"capital"}), notNull(rowType));
    var expectedFields = new java.util.HashMap<String, Object>();
    expectedFields.put("city", "Berlin");
    expectedFields.put("zip", null);
    expectedFields.put("tags", List.of("capital"));
    assertThat(rowValue.celFields())
        .as("a ROW becomes a struct by field name, without the TIME field that CEL cannot hold")
        .isEqualTo(expectedFields);
  }
}
