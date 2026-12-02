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

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.concurrent.TimeUnit;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class DuckDbValueConverterTest {

  private static DuckDbDatabase database;

  @BeforeAll
  static void open() throws Exception {
    database = DuckDbDatabase.open(TestDuckDbConfig.defaults(), null, null);
  }

  @AfterAll
  static void close() {
    database.close();
  }

  @Test
  void givenScalarValues_whenRead_thenConvertedToFlinkTypes() throws Exception {
    assertThat(read("TRUE", DataTypes.BOOLEAN())).isEqualTo(true);
    assertThat(read("-7::TINYINT", DataTypes.TINYINT())).isEqualTo((byte) -7);
    assertThat(read("300::SMALLINT", DataTypes.SMALLINT())).isEqualTo((short) 300);
    assertThat(read("42", DataTypes.INT())).isEqualTo(42);
    assertThat(read("42", DataTypes.BIGINT())).isEqualTo(42L);
    assertThat(read("9000000000::UBIGINT", DataTypes.BIGINT())).isEqualTo(9_000_000_000L);
    assertThat(read("12::HUGEINT", DataTypes.BIGINT())).isEqualTo(12L);
    assertThat(read("1.5::FLOAT", DataTypes.FLOAT())).isEqualTo(1.5f);
    assertThat(read("2.25::DOUBLE", DataTypes.DOUBLE())).isEqualTo(2.25);
    assertThat(read("1.25::DECIMAL(10,2)", DataTypes.DOUBLE())).isEqualTo(1.25);
    assertThat(read("1.255::DECIMAL(10,3)", DataTypes.DECIMAL(10, 2)))
        .isEqualTo(DecimalData.fromBigDecimal(new BigDecimal("1.26"), 10, 2));
    assertThat(read("'abc'", DataTypes.STRING())).isEqualTo(StringData.fromString("abc"));
    assertThat(read("'abc'::BLOB", DataTypes.BYTES())).isEqualTo("abc".getBytes());
  }

  @Test
  void givenAnyValue_whenReadAsString_thenDuckDbTextIsReturned() throws Exception {
    assertThat(read("[1, 2, NULL]", DataTypes.STRING())).hasToString("[1, 2, NULL]");
    assertThat(read("{'x': 1}", DataTypes.STRING())).hasToString("{'x': 1}");
    assertThat(read("TIMESTAMP '2024-01-02 03:04:05'", DataTypes.STRING()))
        .hasToString("2024-01-02 03:04:05.0");
    assertThat(read("'5e3c1e2a-6d8e-4b8e-9d55-4a3a3b1f0c11'::UUID", DataTypes.STRING()))
        .hasToString("5e3c1e2a-6d8e-4b8e-9d55-4a3a3b1f0c11");
  }

  @Test
  void givenTemporalValues_whenRead_thenConvertedToFlinkTypes() throws Exception {
    assertThat(read("DATE '2024-02-03'", DataTypes.DATE()))
        .isEqualTo((int) LocalDate.of(2024, 2, 3).toEpochDay());
    assertThat(read("TIME '01:02:03.456'", DataTypes.TIME(3)))
        .isEqualTo((int) (LocalTime.of(1, 2, 3, 456_000_000).toNanoOfDay() / 1_000_000));
    assertThat(read("TIMESTAMP '2024-01-02 03:04:05.123'", DataTypes.TIMESTAMP(3)))
        .isEqualTo(
            TimestampData.fromLocalDateTime(LocalDateTime.of(2024, 1, 2, 3, 4, 5, 123_000_000)));
    // A naive timestamp is UTC for a TIMESTAMP_LTZ column, whatever the JVM time zone.
    assertThat(read("TIMESTAMP '2024-01-02 03:04:05'", DataTypes.TIMESTAMP_LTZ(3)))
        .isEqualTo(TimestampData.fromInstant(Instant.parse("2024-01-02T03:04:05Z")));
    assertThat(read("TIMESTAMPTZ '2024-01-02 03:04:05+02'", DataTypes.TIMESTAMP_LTZ(3)))
        .isEqualTo(TimestampData.fromInstant(Instant.parse("2024-01-02T01:04:05Z")));
    assertThat(read("TIMESTAMPTZ '2024-01-02 03:04:05+02'", DataTypes.TIMESTAMP(3)))
        .isEqualTo(TimestampData.fromLocalDateTime(LocalDateTime.of(2024, 1, 2, 1, 4, 5)));
  }

  @Test
  void givenNestedValues_whenRead_thenConvertedToFlinkTypes() throws Exception {
    var array = (ArrayData) read("[1, 2, NULL]", DataTypes.ARRAY(DataTypes.BIGINT()));
    assertThat(array.size()).isEqualTo(3);
    assertThat(array.getLong(1)).isEqualTo(2L);
    assertThat(array.isNullAt(2)).isTrue();

    var map =
        (MapData)
            read("MAP {'a': 1, 'b': NULL}", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()));
    assertThat(map.size()).isEqualTo(2);
    assertThat(map.keyArray().getString(0)).hasToString("a");
    assertThat(map.valueArray().getInt(0)).isEqualTo(1);
    assertThat(map.valueArray().isNullAt(1)).isTrue();

    var row =
        (RowData)
            read(
                "{'Name': 'n', 'at': TIMESTAMP '2024-01-01 00:00:00', 'tags': ['t']}",
                DataTypes.ROW(
                    DataTypes.FIELD("tags", DataTypes.ARRAY(DataTypes.STRING())),
                    DataTypes.FIELD("name", DataTypes.STRING()),
                    DataTypes.FIELD("at", DataTypes.TIMESTAMP(3)),
                    DataTypes.FIELD("missing", DataTypes.INT())));
    assertThat(row.getArray(0).getString(0)).hasToString("t");
    assertThat(row.getString(1)).hasToString("n");
    assertThat(row.getTimestamp(2, 3))
        .isEqualTo(TimestampData.fromLocalDateTime(LocalDateTime.of(2024, 1, 1, 0, 0)));
    assertThat(row.isNullAt(3)).isTrue();

    var listOfStructs =
        (ArrayData)
            read(
                "[{'k': 1}, NULL]",
                DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD("k", DataTypes.INT()))));
    assertThat(listOfStructs.getRow(0, 1).getInt(0)).isEqualTo(1);
    assertThat(listOfStructs.isNullAt(1)).isTrue();
  }

  @Test
  void givenNull_whenRead_thenNullIsReturned() throws Exception {
    assertThat(read("NULL::INTEGER", DataTypes.INT())).isNull();
    assertThat(read("NULL::VARCHAR", DataTypes.STRING())).isNull();
    assertThat(read("NULL::INTEGER[]", DataTypes.ARRAY(DataTypes.INT()))).isNull();
  }

  @Test
  void givenValuesThatDoNotFit_whenRead_thenConversionFails() {
    assertThatThrownBy(() -> read("300", DataTypes.TINYINT()))
        .hasMessageContaining("out of range for Flink type TINYINT");
    assertThatThrownBy(() -> read("1.5", DataTypes.INT())).hasMessageContaining("out of range");
    assertThatThrownBy(() -> read("12345.6::DECIMAL(10,1)", DataTypes.DECIMAL(4, 1)))
        .hasMessageContaining("out of range");
    assertThatThrownBy(() -> read("[1]", DataTypes.INT()))
        .hasMessageContaining("Cannot convert DuckDB value");
  }

  @Test
  void givenNullInsideANestedNotNullType_whenRead_thenConversionFails() throws Exception {
    var notNullId = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.BIGINT().notNull()));

    assertThatThrownBy(() -> read("{'id': NULL::BIGINT}", notNullId))
        .hasMessageContaining("DuckDB returned NULL for field 'id' of Flink type ROW<`id` BIGINT");
    // A struct without the field has no value for it either.
    assertThatThrownBy(() -> read("{'other': 1}", notNullId))
        .hasMessageContaining("DuckDB returned NULL for field 'id'");
    assertThatThrownBy(() -> read("[1, NULL]", DataTypes.ARRAY(DataTypes.BIGINT().notNull())))
        .hasMessageContaining("DuckDB returned NULL for an element of Flink type ARRAY<BIGINT");
    assertThatThrownBy(
            () ->
                read(
                    "MAP {'a': NULL::INTEGER}",
                    DataTypes.MAP(DataTypes.STRING(), DataTypes.INT().notNull())))
        .hasMessageContaining("DuckDB returned NULL for a value of Flink type MAP<");
    assertThatThrownBy(() -> read("[{'id': 1}, {'id': NULL}]", DataTypes.ARRAY(notNullId)))
        .hasMessageContaining("DuckDB returned NULL for field 'id'");

    // The declared values, and a NULL in place of the whole nested value, are read as before.
    assertThat(((RowData) read("{'id': 7}", notNullId)).getLong(0)).isEqualTo(7L);
    assertThat(read("NULL::STRUCT(id BIGINT)", notNullId)).isNull();
  }

  @Test
  void givenFlinkTypes_whenCheckedForSupport_thenOnlyReadableTypesAreSupported() {
    assertThat(
            DuckDbValueConverter.isSupported(
                type(DataTypes.MAP(DataTypes.STRING(), DataTypes.ARRAY(DataTypes.DECIMAL(5, 2))))))
        .isTrue();
    assertThat(DuckDbValueConverter.isSupported(type(DataTypes.INTERVAL(DataTypes.SECOND()))))
        .isFalse();
    assertThat(DuckDbValueConverter.isSupported(type(DataTypes.MULTISET(DataTypes.INT()))))
        .isFalse();
    assertThat(
            DuckDbValueConverter.isSupported(
                type(DataTypes.ROW(DataTypes.FIELD("x", DataTypes.MULTISET(DataTypes.INT()))))))
        .isFalse();
  }

  private static LogicalType type(DataType dataType) {
    return dataType.getLogicalType();
  }

  private static Object read(String expression, DataType type) throws Exception {
    var reader = DuckDbValueConverter.reader(type.getLogicalType());
    try {
      return database
          .submit(
              "test",
              expression,
              column -> null,
              new Configuration(),
              (statement, lookupDone) -> {
                try (var rs = statement.executeQuery("SELECT " + expression)) {
                  rs.next();
                  return java.util.Optional.ofNullable(reader.read(rs, 1));
                }
              })
          .get(10, TimeUnit.SECONDS)
          .orElse(null);
    } catch (java.util.concurrent.ExecutionException e) {
      throw (Exception) e.getCause();
    }
  }
}
