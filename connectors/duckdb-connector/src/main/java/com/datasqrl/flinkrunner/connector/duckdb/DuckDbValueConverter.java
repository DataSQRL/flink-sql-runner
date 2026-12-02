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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.duckdb.DuckDBStruct;

/**
 * Converts the values of a DuckDB result set to Flink's internal data structures.
 *
 * <p>The conversion follows the Java value DuckDB returns, so a column may have a different but
 * compatible DuckDB type: an INTEGER into BIGINT, a DECIMAL into DOUBLE, any value into STRING.
 * Integer narrowing fails instead of overflowing. DuckDB {@code TIMESTAMP} values without a time
 * zone are read as UTC when the Flink column is {@code TIMESTAMP_LTZ}. A NULL inside an ARRAY, MAP
 * or ROW fails where the Flink type says NOT NULL.
 */
final class DuckDbValueConverter {

  /** Reads one column of the current row. */
  @FunctionalInterface
  interface ColumnReader {
    Object read(ResultSet resultSet, int columnIndex) throws SQLException;
  }

  private DuckDbValueConverter() {}

  /** Whether values of this Flink type can be read from DuckDB. */
  static boolean isSupported(LogicalType type) {
    return switch (type.getTypeRoot()) {
      case CHAR,
          VARCHAR,
          BOOLEAN,
          TINYINT,
          SMALLINT,
          INTEGER,
          BIGINT,
          FLOAT,
          DOUBLE,
          DECIMAL,
          DATE,
          TIME_WITHOUT_TIME_ZONE,
          TIMESTAMP_WITHOUT_TIME_ZONE,
          TIMESTAMP_WITH_LOCAL_TIME_ZONE,
          BINARY,
          VARBINARY ->
          true;
      case ARRAY -> isSupported(((ArrayType) type).getElementType());
      case MAP ->
          isSupported(((MapType) type).getKeyType())
              && isSupported(((MapType) type).getValueType());
      case ROW -> type.getChildren().stream().allMatch(DuckDbValueConverter::isSupported);
      default -> false;
    };
  }

  static ColumnReader reader(LogicalType type) {
    if (type.is(LogicalTypeFamily.CHARACTER_STRING)) {
      // The JDBC driver's text form of values that are not strings, such as lists and timestamps.
      return (resultSet, index) -> {
        var value = resultSet.getString(index);
        return value == null ? null : StringData.fromString(value);
      };
    }
    return (resultSet, index) -> convert(resultSet.getObject(index), type);
  }

  static Object convert(Object value, LogicalType type) throws SQLException {
    if (value == null) {
      return null;
    }
    return switch (type.getTypeRoot()) {
      case CHAR, VARCHAR -> StringData.fromString(value.toString());
      case BOOLEAN -> toBoolean(value, type);
      case TINYINT -> (byte) toLongInRange(value, type, Byte.MIN_VALUE, Byte.MAX_VALUE);
      case SMALLINT -> (short) toLongInRange(value, type, Short.MIN_VALUE, Short.MAX_VALUE);
      case INTEGER -> (int) toLongInRange(value, type, Integer.MIN_VALUE, Integer.MAX_VALUE);
      case BIGINT -> toLongInRange(value, type, Long.MIN_VALUE, Long.MAX_VALUE);
      case FLOAT ->
          value instanceof Number n ? n.floatValue() : toBigDecimal(value, type).floatValue();
      case DOUBLE ->
          value instanceof Number n ? n.doubleValue() : toBigDecimal(value, type).doubleValue();
      case DECIMAL -> toDecimal(value, (DecimalType) type);
      case DATE -> (int) toLocalDate(value, type).toEpochDay();
      case TIME_WITHOUT_TIME_ZONE -> (int) (toLocalTime(value, type).toNanoOfDay() / 1_000_000L);
      case TIMESTAMP_WITHOUT_TIME_ZONE ->
          TimestampData.fromLocalDateTime(toLocalDateTime(value, type));
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> TimestampData.fromInstant(toInstant(value, type));
      case BINARY, VARBINARY -> toBytes(value, type);
      case ARRAY -> toArray(value, (ArrayType) type);
      case MAP -> toMap(value, (MapType) type);
      case ROW -> toRow(value, (RowType) type);
      default -> throw unsupported(value, type);
    };
  }

  private static Boolean toBoolean(Object value, LogicalType type) {
    if (value instanceof Boolean b) {
      return b;
    }
    if (value instanceof String s) {
      if ("true".equalsIgnoreCase(s)) {
        return true;
      }
      if ("false".equalsIgnoreCase(s)) {
        return false;
      }
    }
    throw unsupported(value, type);
  }

  private static long toLongInRange(Object value, LogicalType type, long min, long max) {
    long result;
    try {
      if (value instanceof Long
          || value instanceof Integer
          || value instanceof Short
          || value instanceof Byte) {
        result = ((Number) value).longValue();
      } else if (value instanceof BigInteger b) {
        result = b.longValueExact();
      } else {
        result = toBigDecimal(value, type).longValueExact();
      }
    } catch (ArithmeticException e) {
      throw outOfRange(value, type);
    }
    if (result < min || result > max) {
      throw outOfRange(value, type);
    }
    return result;
  }

  private static BigDecimal toBigDecimal(Object value, LogicalType type) {
    if (value instanceof BigDecimal d) {
      return d;
    }
    if (value instanceof BigInteger b) {
      return new BigDecimal(b);
    }
    if (value instanceof Double || value instanceof Float) {
      return BigDecimal.valueOf(((Number) value).doubleValue());
    }
    if (value instanceof Number n) {
      return BigDecimal.valueOf(n.longValue());
    }
    if (value instanceof String s) {
      try {
        return new BigDecimal(s.trim());
      } catch (NumberFormatException e) {
        throw unsupported(value, type);
      }
    }
    throw unsupported(value, type);
  }

  private static DecimalData toDecimal(Object value, DecimalType type) {
    var decimal =
        DecimalData.fromBigDecimal(toBigDecimal(value, type), type.getPrecision(), type.getScale());
    if (decimal == null) {
      throw outOfRange(value, type);
    }
    return decimal;
  }

  private static LocalDate toLocalDate(Object value, LogicalType type) {
    if (value instanceof LocalDate d) {
      return d;
    }
    if (value instanceof String s) {
      return LocalDate.parse(s.trim());
    }
    return toLocalDateTime(value, type).toLocalDate();
  }

  private static LocalTime toLocalTime(Object value, LogicalType type) {
    if (value instanceof LocalTime t) {
      return t;
    }
    if (value instanceof OffsetTime t) {
      return t.toLocalTime();
    }
    if (value instanceof String s) {
      return LocalTime.parse(s.trim());
    }
    throw unsupported(value, type);
  }

  private static LocalDateTime toLocalDateTime(Object value, LogicalType type) {
    if (value instanceof Timestamp t) {
      // DuckDB builds Timestamp.valueOf(LocalDateTime), so this is the stored value as long as the
      // JVM runs in UTC.
      return t.toLocalDateTime();
    }
    if (value instanceof OffsetDateTime t) {
      return t.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime();
    }
    if (value instanceof LocalDate d) {
      return d.atStartOfDay();
    }
    if (value instanceof String s) {
      return LocalDateTime.parse(s.trim().replace(' ', 'T'));
    }
    throw unsupported(value, type);
  }

  private static Instant toInstant(Object value, LogicalType type) {
    if (value instanceof OffsetDateTime t) {
      return t.toInstant();
    }
    return toLocalDateTime(value, type).toInstant(ZoneOffset.UTC);
  }

  private static byte[] toBytes(Object value, LogicalType type) throws SQLException {
    if (value instanceof Blob blob) {
      return blob.getBytes(1, Math.toIntExact(blob.length()));
    }
    if (value instanceof String s) {
      return s.getBytes(StandardCharsets.UTF_8);
    }
    throw unsupported(value, type);
  }

  private static GenericArrayData toArray(Object value, ArrayType type) throws SQLException {
    if (!(value instanceof java.sql.Array array)) {
      throw unsupported(value, type);
    }
    var elements = (Object[]) array.getArray();
    var converted = new Object[elements.length];
    for (int i = 0; i < elements.length; i++) {
      converted[i] = convertNested(elements[i], type.getElementType(), "an element", type);
    }
    return new GenericArrayData(converted);
  }

  private static GenericMapData toMap(Object value, MapType type) throws SQLException {
    if (!(value instanceof Map<?, ?> map)) {
      throw unsupported(value, type);
    }
    var converted = new LinkedHashMap<Object, Object>(map.size() * 2);
    for (var entry : map.entrySet()) {
      converted.put(
          convertNested(entry.getKey(), type.getKeyType(), "a key", type),
          convertNested(entry.getValue(), type.getValueType(), "a value", type));
    }
    return new GenericMapData(converted);
  }

  private static GenericRowData toRow(Object value, RowType type) throws SQLException {
    Map<String, Object> fields;
    if (value instanceof DuckDBStruct struct) {
      fields = struct.getMap();
    } else {
      throw unsupported(value, type);
    }
    var byName = new LinkedHashMap<String, Object>();
    fields.forEach(
        (name, fieldValue) -> byName.putIfAbsent(name.toLowerCase(Locale.ROOT), fieldValue));
    var row = new GenericRowData(type.getFieldCount());
    for (int i = 0; i < type.getFieldCount(); i++) {
      var name = type.getFieldNames().get(i);
      var fieldValue = byName.get(name.toLowerCase(Locale.ROOT));
      row.setField(i, convertNested(fieldValue, type.getTypeAt(i), "field '" + name + "'", type));
    }
    return row;
  }

  /**
   * Converts a value inside an ARRAY, MAP or ROW. Flink trusts NOT NULL there: after an UNNEST, a
   * NULL element of an {@code ARRAY<BIGINT NOT NULL>} is read as -1 and {@code IS NULL} is false.
   */
  private static Object convertNested(
      Object value, LogicalType type, String position, LogicalType parent) throws SQLException {
    if (value == null && !type.isNullable()) {
      throw new IllegalArgumentException(
          "DuckDB returned NULL for "
              + position
              + " of Flink type "
              + parent.asSummaryString()
              + ", which is NOT NULL there");
    }
    return convert(value, type);
  }

  private static IllegalArgumentException unsupported(Object value, LogicalType type) {
    return new IllegalArgumentException(
        "Cannot convert DuckDB value of Java type "
            + value.getClass().getName()
            + " to Flink type "
            + type.asSummaryString());
  }

  private static IllegalArgumentException outOfRange(Object value, LogicalType type) {
    return new IllegalArgumentException(
        "DuckDB value " + value + " is out of range for Flink type " + type.asSummaryString());
  }
}
