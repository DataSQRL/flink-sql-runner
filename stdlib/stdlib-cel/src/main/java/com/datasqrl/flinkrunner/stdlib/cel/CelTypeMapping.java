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

import com.google.common.collect.ImmutableCollection;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.NullValue;
import com.google.protobuf.Timestamp;
import dev.cel.common.types.CelType;
import dev.cel.common.types.CelTypeProvider;
import dev.cel.common.types.ListType;
import dev.cel.common.types.NullableType;
import dev.cel.common.types.SimpleType;
import dev.cel.common.types.StructType;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;

/**
 * Maps Flink column types to CEL types, and Flink column values to CEL values.
 *
 * <table>
 *   <caption>Type mapping</caption>
 *   <tr><th>Flink type</th><th>CEL type</th></tr>
 *   <tr><td>CHAR, VARCHAR</td><td>string</td></tr>
 *   <tr><td>BOOLEAN</td><td>bool</td></tr>
 *   <tr><td>TINYINT, SMALLINT, INTEGER, BIGINT</td><td>int</td></tr>
 *   <tr><td>FLOAT, DOUBLE, DECIMAL</td><td>double</td></tr>
 *   <tr><td>BINARY, VARBINARY</td><td>bytes</td></tr>
 *   <tr><td>TIMESTAMP, TIMESTAMP_LTZ</td><td>timestamp (a TIMESTAMP is read as UTC)</td></tr>
 *   <tr><td>DATE</td><td>timestamp at midnight UTC</td></tr>
 *   <tr><td>INTERVAL DAY TO SECOND</td><td>duration</td></tr>
 *   <tr><td>ARRAY&lt;T&gt;</td><td>list(T)</td></tr>
 *   <tr><td>MAP&lt;K, V&gt;</td><td>map(K, V), for a string, integer or boolean key</td></tr>
 *   <tr><td>ROW</td><td>a struct with one typed field for each Flink field</td></tr>
 * </table>
 *
 * <p>A nullable scalar becomes a CEL wrapper type, so a policy can test it with {@code == null}. A
 * nullable ARRAY or MAP becomes {@code dyn}, because CEL has no wrapper type for them and a typed
 * list or map cannot be compared with {@code null}. A struct can be compared with {@code null}, so
 * a nullable ROW keeps its struct type.
 *
 * <p>A ROW struct is named after its Flink type, for example {@code ROW<`city` STRING>}, and a
 * policy reads its fields with {@code address.city}. A ROW with a field name that is not a CEL
 * identifier becomes {@code map(string, dyn)}, because a policy can read such a field only by key:
 * {@code address["my-field"]}. Other Flink types, such as TIME, INTERVAL YEAR TO MONTH and RAW,
 * have no CEL type: {@link #celType} returns empty for them.
 *
 * <p>The values are the external Flink values of a {@link Row}. A NULL becomes the CEL null value.
 */
final class CelTypeMapping {

  private CelTypeMapping() {}

  /** Returns the CEL type of a Flink type, or empty if CEL cannot represent it. */
  static Optional<CelType> celType(LogicalType flinkType) {
    var nonNullCelType = nonNullCelType(flinkType);
    if (nonNullCelType.isEmpty()
        || !flinkType.isNullable()
        || nonNullCelType.get() instanceof StructType) {
      return nonNullCelType;
    }

    return Optional.of(
        isComposite(flinkType) ? SimpleType.DYN : NullableType.create(nonNullCelType.get()));
  }

  /**
   * Returns a type provider that knows every ROW struct in the given CEL types, also the structs
   * inside lists, maps and other structs. The compiler needs it to check the fields of a struct.
   */
  static CelTypeProvider structTypeProvider(Collection<CelType> celTypes) {
    var structTypesByName = new LinkedHashMap<String, CelType>();
    for (var celType : celTypes) {
      collectStructTypes(celType, structTypesByName);
    }
    var structTypes = ImmutableSet.copyOf(structTypesByName.values());

    return new CelTypeProvider() {
      @Override
      public ImmutableCollection<CelType> types() {
        return structTypes;
      }

      @Override
      public Optional<CelType> findType(String typeName) {
        return Optional.ofNullable(structTypesByName.get(typeName));
      }
    };
  }

  private static void collectStructTypes(CelType celType, Map<String, CelType> structTypesByName) {
    if (celType instanceof StructType structType) {
      if (structTypesByName.putIfAbsent(structType.name(), structType) == null) {
        for (var field : structType.fields()) {
          collectStructTypes(field.type(), structTypesByName);
        }
      }
      return;
    }
    for (var parameterType : celType.parameters()) {
      collectStructTypes(parameterType, structTypesByName);
    }
  }

  private static Optional<CelType> nonNullCelType(LogicalType flinkType) {
    return switch (flinkType.getTypeRoot()) {
      case CHAR, VARCHAR -> Optional.of(SimpleType.STRING);
      case BOOLEAN -> Optional.of(SimpleType.BOOL);
      case TINYINT, SMALLINT, INTEGER, BIGINT -> Optional.of(SimpleType.INT);
      case FLOAT, DOUBLE, DECIMAL -> Optional.of(SimpleType.DOUBLE);
      case BINARY, VARBINARY -> Optional.of(SimpleType.BYTES);
      case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE, DATE ->
          Optional.of(SimpleType.TIMESTAMP);
      case INTERVAL_DAY_TIME -> Optional.of(SimpleType.DURATION);
      case ARRAY -> celType(((ArrayType) flinkType).getElementType()).map(ListType::create);
      case MAP -> mapCelType((MapType) flinkType);
      case ROW -> Optional.of(rowCelType((RowType) flinkType));
      default -> Optional.empty();
    };
  }

  /**
   * A ROW becomes a struct with one typed field for each Flink field that CEL can hold, so a policy
   * that reads an unknown field, or compares a field with a value of another type, fails when it
   * compiles.
   */
  private static CelType rowCelType(RowType rowType) {
    var fieldCelTypes = new LinkedHashMap<String, CelType>();
    for (var field : rowType.getFields()) {
      if (!PolicyEvaluator.isCelIdentifier(field.getName())) {
        return dev.cel.common.types.MapType.create(SimpleType.STRING, SimpleType.DYN);
      }
      celType(field.getType())
          .ifPresent(fieldCelType -> fieldCelTypes.put(field.getName(), fieldCelType));
    }

    return StructType.create(
        rowType.copy(true).asSummaryString(),
        ImmutableSet.copyOf(fieldCelTypes.keySet()),
        fieldName -> Optional.ofNullable(fieldCelTypes.get(fieldName)));
  }

  private static Optional<CelType> mapCelType(MapType flinkMapType) {
    var keyType = flinkMapType.getKeyType();
    var isSupportedKey =
        switch (keyType.getTypeRoot()) {
          case CHAR, VARCHAR, BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT -> true;
          default -> false;
        };
    if (!isSupportedKey) {
      return Optional.empty();
    }

    var keyCelType = nonNullCelType(keyType).orElseThrow();
    return celType(flinkMapType.getValueType())
        .map(valueCelType -> dev.cel.common.types.MapType.create(keyCelType, valueCelType));
  }

  private static boolean isComposite(LogicalType flinkType) {
    return switch (flinkType.getTypeRoot()) {
      case ARRAY, MAP, ROW -> true;
      default -> false;
    };
  }

  /**
   * Converts an external Flink value to the CEL value of its type. Call it only for a type that
   * {@link #celType} maps.
   */
  static Object celValue(Object flinkValue, LogicalType flinkType) {
    if (flinkValue == null) {
      return NullValue.NULL_VALUE;
    }

    return switch (flinkType.getTypeRoot()) {
      case CHAR, VARCHAR, BOOLEAN -> flinkValue;
      case TINYINT, SMALLINT, INTEGER, BIGINT -> ((Number) flinkValue).longValue();
      case FLOAT, DOUBLE -> ((Number) flinkValue).doubleValue();
      case DECIMAL -> ((BigDecimal) flinkValue).doubleValue();
      case BINARY, VARBINARY -> ByteString.copyFrom((byte[]) flinkValue);
      case TIMESTAMP_WITHOUT_TIME_ZONE ->
          timestamp(((LocalDateTime) flinkValue).toInstant(ZoneOffset.UTC));
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> timestamp((Instant) flinkValue);
      case DATE -> timestamp(((LocalDate) flinkValue).atStartOfDay(ZoneOffset.UTC).toInstant());
      case INTERVAL_DAY_TIME -> duration((java.time.Duration) flinkValue);
      case ARRAY -> celList((Object[]) flinkValue, ((ArrayType) flinkType).getElementType());
      case MAP -> celMap((Map<?, ?>) flinkValue, (MapType) flinkType);
      case ROW -> celRow((Row) flinkValue, (RowType) flinkType);
      default ->
          throw new IllegalArgumentException(
              "CEL has no type for " + flinkType.asSummaryString() + ".");
    };
  }

  private static Timestamp timestamp(Instant instant) {
    return Timestamp.newBuilder()
        .setSeconds(instant.getEpochSecond())
        .setNanos(instant.getNano())
        .build();
  }

  /**
   * A Java duration always has positive nanos: -1.5 s is -2 s plus 0.5 s. A protobuf duration needs
   * the same sign in both fields: -1.5 s is -1 s and -0.5 s.
   */
  private static Duration duration(java.time.Duration javaDuration) {
    var seconds = javaDuration.getSeconds();
    var nanos = javaDuration.getNano();
    if (seconds < 0 && nanos > 0) {
      seconds += 1;
      nanos -= 1_000_000_000;
    }
    return Duration.newBuilder().setSeconds(seconds).setNanos(nanos).build();
  }

  private static List<Object> celList(Object[] flinkElements, LogicalType elementType) {
    var celElements = new ArrayList<>(flinkElements.length);
    for (var flinkElement : flinkElements) {
      celElements.add(celValue(flinkElement, elementType));
    }
    return celElements;
  }

  private static Map<Object, Object> celMap(Map<?, ?> flinkMap, MapType flinkMapType) {
    var celEntries = new LinkedHashMap<>(flinkMap.size());
    for (var flinkEntry : flinkMap.entrySet()) {
      celEntries.put(
          celValue(flinkEntry.getKey(), flinkMapType.getKeyType()),
          celValue(flinkEntry.getValue(), flinkMapType.getValueType()));
    }
    return celEntries;
  }

  /**
   * A ROW becomes a map from field name to field value. Fields that CEL cannot hold are left out.
   */
  private static Map<String, Object> celRow(Row flinkRow, RowType rowType) {
    var celFields = new LinkedHashMap<String, Object>();
    for (var fieldIndex = 0; fieldIndex < rowType.getFieldCount(); fieldIndex++) {
      var fieldType = rowType.getTypeAt(fieldIndex);
      if (celType(fieldType).isPresent()) {
        celFields.put(
            rowType.getFieldNames().get(fieldIndex),
            celValue(flinkRow.getField(fieldIndex), fieldType));
      }
    }
    return celFields;
  }
}
