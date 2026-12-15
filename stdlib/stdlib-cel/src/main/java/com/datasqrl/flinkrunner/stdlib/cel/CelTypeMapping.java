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
import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.RoundingMode;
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
import java.util.concurrent.ConcurrentHashMap;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.DayTimeIntervalType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.UnresolvedUserDefinedType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.table.types.logical.utils.LogicalTypeParser;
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
 * policy reads its fields with {@code address.city}. Its value is a {@link RowValue}, so {@code
 * has(address.city)} is false for a NULL field, as for a protobuf message. A ROW with a field name
 * that is not a CEL identifier becomes {@code map(string, dyn)}, because a policy can read such a
 * field only by key: {@code address["my-field"]}. Other Flink types, such as TIME, INTERVAL YEAR TO
 * MONTH and RAW, have no CEL type: {@link #celType} returns empty for them.
 *
 * <p>The values are the external Flink values of a {@link Row}. A NULL becomes the CEL null value.
 *
 * <p>The mapping also works in the other direction, for the result of a policy: {@link
 * #outputCelType} gives the CEL type that a policy must return for an output type, and {@link
 * #flinkValue} converts the CEL result to the external Flink value. An output type can be any type
 * in the table, except ROW, DATE and a type with a length limit, also inside an ARRAY or MAP. A
 * policy cannot build a ROW struct, a CEL timestamp is not a date, and a CEL string or bytes value
 * has no length limit.
 */
final class CelTypeMapping {

  private CelTypeMapping() {}

  /**
   * The CEL type of each ROW type, so that the type of a ROW value is not built again for each row.
   * The keys are the ROW types of the plans in this JVM, so the cache stays small.
   */
  private static final Map<RowType, CelType> ROW_CEL_TYPES = new ConcurrentHashMap<>();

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
    // Not computeIfAbsent: a nested ROW adds its own entry while this one is computed.
    var cachedRowCelType = ROW_CEL_TYPES.get(rowType);
    if (cachedRowCelType != null) {
      return cachedRowCelType;
    }
    var newRowCelType = newRowCelType(rowType);
    ROW_CEL_TYPES.putIfAbsent(rowType, newRowCelType);
    return newRowCelType;
  }

  private static CelType newRowCelType(RowType rowType) {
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
   * Returns the CEL type that a policy must return for an output type, or empty if the output type
   * is not supported. The top level is not a wrapper type, so a policy cannot return {@code null}.
   */
  static Optional<CelType> outputCelType(LogicalType outputType) {
    return isSupportedOutputType(outputType) ? nonNullCelType(outputType) : Optional.empty();
  }

  private static boolean isSupportedOutputType(LogicalType outputType) {
    return switch (outputType.getTypeRoot()) {
      case ROW, DATE -> false;
      default ->
          nonNullCelType(outputType).isPresent()
              && !hasLengthLimit(outputType)
              && outputType.getChildren().stream().allMatch(CelTypeMapping::isSupportedOutputType);
    };
  }

  /**
   * Returns the first type with a length limit, at any depth: {@code CHAR(n)}, {@code BINARY(n)},
   * or a {@code VARCHAR(n)} or {@code VARBINARY(n)} shorter than {@code STRING} or {@code BYTES}. A
   * CEL string or bytes value has no length limit, so such a type cannot hold every result.
   */
  static Optional<LogicalType> findLengthLimitedType(LogicalType type) {
    if (hasLengthLimit(type)) {
      return Optional.of(type);
    }
    for (var childType : type.getChildren()) {
      var lengthLimitedChildType = findLengthLimitedType(childType);
      if (lengthLimitedChildType.isPresent()) {
        return lengthLimitedChildType;
      }
    }
    return Optional.empty();
  }

  private static boolean hasLengthLimit(LogicalType type) {
    return switch (type.getTypeRoot()) {
      case CHAR, BINARY -> true;
      case VARCHAR -> ((VarCharType) type).getLength() < VarCharType.MAX_LENGTH;
      case VARBINARY -> ((VarBinaryType) type).getLength() < VarBinaryType.MAX_LENGTH;
      default -> false;
    };
  }

  /**
   * Parses a Flink type from its SQL text, for example {@code ROW<temp INT, status STRING>}.
   *
   * @param errorPrefix the start of the error message, for example {@code cel_check}
   * @throws ValidationException if the text is not a valid Flink type
   */
  static LogicalType parseFlinkType(String typeText, String errorPrefix) {
    LogicalType parsedType;
    try {
      parsedType = LogicalTypeParser.parse(typeText, CelTypeMapping.class.getClassLoader());
    } catch (ValidationException parseError) {
      throw new ValidationException(
          "%s: '%s' is not a valid Flink type. %s"
              .formatted(errorPrefix, typeText, parseError.getMessage()),
          parseError);
    }

    var unresolvedType = findUnresolvedType(parsedType);
    if (unresolvedType.isPresent()) {
      throw new ValidationException(
          "%s: '%s' is not a valid Flink type. Unknown type: %s"
              .formatted(errorPrefix, typeText, unresolvedType.get().asSummaryString()));
    }
    return parsedType;
  }

  /**
   * The parser reads an unknown name such as {@code INTT} as a user-defined type that it cannot
   * resolve. Finds the first such type, at any depth.
   */
  private static Optional<LogicalType> findUnresolvedType(LogicalType type) {
    if (type instanceof UnresolvedUserDefinedType) {
      return Optional.of(type);
    }
    for (var childType : type.getChildren()) {
      var unresolvedChildType = findUnresolvedType(childType);
      if (unresolvedChildType.isPresent()) {
        return unresolvedChildType;
      }
    }
    return Optional.empty();
  }

  /**
   * Converts the CEL result of a policy to the external Flink value of the output type. A CEL null
   * becomes NULL, if the output type is nullable.
   *
   * @param outputDataType the output type, with the conversion classes of the external values
   * @throws IllegalArgumentException if the result does not fit the output type. The compiler
   *     cannot find every such result, for example a {@code dyn} column or a list with mixed types.
   */
  static Object flinkValue(Object celValue, DataType outputDataType) {
    var outputType = outputDataType.getLogicalType();
    if (celValue == null || celValue instanceof NullValue) {
      if (!outputType.isNullable()) {
        throw new IllegalArgumentException(
            "The policy returned null, but the output type is %s."
                .formatted(outputType.asSummaryString()));
      }
      return null;
    }

    return switch (outputType.getTypeRoot()) {
      case BOOLEAN -> celResult(celValue, Boolean.class, outputType);
      case CHAR, VARCHAR -> celResult(celValue, String.class, outputType);
      case TINYINT -> (byte) integerInRange(celValue, Byte.MIN_VALUE, Byte.MAX_VALUE, outputType);
      case SMALLINT ->
          (short) integerInRange(celValue, Short.MIN_VALUE, Short.MAX_VALUE, outputType);
      case INTEGER ->
          (int) integerInRange(celValue, Integer.MIN_VALUE, Integer.MAX_VALUE, outputType);
      case BIGINT -> celResult(celValue, Long.class, outputType);
      case FLOAT -> floatInRange(celResult(celValue, Double.class, outputType), outputType);
      case DOUBLE -> celResult(celValue, Double.class, outputType);
      case DECIMAL -> decimal(celResult(celValue, Double.class, outputType), outputType);
      case BINARY, VARBINARY -> celResult(celValue, ByteString.class, outputType).toByteArray();
      case TIMESTAMP_WITHOUT_TIME_ZONE ->
          LocalDateTime.ofInstant(
              instant(
                  celResult(celValue, Timestamp.class, outputType),
                  ((TimestampType) outputType).getPrecision()),
              ZoneOffset.UTC);
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE ->
          instant(
              celResult(celValue, Timestamp.class, outputType),
              ((LocalZonedTimestampType) outputType).getPrecision());
      case INTERVAL_DAY_TIME -> {
        var celDuration = celResult(celValue, Duration.class, outputType);
        yield javaDuration(
            celDuration, ((DayTimeIntervalType) outputType).getFractionalPrecision());
      }
      case ARRAY -> flinkArray(celResult(celValue, List.class, outputType), outputDataType);
      case MAP -> flinkMap(celResult(celValue, Map.class, outputType), outputDataType);
      default ->
          throw new IllegalArgumentException(
              "%s is not a supported output type.".formatted(outputType.asSummaryString()));
    };
  }

  private static <T> T celResult(Object celValue, Class<T> celClass, LogicalType outputType) {
    if (!celClass.isInstance(celValue)) {
      throw new IllegalArgumentException(
          "The policy returned a %s, but the output type is %s."
              .formatted(celTypeName(celValue), outputType.asSummaryString()));
    }
    return celClass.cast(celValue);
  }

  /** The CEL type names of the Java classes of the runtime values. */
  private static final Map<Class<?>, String> CEL_TYPE_NAMES =
      Map.of(
          Boolean.class, "bool",
          String.class, "string",
          Long.class, "int",
          Double.class, "double",
          ByteString.class, "bytes",
          Timestamp.class, "timestamp",
          Duration.class, "duration",
          List.class, "list",
          Map.class, "map");

  /** The CEL name of the type of a runtime value, for an error message. */
  private static String celTypeName(Object celValue) {
    if (celValue instanceof RowValue rowValue) {
      return "struct " + rowValue.celType().name();
    }
    for (var celTypeName : CEL_TYPE_NAMES.entrySet()) {
      if (celTypeName.getKey().isInstance(celValue)) {
        return celTypeName.getValue();
      }
    }
    return celValue.getClass().getSimpleName();
  }

  private static long integerInRange(
      Object celValue, long minValue, long maxValue, LogicalType outputType) {
    long integer = celResult(celValue, Long.class, outputType);
    if (integer < minValue || integer > maxValue) {
      throw new IllegalArgumentException(
          "The policy returned %d, which is out of range for the output type %s."
              .formatted(integer, outputType.asSummaryString()));
    }
    return integer;
  }

  private static BigDecimal decimal(double celDouble, LogicalType outputType) {
    var decimalType = (DecimalType) outputType;
    var decimal =
        BigDecimal.valueOf(celDouble).setScale(decimalType.getScale(), RoundingMode.HALF_UP);
    if (decimal.precision() > decimalType.getPrecision()) {
      throw new IllegalArgumentException(
          "The policy returned %s, which is out of range for the output type %s."
              .formatted(celDouble, outputType.asSummaryString()));
    }
    return decimal;
  }

  /**
   * A CEL double has a larger range than a FLOAT. A finite double that does not fit gives an error,
   * not an infinite FLOAT.
   */
  private static float floatInRange(double celDouble, LogicalType outputType) {
    var flinkFloat = (float) celDouble;
    if (Float.isInfinite(flinkFloat) && Double.isFinite(celDouble)) {
      throw new IllegalArgumentException(
          "The policy returned %s, which is out of range for the output type %s."
              .formatted(celDouble, outputType.asSummaryString()));
    }
    return flinkFloat;
  }

  /**
   * A CEL timestamp has nanoseconds. Cuts them to the precision of the output type, as a Flink
   * {@code CAST} does: {@code TIMESTAMP(3)} keeps milliseconds.
   */
  private static Instant instant(Timestamp celTimestamp, int precision) {
    return Instant.ofEpochSecond(
        celTimestamp.getSeconds(), truncatedNanos(celTimestamp.getNanos(), precision));
  }

  /**
   * Cuts the fraction of a second to the precision of the output type, toward zero: with precision
   * 0, -1.5 s becomes -1 s. The sign of the CEL seconds and nanos can differ, see {@link
   * #duration}, so the cut uses the absolute value.
   */
  private static java.time.Duration javaDuration(Duration celDuration, int fractionalPrecision) {
    var javaDuration =
        java.time.Duration.ofSeconds(celDuration.getSeconds(), celDuration.getNanos());
    var absoluteDuration = javaDuration.abs();
    var truncatedDuration =
        java.time.Duration.ofSeconds(
            absoluteDuration.getSeconds(),
            truncatedNanos(absoluteDuration.getNano(), fractionalPrecision));
    return javaDuration.isNegative() ? truncatedDuration.negated() : truncatedDuration;
  }

  /** Cuts positive nanoseconds to a number of fractional digits, from 0 to 9. */
  private static long truncatedNanos(long nanos, int precision) {
    var unit = (long) Math.pow(10, 9 - precision);
    return nanos / unit * unit;
  }

  /** The array has the conversion class of the element type, for example {@code String[]}. */
  private static Object flinkArray(List<?> celElements, DataType arrayDataType) {
    var elementDataType = arrayDataType.getChildren().get(0);
    var flinkArray = Array.newInstance(elementDataType.getConversionClass(), celElements.size());
    for (var elementIndex = 0; elementIndex < celElements.size(); elementIndex++) {
      Array.set(
          flinkArray, elementIndex, flinkValue(celElements.get(elementIndex), elementDataType));
    }
    return flinkArray;
  }

  private static Map<Object, Object> flinkMap(Map<?, ?> celEntries, DataType mapDataType) {
    var keyDataType = mapDataType.getChildren().get(0);
    var valueDataType = mapDataType.getChildren().get(1);
    var flinkEntries = new LinkedHashMap<>(celEntries.size());
    for (var celEntry : celEntries.entrySet()) {
      flinkEntries.put(
          flinkValue(celEntry.getKey(), keyDataType),
          flinkValue(celEntry.getValue(), valueDataType));
    }
    return flinkEntries;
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
   * A ROW becomes a {@link RowValue} struct, so that {@code has()} is false for a NULL field. A ROW
   * with a field name that is not a CEL identifier has the type {@code map(string, dyn)}, so it
   * becomes a map from field name to field value. Fields that CEL cannot hold are left out.
   */
  private static Object celRow(Row flinkRow, RowType rowType) {
    var rowCelType = rowCelType(rowType);
    var isStruct = rowCelType instanceof StructType;
    var celFields = new LinkedHashMap<String, Object>();
    for (var fieldIndex = 0; fieldIndex < rowType.getFieldCount(); fieldIndex++) {
      var fieldType = rowType.getTypeAt(fieldIndex);
      if (celType(fieldType).isPresent()) {
        var flinkField = flinkRow.getField(fieldIndex);
        celFields.put(
            rowType.getFieldNames().get(fieldIndex),
            isStruct && flinkField == null ? null : celValue(flinkField, fieldType));
      }
    }
    return isStruct ? new RowValue(rowCelType, celFields) : celFields;
  }
}
