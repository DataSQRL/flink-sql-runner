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

import com.google.protobuf.MessageLite;
import com.google.protobuf.NullValue;
import dev.cel.common.types.CelType;
import dev.cel.common.values.BaseProtoCelValueConverter;
import dev.cel.common.values.CelValue;
import dev.cel.common.values.StringValue;
import dev.cel.common.values.StructValue;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The CEL value of a Flink ROW: a struct whose fields are the CEL values of the ROW fields.
 *
 * <p>A ROW has a struct type at compile time, so it must also behave as a struct at runtime. A
 * plain Java map does not: on a map, {@code has(address.city)} only checks that the key exists, so
 * it is true for a NULL field. Here a NULL field is not set: {@code has(address.city)} is false,
 * and {@code address.city} gives null, so {@code address.city == null} is true.
 *
 * <p>The runtime reads the fields through this class only with {@code enableCelValue} in the CEL
 * options.
 */
final class RowValue extends StructValue<StringValue> {

  /** Converts a field value to a CEL value. The field values are never protobuf messages. */
  private static final BaseProtoCelValueConverter FIELD_VALUE_CONVERTER =
      new BaseProtoCelValueConverter() {
        @Override
        public CelValue fromProtoMessageToCelValue(MessageLite message) {
          throw new UnsupportedOperationException(
              "A ROW field holds no protobuf message, but got " + message.getClass().getName());
        }
      };

  private final CelType structType;

  /** The CEL value of each field that CEL can hold, by field name. A NULL field is null. */
  private final Map<String, Object> celFields;

  RowValue(CelType structType, Map<String, Object> celFields) {
    this.structType = structType;
    this.celFields = celFields;
  }

  /** The CEL value of each field, by field name. A NULL field is null. */
  Map<String, Object> celFields() {
    return celFields;
  }

  @Override
  public Object value() {
    return this;
  }

  @Override
  public boolean isZeroValue() {
    return celFields.values().stream().allMatch(Objects::isNull);
  }

  @Override
  public CelType celType() {
    return structType;
  }

  @Override
  public CelValue select(StringValue fieldName) {
    var celField = celFields.get(fieldName.value());
    return FIELD_VALUE_CONVERTER.fromJavaObjectToCelValue(
        celField == null ? NullValue.NULL_VALUE : celField);
  }

  @Override
  public Optional<CelValue> find(StringValue fieldName) {
    return celFields.get(fieldName.value()) == null
        ? Optional.empty()
        : Optional.of(select(fieldName));
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof RowValue otherRow
        && structType.equals(otherRow.structType)
        && celFields.equals(otherRow.celFields);
  }

  @Override
  public int hashCode() {
    return Objects.hash(structType, celFields);
  }

  @Override
  public String toString() {
    return celFields.toString();
  }
}
