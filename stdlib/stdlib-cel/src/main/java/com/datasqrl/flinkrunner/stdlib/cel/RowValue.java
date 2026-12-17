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

import dev.cel.common.types.CelType;
import dev.cel.common.values.NullValue;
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
 * <p>{@link #value()} is the struct itself: the runtime unwraps a CEL value to its {@code value()},
 * and only a {@link dev.cel.common.values.SelectableValue} keeps the struct semantics above.
 */
final class RowValue extends StructValue<String, RowValue> {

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
  public RowValue value() {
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
  public Object select(String fieldName) {
    var celField = celFields.get(fieldName);
    return celField == null ? NullValue.NULL_VALUE : celField;
  }

  @Override
  public Optional<Object> find(String fieldName) {
    return Optional.ofNullable(celFields.get(fieldName));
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
