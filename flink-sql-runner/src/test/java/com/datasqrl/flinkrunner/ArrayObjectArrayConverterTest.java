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
package com.datasqrl.flinkrunner;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import lombok.SneakyThrows;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.data.conversion.DataStructureConverters;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

/** Tests the patched copy of Flink's {@code ArrayObjectArrayConverter} (FLINK-29547). */
class ArrayObjectArrayConverterTest {

  @Test
  void givenGenericArrayOnObjectArray_whenToExternal_thenReturnsArrayOfElementClass() {
    var converter = DataStructureConverters.getConverter(DataTypes.ARRAY(DataTypes.INT()));
    converter.open(getClass().getClassLoader());

    var external = converter.toExternal(new GenericArrayData(new Object[] {3, null, 1}));

    assertThat(external).isInstanceOf(Integer[].class).isEqualTo(new Integer[] {3, null, 1});
  }

  @Test
  void givenGenericArrayOnElementClassArray_whenToExternal_thenReturnsBackingArray() {
    var converter = DataStructureConverters.getConverter(DataTypes.ARRAY(DataTypes.INT()));
    converter.open(getClass().getClassLoader());
    var backing = new Integer[] {3, null, 1};

    var external = converter.toExternal(new GenericArrayData(backing));

    assertThat(external).isSameAs(backing);
  }

  @Test
  void givenGenericArrayOnElementSubclassArray_whenToExternal_thenReturnsBackingArray() {
    var converter =
        DataStructureConverters.getConverter(
            DataTypes.ARRAY(DataTypes.STRING().bridgedTo(StringData.class)));
    converter.open(getClass().getClassLoader());
    var backing = new BinaryStringData[] {BinaryStringData.fromString("a")};

    var external = converter.toExternal(new GenericArrayData(backing));

    assertThat(external).isSameAs(backing);
  }

  @Test
  @SneakyThrows
  void givenArraySortOfIntArray_whenPassedToFunction_thenFunctionReceivesIntegerArray() {
    var env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
    env.getConfig().set("parallelism.default", "1");
    // A generated source, so that the planner can't compute the array function up front
    env.executeSql(
        "CREATE TEMPORARY TABLE src (x INT) WITH ('connector' = 'datagen',"
            + " 'fields.x.kind' = 'sequence', 'fields.x.start' = '3', 'fields.x.end' = '3')");
    env.createTemporarySystemFunction("array_length", IntegerArrayLength.class);

    var rows = new ArrayList<Row>();
    try (var result =
        env.executeSql("SELECT array_length(ARRAY_SORT(ARRAY[x, CAST(NULL AS INT), 1])) FROM src")
            .collect()) {
      result.forEachRemaining(rows::add);
    }

    assertThat(rows).containsExactly(Row.of(3));
  }

  /** Returns the length of an {@code ARRAY<INT>}, which Flink passes as an {@code Integer[]}. */
  public static class IntegerArrayLength extends ScalarFunction {

    public Integer eval(Integer[] array) {
      return array.length;
    }
  }
}
