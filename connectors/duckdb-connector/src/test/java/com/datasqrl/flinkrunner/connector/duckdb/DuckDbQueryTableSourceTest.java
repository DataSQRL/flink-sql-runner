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

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;

class DuckDbQueryTableSourceTest {

  @Test
  void givenNestedKeyPath_whenLookupProviderIsCreated_thenItIsRejected() {
    var columns =
        DataTypes.ROW(
            DataTypes.FIELD("query", DataTypes.STRING()),
            DataTypes.FIELD("id", DataTypes.BIGINT()),
            DataTypes.FIELD("r", DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT()))));
    var source =
        new DuckDbQueryTableSource(
            QueryTableSchema.of((RowType) columns.getLogicalType()),
            TestDuckDbConfig.defaults(),
            10,
            Map.of());

    // Read as two top-level keys, [2, 0] would pass as the keys 'r' and 'query'.
    assertThatThrownBy(() -> source.getLookupRuntimeProvider(keys(new int[] {2, 0})))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("top-level columns")
        .hasMessageContaining("[2, 0]");
  }

  /** The planner only sends paths of length one, so a nested path needs a hand-made context. */
  private static LookupTableSource.LookupContext keys(int[]... paths) {
    return new LookupTableSource.LookupContext() {
      @Override
      public int[][] getKeys() {
        return paths;
      }

      @Override
      public boolean preferCustomShuffle() {
        return false;
      }

      @Override
      public <T> TypeInformation<T> createTypeInformation(DataType producedDataType) {
        throw new UnsupportedOperationException();
      }

      @Override
      public <T> TypeInformation<T> createTypeInformation(LogicalType producedLogicalType) {
        throw new UnsupportedOperationException();
      }

      @Override
      public DynamicTableSource.DataStructureConverter createDataStructureConverter(
          DataType producedDataType) {
        throw new UnsupportedOperationException();
      }
    };
  }
}
