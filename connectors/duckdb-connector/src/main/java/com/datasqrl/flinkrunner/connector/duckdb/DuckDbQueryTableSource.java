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

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.abilities.SupportsReadingMetadata;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;

/**
 * A lookup-only table whose lookups run the {@code query} key in DuckDB.
 *
 * <p>The statistics and the error of each query are the metadata column {@value
 * #EXECUTION_METADATA}: {@code query_execution ROW<...> METADATA FROM 'execution'}.
 */
final class DuckDbQueryTableSource implements LookupTableSource, SupportsReadingMetadata {

  /** Metadata key of a query's statistics and error. */
  static final String EXECUTION_METADATA = "execution";

  /** The key column that {@code query.max-age} takes the time a lookup was scheduled from. */
  static final String MAX_AGE_TIMESTAMP_COLUMN = "query_timestamp_millis";

  static final DataType EXECUTION_TYPE =
      DataTypes.ROW(
          DataTypes.FIELD("timeMs", DataTypes.BIGINT()),
          DataTypes.FIELD("numRecords", DataTypes.BIGINT()),
          DataTypes.FIELD("numFiles", DataTypes.BIGINT()),
          DataTypes.FIELD("fileSizeBytes", DataTypes.BIGINT()),
          DataTypes.FIELD("errorMsg", DataTypes.STRING()));

  private final QueryTableSchema schema;
  private final DuckDbConfig config;
  private final long maxRows;
  // The enterprise options of the table that apply to one query.
  private final Map<String, String> queryEnterpriseOptions;
  // Whether the table declares the execution metadata column. Set by the planner.
  private boolean execution;

  DuckDbQueryTableSource(
      QueryTableSchema schema,
      DuckDbConfig config,
      long maxRows,
      Map<String, String> queryEnterpriseOptions) {
    this.schema = schema;
    this.config = config;
    this.maxRows = maxRows;
    this.queryEnterpriseOptions = queryEnterpriseOptions;
  }

  @Override
  public Map<String, DataType> listReadableMetadata() {
    return Map.of(EXECUTION_METADATA, EXECUTION_TYPE);
  }

  @Override
  public void applyReadableMetadata(List<String> metadataKeys, DataType producedDataType) {
    execution = metadataKeys.contains(EXECUTION_METADATA);
  }

  /**
   * The column decides whether a failed query fails the job, so the table's declaration counts, not
   * whether a query selects the column.
   */
  @Override
  public boolean supportsMetadataProjection() {
    return false;
  }

  @Override
  public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
    // Each entry is the index path of one key field. A path longer than one is a nested field.
    var keys = new LinkedHashSet<Integer>();
    for (int[] path : context.getKeys()) {
      if (path.length != 1) {
        throw new ValidationException(
            "A lookup join on a duckdb-query table can only use top-level columns as keys, but"
                + " got the key path "
                + Arrays.toString(path));
      }
      keys.add(path[0]);
    }
    int[] keyIndexes = keys.stream().mapToInt(Integer::intValue).toArray();

    if (!keys.contains(schema.queryIndex())) {
      throw new ValidationException(
          "A lookup join on a duckdb-query table must have an equality condition on column '"
              + schema.name(schema.queryIndex())
              + "'");
    }
    // query.max-age needs the lookup's timestamp and an error row for a lookup that is too old.
    var maxAge =
        Configuration.fromMap(queryEnterpriseOptions).get(DuckDbQueryTableFactory.QUERY_MAX_AGE);
    int timestamp = schema.indexOf(MAX_AGE_TIMESTAMP_COLUMN);
    if (!maxAge.isZero() && !keys.contains(timestamp)) {
      throw new ValidationException(
          "query.max-age takes the age of a lookup from column '"
              + MAX_AGE_TIMESTAMP_COLUMN
              + "', so the lookup join must have an equality condition on it");
    }
    if (!maxAge.isZero() && schema.logicalType(timestamp).getTypeRoot() != LogicalTypeRoot.BIGINT) {
      throw new ValidationException(
          "query.max-age needs column '"
              + schema.name(timestamp)
              + "' as BIGINT (epoch milliseconds), but it is "
              + schema.logicalType(timestamp));
    }
    if (!maxAge.isZero() && !execution) {
      throw new ValidationException(
          "query.max-age needs the metadata column '"
              + EXECUTION_METADATA
              + "' (query_execution ROW<...> METADATA FROM '"
              + EXECUTION_METADATA
              + "'). Without it, a lookup that is too old fails the job, and the restarted job"
              + " replays the same old lookups");
    }
    for (int i = 0; i < schema.size(); i++) {
      if (keys.contains(i)) {
        continue;
      }
      // Flink reads a NOT NULL column without a null check and would turn the NULL into a value.
      if (!schema.logicalType(i).isNullable()) {
        throw new ValidationException(
            "Column '"
                + schema.name(i)
                + "' must be nullable, because it is not a key of the lookup join: the"
                + " duckdb-query connector leaves it NULL on the execution row and when a query"
                + " returns no such column. Declare it without NOT NULL and outside the primary"
                + " key");
      }
      if (schema.isResultColumn(i) && !DuckDbValueConverter.isSupported(schema.logicalType(i))) {
        throw new ValidationException(
            "Column '"
                + schema.name(i)
                + "' has type "
                + schema.logicalType(i)
                + ", which the duckdb-query connector cannot read from a DuckDB result");
      }
    }

    return AsyncLookupFunctionProvider.of(
        new DuckDbQueryLookupFunction(
            schema, keyIndexes, execution, config, maxRows, queryEnterpriseOptions));
  }

  @Override
  public DynamicTableSource copy() {
    var copy = new DuckDbQueryTableSource(schema, config, maxRows, queryEnterpriseOptions);
    copy.execution = execution;
    return copy;
  }

  @Override
  public String asSummaryString() {
    return DuckDbQueryTableFactory.IDENTIFIER;
  }
}
