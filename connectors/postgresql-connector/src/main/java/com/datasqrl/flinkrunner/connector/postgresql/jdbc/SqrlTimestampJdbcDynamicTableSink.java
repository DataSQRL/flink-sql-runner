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
package com.datasqrl.flinkrunner.connector.postgresql.jdbc;

import com.datasqrl.flinkrunner.connector.postgresql.jdbc.SqrlPostgresOptions.OnConflictAction;
import java.util.Arrays;
import java.util.List;
import java.util.function.Function;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.core.database.dialect.JdbcDialect;
import org.apache.flink.connector.jdbc.core.table.sink.JdbcDynamicTableSink;
import org.apache.flink.connector.jdbc.datasource.connections.SimpleJdbcConnectionProvider;
import org.apache.flink.connector.jdbc.internal.GenericJdbcSinkFunction;
import org.apache.flink.connector.jdbc.internal.JdbcOutputFormat;
import org.apache.flink.connector.jdbc.internal.executor.JdbcBatchStatementExecutor;
import org.apache.flink.connector.jdbc.internal.executor.TableBufferReducedStatementExecutor;
import org.apache.flink.connector.jdbc.internal.executor.TableSimpleStatementExecutor;
import org.apache.flink.connector.jdbc.internal.options.InternalJdbcConnectionOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcDmlOptions;
import org.apache.flink.connector.jdbc.statement.FieldNamedPreparedStatement;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.legacy.SinkFunctionProvider;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

/**
 * Writes a table with a primary key and {@link OnConflictAction#TIMESTAMP} like {@link
 * JdbcDynamicTableSink}, but reduces the rows of a flush with {@link
 * TimestampReducedStatementExecutor}, so that the newest row of each key reaches the upsert
 * statement instead of the last one. The executors are built as in Flink's {@code
 * JdbcOutputFormatBuilder}, which keeps its own private. The timestamp column is the one of the
 * {@link SqrlPostgresDialect}.
 */
public class SqrlTimestampJdbcDynamicTableSink extends JdbcDynamicTableSink {

  private final InternalJdbcConnectionOptions jdbcOptions;
  private final JdbcExecutionOptions executionOptions;
  private final JdbcDmlOptions dmlOptions;
  private final DataType physicalRowDataType;

  public SqrlTimestampJdbcDynamicTableSink(
      InternalJdbcConnectionOptions jdbcOptions,
      JdbcExecutionOptions executionOptions,
      JdbcDmlOptions dmlOptions,
      DataType physicalRowDataType) {

    super(jdbcOptions, executionOptions, dmlOptions, physicalRowDataType);
    this.jdbcOptions = jdbcOptions;
    this.executionOptions = executionOptions;
    this.dmlOptions = dmlOptions;
    this.physicalRowDataType = physicalRowDataType;
  }

  @Override
  public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
    // Locals only: the executor factory is serialized with the job, and this sink is not
    var dml = dmlOptions;
    var fieldTypes =
        DataType.getFieldDataTypes(physicalRowDataType).stream()
            .map(DataType::getLogicalType)
            .toArray(LogicalType[]::new);

    var outputFormat =
        new JdbcOutputFormat<RowData, RowData, JdbcBatchStatementExecutor<RowData>>(
            new SimpleJdbcConnectionProvider(jdbcOptions),
            executionOptions,
            () -> createExecutor(dml, fieldTypes));

    return SinkFunctionProvider.of(
        new GenericJdbcSinkFunction<>(outputFormat), jdbcOptions.getParallelism());
  }

  private static JdbcBatchStatementExecutor<RowData> createExecutor(
      JdbcDmlOptions dmlOptions, LogicalType[] fieldTypes) {

    var dialect = (SqrlPostgresDialect) dmlOptions.getDialect();
    var tableName = dmlOptions.getTableName();
    var fieldNames = dmlOptions.getFieldNames();
    var keyNames = dmlOptions.getKeyFields().orElseThrow();
    var keyFields = Arrays.stream(keyNames).mapToInt(List.of(fieldNames)::indexOf).toArray();
    var keyTypes =
        Arrays.stream(keyFields).mapToObj(i -> fieldTypes[i]).toArray(LogicalType[]::new);
    var timestampField = List.of(fieldNames).indexOf(dialect.getOnConflictTimestampCol());

    var upsertSql = dialect.getUpsertStatement(tableName, fieldNames, keyNames).orElseThrow();
    var deleteSql = dialect.getDeleteStatement(tableName, keyNames);

    var keyExtractor = createKeyExtractor(fieldTypes, keyFields);

    return new TimestampReducedStatementExecutor(
        new TableBufferReducedStatementExecutor(
            createSimpleRowExecutor(dialect, fieldNames, fieldTypes, upsertSql),
            createSimpleRowExecutor(dialect, keyNames, keyTypes, deleteSql),
            keyExtractor),
        keyExtractor,
        RowData.createFieldGetter(fieldTypes[timestampField], timestampField));
  }

  private static JdbcBatchStatementExecutor<RowData> createSimpleRowExecutor(
      JdbcDialect dialect, String[] fieldNames, LogicalType[] fieldTypes, String sql) {

    return new TableSimpleStatementExecutor(
        connection -> FieldNamedPreparedStatement.prepareStatement(connection, sql, fieldNames),
        dialect.getRowConverter(RowType.of(fieldTypes)));
  }

  private static Function<RowData, RowData> createKeyExtractor(
      LogicalType[] fieldTypes, int[] keyFields) {

    var fieldGetters =
        Arrays.stream(keyFields)
            .mapToObj(i -> RowData.createFieldGetter(fieldTypes[i], i))
            .toArray(RowData.FieldGetter[]::new);

    return row -> {
      var key = new GenericRowData(fieldGetters.length);
      for (var i = 0; i < fieldGetters.length; i++) {
        key.setField(i, fieldGetters[i].getFieldOrNull(row));
      }

      return key;
    };
  }

  @Override
  public DynamicTableSink copy() {
    return new SqrlTimestampJdbcDynamicTableSink(
        jdbcOptions, executionOptions, dmlOptions, physicalRowDataType);
  }
}
