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

import static org.apache.flink.table.data.RowData.createFieldGetter;

import java.time.Duration;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.Function;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.core.database.dialect.JdbcDialect;
import org.apache.flink.connector.jdbc.core.table.sink.JdbcDynamicTableSink;
import org.apache.flink.connector.jdbc.datasource.connections.SimpleJdbcConnectionProvider;
import org.apache.flink.connector.jdbc.internal.GenericJdbcSinkFunction;
import org.apache.flink.connector.jdbc.internal.JdbcOutputFormat;
import org.apache.flink.connector.jdbc.internal.executor.JdbcBatchStatementExecutor;
import org.apache.flink.connector.jdbc.internal.executor.TableBufferReducedStatementExecutor;
import org.apache.flink.connector.jdbc.internal.executor.TableBufferedStatementExecutor;
import org.apache.flink.connector.jdbc.internal.executor.TableInsertOrUpdateStatementExecutor;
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
 * {@link JdbcDynamicTableSink} writing through {@link SqrlJdbcOutputFormat}. The statement
 * executors are built the same way as in Flink's {@code JdbcOutputFormatBuilder}.
 */
public class SqrlJdbcDynamicTableSink extends JdbcDynamicTableSink {

  private final InternalJdbcConnectionOptions jdbcOptions;
  private final JdbcExecutionOptions executionOptions;
  private final JdbcDmlOptions dmlOptions;
  private final DataType physicalRowDataType;
  private final Duration retryTimeout;

  public SqrlJdbcDynamicTableSink(
      InternalJdbcConnectionOptions jdbcOptions,
      JdbcExecutionOptions executionOptions,
      JdbcDmlOptions dmlOptions,
      DataType physicalRowDataType,
      Duration retryTimeout) {
    super(jdbcOptions, executionOptions, dmlOptions, physicalRowDataType);
    this.jdbcOptions = jdbcOptions;
    this.executionOptions = executionOptions;
    this.dmlOptions = dmlOptions;
    this.physicalRowDataType = physicalRowDataType;
    this.retryTimeout = retryTimeout;
  }

  @Override
  public SinkRuntimeProvider getSinkRuntimeProvider(DynamicTableSink.Context context) {
    return SinkFunctionProvider.of(
        new GenericJdbcSinkFunction<>(createOutputFormat()), jdbcOptions.getParallelism());
  }

  JdbcOutputFormat<RowData, ?, ?> createOutputFormat() {
    var fieldTypes =
        DataType.getFieldDataTypes(physicalRowDataType).stream()
            .map(DataType::getLogicalType)
            .toArray(LogicalType[]::new);
    var dml = dmlOptions;
    var keyed = dml.getKeyFields().map(keys -> keys.length > 0).orElse(false);
    return new SqrlJdbcOutputFormat<>(
        new SimpleJdbcConnectionProvider(jdbcOptions),
        executionOptions,
        keyed
            ? () -> createBufferReduceExecutor(dml, fieldTypes)
            : () -> createBufferedExecutor(dml, fieldTypes),
        retryTimeout);
  }

  private static JdbcBatchStatementExecutor<RowData> createBufferedExecutor(
      JdbcDmlOptions opt, LogicalType[] fieldTypes) {
    var sql = opt.getDialect().getInsertIntoStatement(opt.getTableName(), opt.getFieldNames());
    return new TableBufferedStatementExecutor(
        createSimpleRowExecutor(opt.getDialect(), opt.getFieldNames(), fieldTypes, sql));
  }

  private static JdbcBatchStatementExecutor<RowData> createBufferReduceExecutor(
      JdbcDmlOptions opt, LogicalType[] fieldTypes) {
    var dialect = opt.getDialect();
    var tableName = opt.getTableName();
    var fieldNames = opt.getFieldNames();
    var pkNames = opt.getKeyFields().orElseThrow();
    var pkFields = Arrays.stream(pkNames).mapToInt(Arrays.asList(fieldNames)::indexOf).toArray();
    var pkTypes = Arrays.stream(pkFields).mapToObj(f -> fieldTypes[f]).toArray(LogicalType[]::new);

    var upsertExecutor =
        dialect
            .getUpsertStatement(tableName, fieldNames, pkNames)
            .map(sql -> createSimpleRowExecutor(dialect, fieldNames, fieldTypes, sql))
            .orElseGet(
                () ->
                    createInsertOrUpdateExecutor(
                        dialect, tableName, fieldNames, fieldTypes, pkFields, pkNames, pkTypes));
    var deleteExecutor =
        createSimpleRowExecutor(
            dialect, pkNames, pkTypes, dialect.getDeleteStatement(tableName, pkNames));
    return new TableBufferReducedStatementExecutor(
        upsertExecutor, deleteExecutor, createRowKeyExtractor(fieldTypes, pkFields));
  }

  private static JdbcBatchStatementExecutor<RowData> createSimpleRowExecutor(
      JdbcDialect dialect, String[] fieldNames, LogicalType[] fieldTypes, String sql) {
    return new TableSimpleStatementExecutor(
        connection -> FieldNamedPreparedStatement.prepareStatement(connection, sql, fieldNames),
        dialect.getRowConverter(RowType.of(fieldTypes)));
  }

  private static JdbcBatchStatementExecutor<RowData> createInsertOrUpdateExecutor(
      JdbcDialect dialect,
      String tableName,
      String[] fieldNames,
      LogicalType[] fieldTypes,
      int[] pkFields,
      String[] pkNames,
      LogicalType[] pkTypes) {
    var existStmt = dialect.getRowExistsStatement(tableName, pkNames);
    var insertStmt = dialect.getInsertIntoStatement(tableName, fieldNames);
    var updateStmt = dialect.getUpdateStatement(tableName, fieldNames, pkNames);
    return new TableInsertOrUpdateStatementExecutor(
        connection -> FieldNamedPreparedStatement.prepareStatement(connection, existStmt, pkNames),
        connection ->
            FieldNamedPreparedStatement.prepareStatement(connection, insertStmt, fieldNames),
        connection ->
            FieldNamedPreparedStatement.prepareStatement(connection, updateStmt, fieldNames),
        dialect.getRowConverter(RowType.of(pkTypes)),
        dialect.getRowConverter(RowType.of(fieldTypes)),
        dialect.getRowConverter(RowType.of(fieldTypes)),
        createRowKeyExtractor(fieldTypes, pkFields));
  }

  private static Function<RowData, RowData> createRowKeyExtractor(
      LogicalType[] logicalTypes, int[] pkFields) {
    var fieldGetters =
        Arrays.stream(pkFields)
            .mapToObj(f -> createFieldGetter(logicalTypes[f], f))
            .toArray(RowData.FieldGetter[]::new);
    return row -> {
      var pkRow = new GenericRowData(fieldGetters.length);
      for (var i = 0; i < fieldGetters.length; i++) {
        pkRow.setField(i, fieldGetters[i].getFieldOrNull(row));
      }
      return pkRow;
    };
  }

  @Override
  public DynamicTableSink copy() {
    return new SqrlJdbcDynamicTableSink(
        jdbcOptions, executionOptions, dmlOptions, physicalRowDataType, retryTimeout);
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof SqrlJdbcDynamicTableSink that
        && super.equals(o)
        && Objects.equals(retryTimeout, that.retryTimeout);
  }

  @Override
  public int hashCode() {
    return Objects.hash(super.hashCode(), retryTimeout);
  }
}
