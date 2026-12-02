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

import com.datasqrl.flinkrunner.connector.duckdb.DuckDbDatabase.StatementTask;
import com.datasqrl.flinkrunner.connector.duckdb.DuckDbValueConverter.ColumnReader;
import com.datasqrl.flinkrunner.connector.duckdb.QueryErrors.DatabaseClosedException;
import com.datasqrl.flinkrunner.connector.duckdb.QueryErrors.QueryRejectedException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.core.fs.Path;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.FunctionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs the {@code query} lookup key in DuckDB and returns its rows, or writes them as Parquet to
 * the {@code output_path} key. A table with the {@code execution} metadata column gets one more row
 * per lookup with the query's statistics or its error; without the column a failed query fails the
 * lookup. A fatal error of DuckDB and a JVM {@link Error} always fail the lookup.
 */
public final class DuckDbQueryLookupFunction extends AsyncLookupFunction {

  private static final Logger LOG = LoggerFactory.getLogger(DuckDbQueryLookupFunction.class);

  @VisibleForTesting static final String OUTPUT_FILE_NAME = "data_0.parquet";

  // A keyword that starts a query that can be a CTE body, or an opening parenthesis.
  private static final Pattern CTE_BODY_START =
      Pattern.compile(
          "(?:(?:select|with|from|values|table|pivot|pivot_wider|unpivot|pivot_longer)\\b|\\()",
          Pattern.CASE_INSENSITIVE);
  private static final String RESULT_CTE = "__lookup_result";
  private static final String RESULT_ROW = "__lookup_row";

  private final QueryTableSchema schema;
  // Whether rows end in the execution metadata column, after the table's physical columns.
  private final boolean execution;
  private final DuckDbConfig config;
  // query.max-rows; zero for no limit.
  private final long maxRows;
  // The enterprise options of the table that apply to one query.
  private final Map<String, String> queryEnterpriseOptions;
  private final int[] keyIndexes;
  // Lookup key position of each table column, or -1.
  private final int[] keyPositions;

  private transient DuckDbDatabases.Lease lease;
  private transient ReadableConfig queryOptions;
  private transient RowData.FieldGetter[] keyGetters;
  private transient ColumnReader[] readers;

  DuckDbQueryLookupFunction(
      QueryTableSchema schema,
      int[] keyIndexes,
      boolean execution,
      DuckDbConfig config,
      long maxRows,
      Map<String, String> queryEnterpriseOptions) {
    this.schema = schema;
    this.execution = execution;
    this.config = config;
    this.maxRows = maxRows;
    this.queryEnterpriseOptions = Map.copyOf(queryEnterpriseOptions);
    this.keyIndexes = keyIndexes.clone();
    this.keyPositions = new int[schema.size()];
    Arrays.fill(keyPositions, -1);
    for (int position = 0; position < keyIndexes.length; position++) {
      keyPositions[keyIndexes[position]] = position;
    }
  }

  @Override
  public void open(FunctionContext context) throws Exception {
    super.open(context);
    open();
  }

  @VisibleForTesting
  void open() throws SQLException, InterruptedException {
    keyGetters = new RowData.FieldGetter[keyIndexes.length];
    for (int position = 0; position < keyIndexes.length; position++) {
      keyGetters[position] =
          RowData.createFieldGetter(schema.logicalType(keyIndexes[position]), position);
    }
    readers = new ColumnReader[schema.size()];
    for (int i = 0; i < schema.size(); i++) {
      if (keyPositions[i] < 0 && schema.isResultColumn(i)) {
        readers[i] = DuckDbValueConverter.reader(schema.logicalType(i));
      }
    }
    queryOptions = Configuration.fromMap(queryEnterpriseOptions);
    lease = DuckDbDatabases.acquire(config);
    var enterpriseOptions = new TreeSet<>(config.enterpriseOptions().keySet());
    enterpriseOptions.addAll(queryEnterpriseOptions.keySet());
    if (!enterpriseOptions.isEmpty() && !lease.database().hasExtension()) {
      LOG.warn(
          "The enterprise options {} need the DataSQRL Enterprise extension, which is not on the"
              + " class path. They have no effect.",
          String.join(", ", enterpriseOptions));
    }
  }

  @Override
  public void close() throws Exception {
    try {
      if (lease != null) {
        lease.close();
        lease = null;
      }
    } finally {
      super.close();
    }
  }

  @Override
  public CompletableFuture<Collection<RowData>> asyncLookup(RowData key) {
    var startNanos = new AtomicLong();
    CompletableFuture<Collection<RowData>> result;
    try {
      var database = lease.database();
      var query = queryFrom(key);
      var outputPath = stringKey(key, schema.outputPathIndex());
      boolean export = outputPath != null && !outputPath.isBlank();
      StatementTask<Collection<RowData>> task =
          export
              ? (statement, lookupDone) ->
                  export(key, query, outputPath.trim(), startNanos, statement)
              : (statement, lookupDone) -> collect(key, query, startNanos, statement, lookupDone);
      result =
          database.submit(
              export ? "export" : "collect",
              query,
              column -> keyValue(key, column),
              queryOptions,
              task);
    } catch (Exception e) {
      result = CompletableFuture.failedFuture(e);
    }

    return result.exceptionally(
        error -> {
          var cause = QueryErrors.unwrap(error);
          if (cause instanceof DatabaseClosedException) {
            // The database closes with its last lookup function, so the task is ending. A failed
            // lookup would fail it instead, for example when the job stops with a savepoint, which
            // holds the input of this lookup. Flink drops the empty result: it closes the task's
            // mailbox before it closes the function.
            return List.of();
          }
          if (!execution || QueryErrors.failsLookup(error)) {
            // With the execution column: not a failed query. The failed lookup makes Flink restart
            // the task, which reopens the database.
            throw new CompletionException(cause);
          }
          return List.of(
              executionRow(key, elapsedMillis(startNanos), 0L, 0L, 0L, QueryErrors.format(error)));
        });
  }

  /**
   * Reads the result into rows. It stops when the lookup is done before the result is read, for
   * example after a timeout. For a statement that {@link #materialized} leaves unchanged, closing
   * the result set is what stops DuckDB then.
   */
  @VisibleForTesting
  Collection<RowData> collect(
      RowData key,
      String query,
      AtomicLong startNanos,
      Statement statement,
      BooleanSupplier lookupDone)
      throws Exception {
    var rows = new ArrayList<RowData>();
    startNanos.compareAndSet(0L, System.nanoTime());
    try (ResultSet resultSet = statement.executeQuery(materialized(query, maxRows))) {
      var resultIndexes = resultIndexes(resultSet);
      while (resultSet.next()) {
        if (lookupDone.getAsBoolean()) {
          throw new CancellationException("The query was failed while its result was read");
        }
        if (maxRows > 0 && rows.size() >= maxRows) {
          LOG.warn(
              "Dropping the result of a query with more than {} rows (query.max-rows) after {}"
                  + " ms: {}",
              maxRows,
              elapsedMillis(startNanos),
              QueryErrors.forLog(query));
          throw new QueryRejectedException(
              "The query returned more than " + maxRows + " rows (query.max-rows)");
        }
        rows.add(dataRow(key, resultSet, resultIndexes));
      }
    }
    if (execution) {
      rows.add(executionRow(key, elapsedMillis(startNanos), rows.size(), 0L, 0L, null));
    }
    return rows;
  }

  /**
   * Wraps a query in a materialized CTE and sorts the CTE's rows by their position, so that DuckDB
   * runs all of it inside executeQuery, the only place where Statement.cancel() stops it. A
   * streamed result runs the rest of the query while the result set is read, so query.timeout and
   * the memory watchdog could not stop a query once it had returned its first rows. The
   * materialized result is also kept by DuckDB's buffer manager, so it counts against memory_limit
   * and can spill to temp_directory.
   *
   * <p>The sort is what makes DuckDB finish the CTE before executeQuery returns: DuckDB 2.0 streams
   * a materialized CTE to a query that only scans it. The CTE keeps the query's ORDER BY, also
   * under preserve_insertion_order = false, and the row number hands that order to the sort. The
   * rows are numbered on the scan of the CTE and not inside it, because the pipeline that feeds
   * row_number() OVER () runs on one thread, and inside the CTE that is the query's own scan.
   *
   * <p>The LIMIT lets query.max-rows stop the query at one row too many. Comments and semicolons
   * around the query are dropped. A statement that cannot be a CTE body runs unchanged.
   */
  @VisibleForTesting
  static String materialized(String query, long maxRows) {
    var body = Sql.body(query);
    if (!CTE_BODY_START.matcher(body).lookingAt()) {
      return query;
    }
    if (maxRows > 0 && maxRows < Long.MAX_VALUE) {
      body = "SELECT * FROM (\n%s\n) LIMIT %d".formatted(body, maxRows + 1);
    }
    return """
        WITH %1$s AS MATERIALIZED (
        %3$s
        )
        SELECT * EXCLUDE (%2$s) FROM (
        SELECT *, row_number() OVER () AS %2$s FROM %1$s
        ) ORDER BY %2$s"""
        .formatted(RESULT_CTE, RESULT_ROW, body);
  }

  /**
   * Writes the result to {@code <outputPath>/data_0.parquet}, replacing an earlier export's file.
   */
  private Collection<RowData> export(
      RowData key, String query, String outputPath, AtomicLong startNanos, Statement statement)
      throws Exception {
    var directory = stripTrailingSlashes(outputPath);
    createLocalDirectory(directory);
    var copy =
        "COPY (\n%s\n) TO %s (FORMAT parquet, RETURN_STATS)"
            .formatted(Sql.body(query), Sql.literal(directory + "/" + OUTPUT_FILE_NAME));

    long files = 0;
    long records = 0;
    long bytes = 0;
    startNanos.compareAndSet(0L, System.nanoTime());
    try (ResultSet resultSet = statement.executeQuery(copy)) {
      while (resultSet.next()) {
        files++;
        records += resultSet.getLong("count");
        bytes += resultSet.getLong("file_size_bytes");
      }
    }
    if (!execution) {
      return List.of();
    }
    return List.of(executionRow(key, elapsedMillis(startNanos), records, files, bytes, null));
  }

  /** DuckDB writes a local file only into an existing directory. Object stores need none. */
  private static void createLocalDirectory(String directory) throws IOException {
    var uri = new Path(directory).toUri();
    if (uri.getScheme() == null || "file".equalsIgnoreCase(uri.getScheme())) {
      Files.createDirectories(Paths.get(uri.getPath()));
    }
  }

  private static String stripTrailingSlashes(String path) {
    var result = path.trim();
    while (result.endsWith("/")) {
      result = result.substring(0, result.length() - 1);
    }
    return result;
  }

  // 1-based result set index of each table column, or 0. The first of duplicate names wins.
  private int[] resultIndexes(ResultSet resultSet) throws SQLException {
    var metadata = resultSet.getMetaData();
    var byName = new HashMap<String, Integer>();
    for (int i = 1; i <= metadata.getColumnCount(); i++) {
      byName.putIfAbsent(metadata.getColumnLabel(i).toLowerCase(Locale.ROOT), i);
    }
    var indexes = new int[schema.size()];
    for (int i = 0; i < schema.size(); i++) {
      if (readers[i] != null) {
        indexes[i] = byName.getOrDefault(schema.name(i).toLowerCase(Locale.ROOT), 0);
      }
    }
    return indexes;
  }

  private RowData dataRow(RowData key, ResultSet resultSet, int[] resultIndexes)
      throws SQLException {
    var row = new GenericRowData(rowArity());
    for (int i = 0; i < schema.size(); i++) {
      if (keyPositions[i] >= 0) {
        row.setField(i, keyGetters[keyPositions[i]].getFieldOrNull(key));
      } else if (resultIndexes[i] > 0) {
        row.setField(i, readers[i].read(resultSet, resultIndexes[i]));
      }
    }
    return row;
  }

  private RowData executionRow(
      RowData key, long timeMillis, long records, long files, long bytes, String error) {
    var row = new GenericRowData(rowArity());
    for (int i = 0; i < schema.size(); i++) {
      if (keyPositions[i] >= 0) {
        row.setField(i, keyGetters[keyPositions[i]].getFieldOrNull(key));
      }
    }
    row.setField(
        schema.size(),
        GenericRowData.of(
            timeMillis,
            records,
            files,
            bytes,
            error == null ? null : StringData.fromString(error)));
    return row;
  }

  private int rowArity() {
    return execution ? schema.size() + 1 : schema.size();
  }

  private String queryFrom(RowData key) throws QueryRejectedException {
    var query = stringKey(key, schema.queryIndex());
    if (query == null || query.isBlank()) {
      throw new QueryRejectedException("The lookup key '" + QueryTableSchema.QUERY + "' is empty");
    }
    return query;
  }

  /**
   * The value of the key column {@code column} in Flink's internal format, or {@code null} when the
   * column is not a key of the join or its value is NULL.
   */
  @VisibleForTesting
  @Nullable
  Object keyValue(RowData key, String column) {
    int index = schema.indexOf(column);
    if (index < 0 || keyPositions[index] < 0) {
      return null;
    }
    return keyGetters[keyPositions[index]].getFieldOrNull(key);
  }

  private String stringKey(RowData key, int tableIndex) {
    if (tableIndex < 0) {
      return null;
    }
    int position = keyPositions[tableIndex];
    if (position < 0 || key.isNullAt(position)) {
      return null;
    }
    return key.getString(position).toString();
  }

  private static long elapsedMillis(AtomicLong startNanos) {
    long start = startNanos.get();
    return start == 0L ? 0L : (System.nanoTime() - start) / 1_000_000L;
  }
}
