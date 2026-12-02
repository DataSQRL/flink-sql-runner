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
import com.datasqrl.flinkrunner.connector.duckdb.QueryErrors.QueryRejectedException;
import java.sql.Connection;
import java.sql.Statement;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.apache.flink.configuration.ReadableConfig;

/**
 * One lookup's query, from the moment it is submitted until a query thread is done with it. It
 * holds the future the lookup waits for, the connection the query borrows and the statement of its
 * running attempt, and it is the query a {@link DuckDbQueryExtension} gets to run.
 */
final class QueryRun<T> implements DuckDbQueryExtension.Query<T>, Runnable {

  private final DuckDbDatabase database;
  private final String label;
  private final String sql;
  private final Function<String, Object> key;
  private final ReadableConfig enterpriseOptions;
  private final StatementTask<T> task;
  private final CompletableFuture<T> result = new CompletableFuture<>();
  // Both are set by the query thread and may be read by threads of the extension.
  private volatile Connection connection;
  private volatile Statement statement;

  QueryRun(
      DuckDbDatabase database,
      String label,
      String sql,
      Function<String, Object> key,
      ReadableConfig enterpriseOptions,
      StatementTask<T> task) {
    this.database = database;
    this.label = label;
    this.sql = sql;
    this.key = key;
    this.enterpriseOptions = enterpriseOptions;
    this.task = task;
  }

  /**
   * Completes when the query has a result or has failed. An extension that fails the query and a
   * database that closes complete it earlier, while the query may still run.
   */
  CompletableFuture<T> result() {
    return result;
  }

  /** Runs the query on the calling query thread, through the extension. */
  @Override
  public void run() {
    try {
      connection = database.borrowConnection();
      try {
        result.complete(database.extension().run(this));
      } finally {
        database.returnConnection(connection);
      }
    } catch (Throwable t) {
      database.reportIfFatal(t);
      result.completeExceptionally(t);
    }
  }

  @Override
  public T attempt() throws Exception {
    try (Statement current = connection.createStatement()) {
      // Published before the check, so an extension that fails the query in between can cancel it.
      statement = current;
      try {
        if (result.isDone()) {
          throw new CancellationException("The query was failed before this attempt started");
        }
        return task.execute(current, result::isDone);
      } finally {
        statement = null;
      }
    }
  }

  @Override
  public void fail(String message) {
    result.completeExceptionally(new QueryRejectedException(message));
  }

  @Override
  public boolean isDone() {
    return result.isDone();
  }

  @Override
  public Connection connection() {
    return connection;
  }

  @Override
  @Nullable
  public Statement statement() {
    return statement;
  }

  @Override
  public String label() {
    return label;
  }

  @Override
  public String sql() {
    return sql;
  }

  @Override
  @Nullable
  public Object key(String column) {
    return key.apply(column);
  }

  @Override
  public ReadableConfig enterpriseOptions() {
    return enterpriseOptions;
  }
}
