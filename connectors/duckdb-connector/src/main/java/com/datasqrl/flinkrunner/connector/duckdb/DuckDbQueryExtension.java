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

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import javax.annotation.Nullable;
import org.apache.flink.configuration.ReadableConfig;

/**
 * Adds behavior to the DuckDB databases of the {@code duckdb-query} connector, such as timeouts,
 * retries or profiling. The connector works without one.
 *
 * <p>The connector finds an implementation with {@link java.util.ServiceLoader}, so its jar has to
 * be in Flink's {@code lib/} directory or a subdirectory of it. At most one may be present.
 */
public interface DuckDbQueryExtension {

  /**
   * Raised on every incompatible change to this interface, its nested interfaces or the enterprise
   * options that {@link DuckDbQueryTableFactory} declares.
   */
  int API_VERSION = 1;

  /**
   * Implement as {@code return API_VERSION;}. The compiler inlines the constant, so this reports
   * the version the extension was built against, and the connector rejects any other.
   */
  int apiVersion();

  /**
   * Called once per database, after its settings and before init SQL, so that a secret the
   * extension creates is there for the {@code ATTACH} statements of init SQL. The session closes
   * before the database does.
   */
  Session open(Database database) throws Exception;

  /** The database a session belongs to. */
  interface Database {

    /**
     * The enterprise options of the tables that apply to the whole database, such as {@link
     * DuckDbQueryTableFactory#QUERY_CANCEL_MEMORY_PERCENT} or {@link
     * DuckDbQueryTableFactory#AWS_CREDENTIAL_CHAIN}. An option the tables do not set has its
     * default.
     */
    ReadableConfig enterpriseOptions();

    /**
     * Runs a statement on the database's root connection. Settings and secrets it creates apply to
     * the connections of all queries. Any thread may call it, also a query thread inside {@link
     * Session#run}: DuckDB runs the statements of one connection one after the other.
     */
    void execute(String sql) throws SQLException;
  }

  /** The hook of one database. Several query threads call it at the same time. */
  interface Session extends AutoCloseable {

    /**
     * Runs a query on the calling query thread, and returns when that thread is done with it. The
     * default makes one attempt.
     */
    default <T> T run(Query<T> query) throws Exception {
      return query.attempt();
    }

    @Override
    default void close() {}
  }

  /** One lookup's query, as handed to {@link Session#run}. */
  interface Query<T> {

    /** What the query does with its result: {@code collect} or {@code export}. */
    String label();

    /** The query text, for logs. */
    String sql();

    /**
     * The enterprise options that apply to one query, {@link DuckDbQueryTableFactory#QUERY_TIMEOUT}
     * and {@link DuckDbQueryTableFactory#QUERY_MAX_AGE}, as the table of this lookup sets them.
     */
    ReadableConfig enterpriseOptions();

    /**
     * The value of a key column of the lookup join, by column name ignoring case, in Flink's
     * internal format (a {@code Long} for {@code BIGINT}, a {@code StringData} for {@code STRING}).
     * {@code null} when the column is not a key of the join or its value is NULL.
     */
    @Nullable
    Object key(String column);

    /**
     * The connection the query runs on. No other query uses it until {@link Session#run} returns.
     */
    Connection connection();

    /**
     * The statement of the running attempt, or {@code null} between attempts. Another thread may
     * call {@link Statement#cancel()} on it to stop DuckDB.
     */
    @Nullable
    Statement statement();

    /**
     * Runs the query once on the calling thread. Fails with a {@link
     * java.util.concurrent.CancellationException} when the lookup is already done.
     */
    T attempt() throws Exception;

    /** Whether the lookup already finished, because it was failed or its database closed. */
    boolean isDone();

    /**
     * Fails the lookup with this message, which becomes the {@code errorMsg} of its execution row.
     * DuckDB keeps running the attempt until its {@link #statement()} is cancelled.
     */
    void fail(String message);
  }
}
