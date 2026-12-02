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

import com.datasqrl.flinkrunner.connector.duckdb.QueryErrors.DatabaseClosedException;
import com.datasqrl.flinkrunner.connector.extension.ConnectorExtensions;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.duckdb.DuckDBConnection;
import org.duckdb.DuckDBDriver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One embedded DuckDB database and the threads that run queries on it.
 *
 * <p>Every {@code jdbc:duckdb:} connection opens a separate in-memory database, so this class keeps
 * one root connection, runs the init statements on it, and opens one {@link
 * DuckDBConnection#duplicate()} per query thread. The duplicates share the database, its settings
 * and its secrets. A query borrows one of them for as long as it runs.
 */
final class DuckDbDatabase implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(DuckDbDatabase.class);

  /** Default of the {@code extension_directories} setting. The runner image and sqrl's set it. */
  static final String EXTENSION_DIRECTORY_ENV = "DUCKDB_EXTENSIONS_DIR";

  // DuckDB parses, binds and plans on the calling thread. With the JVM's default 1 MB stack, a
  // query with around 850 nested function calls overflows it and kills the JVM with SIGSEGV.
  static final long QUERY_THREAD_STACK_SIZE_BYTES = 8L * 1024L * 1024L;

  /** How long {@link #close()} waits for DuckDB to stop its queries. */
  static final Duration CLOSE_WAIT = Duration.ofSeconds(30);

  private static final AtomicInteger THREAD_COUNTER = new AtomicInteger();

  private static final DuckDbQueryExtension.Session NO_EXTENSION =
      new DuckDbQueryExtension.Session() {};

  // Databases whose close() stopped waiting while DuckDB still ran their queries. Guarded by
  // itself. An entry goes when the thread that closes the connections ends.
  private static final List<StillClosing> STILL_CLOSING = new ArrayList<>();

  private record StillClosing(DuckDbConfig config, long closedAtNanos, Thread closer) {}

  /** Work done with the statement of one query attempt. */
  @FunctionalInterface
  interface StatementTask<T> {
    /**
     * @param lookupDone whether the lookup already finished, because the query was failed or the
     *     database closed. Nobody reads the result then, so the task can stop.
     */
    T execute(Statement statement, BooleanSupplier lookupDone) throws Exception;
  }

  private final DuckDbConfig config;
  private final DuckDBConnection root;
  // As many as there are query threads, so a running query always finds one.
  private final List<Connection> connections;
  private final Queue<Connection> idleConnections;
  private final ThreadPoolExecutor executor;
  // The lookups that are queued or running, so that close() can fail the ones it leaves behind.
  private final Set<QueryRun<?>> inFlight = ConcurrentHashMap.newKeySet();
  private boolean closed;
  // DuckDB refuses every query on a database after a fatal error.
  private volatile boolean broken;
  private final DuckDbQueryExtension.Session extension;

  private DuckDbDatabase(
      DuckDbConfig config,
      DuckDBConnection root,
      List<Connection> connections,
      DuckDbQueryExtension.Session extension) {
    this.config = config;
    this.root = root;
    this.connections = connections;
    this.extension = extension;
    this.idleConnections = new ConcurrentLinkedQueue<>(connections);
    this.executor =
        new ThreadPoolExecutor(
            connections.size(),
            connections.size(),
            0L,
            TimeUnit.MILLISECONDS,
            new LinkedBlockingQueue<>(),
            daemonThreads("duckdb-query-", QUERY_THREAD_STACK_SIZE_BYTES));
  }

  static DuckDbDatabase open(DuckDbConfig config) throws SQLException {
    return open(
        config,
        System.getenv(EXTENSION_DIRECTORY_ENV),
        ConnectorExtensions.find(DuckDbQueryExtension.class, DuckDbQueryExtension.API_VERSION)
            .orElse(null));
  }

  @VisibleForTesting
  static DuckDbDatabase open(
      DuckDbConfig config,
      @Nullable String defaultExtensionDirectory,
      @Nullable DuckDbQueryExtension extension)
      throws SQLException {
    var stillClosing = stillClosing();
    if (!stillClosing.isEmpty()) {
      LOG.error(
          "Opening the DuckDB database '{}' while databases closed earlier still run queries that"
              + " DuckDB has not stopped: {}. Each of them keeps its memory and its threads until"
              + " its queries return. If this happens on every restart of the job, the TaskManager"
              + " runs out of memory. Restarting the TaskManager ends those queries.",
          config.database(),
          String.join(", ", stillClosing));
    }
    var properties = new Properties();
    // Stream results instead of materializing them, so query.max-rows stops a query early.
    properties.setProperty(DuckDBDriver.JDBC_STREAM_RESULTS, "true");
    // Use this class loader's driver, not whatever DriverManager has registered JVM-wide.
    var root =
        new DuckDBDriver().connect("jdbc:duckdb:", properties).unwrap(DuckDBConnection.class);
    var connections = new ArrayList<Connection>();
    var session = NO_EXTENSION;
    try {
      var sessionSettings = InitStatements.sessionSettings(root);
      InitStatements.run(
          root, InitStatements.forDatabase(config, defaultExtensionDirectory, sessionSettings));
      // Before init SQL, which may use what the extension sets up, such as a secret.
      if (extension != null) {
        session =
            openSession(
                extension,
                new ExtensionDatabase(Configuration.fromMap(config.enterpriseOptions()), root));
      }
      InitStatements.run(root, InitStatements.initSql(config));
      for (int i = 0; i < config.maxConcurrentQueries(); i++) {
        connections.add(root.duplicate());
      }
      var perConnection = InitStatements.forConnection(config, sessionSettings);
      InitStatements.run(root, perConnection);
      for (var connection : connections) {
        InitStatements.run(connection, perConnection);
      }
    } catch (SQLException | RuntimeException | Error e) {
      closeQuietly(session, e);
      connections.forEach(DuckDbDatabase::closeQuietly);
      closeQuietly(root);
      throw e;
    }
    return new DuckDbDatabase(config, root, connections, session);
  }

  /**
   * Opens the extension's session. An {@link Error} passes through: a jar built for another version
   * of the connector fails with a LinkageError.
   */
  private static DuckDbQueryExtension.Session openSession(
      DuckDbQueryExtension extension, DuckDbQueryExtension.Database database) throws SQLException {
    try {
      return extension.open(database);
    } catch (Exception e) {
      throw new SQLException(
          "The DuckDB query extension "
              + extension.getClass().getName()
              + " failed to start: "
              + e.getMessage(),
          e);
    }
  }

  DuckDbConfig config() {
    return config;
  }

  boolean hasExtension() {
    return extension != NO_EXTENSION;
  }

  /** Whether DuckDB reported a fatal error, after which it runs no query on this database. */
  boolean isBroken() {
    return broken;
  }

  /**
   * Runs a query on one of the query threads, through the extension if there is one.
   *
   * @param label names the kind of query in logs
   * @param query the query text, for logs
   * @param key the value of a key column of the lookup by name, as {@link
   *     DuckDbQueryExtension.Query#key} returns it; for the extension
   * @param enterpriseOptions the enterprise options of the lookup's table that apply per query
   */
  <T> CompletableFuture<T> submit(
      String label,
      String query,
      Function<String, Object> key,
      ReadableConfig enterpriseOptions,
      StatementTask<T> task) {
    var run = new QueryRun<>(this, label, query, key, enterpriseOptions, task);
    inFlight.add(run);
    run.result().whenComplete((value, error) -> inFlight.remove(run));
    executor.execute(run);
    return run.result();
  }

  DuckDbQueryExtension.Session extension() {
    return extension;
  }

  Connection borrowConnection() {
    return idleConnections.remove();
  }

  void returnConnection(Connection connection) {
    idleConnections.add(connection);
  }

  /** Remembers a fatal error of DuckDB, so that the database is replaced. */
  void reportIfFatal(Throwable error) {
    if (QueryErrors.isFatalDuckDbError(error) && !broken) {
      broken = true;
      LOG.error(
          "DuckDB reported a fatal error and refuses further queries on this database. Lookup"
              + " functions that open from now on get a new database.",
          error);
    }
  }

  @Override
  public void close() {
    close(CLOSE_WAIT);
  }

  /**
   * Closes the database and waits up to {@code wait} for DuckDB to stop its queries. The
   * connections close on a thread of their own: DuckDB cannot stop every query at once, and Flink
   * kills the TaskManager when a cancelled task has not ended after task.cancellation.timeout.
   */
  @VisibleForTesting
  void close(Duration wait) {
    if (closed) {
      return;
    }
    closed = true;
    try {
      extension.close();
    } catch (RuntimeException e) {
      LOG.warn("Closing the DuckDB query extension failed", e);
    } finally {
      // Also after an Error of the extension, which passes through.
      closeDatabase(wait);
    }
  }

  private void closeDatabase(Duration wait) {
    executor.shutdownNow();
    // Nobody waits for these lookups anymore. Failing them also lets go of the Flink operator
    // behind their futures, which a query thread that DuckDB cannot stop would keep alive. The
    // lookup function turns this exception into an empty result, so that it does not fail the task.
    for (var run : List.copyOf(inFlight)) {
      run.result().completeExceptionally(new DatabaseClosedException());
    }
    var closer =
        detachedDaemonThread(
            "duckdb-close",
            0,
            () -> {
              connections.forEach(DuckDbDatabase::closeQuietly);
              closeQuietly(root);
            });
    closer.start();
    try {
      closer.join(Math.max(1, wait.toMillis()));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    if (closer.isAlive()) {
      LOG.warn(
          "DuckDB has not stopped its queries yet. The database closes in the background and keeps"
              + " its memory until they return.");
      synchronized (STILL_CLOSING) {
        STILL_CLOSING.add(new StillClosing(config, System.nanoTime(), closer));
      }
    }
  }

  /**
   * The databases that are still closing behind queries DuckDB has not stopped, oldest first, each
   * as its name, how long ago it was closed and its {@code memory_limit}.
   */
  @VisibleForTesting
  static List<String> stillClosing() {
    synchronized (STILL_CLOSING) {
      STILL_CLOSING.removeIf(closing -> !closing.closer().isAlive());
      long now = System.nanoTime();
      var descriptions = new ArrayList<String>();
      for (var closing : STILL_CLOSING) {
        var memoryLimit =
            closing.config().settings().entrySet().stream()
                .filter(setting -> setting.getKey().equalsIgnoreCase("memory_limit"))
                .map(setting -> "memory_limit " + setting.getValue())
                .findFirst()
                .orElse("DuckDB's default memory_limit");
        descriptions.add(
            "'%s' (closed %d s ago, %s)"
                .formatted(
                    closing.config().database(),
                    TimeUnit.NANOSECONDS.toSeconds(now - closing.closedAtNanos()),
                    memoryLimit));
      }
      return descriptions;
    }
  }

  private static void closeQuietly(Connection connection) {
    try {
      connection.close();
    } catch (Exception ignored) {
      // Best effort.
    }
  }

  private static void closeQuietly(DuckDbQueryExtension.Session session, Throwable failure) {
    try {
      session.close();
    } catch (RuntimeException | Error e) {
      failure.addSuppressed(e);
    }
  }

  private static ThreadFactory daemonThreads(String prefix, long stackSize) {
    return runnable ->
        detachedDaemonThread(prefix + THREAD_COUNTER.incrementAndGet(), stackSize, runnable);
  }

  /**
   * A daemon thread with the connector's class loader as its context class loader. A thread that
   * outlives the job would keep the job's class loader, which it takes over from its creator.
   *
   * @param stackSize in bytes, or zero for the JVM's default
   */
  private static Thread detachedDaemonThread(String name, long stackSize, Runnable runnable) {
    var thread = new Thread(null, runnable, name, stackSize);
    thread.setContextClassLoader(DuckDbDatabase.class.getClassLoader());
    thread.setDaemon(true);
    return thread;
  }

  /** The database, as the extension sees it. */
  private record ExtensionDatabase(ReadableConfig enterpriseOptions, Connection root)
      implements DuckDbQueryExtension.Database {

    @Override
    public void execute(String sql) throws SQLException {
      try (Statement statement = root.createStatement()) {
        statement.execute(sql);
      }
    }
  }
}
