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

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.datasqrl.flinkrunner.connector.duckdb.QueryErrors.DatabaseClosedException;
import com.datasqrl.flinkrunner.connector.duckdb.QueryErrors.QueryRejectedException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DuckDbDatabaseTest {

  // Runs until cancelled: the filter keeps DuckDB from short-circuiting the count.
  private static final String ENDLESS_QUERY =
      "SELECT count(*) FROM range(1000000) a CROSS JOIN range(1000000) b"
          + " WHERE (a.range * b.range) % 7 = 3";

  private DuckDbDatabase database;

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.close();
    }
  }

  @Test
  void givenSettingsAndInitSql_whenDatabaseOpens_thenQueryConnectionsSeeThem() throws Exception {
    var config =
        TestDuckDbConfig.of(
            Map.of("threads", "3", "memory_limit", "1GB", "max_expression_depth", "1500"),
            "CREATE MACRO plus_one(x) AS x + 1; CREATE TABLE t AS SELECT 41 AS v");
    database = DuckDbDatabase.open(config, null, null);

    var result =
        firstValue(
            "SELECT concat_ws(', ', current_setting('threads'), current_setting('memory_limit'),"
                + " current_setting('max_expression_depth'),"
                + " current_setting('preserve_insertion_order'), current_setting('TimeZone'),"
                + " plus_one(v)) FROM t");

    assertThat(result.get(10, SECONDS)).isEqualTo("3, 953.6 MiB, 1500, false, UTC, 42");
  }

  @Test
  void givenPerConnectionSettings_whenDatabaseOpens_thenEveryQueryConnectionHasThem()
      throws Exception {
    // DuckDB refuses SET GLOBAL for both settings. The schema only exists after the init SQL.
    var config =
        TestDuckDbConfig.of(
            Map.of(
                "search_path", "other",
                "streaming_buffer_size", "100KB"),
            "CREATE SCHEMA other; CREATE TABLE other.t AS SELECT 7 AS x");
    database = DuckDbDatabase.open(config, null, null);

    var bothRunning = new CountDownLatch(2);
    var connections = new ConcurrentLinkedQueue<Connection>();
    var results = new ArrayList<CompletableFuture<String>>();
    for (int i = 0; i < 2; i++) {
      results.add(
          submit(
              "x",
              statement -> {
                // Both queries run at once, so each has one of the two connections.
                connections.add(statement.getConnection());
                bothRunning.countDown();
                bothRunning.await(10, SECONDS);
                return first(
                    statement,
                    "SELECT x || ' ' || current_setting('streaming_buffer_size') FROM t");
              }));
    }

    for (var result : results) {
      assertThat(result.get(10, SECONDS)).isEqualTo("7 97.6 KiB");
    }
    assertThat(Set.copyOf(connections)).hasSize(2);
  }

  @Test
  void givenExtensionMissingFromDefaultDirectory_whenQueryNeedsIt_thenItIsNotDownloaded(
      @TempDir Path dir) throws Exception {
    database = DuckDbDatabase.open(TestDuckDbConfig.defaults(), dir.toString(), null);

    // iceberg_scan belongs to the iceberg extension, which DuckDB does not link in.
    var query =
        submit(
            "missing extension",
            statement -> statement.execute("SELECT * FROM iceberg_scan('" + dir + "/no-table')"));
    assertThatThrownBy(() -> query.get(10, SECONDS))
        .hasMessageContaining("iceberg.duckdb_extension\" not found");
  }

  @Test
  void givenInvalidSetting_whenDatabaseOpens_thenOpenFailsAndNamesTheSetting() {
    assertThatThrownBy(
            () ->
                DuckDbDatabase.open(
                    TestDuckDbConfig.withSettings(Map.of("threads", "many")), null, null))
        .isInstanceOf(SQLException.class)
        .hasMessageContaining("setting 'threads'");
    assertThatThrownBy(
            () ->
                DuckDbDatabase.open(
                    TestDuckDbConfig.withSettings(Map.of("no_such_setting", "1")), null, null))
        .hasMessageContaining("setting 'no_such_setting'")
        .hasMessageContaining("unrecognized configuration parameter");
  }

  @Test
  void givenFailingInitSql_whenDatabaseOpens_thenErrorDoesNotEchoTheStatement() {
    var config = TestDuckDbConfig.withInitSql("SELECT 'hunter2' FROM missing_table");
    // DuckDB's own message ends with "LINE 1: SELECT 'hunter2' FROM missing_table".
    assertThatThrownBy(() -> DuckDbDatabase.open(config, null, null))
        .hasMessageStartingWith("DuckDB initialization failed at init-sql:")
        .hasMessageContaining("missing_table")
        .hasMessageNotContaining("hunter2")
        .hasNoCause();
  }

  @Test
  void givenMaxConcurrentQueriesRunning_whenAnotherIsSubmitted_thenItWaits() throws Exception {
    database = DuckDbDatabase.open(TestDuckDbConfig.withMaxConcurrent(1), null, null);
    var firstStarted = new CountDownLatch(1);
    var releaseFirst = new CountDownLatch(1);
    var secondStarted = new CountDownLatch(1);

    var first =
        submit(
            "first",
            statement -> {
              firstStarted.countDown();
              return releaseFirst.await(5, SECONDS);
            });
    assertThat(firstStarted.await(5, SECONDS)).isTrue();
    var second =
        submit(
            "second",
            statement -> {
              secondStarted.countDown();
              return true;
            });

    assertThat(secondStarted.await(100, MILLISECONDS)).isFalse();
    releaseFirst.countDown();
    assertThat(first.get(5, SECONDS)).isTrue();
    assertThat(second.get(5, SECONDS)).isTrue();
  }

  @Test
  void givenExtension_whenItRunsAttempts_thenTheyUseTheConnectionOfTheQuery() throws Exception {
    var events = new ConcurrentLinkedQueue<String>();
    var connections = new ConcurrentLinkedQueue<Connection>();
    var extension =
        new TestExtension(
            new DuckDbQueryExtension.Session() {
              @Override
              public <T> T run(DuckDbQueryExtension.Query<T> query) throws Exception {
                events.add(
                    "run %s %s %s %s"
                        .formatted(
                            query.label(),
                            query.sql(),
                            query.key("ts"),
                            query.enterpriseOptions().get(DuckDbQueryTableFactory.QUERY_TIMEOUT)));
                connections.add(query.connection());
                try {
                  return query.attempt();
                } catch (SQLException e) {
                  events.add("retry");
                  return query.attempt();
                }
              }
            });
    var databaseOptions = Map.of("profiling.enabled", "true");
    var queryOptions = Configuration.fromMap(Map.of("query.timeout", "1 s"));
    database =
        DuckDbDatabase.open(
            new DuckDbConfig("default", Map.of(), null, 2, databaseOptions), null, extension);
    var attempts = new AtomicInteger();

    var result =
        database.submit(
            "collect",
            "SELECT 1",
            column -> column.equals("ts") ? 1000L : null,
            queryOptions,
            (statement, lookupDone) -> {
              connections.add(statement.getConnection());
              if (attempts.incrementAndGet() == 1) {
                throw new SQLException("first attempt fails");
              }
              return "done";
            });

    assertThat(result.get(10, SECONDS)).isEqualTo("done");
    assertThat(events).containsExactly("run collect SELECT 1 1000 PT1S", "retry");
    // The extension and both attempts saw the same connection.
    assertThat(connections).hasSize(3);
    assertThat(Set.copyOf(connections)).hasSize(1);
    assertThat(
            extension.database.enterpriseOptions().get(DuckDbQueryTableFactory.PROFILING_ENABLED))
        .isTrue();
  }

  @Test
  void givenRunningQuery_whenExtensionFailsItAndCancelsTheStatement_thenDuckDbStops()
      throws Exception {
    var started = new CountDownLatch(1);
    database =
        DuckDbDatabase.open(TestDuckDbConfig.withMaxConcurrent(1), null, failingExtension(started));
    var queryFailed = new CountDownLatch(1);

    var running =
        submit(
            ENDLESS_QUERY,
            statement -> {
              started.countDown();
              try (var rs = statement.executeQuery(ENDLESS_QUERY)) {
                return "done";
              } catch (SQLException e) {
                queryFailed.countDown();
                throw e;
              }
            });

    assertThatThrownBy(() -> running.get(10, SECONDS))
        .hasCauseInstanceOf(QueryRejectedException.class)
        .hasMessageContaining("failed by the test extension");
    assertThat(queryFailed.await(10, SECONDS)).as("DuckDB stopped").isTrue();
    assertThat(submit("next", statement -> "next").get(10, SECONDS)).isEqualTo("next");
  }

  @Test
  void givenCollectQueryThatHasReturnedRows_whenExtensionCancelsIt_thenDuckDbStops()
      throws Exception {
    // Returns rows at once and scans for hours. Streamed, executeQuery would return with the first
    // rows, and DuckDB would scan while the result set is read, where cancel() does nothing.
    var query =
        DuckDbQueryLookupFunction.materialized(
            "SELECT i AS id FROM range(1000000000000) t(i) WHERE i % 30 = 0", 0);
    var started = new CountDownLatch(1);
    database =
        DuckDbDatabase.open(TestDuckDbConfig.withMaxConcurrent(1), null, failingExtension(started));
    var queryFailed = new CountDownLatch(1);

    var running =
        submit(
            query,
            statement -> {
              started.countDown();
              try (var rs = statement.executeQuery(query)) {
                int rows = 0;
                while (rs.next()) {
                  rows++;
                }
                return rows;
              } catch (SQLException e) {
                queryFailed.countDown();
                throw e;
              }
            });

    assertThatThrownBy(() -> running.get(10, SECONDS))
        .hasMessageContaining("failed by the test extension");
    assertThat(queryFailed.await(10, SECONDS)).as("DuckDB stopped").isTrue();
  }

  /** Fails each query 200 ms after {@code started} and cancels its statement, as a timeout does. */
  private static TestExtension failingExtension(CountDownLatch started) {
    return new TestExtension(
        new DuckDbQueryExtension.Session() {
          @Override
          public <T> T run(DuckDbQueryExtension.Query<T> query) throws Exception {
            var stopper =
                new Thread(
                    () -> {
                      try {
                        started.await();
                        Thread.sleep(200);
                        query.fail("failed by the test extension");
                        // The connector leaves stopping DuckDB to the extension.
                        var statement = query.statement();
                        if (statement != null) {
                          statement.cancel();
                        }
                      } catch (InterruptedException | SQLException e) {
                        // The test fails on its assertions.
                      }
                    });
            stopper.start();
            return query.attempt();
          }
        });
  }

  @Test
  void givenExtensionStatement_whenQueriesRun_thenTheySeeItAndReuseTheConnection()
      throws Exception {
    var extension = new TestExtension(new DuckDbQueryExtension.Session() {});
    database = DuckDbDatabase.open(TestDuckDbConfig.withMaxConcurrent(1), null, extension);

    // After the database opened, as when the extension creates a secret again.
    extension.database.execute("CREATE OR REPLACE MACRO answer() AS 42");
    var first = submit("c", Statement::getConnection).get(10, SECONDS);
    var same = submit("c", Statement::getConnection).get(10, SECONDS);

    assertThat(same).isSameAs(first);
    assertThat(firstValue("SELECT answer()").get(10, SECONDS)).isEqualTo("42");
  }

  @Test
  void givenExtension_whenDatabaseOpens_thenSessionOpensAfterSettingsAndBeforeInitSql()
      throws Exception {
    var extension =
        new TestExtension(
            opened -> {
              // Stands for the secret that the ATTACH statements of init SQL name. It records the
              // memory_limit as the extension sees it.
              opened.execute(
                  "CREATE TABLE from_extension AS SELECT current_setting('memory_limit') AS m");
              return new DuckDbQueryExtension.Session() {};
            });
    var config =
        TestDuckDbConfig.of(
            Map.of("memory_limit", "1GB"),
            "CREATE TABLE t AS SELECT m || ' 7' AS v FROM from_extension");

    database = DuckDbDatabase.open(config, null, extension);

    assertThat(firstValue("SELECT v FROM t").get(10, SECONDS)).isEqualTo("953.6 MiB 7");
  }

  @Test
  void givenFailingInitSql_whenDatabaseOpens_thenExtensionSessionIsClosed() {
    var closed = new AtomicInteger();
    var extension =
        new TestExtension(
            new DuckDbQueryExtension.Session() {
              @Override
              public void close() {
                closed.incrementAndGet();
              }
            });
    var config = TestDuckDbConfig.withInitSql("SELECT * FROM missing_table");

    assertThatThrownBy(() -> DuckDbDatabase.open(config, null, extension))
        .hasMessageStartingWith("DuckDB initialization failed at init-sql:");
    assertThat(closed).hasValue(1);
  }

  @Test
  void givenExtensionThatFailsToStart_whenDatabaseOpens_thenOpenFails() {
    var failing =
        new TestExtension(
            opened -> {
              throw new IllegalStateException("no cgroup");
            });

    assertThatThrownBy(() -> DuckDbDatabase.open(TestDuckDbConfig.defaults(), null, failing))
        .isInstanceOf(SQLException.class)
        .hasMessageContaining("failed to start: no cgroup");
  }

  @Test
  void givenExtensionThatThrowsAnErrorAtStart_whenDatabaseOpens_thenErrorPassesThrough() {
    var mismatched =
        new TestExtension(
            opened -> {
              throw new NoSuchMethodError("Database.enterpriseOptions()");
            });

    assertThatThrownBy(() -> DuckDbDatabase.open(TestDuckDbConfig.defaults(), null, mismatched))
        .isInstanceOf(NoSuchMethodError.class);
  }

  @Test
  void givenExtensionThatThrowsAnErrorAtClose_whenDatabaseCloses_thenDatabaseIsStillClosed()
      throws Exception {
    var extension =
        new TestExtension(
            new DuckDbQueryExtension.Session() {
              @Override
              public void close() {
                throw new NoClassDefFoundError("QueryProfiling");
              }
            });
    database = DuckDbDatabase.open(TestDuckDbConfig.defaults(), null, extension);

    assertThatThrownBy(() -> database.close()).isInstanceOf(NoClassDefFoundError.class);

    assertThatThrownBy(
            () ->
                database.submit(
                    "collect", "SELECT 1", column -> null, new Configuration(), (s, done) -> 1))
        .isInstanceOf(RejectedExecutionException.class);
  }

  @Test
  void givenExtensionSession_whenDatabaseCloses_thenSessionIsClosed() throws Exception {
    var closed = new AtomicInteger();
    var extension =
        new TestExtension(
            new DuckDbQueryExtension.Session() {
              @Override
              public void close() {
                closed.incrementAndGet();
              }
            });
    database = DuckDbDatabase.open(TestDuckDbConfig.defaults(), null, extension);

    database.close();
    database.close();

    assertThat(closed).hasValue(1);
  }

  @Test
  void givenQueryThatDuckDbCannotStop_whenDatabaseCloses_thenCloseDoesNotWaitForIt(
      @TempDir Path dir) throws Exception {
    // DuckDB reads a pipe that gets no more data, which an interrupt does not end.
    var pipe = dir.resolve("pipe");
    assumeTrue(makePipe(pipe), "mkfifo is not available");
    database =
        DuckDbDatabase.open(
            TestDuckDbConfig.named("stuck", Map.of("memory_limit", "256MB")), null, null);
    var query = "SELECT * FROM read_csv('" + pipe + "', columns = {'a': 'BIGINT'}, header = false)";
    var reading =
        submit(
            query,
            statement -> {
              try (var rs = statement.executeQuery(query)) {
                return rs.next();
              }
            });

    // Opening the pipe for writing returns once DuckDB has opened it for reading.
    try (var writer = new FileOutputStream(pipe.toFile())) {
      writer.write("1\n".getBytes(StandardCharsets.UTF_8));
      writer.flush();
      Thread.sleep(500);

      long start = System.nanoTime();
      database.close(Duration.ofMillis(500));

      assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
      // The lookup is failed although DuckDB still runs its query, so nothing waits on it.
      assertThatThrownBy(() -> reading.get(1, SECONDS))
          .hasCauseInstanceOf(DatabaseClosedException.class);
      // The next database that opens logs this as an error.
      assertThat(DuckDbDatabase.stillClosing())
          .singleElement()
          .asString()
          .startsWith("'stuck' (closed ")
          .endsWith(" s ago, memory_limit 256MB)");
    }
    // The writer is closed, so the read ends, and the database finishes closing in the background.
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (!DuckDbDatabase.stillClosing().isEmpty() && System.nanoTime() < deadline) {
      Thread.sleep(50);
    }
    assertThat(DuckDbDatabase.stillClosing()).isEmpty();
  }

  @Test
  void givenJobClassLoaderOnTheTaskThread_whenDatabaseOpens_thenQueryThreadsDoNotHoldIt()
      throws Exception {
    var taskThread = Thread.currentThread();
    var previous = taskThread.getContextClassLoader();
    // Stands for the job's class loader, which a Flink task thread has as its context class loader.
    taskThread.setContextClassLoader(new ClassLoader(previous) {});
    try {
      database = DuckDbDatabase.open(TestDuckDbConfig.withMaxConcurrent(1), null, null);
      // The query thread lives as long as the database, and longer behind a query DuckDB cannot
      // stop. It must not be what keeps the job's classes loaded.
      assertThat(
              submit("x", statement -> Thread.currentThread().getContextClassLoader())
                  .get(10, SECONDS))
          .isSameAs(DuckDbDatabase.class.getClassLoader());
    } finally {
      taskThread.setContextClassLoader(previous);
    }
  }

  /** A task that reads its whole result. */
  @FunctionalInterface
  private interface Task<T> {
    T execute(Statement statement) throws Exception;
  }

  private <T> CompletableFuture<T> submit(String query, Task<T> task) {
    return database.submit(
        "test",
        query,
        column -> null,
        new Configuration(),
        (statement, lookupDone) -> task.execute(statement));
  }

  /** Runs the query and returns the first value of its result as text. */
  private CompletableFuture<String> firstValue(String query) {
    return submit(query, statement -> first(statement, query));
  }

  private static String first(Statement statement, String query) throws SQLException {
    try (var rs = statement.executeQuery(query)) {
      rs.next();
      return rs.getString(1);
    }
  }

  private static boolean makePipe(Path pipe) throws InterruptedException {
    try {
      return new ProcessBuilder("mkfifo", pipe.toString()).start().waitFor() == 0;
    } catch (IOException e) {
      return false;
    }
  }

  /** Opens its session with {@code open} and remembers the database it was opened for. */
  private static final class TestExtension implements DuckDbQueryExtension {

    @FunctionalInterface
    private interface Open {
      Session open(Database database) throws Exception;
    }

    private final Open open;
    private Database database;

    private TestExtension(Open open) {
      this.open = open;
    }

    private TestExtension(Session session) {
      this(database -> session);
    }

    @Override
    public int apiVersion() {
      return API_VERSION;
    }

    @Override
    public Session open(Database database) throws Exception {
      this.database = database;
      return open.open(database);
    }
  }
}
