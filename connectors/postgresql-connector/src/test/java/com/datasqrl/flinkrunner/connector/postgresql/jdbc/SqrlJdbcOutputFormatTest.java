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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;
import org.apache.flink.connector.jdbc.datasource.connections.SimpleJdbcConnectionProvider;
import org.apache.flink.connector.jdbc.internal.JdbcOutputSerializer;
import org.apache.flink.connector.jdbc.internal.executor.JdbcBatchStatementExecutor;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.postgresql.PostgreSQLContainer;

class SqrlJdbcOutputFormatTest {

  private static final String INSERT = "INSERT INTO ids (id) VALUES (?) ON CONFLICT DO NOTHING";

  private static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17");
  private static Connection admin;

  private FlakyConnectionProvider connections;
  private SqrlJdbcOutputFormat<Long, Long, JdbcBatchStatementExecutor<Long>> format;

  @BeforeAll
  static void startPostgres() throws SQLException {
    postgres.start();
    admin =
        DriverManager.getConnection(
            postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
  }

  @AfterAll
  static void stopPostgres() throws SQLException {
    admin.close();
    postgres.stop();
  }

  @BeforeEach
  void createTable() throws SQLException {
    try (var stmt = admin.createStatement()) {
      stmt.execute("DROP TABLE IF EXISTS ids");
      stmt.execute("CREATE TABLE ids (id BIGINT PRIMARY KEY)");
    }
  }

  @AfterEach
  void closeFormat() {
    if (format != null) {
      format.close();
    }
  }

  @Test
  void givenPrimaryRestarting_whenFlush_thenRowsAreWrittenAfterReconnect() throws Exception {
    open(INSERT, Duration.ofMinutes(1));
    format.writeRecord(1L);
    format.writeRecord(2L);

    terminateSinkBackends();
    connections.refuseNextReconnects(2);
    format.flush();

    assertThat(storedIds()).isEqualTo(2);
    assertThat(connections.reconnectAttempts()).isEqualTo(3);
  }

  @Test
  void givenPrimaryNeverReturns_whenFlush_thenFailsOnceTimeoutElapses() throws Exception {
    open(INSERT, Duration.ofSeconds(2));
    format.writeRecord(1L);

    terminateSinkBackends();
    connections.refuseNextReconnects(Integer.MAX_VALUE);
    var started = System.nanoTime();

    assertThatThrownBy(format::flush).isInstanceOf(IOException.class);
    assertThat(Duration.ofNanos(System.nanoTime() - started))
        .isBetween(Duration.ofSeconds(2), Duration.ofSeconds(10));
  }

  @Test
  void givenFailedFlush_whenClose_thenDoesNotThrow() throws Exception {
    open(INSERT, Duration.ofSeconds(1));
    format.writeRecord(1L);
    terminateSinkBackends();
    connections.refuseNextReconnects(Integer.MAX_VALUE);
    assertThatThrownBy(format::flush).isInstanceOf(IOException.class);

    format.writeRecord(2L);

    assertThatCode(format::close).doesNotThrowAnyException();
  }

  @Test
  void givenNonTransientError_whenFlush_thenFailsWithoutWaitingForTimeout() throws Exception {
    open("INSERT INTO missing (id) VALUES (?)", Duration.ofMinutes(5));
    format.writeRecord(1L);
    var started = System.nanoTime();

    assertThatThrownBy(format::flush).isInstanceOf(IOException.class);
    assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(30));
  }

  private void open(String sql, Duration retryTimeout) throws IOException {
    connections =
        new FlakyConnectionProvider(
            new SimpleJdbcConnectionProvider(
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                    .withUrl(SqrlPostgresUrl.withSinkDefaults(postgres.getJdbcUrl()))
                    .withUsername(postgres.getUsername())
                    .withPassword(postgres.getPassword())
                    .withDriverName("org.postgresql.Driver")
                    .build()));
    format =
        new SqrlJdbcOutputFormat<>(
            connections,
            JdbcExecutionOptions.builder()
                .withBatchSize(100)
                .withBatchIntervalMs(0)
                .withMaxRetries(1)
                .build(),
            () -> JdbcBatchStatementExecutor.simple(sql, (st, id) -> st.setLong(1, id)),
            retryTimeout);
    format.open(JdbcOutputSerializer.of(LongSerializer.INSTANCE));
  }

  private static void terminateSinkBackends() throws SQLException {
    try (var stmt = admin.createStatement()) {
      stmt.execute(
          "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
              + " WHERE datname = current_database() AND pid <> pg_backend_pid()");
    }
  }

  private static int storedIds() throws SQLException {
    try (var stmt = admin.createStatement();
        var rs = stmt.executeQuery("SELECT count(*) FROM ids")) {
      rs.next();
      return rs.getInt(1);
    }
  }

  private static class FlakyConnectionProvider implements JdbcConnectionProvider {

    private final JdbcConnectionProvider delegate;
    private final AtomicInteger refusals = new AtomicInteger();
    private final AtomicInteger reconnects = new AtomicInteger();

    FlakyConnectionProvider(JdbcConnectionProvider delegate) {
      this.delegate = delegate;
    }

    void refuseNextReconnects(int count) {
      refusals.set(count);
    }

    int reconnectAttempts() {
      return reconnects.get();
    }

    @Override
    public Connection getConnection() {
      return delegate.getConnection();
    }

    @Override
    public boolean isConnectionValid() throws SQLException {
      return delegate.isConnectionValid();
    }

    @Override
    public Connection getOrEstablishConnection() throws SQLException, ClassNotFoundException {
      return delegate.getOrEstablishConnection();
    }

    @Override
    public void closeConnection() {
      delegate.closeConnection();
    }

    @Override
    public Connection reestablishConnection() throws SQLException, ClassNotFoundException {
      reconnects.incrementAndGet();
      if (refusals.getAndDecrement() > 0) {
        delegate.closeConnection();
        throw new SQLException("Connection refused", "08001");
      }
      return delegate.reestablishConnection();
    }
  }
}
