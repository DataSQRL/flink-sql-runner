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

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Writes two rows of one key out of timestamp order with a Flink job, as SQRL writes the input of a
 * most recent {@code DISTINCT} that PostgreSQL deduplicates. The buffer does not flush on a timer,
 * so both rows are in the same flush.
 */
@ExtendWith(MiniClusterExtension.class)
class SqrlTimestampJdbcDynamicTableSinkTest {

  private static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17");
  private static Connection conn;

  @BeforeAll
  static void startPostgres() throws SQLException {
    postgres.start();
    conn =
        DriverManager.getConnection(
            postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
  }

  @AfterAll
  static void stopPostgres() throws SQLException {
    conn.close();
    postgres.stop();
  }

  @BeforeEach
  void createTable() throws SQLException {
    try (var stmt = conn.createStatement()) {
      stmt.execute("DROP TABLE IF EXISTS events");
      stmt.execute(
          "CREATE TABLE events (id BIGINT PRIMARY KEY, label TEXT, event_time TIMESTAMP(3))");
    }
  }

  @Test
  void givenRowsOutOfTimestampOrderInOneFlush_whenWriteWithTimestampAction_thenStoresNewestRow()
      throws Exception {
    writeNewerThenOlderRow(
        """
        'sink.on-conflict.action' = 'TIMESTAMP',
        'sink.on-conflict.timestamp-column' = 'event_time',""");

    assertThat(storedLabel()).isEqualTo("newer");
  }

  @Test
  void givenRowsOutOfTimestampOrderInOneFlush_whenWriteWithUpdateAction_thenStoresLastRow()
      throws Exception {
    writeNewerThenOlderRow("'sink.on-conflict.action' = 'UPDATE',");

    assertThat(storedLabel()).isEqualTo("older");
  }

  private static void writeNewerThenOlderRow(String conflictOptions) throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var tEnv =
        StreamTableEnvironment.create(
            env, EnvironmentSettings.newInstance().inStreamingMode().build());
    tEnv.executeSql(
        """
        CREATE TABLE events (
          id BIGINT,
          label STRING,
          event_time TIMESTAMP(3),
          PRIMARY KEY (id) NOT ENFORCED
        ) WITH (
          'connector' = 'jdbc-sqrl',
          'url' = '%s',
          'table-name' = 'events',
          'username' = '%s',
          'password' = '%s',
          %s
          'sink.buffer-flush.max-rows' = '100',
          'sink.buffer-flush.interval' = '0'
        )"""
            .formatted(
                postgres.getJdbcUrl(),
                postgres.getUsername(),
                postgres.getPassword(),
                conflictOptions));

    tEnv.executeSql(
            """
            INSERT INTO events VALUES
              (CAST(1 AS BIGINT), 'newer', TIMESTAMP '2026-01-01 10:00:00'),
              (CAST(1 AS BIGINT), 'older', TIMESTAMP '2026-01-01 09:00:00')
            ON CONFLICT DO DEDUPLICATE""")
        .await();
  }

  private static String storedLabel() throws SQLException {
    try (var stmt = conn.createStatement();
        var rs = stmt.executeQuery("SELECT label FROM events WHERE id = 1")) {
      assertThat(rs.next()).isTrue();
      return rs.getString(1);
    }
  }
}
