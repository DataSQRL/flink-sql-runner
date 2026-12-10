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
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.apache.flink.connector.jdbc.internal.executor.JdbcBatchStatementExecutor;
import org.apache.flink.connector.jdbc.internal.executor.TableBufferReducedStatementExecutor;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TimestampReducedStatementExecutorTest {

  private static final LocalDateTime TIME = LocalDateTime.parse("2026-01-01T10:00:00");

  private RecordingExecutor upserts;
  private RecordingExecutor deletes;
  private TimestampReducedStatementExecutor executor;

  @BeforeEach
  void createExecutor() {
    upserts = new RecordingExecutor();
    deletes = new RecordingExecutor();
    Function<RowData, RowData> keyExtractor = row -> GenericRowData.of(row.getLong(0));
    executor =
        new TimestampReducedStatementExecutor(
            new TableBufferReducedStatementExecutor(upserts, deletes, keyExtractor),
            keyExtractor,
            RowData.createFieldGetter(new TimestampType(3), 2));
  }

  @Test
  void givenNewerRowBuffered_whenOlderRowOfSameKeyArrives_thenFlushUpsertsNewerRow()
      throws Exception {
    executor.addToBatch(row(RowKind.INSERT, 1, "newer", TIME));
    executor.addToBatch(row(RowKind.INSERT, 1, "older", TIME.minusHours(1)));

    executor.executeBatch();

    assertThat(upsertedValues()).containsExactly("newer");
    assertThat(deletes.executed).isEmpty();
  }

  @Test
  void givenOlderRowBuffered_whenNewerRowOfSameKeyArrives_thenFlushUpsertsNewerRow()
      throws Exception {
    executor.addToBatch(row(RowKind.INSERT, 1, "older", TIME.minusHours(1)));
    executor.addToBatch(row(RowKind.UPDATE_AFTER, 1, "newer", TIME));

    executor.executeBatch();

    assertThat(upsertedValues()).containsExactly("newer");
  }

  @Test
  void givenRowBuffered_whenRowWithEqualTimestampArrives_thenFlushUpsertsLaterRow()
      throws Exception {
    executor.addToBatch(row(RowKind.INSERT, 1, "first", TIME));
    executor.addToBatch(row(RowKind.INSERT, 1, "second", TIME));

    executor.executeBatch();

    assertThat(upsertedValues()).containsExactly("second");
  }

  @Test
  void
      givenRowWithTimestampBuffered_whenRowWithoutTimestampArrives_thenFlushUpsertsRowWithTimestamp()
          throws Exception {
    executor.addToBatch(row(RowKind.INSERT, 1, "timed", TIME));
    executor.addToBatch(row(RowKind.INSERT, 1, "untimed", null));

    executor.executeBatch();

    assertThat(upsertedValues()).containsExactly("timed");
  }

  @Test
  void
      givenRowWithoutTimestampBuffered_whenRowWithTimestampArrives_thenFlushUpsertsRowWithTimestamp()
          throws Exception {
    executor.addToBatch(row(RowKind.INSERT, 1, "untimed", null));
    executor.addToBatch(row(RowKind.INSERT, 1, "timed", TIME));

    executor.executeBatch();

    assertThat(upsertedValues()).containsExactly("timed");
  }

  @Test
  void givenNewerRowBuffered_whenDeleteOfSameKeyArrives_thenFlushDeletesKey() throws Exception {
    executor.addToBatch(row(RowKind.INSERT, 1, "newer", TIME));
    executor.addToBatch(row(RowKind.DELETE, 1, "older", TIME.minusHours(1)));

    executor.executeBatch();

    assertThat(upserts.executed).isEmpty();
    assertThat(deletes.executed).containsExactly(GenericRowData.of(1L));
  }

  @Test
  void givenDeleteBuffered_whenOlderRowOfSameKeyArrives_thenFlushUpsertsRow() throws Exception {
    executor.addToBatch(row(RowKind.DELETE, 1, "deleted", TIME));
    executor.addToBatch(row(RowKind.INSERT, 1, "older", TIME.minusHours(1)));

    executor.executeBatch();

    assertThat(upsertedValues()).containsExactly("older");
    assertThat(deletes.executed).isEmpty();
  }

  @Test
  void givenRowsOfTwoKeys_whenFlush_thenUpsertsNewestRowOfEachKey() throws Exception {
    executor.addToBatch(row(RowKind.INSERT, 1, "newer1", TIME));
    executor.addToBatch(row(RowKind.INSERT, 2, "older2", TIME.minusHours(2)));
    executor.addToBatch(row(RowKind.INSERT, 1, "older1", TIME.minusHours(1)));
    executor.addToBatch(row(RowKind.INSERT, 2, "newer2", TIME.minusHours(1)));

    executor.executeBatch();

    assertThat(upsertedValues()).containsExactlyInAnyOrder("newer1", "newer2");
  }

  @Test
  void givenFlushedRow_whenOlderRowOfSameKeyArrives_thenNextFlushUpsertsOlderRow()
      throws Exception {
    executor.addToBatch(row(RowKind.INSERT, 1, "newer", TIME));
    executor.executeBatch();
    upserts.executed.clear();

    executor.addToBatch(row(RowKind.INSERT, 1, "older", TIME.minusHours(1)));
    executor.executeBatch();

    // The upsert statement compares this row with the stored row
    assertThat(upsertedValues()).containsExactly("older");
  }

  private static RowData row(RowKind kind, long id, String value, LocalDateTime time) {
    TimestampData timestamp = null;
    if (time != null) {
      timestamp = TimestampData.fromLocalDateTime(time);
    }

    return GenericRowData.ofKind(kind, id, StringData.fromString(value), timestamp);
  }

  private List<String> upsertedValues() {
    return upserts.executed.stream().map(row -> row.getString(1).toString()).toList();
  }

  /** Records the rows of each executed batch instead of writing them. */
  private static class RecordingExecutor implements JdbcBatchStatementExecutor<RowData> {

    private final List<RowData> batch = new ArrayList<>();
    private final List<RowData> executed = new ArrayList<>();

    @Override
    public void prepareStatements(Connection connection) {}

    @Override
    public void addToBatch(RowData record) {
      batch.add(record);
    }

    @Override
    public void executeBatch() {
      executed.addAll(batch);
      batch.clear();
    }

    @Override
    public void closeStatements() {}

    @Override
    public String insertSql() {
      return "";
    }
  }
}
