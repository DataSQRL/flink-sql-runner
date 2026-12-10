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
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;
import lombok.RequiredArgsConstructor;
import org.apache.flink.connector.jdbc.internal.executor.JdbcBatchStatementExecutor;
import org.apache.flink.connector.jdbc.internal.executor.TableBufferReducedStatementExecutor;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.types.RowKind;

/**
 * Passes the rows of a flush to Flink's {@link TableBufferReducedStatementExecutor}, which keeps
 * the last row of each primary key, but drops an upsert that is older than the buffered upsert of
 * its key. The upsert statement of {@link OnConflictAction#TIMESTAMP} then compares the newest row
 * of the flush with the stored row, which stores the same row as writing the rows one by one.
 *
 * <p>On equal timestamps the later row wins, as in the upsert statement. A row without a timestamp
 * counts as older than a row with one.
 */
@RequiredArgsConstructor
class TimestampReducedStatementExecutor implements JdbcBatchStatementExecutor<RowData> {

  private static final Comparator<TimestampData> TIMESTAMP_ORDER =
      Comparator.nullsFirst(Comparator.naturalOrder());

  private final JdbcBatchStatementExecutor<RowData> reducedExecutor;
  private final Function<RowData, RowData> keyExtractor;
  private final RowData.FieldGetter timestampGetter;
  // The timestamp of the upsert that the reduced executor buffers for each key
  private final Map<RowData, TimestampData> bufferedTimestamps = new HashMap<>();

  @Override
  public void prepareStatements(Connection connection) throws SQLException {
    reducedExecutor.prepareStatements(connection);
  }

  @Override
  public void addToBatch(RowData record) throws SQLException {
    var key = keyExtractor.apply(record);
    var kind = record.getRowKind();
    if (kind == RowKind.DELETE || kind == RowKind.UPDATE_BEFORE) {
      bufferedTimestamps.remove(key);
    } else {
      var timestamp = (TimestampData) timestampGetter.getFieldOrNull(record);
      if (bufferedTimestamps.containsKey(key)
          && TIMESTAMP_ORDER.compare(timestamp, bufferedTimestamps.get(key)) < 0) {
        return;
      }

      bufferedTimestamps.put(key, timestamp);
    }

    reducedExecutor.addToBatch(record);
  }

  @Override
  public String insertSql() {
    return reducedExecutor.insertSql();
  }

  @Override
  public void executeBatch() throws SQLException {
    reducedExecutor.executeBatch();
    bufferedTimestamps.clear();
  }

  @Override
  public void closeStatements() throws SQLException {
    reducedExecutor.closeStatements();
  }
}
