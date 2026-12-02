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

import com.google.auto.service.AutoService;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.RuntimeConverter;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.Factory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.Row;

/**
 * The {@code collecting} sink keeps its rows in {@link #ROWS}. A compiled plan is an INSERT, so a
 * test of one cannot read its result with {@code collect()}.
 */
@AutoService(Factory.class)
public final class CollectingSinkFactory implements DynamicTableSinkFactory {

  static final String IDENTIFIER = "collecting";

  /** The rows of every {@code collecting} table. The job runs in the JVM of the test. */
  static final List<Row> ROWS = new CopyOnWriteArrayList<>();

  @Override
  public String factoryIdentifier() {
    return IDENTIFIER;
  }

  @Override
  public Set<ConfigOption<?>> requiredOptions() {
    return Set.of();
  }

  @Override
  public Set<ConfigOption<?>> optionalOptions() {
    return Set.of();
  }

  @Override
  public DynamicTableSink createDynamicTableSink(Context context) {
    FactoryUtil.createTableFactoryHelper(this, context).validate();
    return new CollectingSink(context.getPhysicalRowDataType());
  }

  private record CollectingSink(DataType rowType) implements DynamicTableSink {

    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
      return ChangelogMode.insertOnly();
    }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
      return SinkV2Provider.of(new RowCollector(context.createDataStructureConverter(rowType)));
    }

    @Override
    public DynamicTableSink copy() {
      return new CollectingSink(rowType);
    }

    @Override
    public String asSummaryString() {
      return IDENTIFIER;
    }
  }

  private record RowCollector(DynamicTableSink.DataStructureConverter converter)
      implements Sink<RowData> {

    @Override
    public SinkWriter<RowData> createWriter(WriterInitContext context) {
      converter.open(
          RuntimeConverter.Context.create(Thread.currentThread().getContextClassLoader()));
      return new SinkWriter<>() {
        @Override
        public void write(RowData row, Context context) {
          ROWS.add((Row) converter.toExternal(row));
        }

        @Override
        public void flush(boolean endOfInput) {}

        @Override
        public void close() {}
      };
    }
  }
}
