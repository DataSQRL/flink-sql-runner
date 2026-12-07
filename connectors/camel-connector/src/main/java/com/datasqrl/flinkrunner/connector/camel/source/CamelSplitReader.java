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
package com.datasqrl.flinkrunner.connector.camel.source;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.connector.base.source.reader.RecordsBySplits;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;

/**
 * Reads the single split of a Camel source on the fetcher thread, which is also where Camel starts.
 * A mode adds what one fetch read and says when the split is finished.
 */
@Internal
public abstract class CamelSplitReader<E, SplitT extends SourceSplit>
    implements SplitReader<E, SplitT> {

  /** How long one Camel receive waits, and the longest the fetcher blocks while idle. */
  protected final long fetchTimeoutMs;

  private final CamelRuntime runtime;
  private String splitId;

  protected CamelSplitReader(CamelRuntime runtime, Duration fetchTimeout) {
    this.runtime = runtime;
    this.fetchTimeoutMs = fetchTimeout.toMillis();
  }

  @Override
  public final RecordsWithSplitIds<E> fetch() throws IOException {
    // A start-up that failed or is backing off is tried again on the next fetch.
    if (splitId == null || !runtime.start(fetchTimeoutMs)) {
      return new RecordsBySplits<>(Map.of(), Set.of());
    }
    List<E> records = new ArrayList<>();
    boolean finished = fetch(records);
    String id = splitId;
    if (finished) {
      splitId = null;
    }
    return new RecordsBySplits<>(
        records.isEmpty() ? Map.of() : Map.of(id, records), finished ? Set.of(id) : Set.of());
  }

  /**
   * Adds what one fetch read to {@code records}. Blocks for at most the fetch timeout, plus one
   * Camel call.
   *
   * @return whether the split is finished
   */
  protected abstract boolean fetch(List<E> records) throws IOException;

  /** Takes over the state of the split the reader was assigned. */
  protected abstract void open(SplitT split);

  /**
   * Waits for {@code time}, in epoch milliseconds, for at most {@code maxWaitMs}.
   *
   * @return whether the time has come
   */
  protected static boolean waitUntil(long time, long maxWaitMs) {
    long wait = time - System.currentTimeMillis();
    if (wait <= 0) {
      return true;
    }
    FetcherSleep.sleep(Math.min(wait, maxWaitMs));
    return false;
  }

  @Override
  public final void handleSplitsChanges(SplitsChange<SplitT> splitsChanges) {
    if (!(splitsChanges instanceof SplitsAddition)) {
      throw new UnsupportedOperationException(
          "Unsupported splits change " + splitsChanges.getClass());
    }
    for (SplitT split : splitsChanges.splits()) {
      open(split);
      splitId = split.splitId();
    }
  }

  @Override
  public void wakeUp() {
    // fetch() never blocks for long.
  }

  @Override
  public void close() {
    // The CamelContext belongs to the reader, which outlives this fetcher.
  }
}
