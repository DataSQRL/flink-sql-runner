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
package com.datasqrl.flinkrunner.connector.camel.source.polling;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.connector.source.SourceOutput;

/**
 * The emitter side of the event-time protocol, the same in every mode. Every record of a unit
 * carries the unit's timestamp T, and no poll emits a record below the timestamp it started at.
 *
 * <ul>
 *   <li>A poll that starts at T emits watermark(T - 1). That makes the source active before its
 *       request or listing goes out, so an operator with other inputs can't move its watermark past
 *       T while the rows are on their way.
 *   <li>A unit that completes with rows emits watermark(T). A unit without rows doesn't, so an
 *       unchanged poll never completes a snapshot at its own timestamp.
 *   <li>A poll that got its answer marks the source idle until the next one, with or without rows,
 *       so a source with nothing new never holds back downstream event time.
 * </ul>
 *
 * <p>Without source watermarks, none of this is emitted.
 */
@Internal
public final class UnitWatermarks {

  private final boolean enabled;
  private boolean rowsInUnit;

  public UnitWatermarks(boolean enabled) {
    this.enabled = enabled;
  }

  /** A poll starts whose records carry {@code timestamp} or later. */
  public void pollStarted(SourceOutput<?> output, long timestamp) {
    if (!enabled) {
      return;
    }
    // Not markActive(): Flink 2.3.0 reports an idle source subtask active again only along with a
    // watermark that moves its watermark forward (FLINK-40504). A row that arrived before that
    // watermark would find the downstream operator still ignoring this input, and possibly
    // already past the row's timestamp.
    output.emitWatermark(new Watermark(timestamp - 1));
  }

  /**
   * @param emittedRows whether the unit emitted rows before a restore, at the same timestamp
   */
  public void unitStarted(boolean emittedRows) {
    rowsInUnit = emittedRows;
  }

  public <T> void collect(SourceOutput<T> output, T record, long timestamp) {
    output.collect(record, timestamp);
    rowsInUnit = true;
  }

  public void unitCompleted(SourceOutput<?> output, long timestamp) {
    if (enabled && rowsInUnit) {
      output.emitWatermark(new Watermark(timestamp));
    }
    rowsInUnit = false;
  }

  /** The unit is given up: its timestamp never gets a watermark of its own. */
  public void unitAbandoned() {
    rowsInUnit = false;
  }

  /** The poll got its answer, and nothing follows until the next one starts. */
  public void pollCompleted(SourceOutput<?> output) {
    if (enabled) {
      output.markIdle();
    }
  }
}
