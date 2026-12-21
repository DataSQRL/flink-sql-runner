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

/**
 * Assigns the timestamp T of each poll or snapshot unit: {@code max(now, lastT + 2ms)}. Seeded from
 * split state, so T stays monotonic across a failover to a TaskManager with a slower clock.
 */
@Internal
public final class PollClock {

  /** No timestamp: no unit has completed yet, or none is in progress. */
  public static final long NONE = Long.MIN_VALUE;

  // A poll starts with a watermark at T - 1, which Flink only passes on when it is above the
  // watermark T' that completed the unit before. So T - 1 > T'.
  private static final long MIN_STEP_MS = 2;

  private long lastT;

  /** A clock for a source without state: every timestamp is the wall-clock time or later. */
  public PollClock() {
    this(NONE, NONE);
  }

  /**
   * @param lastT the timestamp of the last completed unit, or {@link #NONE}
   * @param unitT the timestamp of the unit that was in progress, or {@link #NONE}
   */
  public PollClock(long lastT, long unitT) {
    this.lastT = Math.max(lastT, unitT);
  }

  /** The timestamp of a new unit. */
  public long next() {
    lastT = Math.max(System.currentTimeMillis(), lastT + MIN_STEP_MS);
    return lastT;
  }
}
