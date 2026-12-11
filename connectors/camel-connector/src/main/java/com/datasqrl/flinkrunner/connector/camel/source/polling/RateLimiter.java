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

import com.datasqrl.flinkrunner.connector.camel.source.FetcherSleep;
import org.apache.flink.annotation.Internal;

/** Spaces out Camel calls to at most a given number per minute. Used on the fetcher thread only. */
@Internal
public final class RateLimiter {

  private static final long MILLIS_PER_MINUTE = 60_000;
  private static final long NEVER_CALLED = Long.MIN_VALUE;

  private final long minIntervalMs;
  private long lastCallAt = NEVER_CALLED;

  /**
   * @param perMinute max calls per minute, or 0 for no limit
   */
  public RateLimiter(int perMinute) {
    this.minIntervalMs = perMinute > 0 ? Math.max(1, MILLIS_PER_MINUTE / perMinute) : 0;
  }

  /**
   * Waits until the next call is allowed, for at most {@code maxWaitMs}, so a cancel never waits
   * for a whole interval.
   *
   * @return whether the call may go out now; otherwise the caller tries again on a later fetch
   */
  public boolean tryAcquire(long maxWaitMs) {
    long now = System.currentTimeMillis();
    long wait = lastCallAt == NEVER_CALLED ? 0 : lastCallAt + minIntervalMs - now;
    if (wait > maxWaitMs) {
      FetcherSleep.sleep(maxWaitMs);
      return false;
    }
    if (wait > 0) {
      FetcherSleep.sleep(wait);
    }
    lastCallAt = System.currentTimeMillis();
    return true;
  }
}
