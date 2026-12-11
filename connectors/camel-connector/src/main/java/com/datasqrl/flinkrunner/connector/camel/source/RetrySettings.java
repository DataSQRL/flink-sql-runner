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

import java.io.Serializable;
import java.time.Duration;
import org.apache.flink.annotation.Internal;

/**
 * How failed fetches are retried: with exponential backoff from {@code initialBackoff} up to {@code
 * maxBackoff}, failing the job after {@code maxAttempts} failures in a row. With {@code
 * maxAttempts} 0 retries are off, and the first failed fetch fails the job.
 */
@Internal
public record RetrySettings(int maxAttempts, Duration initialBackoff, Duration maxBackoff)
    implements Serializable {

  /** No retries. Longer outages are left to Flink's restart strategy. */
  public static final RetrySettings OFF = new RetrySettings(0, Duration.ZERO, Duration.ZERO);

  // Doubling a delay more often than this would overflow a long.
  private static final int MAX_DOUBLINGS = 30;

  public RetrySettings {
    if (maxAttempts < 0) {
      throw new IllegalArgumentException("retry maxAttempts must not be negative");
    }
    requireNotNegative(initialBackoff, "initialBackoff");
    requireNotNegative(maxBackoff, "maxBackoff");
  }

  public boolean enabled() {
    return maxAttempts > 0;
  }

  /** How many failures in a row fail the job: the first one with retries off. */
  public int failuresBeforeGivingUp() {
    return Math.max(1, maxAttempts);
  }

  /** The delay after {@code consecutiveFailures} failed attempts in a row. */
  public Duration backoff(int consecutiveFailures) {
    long doubled = initialBackoff.toMillis() << Math.min(consecutiveFailures - 1, MAX_DOUBLINGS);
    return Duration.ofMillis(Math.min(maxBackoff.toMillis(), doubled));
  }

  private static void requireNotNegative(Duration backoff, String name) {
    if (backoff == null || backoff.isNegative()) {
      throw new IllegalArgumentException("retry " + name + " must not be negative, got " + backoff);
    }
  }
}
