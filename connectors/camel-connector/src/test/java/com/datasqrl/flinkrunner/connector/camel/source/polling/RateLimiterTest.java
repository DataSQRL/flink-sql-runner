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

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class RateLimiterTest {

  private static final long MAX_WAIT_MS = 20;

  @Test
  void givenLowRate_whenAcquiringAgain_thenWaitsOnlyTheMaxWaitAndRefuses() {
    RateLimiter onePerMinute = new RateLimiter(1);
    assertThat(onePerMinute.tryAcquire(MAX_WAIT_MS)).isTrue();

    long before = System.nanoTime();
    boolean acquired = onePerMinute.tryAcquire(MAX_WAIT_MS);
    long waitedMs = (System.nanoTime() - before) / 1_000_000;

    assertThat(acquired).isFalse();
    assertThat(waitedMs).isBetween(MAX_WAIT_MS - 1, 10_000L);
  }

  @Test
  void givenIntervalWithinTheMaxWait_whenAcquiringAgain_thenWaitsAndAcquires() {
    RateLimiter fast = new RateLimiter(6_000);
    assertThat(fast.tryAcquire(MAX_WAIT_MS)).isTrue();

    assertThat(fast.tryAcquire(MAX_WAIT_MS)).isTrue();
  }

  @Test
  void givenNoLimit_whenAcquiring_thenAlwaysAcquires() {
    RateLimiter unlimited = new RateLimiter(0);

    assertThat(unlimited.tryAcquire(0)).isTrue();
    assertThat(unlimited.tryAcquire(0)).isTrue();
  }
}
