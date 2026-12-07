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

class PollClockTest {

  @Test
  void givenStateAheadOfTheWallClock_whenTakingNext_thenStartWatermarkIsPastThePreviousUnit() {
    long lastT = System.currentTimeMillis() + 60_000;
    PollClock clock = new PollClock(lastT, PollClock.NONE);

    long next = clock.next();

    // The next unit starts with a watermark at next - 1, which has to move past lastT.
    assertThat(next - 1).isGreaterThan(lastT);
    assertThat(clock.next() - 1).isGreaterThan(next);
  }

  @Test
  void givenUnitInProgressAtTheCheckpoint_whenTakingNext_thenLaterThanThatUnit() {
    long unitT = System.currentTimeMillis() + 60_000;
    PollClock clock = new PollClock(PollClock.NONE, unitT);

    assertThat(clock.next()).isGreaterThan(unitT);
  }

  @Test
  void givenNoState_whenTakingNext_thenWallClockTime() {
    long before = System.currentTimeMillis();

    assertThat(new PollClock().next()).isGreaterThanOrEqualTo(before);
  }
}
