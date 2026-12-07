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

import com.datasqrl.flinkrunner.connector.camel.source.CamelSourceBuilder;
import com.datasqrl.flinkrunner.connector.camel.source.RecordConverter;
import java.time.Duration;
import java.util.Objects;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeInformation;

/** Options that the cursor and file mode builders share. */
@Internal
public abstract class PollingSourceBuilder<OUT, R, B extends PollingSourceBuilder<OUT, R, B>>
    extends CamelSourceBuilder<OUT, R, B> {

  private PollSchedule pollSchedule = PollSchedule.every(Duration.ofMinutes(5));
  private boolean bounded;
  private int rateLimitPerMinute;

  protected PollingSourceBuilder(
      RecordConverter<OUT, R> converter, TypeInformation<R> producedType) {
    super(converter, producedType);
  }

  /** Time between polls once a poll is complete. Defaults to 5 minutes. */
  public B pollInterval(Duration pollInterval) {
    return pollSchedule(PollSchedule.every(pollInterval));
  }

  /**
   * When the next poll starts once a poll is complete, such as {@link PollSchedule#cron}. The first
   * poll starts right away. Defaults to every 5 minutes.
   */
  public B pollSchedule(PollSchedule pollSchedule) {
    this.pollSchedule = Objects.requireNonNull(pollSchedule, "pollSchedule");
    return self();
  }

  /**
   * Makes the source bounded: it finishes after one complete poll, ignoring the poll interval. By
   * default the source is unbounded.
   */
  public B bounded(boolean bounded) {
    this.bounded = bounded;
    return self();
  }

  /** Max Camel calls (requests, listings) per minute. No limit by default. */
  public B rateLimit(int perMinute) {
    this.rateLimitPerMinute = perMinute;
    return self();
  }

  protected PollSettings pollSettings() {
    if (rateLimitPerMinute < 0) {
      throw new IllegalArgumentException("rateLimit must not be negative");
    }
    return new PollSettings(pollSchedule, bounded, rateLimitPerMinute);
  }
}
