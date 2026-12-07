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

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeInformation;

/** Options that the builders of every mode share. */
@Internal
public abstract class CamelSourceBuilder<OUT, R, B extends CamelSourceBuilder<OUT, R, B>> {

  private final RecordConverter<OUT, R> converter;
  private final TypeInformation<R> producedType;
  private Map<String, String> componentOptions = Map.of();
  private Duration fetchTimeout = Duration.ofSeconds(1);
  private boolean pollWatermarks;
  private RetrySettings retry = RetrySettings.OFF;
  private RecordFailureHandler recordFailureHandler = RecordFailureHandler.LOG;

  protected CamelSourceBuilder(RecordConverter<OUT, R> converter, TypeInformation<R> producedType) {
    this.converter = Objects.requireNonNull(converter, "converter");
    this.producedType = Objects.requireNonNull(producedType, "producedType");
  }

  @SuppressWarnings("unchecked")
  protected B self() {
    return (B) this;
  }

  /**
   * Camel component options, keyed {@code <component>.<option>} such as {@code
   * salesforce.clientId}. The component name ends at the first dot. An unknown option fails the
   * reader.
   *
   * @throws IllegalArgumentException if a key is not {@code <component>.<option>}
   */
  public B componentOptions(Map<String, String> componentOptions) {
    CamelContextFactory.optionsByComponent(componentOptions);
    this.componentOptions = Map.copyOf(componentOptions);
    return self();
  }

  /**
   * How long one Camel receive waits for an exchange, and how long the fetcher waits at most
   * between checks while idle or backing off. Defaults to 1s.
   */
  public B fetchTimeout(Duration fetchTimeout) {
    this.fetchTimeout = fetchTimeout;
    return self();
  }

  /**
   * Emits a watermark at a unit's timestamp once the unit completes with rows, and marks the source
   * idle between polls. A unit is a poll in cursor and ack mode, a file or a listing in file mode.
   * Off by default.
   */
  public B pollWatermarks(boolean pollWatermarks) {
    this.pollWatermarks = pollWatermarks;
    return self();
  }

  /**
   * Retries failed fetches with exponential backoff from {@code initialBackoff} up to {@code
   * maxBackoff}, and fails the job after {@code maxAttempts} failures in a row. Off by default: a
   * failed request or receive then fails the job straight away, and a failed poll that Camel runs
   * on its own is logged by Camel and polled again.
   */
  public B retry(int maxAttempts, Duration initialBackoff, Duration maxBackoff) {
    this.retry = new RetrySettings(maxAttempts, initialBackoff, maxBackoff);
    return self();
  }

  /**
   * What happens to a record that {@code map} or the converter throws on. By default it is logged
   * and skipped.
   */
  public B recordFailureHandler(RecordFailureHandler recordFailureHandler) {
    this.recordFailureHandler =
        Objects.requireNonNull(recordFailureHandler, "recordFailureHandler");
    return self();
  }

  protected SourceSettings<OUT, R> sourceSettings() {
    if (fetchTimeout == null || fetchTimeout.isNegative() || fetchTimeout.isZero()) {
      throw new IllegalArgumentException("fetchTimeout must be positive, got " + fetchTimeout);
    }
    return new SourceSettings<>(
        converter,
        producedType,
        componentOptions,
        fetchTimeout,
        pollWatermarks,
        retry,
        recordFailureHandler);
  }
}
