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

import com.datasqrl.flinkrunner.camel.Types;
import java.io.IOException;
import java.util.function.Supplier;
import org.apache.flink.annotation.Internal;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs the source's {@code map} and the converter on one raw record, on the fetcher thread. A
 * dropped record is counted in {@code numRecordsDropped}. A record either step throws on is counted
 * in {@code numRecordsFailed}, then skipped with a WARN or fails the fetch, as the {@link
 * RecordFailureHandler} says.
 */
@Internal
public final class RecordMapper<IN, OUT, R> {

  private static final Logger LOG = LoggerFactory.getLogger(RecordMapper.class);

  private static final int MAX_LOGGED_LENGTH = 500;
  private static final String DROPPED_METRIC = "numRecordsDropped";
  private static final String FAILED_METRIC = "numRecordsFailed";
  private static final String MAP_STEP = "map";
  private static final String CONVERT_STEP = "convert";

  /** The source's per-record filter/map. */
  @FunctionalInterface
  public interface Mapping<IN, OUT> {
    OUT map(IN raw) throws Exception;
  }

  private final Mapping<IN, OUT> mapping;
  private final RecordConverter<OUT, R> converter;
  private final RecordFailureHandler failureHandler;
  private final Counter droppedRecords;
  private final Counter failedRecords;

  public RecordMapper(
      Mapping<IN, OUT> mapping,
      RecordConverter<OUT, R> converter,
      RecordFailureHandler failureHandler,
      MetricGroup metrics) {
    this.mapping = mapping;
    this.converter = converter;
    this.failureHandler = failureHandler;
    this.droppedRecords = metrics.counter(DROPPED_METRIC);
    this.failedRecords = metrics.counter(FAILED_METRIC);
  }

  /**
   * The mapped record, or {@code null} when {@code map} dropped it or failed on it.
   *
   * @param description what the record is, for the log or the error
   * @throws IOException if {@code map} throws and failures fail the job
   */
  public OUT map(IN raw, Supplier<String> description) throws IOException {
    OUT value;
    try {
      value = mapping.map(raw);
    } catch (Exception e) {
      return failed(MAP_STEP, description, e);
    }
    if (value == null) {
      droppedRecords.inc();
    }
    return value;
  }

  /**
   * The converted record, or {@code null} when the converter dropped it or failed on it.
   *
   * @throws IOException if the converter throws and failures fail the job
   */
  public R convert(OUT value, RecordContext context, Supplier<String> description)
      throws IOException {
    try {
      return converter.convert(value, context);
    } catch (Exception e) {
      return failed(CONVERT_STEP, description, e);
    }
  }

  /** {@link #map} followed by {@link #convert}. */
  public R mapAndConvert(IN raw, RecordContext context, Supplier<String> description)
      throws IOException {
    OUT value = map(raw, description);
    return value == null ? null : convert(value, context, description);
  }

  /** A raw record as text, cut short for a log message. */
  public static String truncated(Object raw) {
    return Types.truncate(raw, MAX_LOGGED_LENGTH);
  }

  private <T> T failed(String step, Supplier<String> description, Exception cause)
      throws IOException {
    failedRecords.inc();
    if (failureHandler == RecordFailureHandler.FAIL) {
      throw new IOException("Failed to " + step + " " + description.get(), cause);
    }
    LOG.warn("Skipping {} that failed to {}", description.get(), step, cause);
    return null;
  }
}
