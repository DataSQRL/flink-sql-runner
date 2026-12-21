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
package com.datasqrl.flinkrunner.connector.camel.source.ack;

import com.datasqrl.flinkrunner.camel.Json;
import com.datasqrl.flinkrunner.connector.camel.source.CamelRuntime;
import com.datasqrl.flinkrunner.connector.camel.source.CamelSplitReader;
import com.datasqrl.flinkrunner.connector.camel.source.FetcherSleep;
import com.datasqrl.flinkrunner.connector.camel.source.RecordContext;
import com.datasqrl.flinkrunner.connector.camel.source.RecordMapper;
import com.datasqrl.flinkrunner.connector.camel.source.polling.PollClock;
import java.io.IOException;
import java.util.List;
import org.apache.camel.Exchange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs on the single fetcher thread: receives exchanges through the ConsumerTemplate and maps them.
 *
 * <p>A poll is one receive that blocks for at most the fetch timeout, plus whatever else is ready
 * without waiting. Its start is handed to the emitter in a fetch of its own, before the receive,
 * and it ends once the endpoint answered. Receiving pauses while {@code maxPending} exchanges are
 * waiting for a checkpoint, and while the runtime has to commit what it received before it can take
 * more.
 */
final class AckSplitReader<OUT, R> extends CamelSplitReader<AckRecord<R>, AckSplit> {

  private static final Logger LOG = LoggerFactory.getLogger(AckSplitReader.class);

  private static final int MAX_BATCH = 500;
  private static final long MAX_PAUSE_MS = 100;
  // An exchange is one raw record.
  private static final long EXCHANGE_ROW = 1;

  private final AckSettings<OUT, R> settings;
  private final CamelRuntime runtime;
  private final RecordMapper<Exchange, OUT, R> mapper;
  // Nothing is restored, so the timestamps only have to be monotonic within this reader.
  private final PollClock clock = new PollClock();

  /** The poll in progress, or {@link PollClock#NONE}. */
  private long pollTimestamp = PollClock.NONE;

  private int emptyPolls;
  private boolean warnedFull;

  AckSplitReader(
      AckSettings<OUT, R> settings, CamelRuntime runtime, RecordMapper<Exchange, OUT, R> mapper) {
    super(runtime, settings.common().fetchTimeout());
    this.settings = settings;
    this.runtime = runtime;
    this.mapper = mapper;
  }

  @Override
  protected void open(AckSplit split) {}

  @Override
  protected boolean fetch(List<AckRecord<R>> records) throws IOException {
    runtime.checkAcks();
    int capacity = settings.maxPending() - runtime.unacked();
    if (capacity <= 0) {
      warnFull();
    } else {
      warnedFull = false;
    }
    if (capacity <= 0 || runtime.receivePaused()) {
      // Not an empty poll: the endpoint is never asked.
      endPoll(records);
      FetcherSleep.sleep(Math.min(MAX_PAUSE_MS, fetchTimeoutMs));
      return false;
    }
    if (pollTimestamp == PollClock.NONE) {
      // Handed over before the receive, which may take the whole timeout.
      pollTimestamp = clock.next();
      records.add(AckRecord.pollStart(pollTimestamp));
      return false;
    }
    int received = receive(capacity, records);
    // A failed or skipped receive isn't an empty poll: the endpoint never answered.
    boolean answered = runtime.receiveAnswered();
    if (answered || received > 0) {
      endPoll(records);
    }
    // Nor is one while received messages wait for their commit: the broker may hold more back.
    boolean empty = received == 0 && answered && !runtime.receiveAwaitedCommit();
    emptyPolls = empty ? emptyPolls + 1 : 0;
    boolean finished = settings.isBounded() && emptyPolls >= settings.stopAfterEmptyPolls();
    if (finished) {
      LOG.info(
          "No exchanges from {} after {} receives, finishing", settings.endpointUri(), emptyPolls);
    }
    return finished;
  }

  /**
   * Waits for one exchange, then takes what else is ready. Returns how many it received.
   *
   * <p>With a scheduled-poll consumer, taking what is ready isn't instant: once nothing is left,
   * the last receive waits the consumer's delay, which the endpoint setup keeps within the fetch
   * timeout.
   */
  private int receive(int capacity, List<AckRecord<R>> records) throws IOException {
    int received = 0;
    Exchange exchange = runtime.receive(fetchTimeoutMs);
    while (exchange != null) {
      records.add(AckRecord.record(convert(exchange), exchange, pollTimestamp));
      received++;
      if (received >= Math.min(capacity, MAX_BATCH) || runtime.receivePaused()) {
        break;
      }
      exchange = runtime.receiveNoWait();
    }
    return received;
  }

  private void endPoll(List<AckRecord<R>> records) {
    if (pollTimestamp != PollClock.NONE) {
      records.add(AckRecord.pollEnd(pollTimestamp));
      pollTimestamp = PollClock.NONE;
    }
  }

  private R convert(Exchange exchange) throws IOException {
    R value =
        mapper.mapAndConvert(
            exchange,
            new RecordContext(pollTimestamp, exchange, EXCHANGE_ROW),
            () ->
                "exchange "
                    + exchange.getExchangeId()
                    + " from "
                    + settings.endpointUri()
                    + ", payload: "
                    + payload(exchange));
    releasePayload(exchange);
    return value;
  }

  /**
   * Drops the message body and what was parsed from it. The exchange waits for a checkpoint, up to
   * {@code maxPending} of them at a time, and acknowledging it only takes its completion callbacks,
   * headers and properties.
   */
  static void releasePayload(Exchange exchange) {
    exchange.getMessage().setBody(null);
    Json.discardBody(exchange);
  }

  private void warnFull() {
    if (!warnedFull) {
      LOG.warn(
          "{} exchanges are waiting for a checkpoint, pausing receive. "
              + "Is checkpointing enabled?",
          runtime.unacked());
      warnedFull = true;
    }
  }

  private static String payload(Exchange exchange) {
    try {
      return RecordMapper.truncated(exchange.getMessage().getBody(String.class));
    } catch (Exception e) {
      return "<unreadable: " + e + ">";
    }
  }
}
