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
package com.datasqrl.flinkrunner.connector.camel.source.cursor;

import com.datasqrl.flinkrunner.camel.CursorSource;
import com.datasqrl.flinkrunner.camel.Request;
import com.datasqrl.flinkrunner.connector.camel.source.CamelRuntime;
import com.datasqrl.flinkrunner.connector.camel.source.CamelSplitReader;
import com.datasqrl.flinkrunner.connector.camel.source.RecordContext;
import com.datasqrl.flinkrunner.connector.camel.source.RecordMapper;
import com.datasqrl.flinkrunner.connector.camel.source.polling.PollClock;
import com.datasqrl.flinkrunner.connector.camel.source.polling.RateLimiter;
import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.camel.Exchange;
import org.apache.camel.support.MessageHelper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs cursor mode on the single fetcher thread. Each fetch sends one request through the
 * ProducerTemplate and hands that page's mapped records to the emitter.
 *
 * <p>A poll starts with {@code request(position)} and follows {@code next(response)} page by page.
 * A last page as full as its request's {@link Request#limit()} may have cut records off, so the
 * poll requests again from the position it reached; any other last page completes the poll, and the
 * next one starts after the poll interval. A source that always has a new record by the next
 * request therefore still completes its polls. In full-refresh mode every poll pages through
 * everything from the start position once. Every record of a poll carries the poll's timestamp T.
 * After a restore, a poll that was in progress is re-run with the same T: an incremental poll from
 * the checkpointed position, a full refresh from the start.
 *
 * <p>A poll's start is handed to the emitter in a fetch of its own, before the first request, and
 * its end once the last page is read, with or without records.
 *
 * <p>With a lookback, every request starts that far before the position, and the position stays at
 * the highest one emitted, so re-read records don't move it back or count as progress.
 *
 * <p>The fetcher runs ahead of the emitter, so it keeps its own position. The checkpointed position
 * is the emitter's.
 */
final class CursorSplitReader<OUT, POS, IN, R>
    extends CamelSplitReader<CursorRecord<R, POS>, CursorSplit<POS>> {

  private static final Logger LOG = LoggerFactory.getLogger(CursorSplitReader.class);

  /** A mapped record with its position. Only an emitted record has one. */
  record Positioned<OUT, POS>(OUT value, POS position) {}

  private final CursorSettings<OUT, POS, IN, R> settings;
  private final CursorSource<OUT, POS, IN> source;
  private final CamelRuntime runtime;
  private final RecordMapper<IN, Positioned<OUT, POS>, R> mapper;
  private final RateLimiter rateLimiter;

  private POS startPosition;
  private POS position;
  private PollClock clock;
  private long resumeT = PollClock.NONE;
  private long nextPollAt;

  /** The request to send next, or {@code null} between polls. */
  private Request pending;

  /** Where the latest {@code request(position)} started, to tell whether the poll advanced. */
  private POS requestedFrom;

  /**
   * The lowest position the next record may have: where the request started, then the last
   * record's.
   */
  private POS lowestAllowedPosition;

  private long unitT = PollClock.NONE;

  CursorSplitReader(
      CursorSettings<OUT, POS, IN, R> settings,
      CamelRuntime runtime,
      RecordMapper<IN, Positioned<OUT, POS>, R> mapper) {
    super(runtime, settings.common().fetchTimeout());
    this.settings = settings;
    this.source = settings.source();
    this.runtime = runtime;
    this.mapper = mapper;
    this.rateLimiter = new RateLimiter(settings.poll().rateLimitPerMinute());
  }

  @Override
  protected void open(CursorSplit<POS> split) {
    try {
      startPosition = settings.startPositionOrInitial();
    } catch (IOException e) {
      throw new IllegalStateException("Cannot read the configured start position", e);
    }
    position = split.position() != null ? split.position() : startPosition;
    clock = new PollClock(split.lastT(), split.unitT());
    resumeT = split.unitT();
    LOG.info(
        "Reading in cursor mode from position {}{}",
        position,
        resumeT != PollClock.NONE ? ", resuming the poll at " + resumeT : "");
  }

  @Override
  protected boolean fetch(List<CursorRecord<R, POS>> records) throws IOException {
    if (pending == null) {
      if (waitUntil(nextPollAt, fetchTimeoutMs)) {
        // Handed over before the request, which may take a while to answer.
        startPoll(records);
      }
      return false;
    }
    if (!rateLimiter.tryAcquire(fetchTimeoutMs)) {
      return false;
    }
    Request request = pending;
    Exchange response =
        runtime.send(
            request.uri(),
            exchange -> {
              exchange.getMessage().setBody(request.body());
              exchange.getMessage().getHeaders().putAll(request.headers());
            },
            fetchTimeoutMs);
    if (response == null) {
      // Failed, or backing off: the same request goes out again on a later fetch.
      return false;
    }
    long rows = 0;
    for (IN raw : source.records(response)) {
      addRecord(raw, new RecordContext(unitT, response, ++rows), records);
    }
    // records() may have consumed a streamed body that next() reads as well.
    MessageHelper.resetStreamCache(response.getMessage());
    Optional<Request> nextPage = source.next(response);
    if (nextPage.isPresent()) {
      pending = nextPage.get();
      return false;
    }
    boolean full = request.limit() != Request.NO_LIMIT && rows >= request.limit();
    if (full && !settings.fullRefresh()) {
      // It may have cut records off, which only a request from the position reached reads.
      requireProgress(request, rows);
      requestSince(position);
      return false;
    }
    return completePoll(records);
  }

  private void startPoll(List<CursorRecord<R, POS>> records) {
    // A poll that was in progress at the checkpoint is re-run with the same timestamp.
    unitT = resumeT != PollClock.NONE ? resumeT : clock.next();
    resumeT = PollClock.NONE;
    records.add(CursorRecord.unitStart(unitT));
    if (settings.fullRefresh()) {
      position = startPosition;
    }
    requestSince(position);
  }

  private void requestSince(POS from) {
    requestedFrom = from;
    lowestAllowedPosition =
        settings.lookback().isZero() ? from : source.rewind(from, settings.lookback());
    pending = source.request(lowestAllowedPosition);
  }

  /**
   * A full page that left the position where it was would be requested again forever, and the
   * records behind it never read.
   */
  private void requireProgress(Request request, long rows) throws IOException {
    if (Objects.equals(position, requestedFrom)) {
      throw new IOException(
          "A request of "
              + source.getClass().getName()
              + " returned "
              + rows
              + " records, as many as its limit of "
              + request.limit()
              + " allows, and none of them moved the position past "
              + position
              + ": they were dropped, failed to map, or share that position. The records after"
              + " them would never be read. Filter in the request instead of in map(), or page"
              + " with next() instead of a limit.");
    }
  }

  /** Ends the poll. Returns whether the split is finished. */
  private boolean completePoll(List<CursorRecord<R, POS>> records) {
    records.add(CursorRecord.unitEnd(unitT));
    pending = null;
    unitT = PollClock.NONE;
    nextPollAt = settings.poll().pollSchedule().nextPollAt(System.currentTimeMillis());
    if (settings.poll().bounded()) {
      LOG.info("Completed the single poll of a bounded cursor source, finishing");
    }
    return settings.poll().bounded();
  }

  private void addRecord(IN raw, RecordContext context, List<CursorRecord<R, POS>> records)
      throws IOException {
    Supplier<String> description = () -> "record " + RecordMapper.truncated(raw);
    Positioned<OUT, POS> mapped = mapper.map(raw, description);
    if (mapped == null) {
      return;
    }
    POS recordPosition = mapped.position();
    if (!settings.fullRefresh() && isBefore(recordPosition, lowestAllowedPosition)) {
      // Restoring from a position that a later record undercut would lose the records
      // between them.
      throw new IOException(
          "The cursor went backwards from "
              + lowestAllowedPosition
              + " to "
              + recordPosition
              + ". Records must be returned in position order.");
    }
    lowestAllowedPosition = recordPosition;
    if (!isBefore(recordPosition, position)) {
      position = recordPosition;
    }
    // A record the converter fails on is null, and its position still counts.
    records.add(CursorRecord.record(mapper.convert(mapped, context, description), position, unitT));
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static boolean isBefore(Object a, Object b) {
    return a instanceof Comparable comparable
        && b != null
        && a.getClass() == b.getClass()
        && comparable.compareTo(b) < 0;
  }
}
