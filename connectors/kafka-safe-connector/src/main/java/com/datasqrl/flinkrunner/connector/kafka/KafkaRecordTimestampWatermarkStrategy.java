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
package com.datasqrl.flinkrunner.connector.kafka;

import static org.apache.flink.util.Preconditions.checkArgument;

import com.datasqrl.flinkrunner.connector.kafka.KafkaAdminIdleAdvanceReadinessChecker.LogEnd;
import com.datasqrl.flinkrunner.connector.kafka.KafkaReadPositions.ReadPosition;
import com.datasqrl.flinkrunner.connector.kafka.SourceWatermarkOptions.SourceWatermarkConfig;
import java.io.Serial;
import java.io.Serializable;
import java.util.Arrays;
import javax.annotation.Nullable;
import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.watermark.WatermarkEmitStrategy;
import org.apache.flink.util.clock.RelativeClock;

/** Adaptive watermark strategy based on Kafka record timestamps. */
@Internal
public final class KafkaRecordTimestampWatermarkStrategy implements WatermarkStrategy<RowData> {

  @Serial private static final long serialVersionUID = 1L;

  private static final int SAMPLE_SIZE = 4096;

  private final WatermarkEmitStrategy emitStrategy;
  private final SourceWatermarkConfig sourceWatermarkConfig;
  private final MillisClock clock;
  @Nullable private final KafkaAdminIdleAdvanceReadinessChecker idleAdvanceReadinessChecker;

  /**
   * Whether the generator of the reader's main output has been created. Flink deserializes one
   * strategy per source subtask and creates that generator from it first, along with the main
   * output; those of the splits follow as they are assigned. With idle advancement enabled, the
   * main output gets a {@link SubtaskIdlenessGenerator}.
   */
  private transient boolean mainOutputGeneratorCreated;

  /** Takes an idle advance readiness checker if and only if idle advancement is enabled. */
  public KafkaRecordTimestampWatermarkStrategy(
      WatermarkEmitStrategy emitStrategy,
      SourceWatermarkConfig sourceWatermarkConfig,
      @Nullable KafkaAdminIdleAdvanceReadinessChecker idleAdvanceReadinessChecker) {
    this(
        emitStrategy,
        sourceWatermarkConfig,
        System::currentTimeMillis,
        idleAdvanceReadinessChecker);
  }

  @VisibleForTesting
  KafkaRecordTimestampWatermarkStrategy(
      WatermarkEmitStrategy emitStrategy,
      SourceWatermarkConfig sourceWatermarkConfig,
      MillisClock clock,
      @Nullable KafkaAdminIdleAdvanceReadinessChecker idleAdvanceReadinessChecker) {
    checkArgument(
        sourceWatermarkConfig.idleAdvanceTimeoutMillis() <= 0
            || idleAdvanceReadinessChecker != null,
        "Idle watermark advancement needs a readiness checker.");
    this.emitStrategy = emitStrategy;
    this.sourceWatermarkConfig = sourceWatermarkConfig;
    this.clock = clock;
    this.idleAdvanceReadinessChecker = idleAdvanceReadinessChecker;
  }

  @Override
  public WatermarkGenerator<RowData> createWatermarkGenerator(
      WatermarkGeneratorSupplier.Context context) {

    boolean forMainOutput = !mainOutputGeneratorCreated;
    mainOutputGeneratorCreated = true;

    if (forMainOutput && sourceWatermarkConfig.idleAdvanceTimeoutMillis() > 0) {
      return new SubtaskIdlenessGenerator(
          sourceWatermarkConfig.idleAdvanceTimeoutMillis(),
          clock,
          context.getInputActivityClock(),
          idleAdvanceReadinessChecker);
    }

    return new AdaptiveKafkaRecordTimestampWatermarkGenerator(
        emitStrategy,
        sourceWatermarkConfig,
        clock,
        context.getInputActivityClock(),
        idleAdvanceReadinessChecker);
  }

  /**
   * The generator of the reader's main output with idle advancement enabled. It sees no row, as
   * Kafka emits each through its split's output, and reports the subtask idle or active instead.
   *
   * <p>Flink reports the subtask idle when the main output is marked idle before the splits have
   * made the subtask active. In Flink 2.3.0 that takes a watermark from every split that is not
   * idle, so a row from each; from FLINK-40504 on, a row from one of them. So a main output marked
   * idle by its own timeout would leave a subtask idle that has a backlog, for as long as those
   * rows take, and downstream operators would move their watermark past that backlog.
   *
   * <p>The main output is therefore idle only while the subtask has nothing to read, and active
   * otherwise. It is also active until the enumerator has said that the subtask's first assignment
   * is done ({@link InitialAssignmentDoneEvent}). Until then the subtask may still be about to get
   * a partition with a backlog: its first on a fresh start, or after a restore one that was added
   * to the topic while the job was down. The splits wait for that event too before they go idle:
   * Flink checks them before the main output, and counts a main output that has not reported yet as
   * idle.
   *
   * <p>A subtask reported idle turns active again when it is assigned a partition the enumerator
   * discovered later. That keeps the watermark of a downstream operator from moving further, but
   * does not move it back: what the operator's other inputs carried it past while the subtask was
   * idle still arrives late. And it holds only if the source's other subtasks have not moved that
   * watermark yet. Otherwise Flink leaves a subtask that turns active out of the operator's
   * watermark until the subtask's own watermark has caught up with it.
   */
  private static final class SubtaskIdlenessGenerator implements WatermarkGenerator<RowData> {

    /** What the main output has told Flink last. */
    private enum Reported {
      NOTHING,
      ACTIVE,
      IDLE
    }

    private final long idleAdvanceTimeoutMillis;
    private final MillisClock clock;
    private final KafkaAdminIdleAdvanceReadinessChecker idleAdvanceReadinessChecker;

    /** Measures idle time; stops while the task is backpressured. */
    private final RelativeClock inputActivityClock;

    /** Number of assigned partitions at the previous check that found nothing to read. */
    private int assignmentCountAtLastIdleCheck;

    /** Input activity time since which the subtask has had nothing to read in its partitions. */
    private long idleSinceInputActivityMillis;

    private Reported reported = Reported.NOTHING;

    private SubtaskIdlenessGenerator(
        long idleAdvanceTimeoutMillis,
        MillisClock clock,
        RelativeClock inputActivityClock,
        KafkaAdminIdleAdvanceReadinessChecker idleAdvanceReadinessChecker) {
      this.idleAdvanceTimeoutMillis = idleAdvanceTimeoutMillis;
      this.clock = clock;
      this.inputActivityClock = inputActivityClock;
      this.idleAdvanceReadinessChecker = idleAdvanceReadinessChecker;
      this.idleSinceInputActivityMillis = inputActivityClock.relativeTimeMillis();
    }

    @Override
    public void onEvent(RowData event, long eventTimestamp, WatermarkOutput output) {
      // Had Flink created a split's generator first, that split would get no watermark from here.
      throw new IllegalStateException(
          "The source reader's main output got a row, but Kafka emits rows through split outputs.");
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
      if (!KafkaReadPositions.isInitialAssignmentDone()) {
        markActive(output);
        return;
      }

      long inputActivityMillis = inputActivityClock.relativeTimeMillis();
      long currentTimeMillis = clock.currentTimeMillis();
      int assignmentCount = KafkaReadPositions.assignments().size();

      if (assignmentCount > 0 && !noAssignmentHasRowsOrUnreadRecords(currentTimeMillis)) {
        idleSinceInputActivityMillis = inputActivityMillis;
        markActive(output);
        return;
      }

      if (assignmentCount != assignmentCountAtLastIdleCheck) {
        assignmentCountAtLastIdleCheck = assignmentCount;
        idleSinceInputActivityMillis = inputActivityMillis;
      }

      if (inputActivityMillis - idleSinceInputActivityMillis < idleAdvanceTimeoutMillis) {
        return;
      }

      if (reported != Reported.IDLE && idleAdvanceReadinessChecker.isReady(currentTimeMillis)) {
        output.markIdle();
        reported = Reported.IDLE;
      }
    }

    private boolean noAssignmentHasRowsOrUnreadRecords(long currentTimeMillis) {
      // A subtask reported idle does not ask the brokers again. What turns it active needs no new
      // fetch: a partition assigned since the latest one, or a partition's first row.
      return reported == Reported.IDLE
          ? idleAdvanceReadinessChecker.noAssignmentHadRowsOrUnreadRecordsAtLatestFetch()
          : idleAdvanceReadinessChecker.noAssignmentHasRowsOrUnreadRecords(currentTimeMillis);
    }

    /** Marks the main output active, which keeps Flink from reporting the subtask idle. */
    private void markActive(WatermarkOutput output) {
      if (reported != Reported.ACTIVE) {
        output.markActive();
        reported = Reported.ACTIVE;
      }
    }
  }

  /**
   * Watermark generator that derives event time from Kafka record timestamps and adapts its
   * out-of-orderness delay from recently observed records.
   *
   * <p>The generator watches how far records tend to arrive behind the newest Kafka timestamp seen
   * so far. It keeps a rolling sample of those delays and uses the 95th percentile as the safety
   * margin before advancing the watermark. This lets the source tolerate typical out-of-order
   * records without waiting for rare extreme delays.
   *
   * <p>The {@code eventTimestamp} argument is supplied by Flink from the Kafka source record
   * timestamp.
   *
   * <p>With idle advancement enabled, a split is idle once it has read nothing for the idle-advance
   * timeout. An idle split advances on wall-clock time, but only as far as a log-end fetch that
   * shows it had read everything: a split can also be idle with records still unread, when the
   * source is busy with other partitions or rate-limited. Idle time is measured on Flink's input
   * activity clock for the split, which stops while the split is paused for watermark alignment or
   * the task is backpressured, and against the read position {@link KafkaReadPositions} tracks,
   * which also moves for records that produce no row. Offsets that hold no record, such as
   * transaction markers, count as read once the consumer has moved past them ({@link
   * KafkaFetchPositions}) and the split has read every record before them.
   */
  private static final class AdaptiveKafkaRecordTimestampWatermarkGenerator
      implements WatermarkGenerator<RowData> {

    /**
     * Circular buffer of observed lateness values in milliseconds.
     *
     * <p>For a record with timestamp {@code t}, lateness is {@code max(0, maxTimestamp - t)} using
     * the maximum timestamp seen before that record. In-order records therefore contribute {@code
     * 0}, while older records contribute how far they lag behind the current observed frontier.
     */
    private final long[] latenessSamples = new long[SAMPLE_SIZE];

    private final WatermarkEmitStrategy emitStrategy;
    private final SourceWatermarkConfig config;
    private final MillisClock clock;

    /** Present whenever idle advancement is enabled. */
    @Nullable private final KafkaAdminIdleAdvanceReadinessChecker idleAdvanceReadinessChecker;

    /** Measures idle time; stops while the split is paused or backpressured. */
    private final RelativeClock inputActivityClock;

    /** Highest Kafka record timestamp observed by this generator. */
    private long maxTimestamp = Long.MIN_VALUE;

    /** Processing time when the latest record was observed. */
    private long lastRecordWallClockMillis = Long.MIN_VALUE;

    /** How far this split's partition has been read, known from the split's first row on. */
    @Nullable private ReadPosition readPosition;

    /** Read progress at the previous idle check, to tell whether anything was consumed since. */
    private long progressAtLastIdleCheck;

    /**
     * Input activity time since which the split has been idle: creation, or the first idle check
     * that saw its latest progress.
     */
    private long idleSinceInputActivityMillis;

    /** Last emitted watermark, used to preserve Flink's monotonic watermark contract. */
    private long lastEmittedWatermark = Long.MIN_VALUE;

    /** Whether this output was marked idle before receiving any records. */
    private boolean markedIdle;

    /** Whether the brokers have confirmed that the topics use LogAppendTime, ending warm-up. */
    private boolean logAppendTimeConfirmed;

    /**
     * Number of records observed, including the first record that cannot produce a lateness sample.
     */
    private long recordCount;

    /** Next slot in the circular lateness sample buffer. */
    private int nextSampleIndex;

    private AdaptiveKafkaRecordTimestampWatermarkGenerator(
        WatermarkEmitStrategy emitStrategy,
        SourceWatermarkConfig config,
        MillisClock clock,
        RelativeClock inputActivityClock,
        @Nullable KafkaAdminIdleAdvanceReadinessChecker idleAdvanceReadinessChecker) {
      this.emitStrategy = emitStrategy;
      this.config = config;
      this.clock = clock;
      this.inputActivityClock = inputActivityClock;
      this.idleAdvanceReadinessChecker = idleAdvanceReadinessChecker;
      this.idleSinceInputActivityMillis = inputActivityClock.relativeTimeMillis();
    }

    @Override
    public void onEvent(RowData event, long eventTimestamp, WatermarkOutput output) {
      boolean wasMarkedIdle = markedIdle;
      if (markedIdle) {
        output.markActive();
        markedIdle = false;
      }

      if (readPosition == null && config.idleAdvanceTimeoutMillis() > 0) {
        // The record that produced this row is the one the thread consumed last.
        readPosition = KafkaReadPositions.latest();
        if (readPosition != null) {
          idleAdvanceReadinessChecker.register(readPosition.partition());
        }
      }

      if (maxTimestamp != Long.MIN_VALUE) {
        // Sample lateness before updating maxTimestamp, so the sample reflects disorder relative to
        // the already observed stream frontier.
        latenessSamples[nextSampleIndex] = Math.max(0L, maxTimestamp - eventTimestamp);
        nextSampleIndex = (nextSampleIndex + 1) % SAMPLE_SIZE;
      }

      maxTimestamp = Math.max(maxTimestamp, eventTimestamp);
      lastRecordWallClockMillis = clock.currentTimeMillis();
      recordCount++;

      if (recordCount == 1
          && config.idleAdvanceTimeoutMillis() > 0
          && (wasMarkedIdle || idleAdvanceReadinessChecker.isReady(lastRecordWallClockMillis))) {
        // A split that was marked idle has just turned this source subtask active again above
        // (FLINK-40504, from Flink 2.3.1 on). Any other split, such as one assigned while the
        // subtask was reported idle, does so only with a watermark. Left to its next one,
        // downstream operators would learn that the subtask is active from the same watermark
        // that releases this row, and a parallel operator could forward that watermark ahead of
        // the row. A watermark just below the row makes the subtask active first. It cannot pass
        // a later row of the partition: the broker timestamps them as they arrive.
        emitIfHigher(output, eventTimestamp - calculateOutOfOrdernessMillis() - 1);
      }

      if (emitStrategy.isOnEvent()) {
        emitIfReady(output);
      }
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
      if (emitStrategy.isOnPeriodic()) {
        emitIfReady(output);
      }

      emitIdleWatermarkIfReady(output);
    }

    private void emitIfReady(WatermarkOutput output) {
      if (maxTimestamp == Long.MIN_VALUE || isWarmingUp()) {
        return;
      }

      emitIfHigher(output, maxTimestamp - calculateOutOfOrdernessMillis() - 1);
    }

    /**
     * Whether the split still waits for {@code minRecords} rows before it emits, so that a few
     * early samples won't distort the estimate. It stops waiting once the brokers confirm that the
     * topics use LogAppendTime: the broker timestamps records as it appends them, so their lateness
     * stays close to zero anyway. Only idle advancement asks the brokers; without it, the split
     * always waits.
     */
    private boolean isWarmingUp() {
      if (recordCount >= config.minRecords() || logAppendTimeConfirmed) {
        return false;
      }

      // Asks the brokers at most once per broker-check TTL for all of the subtask's splits, and
      // this split only until they confirm.
      logAppendTimeConfirmed =
          config.idleAdvanceTimeoutMillis() > 0
              && idleAdvanceReadinessChecker.isReady(clock.currentTimeMillis());

      return !logAppendTimeConfirmed;
    }

    private void emitIdleWatermarkIfReady(WatermarkOutput output) {
      long idleAdvanceTimeoutMillis = config.idleAdvanceTimeoutMillis();

      if (idleAdvanceTimeoutMillis <= 0) {
        return;
      }

      // Read the clock here rather than per record, like Flink's own idleness: the split then
      // counts as idle from the first check after its latest progress, up to one interval late,
      // never early.
      long inputActivityMillis = inputActivityClock.relativeTimeMillis();
      long progress = readPosition != null ? readPosition.nextOffset() : recordCount;
      if (progress != progressAtLastIdleCheck) {
        progressAtLastIdleCheck = progress;
        idleSinceInputActivityMillis = inputActivityMillis;
      }

      if (inputActivityMillis - idleSinceInputActivityMillis < idleAdvanceTimeoutMillis) {
        return;
      }

      long currentTimeMillis = clock.currentTimeMillis();
      if (recordCount == 0) {
        // Not before the subtask's first assignment is done. Until then the main output keeps the
        // subtask active, but only from its first check on, which Flink runs after the splits'.
        if (!markedIdle
            && KafkaReadPositions.isInitialAssignmentDone()
            && idleAdvanceReadinessChecker.assignmentsWithoutRowsReadToEnd(currentTimeMillis)) {
          output.markIdle();
          markedIdle = true;
        }
        return;
      }

      LogEnd logEnd =
          readPosition == null
              ? null
              : idleAdvanceReadinessChecker.logEndReachedBy(readPosition, currentTimeMillis);

      if (logEnd == null) {
        // Records may still be unread, so the watermark stays where the records put it.
        return;
      }

      long outOfOrdernessMillis = calculateOutOfOrdernessMillis();

      // Every record appended before the fetch was issued has been read. When the latest record
      // was read, broker time had passed its timestamp and, up to clock skew, the read time
      // itself: for a record read out of a backlog the read time is later. Start from the later
      // of the two and move to the time of the fetch, not to now, since records appended after it
      // may still be unread. A fetch older than the latest read therefore moves the watermark
      // less, never too far. Then subtract the observed lateness estimate and the safety margin,
      // which also absorbs the clock skew, to avoid closing windows too early.
      long frontierMillis =
          Math.max(maxTimestamp, lastRecordWallClockMillis)
              + (logEnd.requestedAtMillis() - lastRecordWallClockMillis);
      emitIfHigher(
          output,
          frontierMillis - outOfOrdernessMillis - config.idleAdvanceSafetyMarginMillis() - 1);
    }

    /** Emits {@code watermark} if it moves the watermark forward, as Flink requires. */
    private void emitIfHigher(WatermarkOutput output, long watermark) {
      if (watermark > lastEmittedWatermark) {
        output.emitWatermark(new Watermark(watermark));
        lastEmittedWatermark = watermark;
      }
    }

    private long calculateOutOfOrdernessMillis() {
      int sampleCount = (int) Math.min(recordCount - 1, SAMPLE_SIZE);
      if (sampleCount <= 0) {
        return config.minOutOfOrdernessMillis();
      }

      long[] samples = Arrays.copyOf(latenessSamples, sampleCount);
      Arrays.sort(samples);

      // Use a high quantile rather than the maximum, so a single pathological record does not stall
      // all event-time progress until it rotates out of the sample buffer.
      int quantileIndex =
          Math.min(
              sampleCount - 1, (int) Math.ceil(sampleCount * config.outOfOrdernessQuantile()) - 1);

      return Math.min(
          config.maxOutOfOrdernessMillis(),
          Math.max(config.minOutOfOrdernessMillis(), samples[quantileIndex]));
    }
  }

  @FunctionalInterface
  interface MillisClock extends Serializable {

    long currentTimeMillis();
  }
}
