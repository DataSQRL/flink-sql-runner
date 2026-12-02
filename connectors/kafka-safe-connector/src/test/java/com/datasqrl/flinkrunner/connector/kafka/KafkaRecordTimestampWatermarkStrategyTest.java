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

import static com.datasqrl.flinkrunner.connector.kafka.SourceWatermarkOptions.MAX_OUT_OF_ORDERNESS_MILLIS_DEFAULT;
import static com.datasqrl.flinkrunner.connector.kafka.SourceWatermarkOptions.MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT;
import static com.datasqrl.flinkrunner.connector.kafka.SourceWatermarkOptions.MIN_RECORDS_DEFAULT;
import static com.datasqrl.flinkrunner.connector.kafka.SourceWatermarkOptions.OUT_OF_ORDERNESS_QUANTILE_DEFAULT;
import static org.apache.flink.util.Preconditions.checkState;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datasqrl.flinkrunner.connector.kafka.KafkaAdminIdleAdvanceReadinessChecker.LogEnd;
import com.datasqrl.flinkrunner.connector.kafka.SourceWatermarkOptions.SourceWatermarkConfig;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkOutputMultiplexer;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.event.WatermarkEvent;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.streaming.api.operators.source.ProgressiveTimestampsAndWatermarks;
import org.apache.flink.streaming.api.operators.source.TimestampsAndWatermarks;
import org.apache.flink.streaming.api.operators.source.TimestampsAndWatermarksContext;
import org.apache.flink.streaming.api.operators.util.PausableRelativeClock;
import org.apache.flink.streaming.runtime.io.PushingAsyncDataInput;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.RecordAttributes;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.watermark.WatermarkEmitStrategy;
import org.apache.flink.util.clock.ManualClock;
import org.apache.flink.util.clock.RelativeClock;
import org.apache.flink.util.clock.SystemClock;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Tests for {@link KafkaRecordTimestampWatermarkStrategy}. */
class KafkaRecordTimestampWatermarkStrategyTest {

  private static final long IDLE_ADVANCE_TIMEOUT_MILLIS = 1_000L;
  private static final long IDLE_ADVANCE_SAFETY_MARGIN_MILLIS = 1_000L;

  /** Wall-clock time at which the job reads records written from time zero on. */
  private static final long ONE_HOUR_MILLIS = Duration.ofHours(1).toMillis();

  /** Idle advancement with a 1 s timeout and a 1 s safety margin, asking the broker every check. */
  private static final SourceWatermarkConfig IDLE_ADVANCE_CONFIG =
      idleAdvanceConfig(MIN_RECORDS_DEFAULT);

  @AfterEach
  void clearReadPositions() {
    KafkaReadPositions.clear();
  }

  @Test
  void testDoesNotEmitBeforeWarmup() {
    final WatermarkGenerator<RowData> generator =
        createGenerator(WatermarkEmitStrategy.ON_PERIODIC, new SourceWatermarkConfig());
    final CollectingWatermarkOutput output = new CollectingWatermarkOutput();

    for (int i = 0; i < MIN_RECORDS_DEFAULT - 1; i++) {
      generator.onEvent(null, i, output);
    }
    generator.onPeriodicEmit(output);

    assertThat(output.watermarks).isEmpty();
  }

  @Test
  void testEmitsWatermarkFromKafkaRecordTimestampAfterWarmup() {
    final WatermarkGenerator<RowData> generator =
        createGenerator(WatermarkEmitStrategy.ON_PERIODIC, new SourceWatermarkConfig());
    final CollectingWatermarkOutput output = new CollectingWatermarkOutput();

    for (int i = 0; i < MIN_RECORDS_DEFAULT; i++) {
      generator.onEvent(null, i * 100L, output);
    }
    generator.onPeriodicEmit(output);

    assertThat(output.watermarks)
        .containsExactly(
            (MIN_RECORDS_DEFAULT - 1) * 100L - MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT - 1);
  }

  @Test
  void testOnEventEmitStrategyEmitsWhenWarmupCompletes() {
    final WatermarkGenerator<RowData> generator =
        createGenerator(WatermarkEmitStrategy.ON_EVENT, new SourceWatermarkConfig());
    final CollectingWatermarkOutput output = new CollectingWatermarkOutput();

    for (int i = 0; i < MIN_RECORDS_DEFAULT; i++) {
      generator.onEvent(null, i * 100L, output);
    }

    assertThat(output.watermarks)
        .containsExactly(
            (MIN_RECORDS_DEFAULT - 1) * 100L - MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT - 1);
  }

  @Test
  void testUsesConfiguredWarmupAndMinimumOutOfOrderness() {
    final WatermarkGenerator<RowData> generator =
        createGenerator(
            WatermarkEmitStrategy.ON_PERIODIC,
            new SourceWatermarkConfig(3, 10, 1000, 0.95D, 0, 10_000, 1000, 5000));
    final CollectingWatermarkOutput output = new CollectingWatermarkOutput();

    generator.onEvent(null, 0L, output);
    generator.onEvent(null, 100L, output);
    generator.onEvent(null, 200L, output);
    generator.onPeriodicEmit(output);

    assertThat(output.watermarks).containsExactly(189L);
  }

  @Test
  void testWatermarksAreMonotonic() {
    final WatermarkGenerator<RowData> generator =
        createGenerator(WatermarkEmitStrategy.ON_PERIODIC, new SourceWatermarkConfig());
    final CollectingWatermarkOutput output = new CollectingWatermarkOutput();

    for (int i = 0; i < MIN_RECORDS_DEFAULT; i++) {
      generator.onEvent(null, i * 100L, output);
    }
    generator.onPeriodicEmit(output);

    for (int i = 0; i < MIN_RECORDS_DEFAULT; i++) {
      generator.onEvent(null, 0L, output);
    }
    generator.onPeriodicEmit(output);

    assertThat(output.watermarks).hasSize(1);
  }

  @Test
  void testIdleAdvanceEmitsOnceIdleBeforeWarmupCompletes() {
    final Source source =
        new Source(new SourceWatermarkConfig(250, 50, 1000, 0.95D, 1000, 10_000, 1000, 5000), 0L);
    final Split split = source.newSplit();

    split.append(1);
    split.read(10_000L);
    split.check();

    source.advanceMillis(999);
    split.check();

    source.advanceMillis(1);
    split.check();

    // The first idle watermark, 949, is below the first row's.
    assertThat(split.watermarks()).containsExactly(firstRowWatermark(10_000L));

    source.advanceMillis(10_000);
    split.check();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(10_000L), 10_949L);
  }

  @Test
  void testIdleAdvanceDoesNotEmitWhenReadinessCheckFails() {
    final Source source =
        new Source(new SourceWatermarkConfig(250, 50, 1000, 0.95D, 1000, 10_000, 1000, 5000), 0L);
    final Split split = source.newSplit();
    source.broker.logAppendTime = false;

    split.append(1);
    split.read(10_000L);
    split.check();
    source.advanceMillis(11_000);
    split.check();

    assertThat(split.watermarks()).isEmpty();
  }

  @Test
  void testConfirmedLogAppendTimeSkipsWarmup() {
    // A partition that gets rows more often than the idle-advance timeout is never idle, so only
    // its rows can move its watermark. Waiting for min-records of them would hold it at its first
    // row's watermark meanwhile, and with watermark alignment pause every source of the group that
    // is ahead of it.
    var source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    var split = source.newSplit();

    var expected = new ArrayList<Long>();
    for (int i = 0; i < 5; i++) {
      expected.add(recordWatermark(source.wallClockMillis()));
      split.appendAndRead();
      split.check();
      source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS / 2);
    }

    assertThat(split.watermarks()).containsExactlyElementsOf(expected);
  }

  @Test
  void testWarmupHoldsUntilBrokersConfirmLogAppendTime() {
    var source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    var split = source.newSplit();
    source.broker.logAppendTime = false;

    for (int i = 0; i < 3; i++) {
      split.appendAndRead();
      split.check();
      source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS / 2);
    }

    assertThat(split.watermarks()).isEmpty();

    source.broker.logAppendTime = true;
    var timestamp = source.wallClockMillis();
    split.appendAndRead();
    split.check();

    assertThat(split.watermarks()).containsExactly(recordWatermark(timestamp));
  }

  @Test
  void testSplitStopsAskingBrokersOnceTheyConfirmLogAppendTime() {
    // A split busy reading asks for its first row, and during warm-up until the brokers confirm.
    var source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    var split = source.newSplit();

    for (int i = 0; i < 5; i++) {
      split.appendAndRead();
      split.check();
      source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS / 2);
    }

    assertThat(source.broker.checks).isOne();
  }

  @Test
  void testWarmupHoldsWithoutIdleAdvance() {
    // Only idle advancement asks the brokers, so without it LogAppendTime is never confirmed.
    var source = new Source(idleAdvanceConfig(MIN_RECORDS_DEFAULT, 1L, 0L), ONE_HOUR_MILLIS);
    var split = source.newSplit();

    for (int i = 0; i < 5; i++) {
      split.appendAndRead();
      split.check();
      source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS / 2);
    }

    assertThat(split.watermarks()).isEmpty();
    assertThat(source.broker.checks).isZero();
  }

  @Test
  void testIdleAdvanceMarksNeverSeenOutputIdleAndReactivatesOnFirstRecord() {
    final Source source =
        new Source(new SourceWatermarkConfig(250, 50, 1000, 0.95D, 1000, 10_000, 1000, 5000), 0L);
    final Split split = source.newSplit();

    source.advanceMillis(999);
    split.check();

    assertThat(split.output().idleCount).isZero();

    source.advanceMillis(1);
    split.check();

    assertThat(split.output().idleCount).isOne();
    assertThat(split.output().activeCount).isZero();
    assertThat(split.watermarks()).isEmpty();

    split.check();

    assertThat(split.output().idleCount).isOne();

    split.append(1);
    split.read(10_000L);

    assertThat(split.output().activeCount).isOne();
    assertThat(split.watermarks()).containsExactly(firstRowWatermark(10_000L));
  }

  @Test
  void testIdleAdvanceTracksWallClockAfterCatchingUpOnBacklog() {
    // A fresh job reading history: every record is an hour old when it is read.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();
    split.append(10);

    // While catching up, records arrive faster than the idle-advance timeout, and only they move
    // the watermark.
    var recordWatermarks = new ArrayList<Long>();
    for (int i = 0; i < 10; i++) {
      split.read(i * 1_000L);
      source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS / 2);
      split.check();
      recordWatermarks.add(recordWatermark(i * 1_000L));
    }

    assertThat(split.watermarks()).containsExactlyElementsOf(recordWatermarks);

    // Caught up: the split is idle from the check that saw its last record.
    source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS);
    split.check();

    assertThat(split.watermarks())
        .startsWith(recordWatermarks.toArray(Long[]::new))
        .hasSize(recordWatermarks.size() + 1)
        .last()
        .isEqualTo(source.caughtUpWatermark());

    // It goes on tracking the wall clock instead of trailing it by the backlog's age.
    source.advanceMillis(Duration.ofMinutes(15).toMillis());
    split.check();

    assertThat(split.watermarks()).last().isEqualTo(source.caughtUpWatermark());
  }

  @Test
  void testIdlePartitionReadFromBacklogDoesNotHoldBackLivePartition() {
    // A source's watermark is the minimum over its partitions. One partition's only record is an
    // hour old when it is read; the other receives records in real time throughout.
    final Source source = new Source(idleAdvanceConfig(3), ONE_HOUR_MILLIS);
    final CollectingWatermarkOutput sourceOutput = new CollectingWatermarkOutput();
    final WatermarkOutputMultiplexer multiplexer = new WatermarkOutputMultiplexer(sourceOutput);
    final Split backlog = source.newSplit(multiplexer, "backlog");
    final Split live = source.newSplit(multiplexer, "live");

    backlog.append(1);
    backlog.read(0L);
    // One minute at Flink's default 200 ms watermark interval, with a live record every interval.
    for (int i = 0; i < 300; i++) {
      live.appendAndRead();
      source.advanceMillis(200);
      backlog.check();
      live.check();
      multiplexer.onPeriodicEmit();
    }

    assertThat(sourceOutput.idleCount).isZero();
    assertThat(sourceOutput.watermarks).last().isEqualTo(source.caughtUpWatermark());
  }

  @Test
  void testIdleAdvanceWaitsWhileRecordsAreUnread() {
    // The source is busy with other partitions or rate-limited, so this one is idle with records
    // still unread. Following the wall clock would make every one of them late.
    final Source source = new Source(idleAdvanceConfig(3), ONE_HOUR_MILLIS);
    final Split split = source.newSplit();
    split.append(10);

    split.read(0L);
    split.read(100L);
    split.read(200L);
    split.check();

    final long recordDrivenWatermark = 200L - MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT - 1;
    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L), recordDrivenWatermark);

    source.advanceMillis(Duration.ofMinutes(10).toMillis());
    split.check();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L), recordDrivenWatermark);

    for (int i = 3; i < 10; i++) {
      split.read(i * 100L);
    }
    split.idleForTimeout();

    assertThat(split.watermarks())
        .containsExactly(
            firstRowWatermark(0L),
            recordDrivenWatermark,
            900L - MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT - 1,
            source.caughtUpWatermark());
  }

  @Test
  void testCaughtUpPartitionDoesNotCarrySourcePastReplayingPartition() {
    // One partition has caught up and follows the wall clock. Another is still being replayed but
    // is idle, as the source is busy elsewhere. The source must stay behind its unread records.
    final Source source = new Source(idleAdvanceConfig(3), ONE_HOUR_MILLIS);
    final CollectingWatermarkOutput sourceOutput = new CollectingWatermarkOutput();
    final WatermarkOutputMultiplexer multiplexer = new WatermarkOutputMultiplexer(sourceOutput);
    final Split caughtUp = source.newSplit(multiplexer, "caught-up");
    final Split replaying = source.newSplit(multiplexer, "replaying");

    caughtUp.append(1);
    caughtUp.read(0L);
    replaying.append(10);
    replaying.read(0L);
    replaying.read(100L);
    replaying.read(200L);
    for (int i = 0; i < 50; i++) {
      source.advanceMillis(200);
      caughtUp.check();
      replaying.check();
      multiplexer.onPeriodicEmit();
    }

    final long nextUnreadTimestamp = 300L;
    assertThat(sourceOutput.watermarks)
        .last()
        .isEqualTo(200L - MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT - 1);
    assertThat(sourceOutput.watermarks).allMatch(watermark -> watermark < nextUnreadTimestamp);
  }

  @Test
  void testRecordsThatProduceNoRowStillMoveReadPosition() {
    // The last records went to the dead-letter queue. They never reach the generator, but they
    // were read: the partition is idle only from a timeout after them, and caught up once they are.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();
    split.append(4);

    split.read(0L);
    split.check();
    source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS - 1);
    split.readWithoutRow();
    split.readWithoutRow();
    split.readWithoutRow();
    split.check();
    source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS - 1);
    split.check();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L));

    source.advanceMillis(1);
    split.check();

    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(0L), source.caughtUpWatermark());
  }

  @Test
  void testLogEndFetchedBeforeLatestReadMovesWatermarkNoFurtherThanThatFetch() {
    // A fetch from before the latest read shows a log end the split has since passed, while the
    // log has grown on. It vouches only for records appended before it, so it cannot carry the
    // watermark past the records appended since, which are still unread.
    final long brokerCheckTtlMillis = 10_000L;
    final Source source =
        new Source(idleAdvanceConfig(MIN_RECORDS_DEFAULT, brokerCheckTtlMillis), ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    split.append(1);
    split.read(0L);
    // The first row's readiness check already fetched the log end, which then confirms the split.
    final long firstIdleWatermark = source.caughtUpWatermark();
    split.idleForTimeout();
    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L), firstIdleWatermark);

    // Two records arrive; the split reads one a few seconds later and is then idle with the other
    // still unread. Only the row it read moves the watermark, to below the unread one.
    source.advanceMillis(3_000L);
    final long appendedMillis = source.wallClockMillis();
    split.append(2);
    source.advanceMillis(2_000L);
    split.read(appendedMillis);
    split.idleForTimeout();

    final long readRowWatermark = recordWatermark(appendedMillis);
    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(0L), firstIdleWatermark, readRowWatermark);

    // The next fetch shows the record still unread.
    source.advanceMillis(brokerCheckTtlMillis);
    split.check();

    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(0L), firstIdleWatermark, readRowWatermark);

    split.read(appendedMillis);
    split.check();
    source.advanceMillis(brokerCheckTtlMillis);
    split.check();

    assertThat(split.watermarks())
        .containsExactly(
            firstRowWatermark(0L),
            firstIdleWatermark,
            readRowWatermark,
            source.caughtUpWatermark());
  }

  @Test
  void testIdleWatermarkGoesNoFurtherThanConfirmingFetch() {
    // Records appended after the fetch may still be unread, so the watermark waits for the next.
    final long brokerCheckTtlMillis = 10_000L;
    final Source source =
        new Source(idleAdvanceConfig(MIN_RECORDS_DEFAULT, brokerCheckTtlMillis), ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    split.append(1);
    split.read(0L);
    // The first row's readiness check already fetched the log end, which then confirms the split.
    final long confirmedWatermark = source.caughtUpWatermark();
    split.idleForTimeout();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L), confirmedWatermark);

    source.advanceMillis(brokerCheckTtlMillis - IDLE_ADVANCE_TIMEOUT_MILLIS - 1);
    split.check();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L), confirmedWatermark);

    source.advanceMillis(1);
    split.check();

    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(0L), confirmedWatermark, source.caughtUpWatermark());
  }

  @Test
  void testIdleAdvanceWaitsWhileLogEndIsUnknown() {
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();
    source.broker.logEndsAvailable = false;

    split.append(1);
    split.read(0L);
    split.check();
    source.advanceMillis(Duration.ofMinutes(10).toMillis());
    split.check();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L));

    source.broker.logEndsAvailable = true;
    source.advanceMillis(1);
    split.check();

    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(0L), source.caughtUpWatermark());
  }

  @Test
  void testCommitMarkerAtLogEndDoesNotCountAsUnread() {
    // Each committed transaction ends in a marker, which the consumer moves past without returning
    // a record.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    split.beginTransaction();
    split.append(2);
    split.commitTransaction();
    split.beginTransaction();
    split.append(2);
    split.commitTransaction();

    for (int i = 0; i < 4; i++) {
      split.read(i * 100L);
    }
    split.idleForTimeout();

    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(0L), recordWatermark(300L), source.caughtUpWatermark());
  }

  @Test
  void testOneUnreadOffsetIsRecordEvenWhereOffsetsWereSkipped() {
    // The consumer skipped the offset of a record compaction removed, but the last offset in the
    // log still holds a record: the consumer has returned it, and the split has yet to read it.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();
    split.append(1);
    split.appendCompactedAway();
    split.append(2);

    split.read(0L);
    split.read(100L);
    split.idleForTimeout();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L), recordWatermark(100L));

    split.read(200L);
    split.idleForTimeout();

    assertThat(split.watermarks())
        .containsExactly(
            firstRowWatermark(0L),
            recordWatermark(100L),
            recordWatermark(200L),
            source.caughtUpWatermark());
  }

  @Test
  void testOpenTransactionHoldsBackReadCommittedSource() {
    // A read_committed consumer stops where the open transaction begins, so neither it nor the
    // split gets to the end of the log.
    final Source source = Source.readCommitted(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    split.beginTransaction();
    split.append(1);
    split.commitTransaction();
    split.append(1);
    split.read(0L);
    split.read(100L);
    split.beginTransaction();
    final long appendedMillis = source.wallClockMillis();
    split.append(1);
    split.idleForTimeout();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L), recordWatermark(100L));

    // Once it commits, a read_committed consumer can read its record, which the broker timestamped
    // as it appended it.
    split.commitTransaction();
    split.read(appendedMillis);
    split.idleForTimeout();

    assertThat(split.watermarks())
        .containsExactly(
            firstRowWatermark(0L),
            recordWatermark(100L),
            recordWatermark(appendedMillis),
            source.caughtUpWatermark());
  }

  @Test
  void testCommitMarkersOfSeveralWritersAtLogEndDoNotCountAsUnread() {
    // Writers with transactions of their own, such as the subtasks of an exactly-once sink, each
    // end theirs with a marker, so the log ends in several once they commit.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    split.beginTransaction();
    split.append(2);
    split.read(0L);
    split.read(100L);
    // Two writers commit.
    split.commitTransaction();
    split.commitTransaction();
    split.idleForTimeout();

    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(0L), recordWatermark(100L), source.caughtUpWatermark());
  }

  @Test
  void testIdleAdvanceFromRecordReadAsItIsWrittenIsUnchanged() {
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    final long recordTimestamp = source.wallClockMillis();
    split.appendAndRead();
    split.idleForTimeout();

    assertThat(split.watermarks())
        .containsExactly(
            recordTimestamp
                + IDLE_ADVANCE_TIMEOUT_MILLIS
                - MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT
                - IDLE_ADVANCE_SAFETY_MARGIN_MILLIS
                - 1);
  }

  @Test
  void testIdleAdvanceKeepsRecordTimestampWhenBrokerClockIsAhead() {
    // LogAppendTime comes from the broker's clock. When it runs ahead of the local wall clock, the
    // record timestamp is the later bound and idle advancement must not fall back to the wall
    // clock.
    final long brokerClockLeadMillis = 5_000L;
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    split.append(1);
    split.read(source.wallClockMillis() + brokerClockLeadMillis);
    split.idleForTimeout();

    assertThat(split.watermarks())
        .containsExactly(source.caughtUpWatermark() + brokerClockLeadMillis);
  }

  @ParameterizedTest
  @EnumSource(SplitPause.class)
  void testIdleAdvanceDoesNotCountPausedTimeAsIdle(SplitPause pause) {
    // A paused split stops delivering records with its backlog unread. Counting that as idle time
    // would advance its watermark past records it has not emitted yet.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();
    final long activeBeforePauseMillis = 400L;

    split.append(1);
    split.read(0L);
    split.check();
    source.advanceMillis(activeBeforePauseMillis);
    pause.begin(split.inputActivityClock);
    source.advanceMillis(Duration.ofMinutes(10).toMillis());
    split.check();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L));

    pause.end(split.inputActivityClock);
    source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS - activeBeforePauseMillis - 1);
    split.check();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L));

    source.advanceMillis(1);
    split.check();

    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(0L), source.caughtUpWatermark());
  }

  @Test
  void testIdleAdvanceDoesNotMarkSplitIdleWhileBackpressuredBeforeFirstRecord() {
    // A backpressured reader may not have read a partition yet. Marking it idle would let the
    // other partitions' watermarks run past the records it has not delivered.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    SplitPause.BACKPRESSURE.begin(split.inputActivityClock);
    source.advanceMillis(Duration.ofMinutes(10).toMillis());
    split.check();

    assertThat(split.output().idleCount).isZero();

    SplitPause.BACKPRESSURE.end(split.inputActivityClock);
    source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS);
    split.check();

    assertThat(split.output().idleCount).isOne();
  }

  @Test
  void testIdleAdvanceLiftsWatermarkPastBacklogAfterWarmup() {
    // A busy partition can finish warm-up on its backlog alone, so its record-driven watermark is
    // as old as the backlog. Idle advancement still has to bring it up to date.
    final Source source = new Source(idleAdvanceConfig(3), ONE_HOUR_MILLIS);
    final Split split = source.newSplit();
    split.append(3);

    split.read(0L);
    split.read(100L);
    split.read(200L);
    split.check();

    final long recordDrivenWatermark = 200L - MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT - 1;
    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L), recordDrivenWatermark);

    source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS);
    split.check();

    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(0L), recordDrivenWatermark, source.caughtUpWatermark());
  }

  @Test
  void testIdleAdvanceFromWallClockKeepsObservedOutOfOrderness() {
    // The second record arrives two seconds behind the first, so the adaptive delay is two seconds.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();
    split.append(2);

    split.read(2_000L);
    split.read(0L);
    split.idleForTimeout();

    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(2_000L), source.caughtUpWatermark(2_000L));
  }

  @Test
  void testRecordAfterIdleAdvanceResetsIdleTime() {
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    final long newestTimestamp = source.wallClockMillis();
    split.appendAndRead();
    split.idleForTimeout();

    final long firstIdleWatermark = source.caughtUpWatermark();
    assertThat(split.watermarks()).containsExactly(firstIdleWatermark);

    // Half a second behind the newest record, e.g. after a leader failover to a broker whose clock
    // is slightly behind. It still counts as activity.
    final long latenessMillis = 500L;
    split.append(1);
    split.read(newestTimestamp - latenessMillis);
    split.check();
    source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS - 1);
    split.check();

    assertThat(split.watermarks()).containsExactly(firstIdleWatermark);

    source.advanceMillis(1);
    split.check();

    assertThat(split.watermarks())
        .containsExactly(firstIdleWatermark, source.caughtUpWatermark(latenessMillis));
  }

  @Test
  void testIdleTimeStartsAtFirstCheckAfterRecord() {
    // The input activity clock is only read at watermark checks, so a record counts as activity at
    // the first check that sees it, however long ago it arrived: idle time starts late, never
    // early.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    split.append(1);
    split.read(0L);
    source.advanceMillis(5 * IDLE_ADVANCE_TIMEOUT_MILLIS);
    split.check();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L));

    source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS);
    split.check();

    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(0L), source.caughtUpWatermark());
  }

  @Test
  void testIdleAdvanceDoesNotMoveWatermarkBackWhenWallClockStepsBack() {
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    split.append(1);
    split.read(0L);
    split.idleForTimeout();

    final long idleWatermark = source.caughtUpWatermark();
    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L), idleWatermark);

    // An NTP correction steps the wall clock back; the input activity clock is monotonic.
    source.stepWallClockMillis(-30_000L);
    source.advanceMillis(10_000L);
    split.check();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(0L), idleWatermark);

    source.advanceMillis(30_000L);
    split.check();

    assertThat(split.watermarks())
        .containsExactly(firstRowWatermark(0L), idleWatermark, source.caughtUpWatermark());
  }

  @Test
  void testDisabledIdleAdvanceDoesNotEmitForBacklog() {
    final Source source =
        new Source(
            new SourceWatermarkConfig(
                MIN_RECORDS_DEFAULT,
                MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT,
                MAX_OUT_OF_ORDERNESS_MILLIS_DEFAULT,
                OUT_OF_ORDERNESS_QUANTILE_DEFAULT,
                0L,
                IDLE_ADVANCE_SAFETY_MARGIN_MILLIS,
                1_000L,
                1L),
            ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    split.append(1);
    split.read(0L);
    source.advanceMillis(Duration.ofDays(1).toMillis());
    split.check();

    assertThat(split.watermarks()).isEmpty();
    assertThat(split.output().idleCount).isZero();
  }

  @Test
  void testFirstRowEmitsWatermarkJustBelowIt() {
    // At once, from the row itself, rather than with the next idle watermark.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();

    final long timestamp = source.wallClockMillis();
    split.appendAndRead();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(timestamp));

    split.appendAndRead();

    assertThat(split.watermarks()).containsExactly(firstRowWatermark(timestamp));
  }

  @Test
  void testFirstRowAfterBeingMarkedIdleReactivatesSplitBelowIt() {
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Split split = source.newSplit();
    split.idleForTimeout();

    assertThat(split.output().idleCount).isOne();

    final long timestamp = source.wallClockMillis();
    split.appendAndRead();

    assertThat(split.output().activeCount).isOne();
    assertThat(split.watermarks()).containsExactly(firstRowWatermark(timestamp));
  }

  @Test
  void testRowReactivatesIdleSubtaskBelowItBeforeWatermarkThatReleasesIt() {
    // Restored, the subtask reads nothing for the idle-advance timeout and Flink reports it idle.
    // If the first row's subtask became active only with the watermark that releases the row, a
    // parallel downstream operator could forward that watermark ahead of the row.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    final ReaderSplit split = reader.newSplit();
    reader.newSplit();
    reader.tick(6);

    // Not before the enumerator's first discovery is done: it may still find a partition that
    // was added while the job was down.
    assertThat(reader.downstream).isEmpty();

    reader.initialAssignmentDone();
    reader.tick(6);

    assertThat(reader.downstream).containsExactly("IDLE");

    final long timestamp = source.wallClockMillis();
    split.appendAndRead(timestamp);
    reader.tick(10);

    assertThat(reader.downstream)
        .startsWith(
            "IDLE", "record@" + timestamp, "ACTIVE", "watermark@" + firstRowWatermark(timestamp))
        .contains("watermark@" + source.caughtUpWatermark());
  }

  @Test
  void testSubtaskReadingRowsIsNotReportedIdleBeforeItsFirstIdleWatermark() {
    // Flink also reports the subtask idle once its main output, which never sees a record, is idle
    // while no split has emitted a watermark yet, even when a split is reading rows.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    reader.initialAssignmentDone();
    final ReaderSplit split = reader.newSplit();
    reader.newSplit();
    reader.tick(1);

    final long timestamp = source.wallClockMillis();
    split.appendAndRead(timestamp);
    reader.tick(10);

    assertThat(reader.downstream)
        .doesNotContain("IDLE")
        .startsWith("record@" + timestamp, "watermark@" + firstRowWatermark(timestamp))
        .contains("watermark@" + source.caughtUpWatermark());
  }

  @Test
  void testSubtaskWithoutSplitsIsReportedIdleOnlyOnceItsFirstAssignmentIsDone() {
    // The enumerator may still be about to assign the subtask a partition with a backlog, which
    // downstream operators would move their watermark past while the subtask is reported idle.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    reader.tick(150);

    assertThat(reader.downstream).isEmpty();

    reader.initialAssignmentDone();
    reader.tick(1);

    assertThat(reader.downstream).containsExactly("IDLE");
  }

  @Test
  void testSubtaskAssignedItsSplitsAfterIdleAdvanceTimeoutIsNeverReportedIdle() {
    // A fresh start whose enumerator takes longer than the idle-advance timeout to assign splits.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    reader.tick(6);
    final ReaderSplit reading = reader.newSplit();
    final ReaderSplit backlog = reader.newSplit();
    backlog.log().append(10);
    reader.initialAssignmentDone();

    final long timestamp = source.wallClockMillis();
    reading.appendAndRead(timestamp);
    reader.tick(10);

    assertThat(reader.downstream).containsExactly("record@" + timestamp);
  }

  @Test
  void testSubtaskReportedIdleBeforeItsSplitsWereAssignedTurnsActiveWhileOneAwaitsItsFirstRow() {
    // The subtask got no partition at first, and the enumerator discovers two for it later. In
    // Flink 2.3.0 the splits have no watermark between them until the backlog split produces its
    // first row, so only the main output can tell Flink that the subtask is active again.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    reader.initialAssignmentDone();
    reader.tick(6);

    assertThat(reader.downstream).containsExactly("IDLE");

    final ReaderSplit reading = reader.newSplit();
    final ReaderSplit backlog = reader.newSplit();
    backlog.log().append(10);

    final long timestamp = source.wallClockMillis();
    reading.appendAndRead(timestamp);
    reader.tick(10);

    assertThat(reader.downstream).containsExactly("IDLE", "record@" + timestamp, "ACTIVE");
  }

  @Test
  void testSubtaskReportedIdleBeforeItsSplitWasAssignedTurnsActiveBeforeBacklogProducesRow() {
    // Until the first row nothing else tells Flink that the subtask is active, with or without
    // FLINK-40504. Turning active keeps a downstream operator's watermark from moving further
    // while the backlog is read, if the source's other subtasks have not moved it yet. What the
    // watermark has passed already still arrives late.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    reader.initialAssignmentDone();
    reader.tick(6);
    final ReaderSplit backlog = reader.newSplit();
    backlog.log().append(10);
    reader.tick(1);

    assertThat(reader.downstream).containsExactly("IDLE", "ACTIVE");

    backlog.read(0L);

    assertThat(reader.downstream)
        .containsExactly("IDLE", "ACTIVE", "record@0", "watermark@" + firstRowWatermark(0L));
  }

  @Test
  void testSubtaskReadingBacklogIsNotReportedIdleWhileEmptySplitIsNotIdleYet() {
    // The splits are assigned before the idle-advance timeout of the main output has passed, so
    // that it passes before the empty split's own, until which the splits have no watermark.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    reader.initialAssignmentDone();
    reader.tick(3);

    final ReaderSplit backlog = reader.newSplit();
    reader.newSplit();
    backlog.log().append(10);
    for (long timestamp = 0; timestamp < 3; timestamp++) {
      backlog.read(timestamp);
      reader.tick(1);
    }
    reader.tick(10);

    assertThat(reader.downstream)
        .containsExactly("record@0", "record@1", "record@2", "watermark@" + recordWatermark(2L));
  }

  @Test
  void testPartitionThatProducedRowWithoutWatermarkKeepsSubtaskActive() {
    // The first row arrives while the broker check fails, so its split emits no watermark for it,
    // and Flink treats the splits as idle. Only the produced row then keeps the main output from
    // reporting the subtask idle before the split's first idle watermark.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    reader.initialAssignmentDone();
    final ReaderSplit rows = reader.newSplit();
    reader.newSplit();
    source.broker.logAppendTime = false;
    reader.tick(1);

    rows.appendAndRead(source.wallClockMillis());
    source.broker.logAppendTime = true;
    reader.tick(1);
    rows.appendAndRead(source.wallClockMillis());
    reader.tick(10);

    assertThat(reader.downstream).doesNotContain("IDLE");
  }

  @Test
  void testSubtaskTurnedActiveIsReportedIdleAgainOnceNothingIsLeftToRead() {
    // Every record of the split produces no row, so no watermark would end the subtask's wait.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    reader.initialAssignmentDone();
    reader.tick(6);
    final ReaderSplit split = reader.newSplit();
    split.log().append(2);
    reader.tick(1);

    assertThat(reader.downstream).containsExactly("IDLE", "ACTIVE");

    split.log().consumeNext();
    split.log().consumeNext();
    reader.tick(4);

    assertThat(reader.downstream).containsExactly("IDLE", "ACTIVE");

    reader.tick(2);

    assertThat(reader.downstream).containsExactly("IDLE", "ACTIVE", "IDLE");
  }

  @Test
  void testIdleSubtaskDoesNotAskBrokers() {
    // What turns it active needs no fetch: a newly assigned partition, or a partition's first row.
    // So a broker check that fails, as when the brokers answer too slowly, cannot turn it active
    // either, which would hold back the watermark of a join that a quiet source feeds.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    reader.newSplit();
    reader.newSplit();
    reader.initialAssignmentDone();
    reader.tick(6);

    assertThat(reader.downstream).containsExactly("IDLE");

    final int brokerChecks = source.broker.checks;
    reader.tick(10);

    assertThat(source.broker.checks).isEqualTo(brokerChecks);
    assertThat(reader.downstream).containsExactly("IDLE");
  }

  @Test
  void testMainOutputGeneratorWithIdleAdvanceRejectsRows() {
    // Kafka emits rows through split outputs. A row here means that Flink did not create the main
    // output's generator first, and a split got the generator that emits no watermark.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final WatermarkGenerator<RowData> mainOutputGenerator =
        source.strategy().createWatermarkGenerator(context(SystemClock.getInstance()));

    assertThatThrownBy(() -> mainOutputGenerator.onEvent(null, 0L, new CollectingWatermarkOutput()))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void testRestoredSplitsReadToEndDoNotReportSubtaskIdleBeforeItsFirstAssignmentIsDone() {
    // Flink checks the splits before the main output, which it counts as idle until it has
    // reported. With a timeout below the watermark interval, splits marked idle on the first
    // check would report the subtask idle before the main output has kept it active.
    final Source source =
        new Source(idleAdvanceConfig(MIN_RECORDS_DEFAULT, 1L, 100L), ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    reader.newSplit();
    reader.newSplit();
    reader.tick(3);

    assertThat(reader.downstream).isEmpty();

    reader.initialAssignmentDone();
    reader.tick(2);

    assertThat(reader.downstream).containsExactly("IDLE");
  }

  @Test
  void testRestoredSplitWithBacklogIsNotMarkedIdleBeforeItsFirstRow() {
    // After a restore, a split can take longer than the idle-advance timeout to produce its first
    // row. Marked idle meanwhile, it would let the live split carry the subtask's watermark past
    // its backlog, every row of which would then reach downstream operators late.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    final ReaderSplit live = reader.newSplit();
    final ReaderSplit backlog = reader.newSplit();
    backlog.log().append(10);

    for (int i = 0; i < 10; i++) {
      live.appendAndRead(source.wallClockMillis());
      reader.tick(1);
    }
    final long backlogTimestamp = 0L;
    backlog.read(backlogTimestamp);

    final int backlogRow = reader.downstream.indexOf("record@" + backlogTimestamp);
    assertThat(reader.downstream.subList(0, backlogRow))
        .filteredOn(event -> event.startsWith("watermark@"))
        .allMatch(event -> Long.parseLong(event.substring(10)) < backlogTimestamp);
  }

  @Test
  void testSplitRestoredBeforeTrailingCommitMarkerDoesNotHoldBackSubtask() {
    // A checkpoint keeps the offset after the last record a split emitted, so a split of a
    // transactional partition is restored before the commit marker that ends it. Its consumer
    // moves past the marker without returning a record: nothing is left to read.
    final Source source = new Source(IDLE_ADVANCE_CONFIG, ONE_HOUR_MILLIS);
    final Reader reader = new Reader(source);
    reader.initialAssignmentDone();
    final ReaderSplit live = reader.newSplit();
    final ReaderSplit restored = reader.newSplit(2L);
    restored.log().beginTransaction();
    restored.log().append(2);
    restored.log().commitTransaction();

    live.appendAndRead(source.wallClockMillis());
    reader.tick(10);

    assertThat(reader.downstream).contains("watermark@" + source.caughtUpWatermark());
  }

  private static SourceWatermarkConfig idleAdvanceConfig(int minRecords) {
    return idleAdvanceConfig(minRecords, 1L);
  }

  private static SourceWatermarkConfig idleAdvanceConfig(
      int minRecords, long brokerCheckTtlMillis) {
    return idleAdvanceConfig(minRecords, brokerCheckTtlMillis, IDLE_ADVANCE_TIMEOUT_MILLIS);
  }

  private static SourceWatermarkConfig idleAdvanceConfig(
      int minRecords, long brokerCheckTtlMillis, long idleAdvanceTimeoutMillis) {
    return new SourceWatermarkConfig(
        minRecords,
        MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT,
        MAX_OUT_OF_ORDERNESS_MILLIS_DEFAULT,
        OUT_OF_ORDERNESS_QUANTILE_DEFAULT,
        idleAdvanceTimeoutMillis,
        IDLE_ADVANCE_SAFETY_MARGIN_MILLIS,
        1_000L,
        brokerCheckTtlMillis);
  }

  /** What a split emits on its first row, before it has samples to estimate disorder from. */
  private static long firstRowWatermark(long timestamp) {
    return timestamp - MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT - 1;
  }

  /** What in-order rows up to {@code maxTimestamp} give a split that is past its warm-up. */
  private static long recordWatermark(long maxTimestamp) {
    return maxTimestamp - MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT - 1;
  }

  /** A generator without idle advancement. */
  private static WatermarkGenerator<RowData> createGenerator(
      WatermarkEmitStrategy emitStrategy, SourceWatermarkConfig configuration) {
    return new KafkaRecordTimestampWatermarkStrategy(emitStrategy, configuration, null)
        .createWatermarkGenerator(context(SystemClock.getInstance()));
  }

  /** The context the source operator hands each split's generator. */
  private static WatermarkGeneratorSupplier.Context context(RelativeClock inputActivityClock) {
    return new TimestampsAndWatermarksContext(new UnregisteredMetricsGroup(), inputActivityClock);
  }

  /** The two ways Flink stops a split's input activity clock. */
  enum SplitPause {
    /** Watermark alignment, via {@code ProgressiveTimestampsAndWatermarks#pauseOrResumeSplits}. */
    WATERMARK_ALIGNMENT {
      @Override
      void begin(PausableRelativeClock clock) {
        clock.pause();
      }

      @Override
      void end(PausableRelativeClock clock) {
        clock.unPause();
      }
    },

    /**
     * Back pressure, via the task's back-pressure timer gauge that every split clock listens to.
     */
    BACKPRESSURE {
      @Override
      void begin(PausableRelativeClock clock) {
        clock.markStart();
      }

      @Override
      void end(PausableRelativeClock clock) {
        clock.markEnd();
      }
    };

    abstract void begin(PausableRelativeClock clock);

    abstract void end(PausableRelativeClock clock);
  }

  /**
   * A source subtask: the broker its splits read from, and the clocks they see: the wall clock,
   * which NTP may step, and the monotonic time behind each split's input activity clock.
   */
  private static final class Source {

    private final SourceWatermarkConfig config;
    private final FakeBroker broker;
    private final ManualClock monotonicClock = new ManualClock();
    private long wallClockMillis;

    /** Whether the source's consumer stops where the first open transaction begins. */
    private final boolean readCommitted;

    /** The interceptor on the source's consumer, which publishes how far it has fetched. */
    private final KafkaFetchPositions fetchPositions = new KafkaFetchPositions();

    @Nullable private KafkaRecordTimestampWatermarkStrategy strategy;
    private boolean mainOutputGeneratorCreated;

    private Source(SourceWatermarkConfig config, long wallClockMillis) {
      this(config, wallClockMillis, false);
    }

    private Source(SourceWatermarkConfig config, long wallClockMillis, boolean readCommitted) {
      String sourceId = UUID.randomUUID().toString();
      this.config = config;
      this.broker = new FakeBroker(config, sourceId);
      this.wallClockMillis = wallClockMillis;
      this.readCommitted = readCommitted;
      fetchPositions.configure(Map.of(KafkaFetchPositions.SOURCE_ID_CONFIG, sourceId));
    }

    private static Source readCommitted(SourceWatermarkConfig config, long wallClockMillis) {
      return new Source(config, wallClockMillis, true);
    }

    /** A split whose watermarks go to an output of its own. */
    private Split newSplit() {
      var output = new CollectingWatermarkOutput();
      return new Split(this, output, output);
    }

    /** A split whose watermarks the multiplexer combines with those of the source's others. */
    private Split newSplit(WatermarkOutputMultiplexer multiplexer, String splitId) {
      multiplexer.registerNewOutput(splitId);
      return new Split(
          this, multiplexer.getImmediateOutput(splitId), multiplexer.getDeferredOutput(splitId));
    }

    /** The subtask's strategy: Flink deserializes one, and creates every generator from it. */
    private KafkaRecordTimestampWatermarkStrategy strategy() {
      if (strategy == null) {
        strategy =
            new KafkaRecordTimestampWatermarkStrategy(
                WatermarkEmitStrategy.ON_PERIODIC, config, this::wallClockMillis, broker);
      }
      return strategy;
    }

    /**
     * A split's generator, which Flink creates after the one of the reader's main output. The
     * subtask's first assignment is done: no split is marked idle before.
     */
    private WatermarkGenerator<RowData> newSplitGenerator(RelativeClock inputActivityClock) {
      if (!mainOutputGeneratorCreated) {
        strategy().createWatermarkGenerator(context(new PausableRelativeClock(monotonicClock)));
        mainOutputGeneratorCreated = true;
      }
      KafkaReadPositions.recordInitialAssignmentDone();
      return strategy().createWatermarkGenerator(context(inputActivityClock));
    }

    private void advanceMillis(long millis) {
      wallClockMillis += millis;
      monotonicClock.advanceTime(millis, TimeUnit.MILLISECONDS);
    }

    /** Moves only the wall clock, as an NTP correction does. */
    private void stepWallClockMillis(long millis) {
      wallClockMillis += millis;
    }

    private long wallClockMillis() {
      return wallClockMillis;
    }

    /** The idle watermark of a split that a log-end fetch issued now shows caught up. */
    private long caughtUpWatermark() {
      return caughtUpWatermark(MIN_OUT_OF_ORDERNESS_MILLIS_DEFAULT);
    }

    private long caughtUpWatermark(long outOfOrdernessMillis) {
      return wallClockMillis - outOfOrdernessMillis - IDLE_ADVANCE_SAFETY_MARGIN_MILLIS - 1;
    }
  }

  /** One partition's log on the broker, and how far the source's consumer and the split read it. */
  private static final class PartitionLog {

    private final Source source;
    private final TopicPartition partition = new TopicPartition("topic-" + UUID.randomUUID(), 0);

    /**
     * One entry per offset in the log: whether the consumer skips it, as it does transaction
     * markers and the offsets of records compaction removed.
     */
    private final List<Boolean> markers = new ArrayList<>();

    /** The offset at which the open transaction began, or -1 if none is open. */
    private long openTransactionStart = -1L;

    /** The offset the source's consumer fetches next. */
    private long fetchOffset;

    /** The offset read next. */
    private long readOffset;

    private PartitionLog(Source source) {
      this.source = source;
      source.broker.logs.put(partition, this);
    }

    /** Appends records not read yet. */
    private void append(int records) {
      for (int i = 0; i < records; i++) {
        markers.add(false);
      }
    }

    /** Appends the offset of a record that compaction has since removed. */
    private void appendCompactedAway() {
      markers.add(true);
    }

    private void beginTransaction() {
      openTransactionStart = markers.size();
    }

    private void commitTransaction() {
      markers.add(true);
      openTransactionStart = -1L;
    }

    private long highWatermark() {
      return markers.size();
    }

    /** Where a read_committed consumer has to stop. */
    private long lastStableOffset() {
      return openTransactionStart >= 0 ? openTransactionStart : highWatermark();
    }

    /**
     * Where a split restored at {@code offset} starts: its consumer fetches, and it reads, there.
     */
    private void startAt(long offset) {
      fetchOffset = offset;
      readOffset = offset;
    }

    /**
     * What the deserializer does with the next record, skipping markers as the consumer does,
     * before the record's rows reach a watermark generator.
     */
    private void consumeNext() {
      while (readOffset < markers.size() && markers.get((int) readOffset)) {
        readOffset++;
      }
      checkState(readOffset < markers.size(), "No record left to read at offset %s", readOffset);
      if (readOffset >= fetchOffset) {
        fetch();
      }
      KafkaReadPositions.consumed(partition.topic(), partition.partition(), readOffset++);
    }

    /**
     * A poll of the source's consumer, ahead of the split's reads: it fetches all it may read,
     * returning the records and moving past the offsets it skips, and hands both to its
     * interceptor.
     */
    private void fetch() {
      long readableEnd = source.readCommitted ? lastStableOffset() : highWatermark();
      if (fetchOffset >= readableEnd) {
        // A poll that moves nowhere returns without calling the interceptors.
        return;
      }

      var records = new ArrayList<ConsumerRecord<byte[], byte[]>>();
      for (long offset = fetchOffset; offset < readableEnd; offset++) {
        if (!markers.get((int) offset)) {
          records.add(
              new ConsumerRecord<>(partition.topic(), partition.partition(), offset, null, null));
        }
      }
      source.fetchPositions.onConsume(
          new ConsumerRecords<>(
              records.isEmpty() ? Map.of() : Map.of(partition, records),
              Map.of(partition, new OffsetAndMetadata(readableEnd))));
      fetchOffset = readableEnd;
    }
  }

  /** A split's watermark generator, driven directly, and the partition log it reads. */
  private static final class Split {

    private final Source source;
    private final PartitionLog log;
    private final PausableRelativeClock inputActivityClock;

    /** Where {@code onEvent} emits, which takes effect at once, as Flink's split outputs do. */
    private final WatermarkOutput eventOutput;

    private final WatermarkOutput periodicOutput;
    private final WatermarkGenerator<RowData> generator;

    private Split(Source source, WatermarkOutput eventOutput, WatermarkOutput periodicOutput) {
      this.source = source;
      this.log = new PartitionLog(source);
      this.inputActivityClock = new PausableRelativeClock(source.monotonicClock);
      this.eventOutput = eventOutput;
      this.periodicOutput = periodicOutput;
      this.generator = source.newSplitGenerator(inputActivityClock);
    }

    private void append(int records) {
      log.append(records);
    }

    private void appendCompactedAway() {
      log.appendCompactedAway();
    }

    private void beginTransaction() {
      log.beginTransaction();
    }

    private void commitTransaction() {
      log.commitTransaction();
    }

    /** Reads the next record; its timestamp is given. */
    private void read(long timestamp) {
      log.consumeNext();
      generator.onEvent(null, timestamp, eventOutput);
    }

    /** Reads the next record, which produces no row, e.g. one sent to the dead-letter queue. */
    private void readWithoutRow() {
      log.consumeNext();
    }

    /** Appends a record and reads it at once, as a source that keeps up does. */
    private void appendAndRead() {
      append(1);
      read(source.wallClockMillis());
    }

    /** A periodic watermark check, after the consumer has fetched in the background. */
    private void check() {
      log.fetch();
      generator.onPeriodicEmit(periodicOutput);
    }

    /** The check that sees the latest reads, and the one an idle-advance timeout later. */
    private void idleForTimeout() {
      check();
      source.advanceMillis(IDLE_ADVANCE_TIMEOUT_MILLIS);
      check();
    }

    private CollectingWatermarkOutput output() {
      return (CollectingWatermarkOutput) periodicOutput;
    }

    private List<Long> watermarks() {
      return output().watermarks;
    }
  }

  /**
   * One source subtask's timestamps and watermarks as Flink's source operator runs them, with a
   * split output per partition and the main output that never sees a record, recording what the
   * subtask sends downstream.
   */
  private static final class Reader {

    private final Source source;
    private final List<String> downstream = new ArrayList<>();
    private final ProgressiveTimestampsAndWatermarks<RowData> timestampsAndWatermarks;
    private final ReaderOutput<RowData> output;

    private Reader(Source source) {
      checkState(!source.mainOutputGeneratorCreated, "The reader creates the main output first");
      source.mainOutputGeneratorCreated = true;
      this.source = source;
      this.timestampsAndWatermarks =
          new ProgressiveTimestampsAndWatermarks<>(
              (record, recordTimestamp) -> recordTimestamp,
              source.strategy(),
              new TimestampsAndWatermarks.TimestampsAndWatermarksContextProvider(
                  new UnregisteredMetricsGroup()),
              null,
              Duration.ofMillis(200),
              new PausableRelativeClock(source.monotonicClock),
              source.monotonicClock,
              UnregisteredMetricGroups.createUnregisteredTaskMetricGroup().getIOMetricGroup());
      this.output =
          timestampsAndWatermarks.createMainOutput(new RecordingOutput(), new NoOpListener());
    }

    /** The enumerator's event that the reader's first assignment is done, as its reader records. */
    private void initialAssignmentDone() {
      KafkaReadPositions.recordInitialAssignmentDone();
    }

    /** A split assigned at the start of its partition's log. */
    private ReaderSplit newSplit() {
      return newSplit(0L);
    }

    /**
     * A split assigned, or restored, at {@code startingOffset}, where its consumer starts fetching;
     * Flink creates its split output with it.
     */
    private ReaderSplit newSplit(long startingOffset) {
      var log = new PartitionLog(source);
      log.startAt(startingOffset);
      KafkaReadPositions.assigned(log.partition, startingOffset);
      return new ReaderSplit(log, output.createOutputForSplit(log.partition.toString()));
    }

    /**
     * The checks of one watermark interval: Flink's timer calls this every 200 ms, while the
     * consumer keeps polling.
     */
    private void tick(int intervals) {
      for (int i = 0; i < intervals; i++) {
        source.advanceMillis(200);
        source.broker.logs.values().forEach(PartitionLog::fetch);
        timestampsAndWatermarks.emitImmediateWatermark(source.wallClockMillis());
      }
    }

    private final class RecordingOutput implements PushingAsyncDataInput.DataOutput<RowData> {

      @Override
      public void emitRecord(StreamRecord<RowData> streamRecord) {
        downstream.add("record@" + streamRecord.getTimestamp());
      }

      @Override
      public void emitWatermark(org.apache.flink.streaming.api.watermark.Watermark watermark) {
        downstream.add("watermark@" + watermark.getTimestamp());
      }

      @Override
      public void emitWatermarkStatus(WatermarkStatus watermarkStatus) {
        downstream.add(watermarkStatus.isIdle() ? "IDLE" : "ACTIVE");
      }

      @Override
      public void emitLatencyMarker(LatencyMarker latencyMarker) {}

      @Override
      public void emitRecordAttributes(RecordAttributes recordAttributes) {}

      @Override
      public void emitWatermark(WatermarkEvent watermark) {}
    }

    private static final class NoOpListener
        implements TimestampsAndWatermarks.WatermarkUpdateListener {

      @Override
      public void updateIdle(boolean isIdle) {}

      @Override
      public void updateCurrentEffectiveWatermark(long watermark) {}

      @Override
      public void updateCurrentSplitWatermark(String splitId, long watermark) {}

      @Override
      public void updateCurrentSplitIdle(String splitId, boolean idle) {}

      @Override
      public void splitFinished(String splitId) {}
    }
  }

  /** A partition read through its split output, as Kafka's record emitter does. */
  private record ReaderSplit(PartitionLog log, SourceOutput<RowData> output) {

    private void appendAndRead(long timestamp) {
      log.append(1);
      read(timestamp);
    }

    /** Reads the next record already in the log; its timestamp is given. */
    private void read(long timestamp) {
      log.consumeNext();
      output.collect(null, timestamp);
    }
  }

  /** The broker as idle advancement asks it: whether topics use LogAppendTime, and log ends. */
  private static final class FakeBroker extends KafkaAdminIdleAdvanceReadinessChecker {

    private final Map<TopicPartition, PartitionLog> logs = new HashMap<>();
    private boolean logAppendTime = true;
    private boolean logEndsAvailable = true;

    /** How often the brokers were asked. */
    private int checks;

    private FakeBroker(SourceWatermarkConfig config, String sourceId) {
      super(KafkaFetchPositions.publishing(new Properties(), sourceId), List.of("topic"), config);
    }

    @Override
    boolean checkBrokerAndTopicTimestampType() {
      checks++;
      return logAppendTime;
    }

    @Override
    @Nullable
    Map<TopicPartition, LogEnd> listLogEnds(
        Set<TopicPartition> partitions, long requestedAtMillis) {
      if (!logEndsAvailable) {
        return null;
      }

      var logEnds = new HashMap<TopicPartition, LogEnd>();
      for (TopicPartition partition : partitions) {
        logEnds.put(partition, new LogEnd(requestedAtMillis, logs.get(partition).highWatermark()));
      }

      return logEnds;
    }
  }

  private static final class CollectingWatermarkOutput implements WatermarkOutput {

    private final List<Long> watermarks = new ArrayList<>();
    private int idleCount;
    private int activeCount;

    @Override
    public void emitWatermark(Watermark watermark) {
      watermarks.add(watermark.getTimestamp());
    }

    @Override
    public void markIdle() {
      idleCount++;
    }

    @Override
    public void markActive() {
      activeCount++;
    }
  }
}
