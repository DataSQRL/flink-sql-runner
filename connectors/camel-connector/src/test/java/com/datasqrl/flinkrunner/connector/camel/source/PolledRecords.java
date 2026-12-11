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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.co.CoProcessFunction;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;

/**
 * Runs a source and collects what each record looked like downstream: its value, its timestamp, and
 * the watermark the next operator had seen when the record arrived.
 */
public final class PolledRecords {

  public record Polled(String value, long timestamp, long watermark) {

    /** Whether this is a report of the clock input rather than a record of the source. */
    public boolean isTick() {
      return CLOCK_TICK.equals(value);
    }

    /** Whether the operator's watermark had already passed the record when it arrived. */
    public boolean isLate() {
      return timestamp <= watermark;
    }
  }

  /** How far the clock input's watermark trails the wall clock. */
  public static final Duration CLOCK_LAG = Duration.ofMillis(100);

  private static final String CLOCK_TICK = "tick";
  private static final long CLOCK_TICK_MS = 5;
  private static final int TICKS_PER_REPORT = 10;

  private static final Duration OTHER_THREAD_TIMEOUT = Duration.ofMinutes(1);
  private static final long OTHER_THREAD_CHECK_MS = 20;

  private static final AtomicInteger COLLECTED = new AtomicInteger();
  private static final AtomicBoolean OPERATOR_WATERMARK_MOVED = new AtomicBoolean();

  private PolledRecords() {}

  /**
   * Collects until {@code done} holds for what arrived so far, then cancels the job, or until a
   * bounded job finishes.
   */
  public static List<Polled> collect(
      StreamExecutionEnvironment env,
      Source<String, ?, ?> source,
      UnaryOperator<DataStream<String>> pipeline,
      Predicate<List<Polled>> done)
      throws Exception {
    DataStream<String> stream =
        pipeline.apply(env.fromSource(source, WatermarkStrategy.noWatermarks(), "camel"));
    List<Polled> polled = new ArrayList<>();
    try (CloseableIterator<String> results = stream.process(new Describe()).executeAndCollect()) {
      while (!done.test(polled) && results.hasNext()) {
        polled.add(parse(results.next()));
        COLLECTED.incrementAndGet();
      }
    }
    return polled;
  }

  public static List<Polled> collect(
      StreamExecutionEnvironment env, Source<String, ?, ?> source, Predicate<List<Polled>> done)
      throws Exception {
    return collect(env, source, stream -> stream, done);
  }

  /**
   * Runs the source as one input of a two-input operator, as a join has it. The other input is a
   * clock whose watermark trails the wall clock by {@link #CLOCK_LAG}. Collects the source's
   * records and, now and then, a tick of the clock, each with the operator's watermark at the time,
   * until {@code done} holds.
   */
  public static List<Polled> collectBesideClock(
      StreamExecutionEnvironment env, Source<String, ?, ?> source, Predicate<List<Polled>> done)
      throws Exception {
    env.getConfig().setAutoWatermarkInterval(CLOCK_TICK_MS);
    DataStream<Long> clock =
        env.fromSequence(0, Long.MAX_VALUE)
            .map(
                tick -> {
                  Thread.sleep(CLOCK_TICK_MS);
                  return tick;
                })
            .returns(Types.LONG)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Long>forBoundedOutOfOrderness(CLOCK_LAG)
                    .withTimestampAssigner((tick, previous) -> System.currentTimeMillis()));
    DataStream<String> described =
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "camel")
            .connect(clock)
            .process(new DescribeBesideClock());
    List<Polled> polled = new ArrayList<>();
    try (CloseableIterator<String> results = described.executeAndCollect()) {
      while (!done.test(polled) && results.hasNext()) {
        Polled next = parse(results.next());
        polled.add(next);
        if (!next.isTick()) {
          COLLECTED.incrementAndGet();
        } else if (next.watermark() > Long.MIN_VALUE) {
          OPERATOR_WATERMARK_MOVED.set(true);
        }
      }
    }
    return polled;
  }

  /** The source's records among what {@link #collectBesideClock} collected. */
  public static List<Polled> records(List<Polled> polled) {
    return polled.stream().filter(seen -> !seen.isTick()).toList();
  }

  /** The clock's ticks that {@link #collectBesideClock} collected before the first record. */
  public static List<Polled> ticksBeforeFirstRecord(List<Polled> polled) {
    return polled.stream().takeWhile(Polled::isTick).toList();
  }

  private static Polled parse(String described) {
    String[] parts = described.split("\\|", -1);
    return new Polled(parts[0], Long.parseLong(parts[1]), Long.parseLong(parts[2]));
  }

  private static String describe(String value, long timestamp, long watermark) {
    return value + "|" + timestamp + "|" + watermark;
  }

  /**
   * Starts counting the source's records that are handed out from zero, and forgets that the
   * operator's watermark moved. Call it before starting a thread that waits for either.
   */
  public static void resetCollected() {
    COLLECTED.set(0);
    OPERATOR_WATERMARK_MOVED.set(false);
  }

  /** Lets another test thread wait until that many records of the source were handed out. */
  public static void awaitCollected(int count) {
    await(() -> COLLECTED.get() >= count);
  }

  /**
   * Lets another test thread wait until {@link #collectBesideClock} has handed out a tick that
   * shows the operator's watermark moving, which it only does once the source no longer holds it
   * back. A test that feeds the source from then on knows the watermark moved while the source was
   * quiet, however long the job took to start.
   */
  public static void awaitOperatorWatermark() {
    await(OPERATOR_WATERMARK_MOVED::get);
  }

  /** Gives up after a while, so that a test fails on its assertions rather than hanging. */
  private static void await(BooleanSupplier condition) {
    long deadline = System.nanoTime() + OTHER_THREAD_TIMEOUT.toNanos();
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      try {
        Thread.sleep(OTHER_THREAD_CHECK_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  private static final class Describe extends ProcessFunction<String, String> {
    @Override
    public void processElement(String value, Context ctx, Collector<String> out) {
      out.collect(describe(value, ctx.timestamp(), ctx.timerService().currentWatermark()));
    }
  }

  private static final class DescribeBesideClock extends CoProcessFunction<String, Long, String> {

    @Override
    public void processElement1(String value, Context ctx, Collector<String> out) {
      out.collect(describe(value, ctx.timestamp(), ctx.timerService().currentWatermark()));
    }

    @Override
    public void processElement2(Long tick, Context ctx, Collector<String> out) {
      if (tick % TICKS_PER_REPORT == 0) {
        out.collect(describe(CLOCK_TICK, ctx.timestamp(), ctx.timerService().currentWatermark()));
      }
    }
  }
}
