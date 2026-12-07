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

import com.datasqrl.flinkrunner.camel.AckSource;
import com.datasqrl.flinkrunner.connector.camel.source.CamelRuntime;
import com.datasqrl.flinkrunner.connector.camel.source.CamelSource;
import com.datasqrl.flinkrunner.connector.camel.source.CamelSourceBuilder;
import com.datasqrl.flinkrunner.connector.camel.source.ContractTypes;
import com.datasqrl.flinkrunner.connector.camel.source.RecordConverter;
import com.datasqrl.flinkrunner.connector.camel.source.RecordMapper;
import com.datasqrl.flinkrunner.connector.camel.source.SourceSettings;
import java.util.Objects;
import org.apache.camel.Endpoint;
import org.apache.camel.Exchange;
import org.apache.camel.support.DefaultEndpoint;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;

/**
 * A Flink source that reads an {@link AckSource} from its Camel consumer endpoint, in ack mode:
 * messages are acknowledged to the source system only after a Flink checkpoint containing them
 * completes.
 *
 * <pre>{@code
 * CamelAckSource<Order> source = CamelAckSource.builder(new Orders()).build();
 *
 * env.fromSource(source, WatermarkStrategy.noWatermarks(), "camel");
 * }</pre>
 *
 * <p>The source has one split, so it reads on a single subtask regardless of parallelism. Delivery
 * is at-least-once. Every record carries the timestamp of the poll that received it.
 *
 * <p>At-least-once needs a component that commits when its exchange completes. One that commits
 * inside its own {@code receive} loses what no checkpoint covered when the job fails. camel-jms and
 * the components built on it do, and are read through a transacted session instead; no other
 * component is checked.
 */
@Internal
public final class CamelAckSource<R> extends CamelSource<R, AckSplit> {

  /**
   * Exchanges Camel's polling consumer may hold that were taken from the source system but not yet
   * received. Zero would make its queue unbounded.
   */
  private static final int FETCH_AHEAD = 1;

  private final AckSettings<?, R> settings;

  private CamelAckSource(AckSettings<?, R> settings) {
    super(settings.common().producedType(), settings.isBounded());
    this.settings = settings;
  }

  /** Emits what the source maps, typed by {@link AckSource}'s type argument. */
  public static <OUT> Builder<OUT, OUT> builder(AckSource<OUT> source) {
    return new Builder<>(
        source, RecordConverter.identity(), ContractTypes.argument(AckSource.class, source, 0));
  }

  /** Emits what {@code converter} makes of each mapped record. */
  public static <OUT, R> Builder<OUT, R> builder(
      AckSource<OUT> source, RecordConverter<OUT, R> converter, TypeInformation<R> producedType) {
    return new Builder<>(source, converter, producedType);
  }

  @Override
  public SourceReader<R, AckSplit> createReader(SourceReaderContext readerContext)
      throws Exception {
    return createReader(settings, readerContext);
  }

  private static <OUT, R> SourceReader<R, AckSplit> createReader(
      AckSettings<OUT, R> settings, SourceReaderContext context) throws Exception {
    SourceSettings<OUT, R> common = settings.common();
    common.converter().open(context);
    CamelRuntime runtime =
        CamelRuntime.receiving(
            contextFactory(settings.source(), common, context),
            pollErrors(settings.endpointUri(), common, context),
            settings.endpointUri(),
            CamelAckSource::limitFetchAhead);
    RecordMapper<Exchange, OUT, R> mapper =
        new RecordMapper<>(
            settings.source()::map,
            common.converter(),
            common.recordFailureHandler(),
            context.metricGroup());
    return new AckSourceReader<>(
        () -> new AckSplitReader<>(settings, runtime, mapper),
        runtime,
        new PendingAcks(),
        common.pollWatermarks(),
        context);
  }

  @Override
  protected AckSplit initialSplit() {
    return AckSplit.initial();
  }

  @Override
  public SimpleVersionedSerializer<AckSplit> getSplitSerializer() {
    return AckSplitSerializer.INSTANCE;
  }

  /** Builds a {@link CamelAckSource}. */
  @Internal
  public static final class Builder<OUT, R> extends CamelSourceBuilder<OUT, R, Builder<OUT, R>> {

    private final AckSource<OUT> source;
    private int maxPending = 10_000;
    private int stopAfterEmptyPolls;

    private Builder(
        AckSource<OUT> source, RecordConverter<OUT, R> converter, TypeInformation<R> producedType) {
      super(converter, producedType);
      this.source = Objects.requireNonNull(source, "source");
    }

    /** Max exchanges held while waiting for a checkpoint. Defaults to 10,000. */
    public Builder<OUT, R> maxPending(int maxPending) {
      this.maxPending = maxPending;
      return this;
    }

    /**
     * Makes the source bounded: it finishes after this many receives in a row return nothing. By
     * default the source is unbounded.
     */
    public Builder<OUT, R> stopAfterEmptyPolls(int stopAfterEmptyPolls) {
      this.stopAfterEmptyPolls = stopAfterEmptyPolls;
      return this;
    }

    public CamelAckSource<R> build() {
      String endpointUri = Objects.requireNonNull(source.endpoint(), "endpoint()");
      if (maxPending <= 0) {
        throw new IllegalArgumentException("maxPending must be positive");
      }
      if (stopAfterEmptyPolls < 0) {
        throw new IllegalArgumentException("stopAfterEmptyPolls must not be negative");
      }
      return new CamelAckSource<>(
          new AckSettings<>(
              source, sourceSettings(), endpointUri, maxPending, stopAfterEmptyPolls));
    }
  }

  /**
   * Camel's polling consumer queues what the endpoint's consumer fetched ahead of {@code receive},
   * up to 1000 exchanges by default. The source system counts those as delivered, but {@code
   * maxPending} only sees received exchanges, so the queue is cut to {@link #FETCH_AHEAD}, and its
   * consumer waits for room instead of failing exchanges. A batch the component's own poll already
   * fetched, such as SQS's {@code maxMessagesPerPoll}, still waits in the consumer's hands.
   */
  private static void limitFetchAhead(Endpoint endpoint) {
    if (endpoint instanceof DefaultEndpoint fetching) {
      fetching.setPollingConsumerQueueSize(FETCH_AHEAD);
      fetching.setPollingConsumerBlockWhenFull(true);
    }
  }
}
