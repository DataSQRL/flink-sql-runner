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
import com.datasqrl.flinkrunner.connector.camel.source.CamelClasspath;
import com.datasqrl.flinkrunner.connector.camel.source.CamelRuntime;
import com.datasqrl.flinkrunner.connector.camel.source.CamelSource;
import com.datasqrl.flinkrunner.connector.camel.source.CamelSourceBuilder;
import com.datasqrl.flinkrunner.connector.camel.source.ContractTypes;
import com.datasqrl.flinkrunner.connector.camel.source.RecordConverter;
import com.datasqrl.flinkrunner.connector.camel.source.RecordMapper;
import com.datasqrl.flinkrunner.connector.camel.source.SourceSettings;
import com.datasqrl.flinkrunner.connector.camel.source.UnrecoverableSourceException;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import org.apache.camel.Endpoint;
import org.apache.camel.Exchange;
import org.apache.camel.support.DefaultEndpoint;
import org.apache.camel.support.ScheduledPollEndpoint;
import org.apache.camel.util.URISupport;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
 * the components built on it do, and are read through a transacted session instead. Only the
 * components verified to commit after the checkpoint are read without being told to, see {@link
 * #isVerified(String)} and {@link Builder#unverifiedComponent(UnverifiedComponent)}.
 */
@Internal
public final class CamelAckSource<R> extends CamelSource<R, AckSplit> {

  private static final Logger LOG = LoggerFactory.getLogger(CamelAckSource.class);

  /**
   * Exchanges Camel's polling consumer may hold that were taken from the source system but not yet
   * received. Zero would make its queue unbounded.
   */
  private static final int FETCH_AHEAD = 1;

  private static final String DELAY_PARAMETER = "delay";
  private static final String INITIAL_DELAY_PARAMETER = "initialDelay";
  // What a scheduled-poll endpoint uses when its initial delay isn't set; Camel doesn't expose it.
  private static final Duration DEFAULT_INITIAL_DELAY = Duration.ofSeconds(1);

  /** What to do with an endpoint whose component isn't {@linkplain #isVerified verified}. */
  public enum UnverifiedComponent {
    /** The source fails, at planning where the endpoint is known by then. */
    FAIL,
    /** The source reads it, on the user's word that it commits when its exchange completes. */
    ALLOW
  }

  /**
   * The components known to commit a message only after the checkpoint that covers it: the file
   * components commit when their exchange completes, and the JMS ones are read through the source's
   * own transacted session. A name only joins them with a failover test.
   */
  private static final Set<String> VERIFIED_COMPONENTS =
      Set.of("file", "ftp", "ftps", "sftp", "jms", "activemq", "activemq6", "amqp");

  private final AckSettings<?, R> settings;

  private CamelAckSource(AckSettings<?, R> settings) {
    super(settings.common().producedType(), settings.isBounded());
    this.settings = settings;
  }

  /** Whether the component is known to commit a message only after its checkpoint. */
  public static boolean isVerified(String component) {
    return VERIFIED_COMPONENTS.contains(component);
  }

  /** The error for an ack source that reads from a component that isn't verified. */
  public static String unverifiedComponent(String component, String user) {
    return "Camel component '"
        + component
        + "', read by "
        + user
        + ", is not verified to commit a message only after the checkpoint that covers it. A"
        + " component that acknowledges earlier loses messages when the job fails.";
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
            endpoint -> prepare(endpoint, common.fetchTimeout(), settings.unverifiedComponent()));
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
    private UnverifiedComponent unverifiedComponent = UnverifiedComponent.FAIL;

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
     *
     * @throws IllegalArgumentException if {@code stopAfterEmptyPolls} is not positive
     */
    public Builder<OUT, R> stopAfterEmptyPolls(int stopAfterEmptyPolls) {
      // Zero is how the settings mark an unbounded source.
      if (stopAfterEmptyPolls <= 0) {
        throw new IllegalArgumentException(
            "stopAfterEmptyPolls must be positive, got " + stopAfterEmptyPolls);
      }
      this.stopAfterEmptyPolls = stopAfterEmptyPolls;
      return this;
    }

    /**
     * Reads from a component that isn't {@linkplain CamelAckSource#isVerified verified} to commit
     * only after a checkpoint. Allow it only for a component that commits when its exchange
     * completes: one that acknowledges earlier loses messages when the job fails. By default such
     * an endpoint fails the source.
     */
    public Builder<OUT, R> unverifiedComponent(UnverifiedComponent unverifiedComponent) {
      this.unverifiedComponent = Objects.requireNonNull(unverifiedComponent, "unverifiedComponent");
      return this;
    }

    public CamelAckSource<R> build() {
      String endpointUri = Objects.requireNonNull(source.endpoint(), "endpoint()");
      if (maxPending <= 0) {
        throw new IllegalArgumentException("maxPending must be positive");
      }
      return new CamelAckSource<>(
          new AckSettings<>(
              source,
              sourceSettings(),
              endpointUri,
              maxPending,
              stopAfterEmptyPolls,
              unverifiedComponent));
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

  /**
   * A receive from a scheduled-poll consumer waits at least the consumer's delay, whatever timeout
   * it is given, and a receive that should not wait at all waits that long too. Components poll as
   * rarely as once a minute by default, and make their first poll a second after they start. So
   * both delays are cut to the fetch timeout, unless the endpoint sets them.
   */
  private static void limitPollDelay(ScheduledPollEndpoint endpoint, Duration fetchTimeout) {
    long limit = Math.max(1, endpoint.getTimeUnit().convert(fetchTimeout));
    long delay = endpoint.getDelay() < 0 ? endpoint.getDefaultDelay() : endpoint.getDelay();
    if (delay > limit && !CamelRuntime.setsParameter(endpoint, DELAY_PARAMETER)) {
      endpoint.setDelay(limit);
    }
    long initialDelay =
        endpoint.getInitialDelay() < 0
            ? endpoint.getTimeUnit().convert(DEFAULT_INITIAL_DELAY)
            : endpoint.getInitialDelay();
    if (initialDelay > limit && !CamelRuntime.setsParameter(endpoint, INITIAL_DELAY_PARAMETER)) {
      endpoint.setInitialDelay(limit);
    }
  }

  /**
   * The same check planning runs, for an endpoint whose component planning couldn't know, such as
   * one a property placeholder names.
   */
  private static void requireVerified(Endpoint endpoint, UnverifiedComponent unverifiedComponent) {
    String uri = endpoint.getEndpointUri();
    CamelClasspath.scheme(uri)
        .filter(component -> !isVerified(component))
        .ifPresent(
            component -> {
              String problem =
                  unverifiedComponent(component, "endpoint '" + URISupport.sanitizeUri(uri) + "'");
              if (unverifiedComponent == UnverifiedComponent.FAIL) {
                throw new UnrecoverableSourceException(
                    problem
                        + " Allow it with unverifiedComponent(ALLOW) on the source's builder if"
                        + " the component commits when its exchange completes.");
              }
              LOG.warn("{} It is read because the source allows it.", problem);
            });
  }

  /** Checks and configures the source's endpoint before Camel creates its consumer. */
  static void prepare(
      Endpoint endpoint, Duration fetchTimeout, UnverifiedComponent unverifiedComponent) {
    requireVerified(endpoint, unverifiedComponent);
    limitFetchAhead(endpoint);
    if (endpoint instanceof ScheduledPollEndpoint scheduled) {
      limitPollDelay(scheduled, fetchTimeout);
    }
  }
}
