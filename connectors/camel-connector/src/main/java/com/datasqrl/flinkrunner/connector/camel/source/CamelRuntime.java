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

import java.io.IOException;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.camel.CamelContext;
import org.apache.camel.ConsumerTemplate;
import org.apache.camel.Endpoint;
import org.apache.camel.Exchange;
import org.apache.camel.ExchangePattern;
import org.apache.camel.Processor;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.spi.PropertyConfigurer;
import org.apache.camel.support.DefaultEndpoint;
import org.apache.camel.support.ScheduledPollEndpoint;
import org.apache.camel.util.URISupport;
import org.apache.flink.annotation.Internal;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The Camel side of one source reader: a CamelContext, its ConsumerTemplate and ProducerTemplate,
 * and a thread that acknowledges exchanges.
 *
 * <p>No Camel call runs on the task's mailbox thread. The fetcher thread starts the runtime,
 * receives and sends, and the acker thread runs {@link ConsumerTemplate#doneUoW(Exchange)}, which
 * fires the component's own commit (delete a file, delete an SQS message, ...). The runtime lives
 * as long as the reader, not the fetcher, so the acks of the final checkpoint still fire after a
 * bounded split has finished.
 *
 * <p>camel-jms and the components built on it (amqp, activemq, ...) commit inside their own {@code
 * receive}, so their endpoints are read through a {@link TransactedJmsConsumer} instead, which the
 * acker thread commits. A file-mode location is read through a {@link FileListingConsumer}, which
 * lists it once per Camel poll rather than once per file.
 */
@Internal
public final class CamelRuntime implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(CamelRuntime.class);

  private static final long NO_WAIT = 0;
  private static final Duration PENDING_ACKS_TIMEOUT = Duration.ofSeconds(30);
  private static final String JMS_ENDPOINT_CLASS = "org.apache.camel.component.jms.JmsEndpoint";
  private static final String THROW_ON_CONNECT_FAILED = "throwExceptionOnConnectFailed";

  private final CamelContextFactory contextFactory;
  private final PollErrors pollErrors;
  private final Map<String, EndpointSetup> endpointSetups;
  private final Optional<String> receiveUri;
  private final boolean listsFiles;
  private final ExecutorService acker =
      Executors.newSingleThreadExecutor(new ExecutorThreadFactory("camel-source-acker"));
  private final AtomicInteger unacked = new AtomicInteger();
  private final AtomicReference<Throwable> ackFailure = new AtomicReference<>();
  // Fetcher-thread state for receiveAnswered and receiveAwaitedCommit.
  private long failuresSeen;
  private boolean receiveAnswered;
  private boolean receiveAwaitedCommit;

  private CamelContext context;
  private volatile ConsumerTemplate consumer;
  private volatile TransactedJmsConsumer jmsConsumer;
  private volatile FileListingConsumer listingConsumer;
  private ProducerTemplate producer;

  private CamelRuntime(
      CamelContextFactory contextFactory,
      PollErrors pollErrors,
      Map<String, EndpointSetup> endpointSetups,
      Optional<String> receiveUri,
      boolean listsFiles) {
    this.contextFactory = contextFactory;
    this.pollErrors = pollErrors;
    this.endpointSetups = endpointSetups;
    this.receiveUri = receiveUri;
    this.listsFiles = listsFiles;
  }

  /** A runtime that only sends requests, to any endpoint. */
  public static CamelRuntime sending(CamelContextFactory contextFactory, PollErrors pollErrors) {
    return new CamelRuntime(contextFactory, pollErrors, Map.of(), Optional.empty(), false);
  }

  /** A runtime that only sends requests, with one endpoint configured before the first. */
  public static CamelRuntime sending(
      CamelContextFactory contextFactory,
      PollErrors pollErrors,
      String endpointUri,
      EndpointSetup endpointSetup) {
    return new CamelRuntime(
        contextFactory, pollErrors, Map.of(endpointUri, endpointSetup), Optional.empty(), false);
  }

  /**
   * A runtime that receives from one consumer endpoint, configured before Camel creates its
   * consumer.
   */
  public static CamelRuntime receiving(
      CamelContextFactory contextFactory,
      PollErrors pollErrors,
      String endpointUri,
      EndpointSetup endpointSetup) {
    return new CamelRuntime(
        contextFactory,
        pollErrors,
        Map.of(endpointUri, endpointSetup),
        Optional.of(endpointUri),
        false);
  }

  /**
   * A runtime that receives the files of one file-mode location, one at a time: each must be
   * {@linkplain #done done} before the next is received. Its endpoint is configured before Camel
   * creates its consumer.
   */
  public static CamelRuntime listing(
      CamelContextFactory contextFactory,
      PollErrors pollErrors,
      String endpointUri,
      EndpointSetup endpointSetup) {
    return new CamelRuntime(
        contextFactory,
        pollErrors,
        Map.of(endpointUri, endpointSetup),
        Optional.of(endpointUri),
        true);
  }

  /** Configures an endpoint once, before it is used. */
  @FunctionalInterface
  public interface EndpointSetup {
    void configure(Endpoint endpoint) throws Exception;
  }

  /**
   * Starts Camel and prepares the endpoints, unless that is done. Called on the fetcher thread
   * before every fetch.
   *
   * <p>A start-up that fails, such as a component that can't log in, counts as a failed fetch
   * attempt and is tried again on a later call: this returns {@code false}, after waiting up to
   * {@code waitMs} while backing off. It throws once too many attempts in a row have failed, and on
   * the first failure with retries off. What a failed start-up had started is stopped. An {@link
   * UnrecoverableSourceException} is thrown as it is, without counting as an attempt.
   *
   * @return whether Camel is started
   */
  public boolean start(long waitMs) throws IOException {
    if (consumer != null) {
      return true;
    }
    pollErrors.checkAttempts();
    if (!pollErrors.attemptAllowed()) {
      FetcherSleep.sleep(waitMs);
      return false;
    }
    try {
      startCamel();
      return true;
    } catch (UnrecoverableSourceException e) {
      throw e;
    } catch (RuntimeException e) {
      pollErrors.failed(e);
      pollErrors.checkAttempts();
      return false;
    }
  }

  private synchronized void startCamel() {
    try {
      context = contextFactory.start();
      endpointSetups.forEach(this::prepare);
      receiveUri.map(context::getEndpoint).ifPresent(this::consumeFrom);
      producer = context.createProducerTemplate();
      // Set last: it marks the start-up as complete.
      consumer = context.createConsumerTemplate();
    } catch (RuntimeException e) {
      try {
        stopCamel();
      } catch (Exception stopFailure) {
        e.addSuppressed(stopFailure);
      }
      throw e;
    }
  }

  private void prepare(String endpointUri, EndpointSetup endpointSetup) {
    CamelContextFactory.requireComponent(context, endpointUri);
    try {
      endpointSetup.configure(context.getEndpoint(endpointUri));
    } catch (UnrecoverableSourceException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException("Cannot configure " + URISupport.sanitizeUri(endpointUri), e);
    }
  }

  private void consumeFrom(Endpoint endpoint) {
    throwOnConnectFailure(endpoint);
    if (pollErrors.retries()) {
      reportErrorsTo(endpoint);
    }
    if (isJms(endpoint)) {
      jmsConsumer = new TransactedJmsConsumer(endpoint, pollErrors.failuresBeforeGivingUp());
    }
    if (listsFiles) {
      listingConsumer = new FileListingConsumer(endpoint);
    }
  }

  /**
   * Receives one exchange from the source's endpoint, waiting up to {@code timeoutMs}. An exception
   * from the endpoint counts as a failed attempt and this returns {@code null}; it throws once too
   * many attempts in a row have failed, whether they threw here or failed inside Camel's own
   * polling, and on the first failure with retries off. While backing off it waits {@code
   * timeoutMs} and returns {@code null}. Called on the fetcher thread.
   */
  public Exchange receive(long timeoutMs) throws IOException {
    pollErrors.checkAttempts();
    boolean attempted = pollErrors.attemptAllowed();
    // Taken before the receive: a commit can only clear it in between, never during one.
    TransactedJmsConsumer jms = jmsConsumer;
    receiveAwaitedCommit = jms != null && jms.holdsUncommitted();
    Exchange exchange = null;
    if (attempted) {
      exchange = receiveOrFail(timeoutMs);
    } else {
      FetcherSleep.sleep(timeoutMs);
    }
    long failures = pollErrors.failures();
    receiveAnswered = attempted && failures == failuresSeen;
    failuresSeen = failures;
    pollErrors.checkAttempts();
    return exchange;
  }

  /**
   * Receives one exchange if one is ready, without waiting. A failure counts as a failed attempt
   * and this returns {@code null}, so the caller keeps what it already received; the next {@link
   * #receive} backs off. Called on the fetcher thread.
   */
  public Exchange receiveNoWait() {
    return receiveOrFail(NO_WAIT);
  }

  private Exchange receiveOrFail(long timeoutMs) {
    String endpointUri =
        receiveUri.orElseThrow(() -> new IllegalStateException("This runtime only sends"));
    try {
      Exchange exchange;
      if (jmsConsumer != null) {
        exchange = jmsConsumer.receive(timeoutMs);
        // JMS has no poll strategy to report an empty poll, so a receive that returns is one.
        pollErrors.succeeded();
      } else {
        if (listingConsumer != null) {
          exchange = listingConsumer.receive(timeoutMs);
        } else if (timeoutMs == NO_WAIT) {
          exchange = consumer.receiveNoWait(endpointUri);
        } else {
          exchange = consumer.receive(endpointUri, timeoutMs);
        }
        if (exchange != null) {
          pollErrors.succeeded();
        }
      }
      if (exchange != null) {
        unacked.incrementAndGet();
      }
      return exchange;
    } catch (UnrecoverableSourceException e) {
      throw e;
    } catch (RuntimeException e) {
      pollErrors.receiveFailed(e);
      return null;
    }
  }

  /**
   * Whether the latest {@link #receive} reached the endpoint and no fetch failed since the one
   * before it, so an empty receive means the endpoint has nothing. Always true with retries off:
   * Camel then only logs its failed polls. Called on the fetcher thread.
   */
  public boolean receiveAnswered() {
    return receiveAnswered;
  }

  /**
   * Whether the latest {@link #receive} ran while a JMS transaction held messages that wait for
   * their commit. The broker may hold more back until then, so an empty receive doesn't mean the
   * queue is empty. Called on the fetcher thread.
   */
  public boolean receiveAwaitedCommit() {
    return receiveAwaitedCommit;
  }

  /**
   * Whether a Camel poll of a file-mode location is under way, so the next {@link #receive}
   * continues it instead of listing the location again. Called on the fetcher thread.
   */
  public boolean pollUnderWay() {
    return listingConsumer != null && listingConsumer.pollUnderWay();
  }

  /** Exchanges received and not yet acknowledged. */
  public int unacked() {
    return unacked.get();
  }

  /** Called on the mailbox thread when a checkpoint takes its snapshot. Never blocks. */
  public void checkpointStarted() {
    TransactedJmsConsumer jms = jmsConsumer;
    if (jms != null) {
      jms.checkpointStarted();
    }
  }

  /** Called on the mailbox thread when a checkpoint is aborted. Never blocks. */
  public void checkpointAborted() {
    TransactedJmsConsumer jms = jmsConsumer;
    if (jms != null) {
      jms.checkpointAborted();
    }
  }

  /**
   * Whether the fetcher should hold off receiving until the exchanges received so far are
   * acknowledged. Only a {@link TransactedJmsConsumer} needs that, to commit them.
   */
  public boolean receivePaused() {
    TransactedJmsConsumer jms = jmsConsumer;
    return jms != null && jms.paused();
  }

  /** Completes a received exchange right away, on the calling thread. */
  public void done(Exchange exchange) {
    try {
      consumer.doneUoW(exchange);
    } finally {
      unacked.decrementAndGet();
      if (listingConsumer != null) {
        listingConsumer.released(exchange);
      }
    }
  }

  /**
   * Sends a request and returns the response exchange. A failed request counts as a failed attempt
   * and this returns {@code null}, so the caller sends it again later; it throws once too many
   * attempts in a row have failed, and on the first failure with retries off. While backing off it
   * waits up to {@code waitMs} and returns {@code null}. Called on the fetcher thread.
   */
  public Exchange send(String uri, Processor request, long waitMs) throws IOException {
    pollErrors.checkAttempts();
    if (!pollErrors.attemptAllowed()) {
      FetcherSleep.sleep(waitMs);
      return null;
    }
    Exception failure;
    try {
      CamelContextFactory.requireComponent(context, uri);
      Exchange response = producer.send(uri, ExchangePattern.InOut, request);
      failure = response.getException();
      if (failure == null) {
        pollErrors.succeeded();
        return response;
      }
    } catch (UnrecoverableSourceException e) {
      throw e;
    } catch (RuntimeException e) {
      failure = e;
    }
    pollErrors.failed(
        new IOException("Request to " + URISupport.sanitizeUri(uri) + " failed", failure));
    pollErrors.checkAttempts();
    return null;
  }

  /**
   * Acknowledges the exchanges on the acker thread, in order. An exchange that fails to acknowledge
   * is logged, and the source system delivers it again. An {@link Error} would take the whole
   * TaskManager down from that thread, so it fails {@link #checkAcks} on the next fetch instead.
   */
  public void ackAsync(List<Exchange> exchanges) {
    acker.execute(
        () -> {
          try {
            for (Exchange exchange : exchanges) {
              acknowledge(exchange);
            }
            if (jmsConsumer != null) {
              jmsConsumer.acknowledged(exchanges.size());
            }
          } catch (Throwable e) {
            ackFailure.compareAndSet(null, e);
          }
        });
  }

  private void acknowledge(Exchange exchange) {
    try {
      consumer.doneUoW(exchange);
    } catch (Exception e) {
      LOG.warn("Failed to acknowledge exchange {}", exchange.getExchangeId(), e);
    } finally {
      unacked.decrementAndGet();
    }
  }

  /** Fails the fetch when the acker thread could not go on. Called on the fetcher thread. */
  public void checkAcks() throws IOException {
    Throwable failure = ackFailure.get();
    if (failure != null) {
      throw new IOException("Cannot acknowledge the received exchanges", failure);
    }
  }

  /** Whether the endpoint's URI sets the parameter itself, so the source leaves it alone. */
  public static boolean setsParameter(Endpoint endpoint, String name) {
    try {
      return URISupport.parseQuery(URISupport.extractQuery(endpoint.getEndpointUri()))
          .containsKey(name);
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException(
          "Cannot read the parameters of " + URISupport.sanitizeUri(endpoint.getEndpointUri()), e);
    }
  }

  /**
   * Whether the endpoint belongs to camel-jms or a component built on it. Compares class names,
   * because camel-jms is only on the classpath of jobs that read from JMS.
   */
  private static boolean isJms(Endpoint endpoint) {
    for (Class<?> type = endpoint.getClass(); type != null; type = type.getSuperclass()) {
      if (type.getName().equals(JMS_ENDPOINT_CLASS)) {
        return true;
      }
    }
    return false;
  }

  /**
   * FTP and SFTP skip a poll they can't connect or log in for, logging one WARN, unless told to
   * throw. A skipped poll looks like an empty one, so a bounded source would finish with nothing.
   * Told to throw, their {@code receive} throws, with retries on or off.
   */
  private static void throwOnConnectFailure(Endpoint endpoint) {
    if (!setsParameter(endpoint, THROW_ON_CONNECT_FAILED)) {
      PropertyConfigurer configurer = endpoint.getComponent().getEndpointPropertyConfigurer();
      if (configurer != null) {
        configurer.configure(
            endpoint.getCamelContext(), endpoint, THROW_ON_CONNECT_FAILED, true, true);
      }
    }
  }

  /**
   * Hooks fetch errors into {@code pollErrors} before ConsumerTemplate creates the consumer.
   * Scheduled poll consumers report failed polls to their poll strategy; event-driven consumers
   * only to their exception handler. A user-configured strategy or handler is left alone.
   */
  private void reportErrorsTo(Endpoint endpoint) {
    if (endpoint instanceof ScheduledPollEndpoint scheduled) {
      if (scheduled.getPollStrategy() == null) {
        scheduled.setPollStrategy(pollErrors);
      }
    } else if (endpoint instanceof DefaultEndpoint other
        && other.getExceptionHandler() == null
        && !other.isBridgeErrorHandler()) {
      other.setExceptionHandler(pollErrors);
    }
  }

  /**
   * Fires every ack already handed over, then stops Camel. Exchanges that were received but never
   * covered by a completed checkpoint are not acknowledged, so the source system redelivers them.
   */
  @Override
  public void close() throws Exception {
    acker.shutdown();
    if (!acker.awaitTermination(PENDING_ACKS_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
      LOG.warn("Timed out waiting for pending Camel acks");
      acker.shutdownNow();
    }
    stopCamel();
  }

  /**
   * Stops whatever of Camel is started, the context last, so that a later start-up begins from
   * nothing.
   */
  private synchronized void stopCamel() throws Exception {
    try (CamelContext startedContext = context;
        ConsumerTemplate startedConsumer = consumer;
        TransactedJmsConsumer startedJmsConsumer = jmsConsumer;
        FileListingConsumer startedListingConsumer = listingConsumer;
        ProducerTemplate startedProducer = producer) {
      context = null;
      consumer = null;
      jmsConsumer = null;
      listingConsumer = null;
      producer = null;
    }
  }
}
