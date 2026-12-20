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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.TimeUnit;
import org.apache.camel.Consumer;
import org.apache.camel.Endpoint;
import org.apache.camel.Exchange;
import org.apache.camel.RuntimeCamelException;
import org.apache.camel.component.file.GenericFileConsumer;
import org.apache.camel.component.file.GenericFileEndpoint;
import org.apache.camel.spi.PollingConsumerPollStrategy;
import org.apache.camel.support.service.ServiceHelper;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lists a {@code file:}, {@code ftp:}, {@code ftps:} or {@code sftp:} location for file mode.
 * Camel's polling consumer for these endpoints lists and sorts the whole location on every receive
 * to return one file, which takes quadratic time over a backlog. Here one Camel poll serves up to
 * {@link #FILES_PER_POLL} files.
 *
 * <p>A poll runs on a thread of its own. It lists and sorts the location, then takes its files one
 * at a time, acquiring each one's read lock and retrieving it, and hands each to the fetcher. It
 * waits until the fetcher is done with the file before it takes the next. A poll that took files is
 * followed by another, which skips what was read and lists what arrived meanwhile; a poll that took
 * none ends the listing.
 */
final class FileListingConsumer implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(FileListingConsumer.class);

  /** Bounds how stale a poll's listing gets before the next poll lists again. */
  private static final int FILES_PER_POLL = 1000;

  private static final Duration STOP_TIMEOUT = Duration.ofSeconds(30);

  private final GenericFileEndpoint<?> endpoint;
  private final GenericFileConsumer<?> consumer;
  private final ExecutorService poller =
      Executors.newSingleThreadExecutor(new ExecutorThreadFactory("camel-file-lister"));
  private final SynchronousQueue<Exchange> handOffs = new SynchronousQueue<>();
  private final Semaphore released = new Semaphore(0);

  // Written by the poll, read once it is done.
  private volatile boolean committed;
  private volatile Exception failure;

  // Fetcher-thread state.
  private Future<?> poll;
  private boolean pollHandedOff;
  private Exchange handedOff;

  FileListingConsumer(Endpoint endpoint) {
    this.endpoint = (GenericFileEndpoint<?>) endpoint;
    try {
      consumer = (GenericFileConsumer<?>) endpoint.createConsumer(this::handOff);
    } catch (Exception e) {
      throw RuntimeCamelException.wrapRuntimeCamelException(e);
    }
    // Polled by receive, never on a schedule, one poll at a time.
    consumer.setStartScheduler(false);
    consumer.setGreedy(false);
    consumer.setSendEmptyMessageWhenIdle(false);
    consumer.setMaxMessagesPerPoll(FILES_PER_POLL);
    // Sort the whole listing before taking the first files of it.
    consumer.setEagerLimitMaxMessagesPerPoll(false);
    ServiceHelper.startService(consumer);
    // Set once started, which puts Camel's default in place if the endpoint has none.
    consumer.setPollStrategy(new Outcome(consumer.getPollStrategy()));
  }

  /**
   * Hands over the next file of the listing, waiting up to {@code timeoutMs}, and starts a poll if
   * none is under way. Returns an exchange without a file once a poll found nothing to take, and
   * {@code null} if no file was ready in time or the poll took files and the next one has yet to
   * start. Throws what failed the poll. Called on the fetcher thread.
   */
  Exchange receive(long timeoutMs) {
    if (poll == null) {
      committed = false;
      failure = null;
      pollHandedOff = false;
      poll = poller.submit(consumer::run);
    }
    Exchange file = take(timeoutMs);
    if (file != null) {
      pollHandedOff = true;
      handedOff = file;
      return file;
    }
    if (!poll.isDone()) {
      return null;
    }
    finishPoll();
    if (failure != null) {
      throw RuntimeCamelException.wrapRuntimeCamelException(failure);
    }
    if (!committed || pollHandedOff) {
      // The poll was skipped, or the next one may find what this one left.
      return null;
    }
    return endpoint.createExchange();
  }

  /** Whether a poll is under way, so {@link #receive} continues it instead of starting one. */
  boolean pollUnderWay() {
    return poll != null;
  }

  /** Lets the poll take its next file once the fetcher is done with this one. */
  void released(Exchange exchange) {
    if (exchange == handedOff) {
      handedOff = null;
      released.release();
    }
  }

  private Exchange take(long timeoutMs) {
    try {
      return handOffs.poll(timeoutMs, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    }
  }

  private void finishPoll() {
    try {
      poll.get();
    } catch (ExecutionException e) {
      // Camel's poll lets nothing but an Error through, which fails the job.
      if (e.getCause() instanceof Error error) {
        throw error;
      }
      throw new IllegalStateException("The poll of " + endpoint + " failed", e.getCause());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      poll = null;
    }
  }

  /** Runs on the poll's thread for each file it takes. */
  private void handOff(Exchange exchange) throws InterruptedException {
    handOffs.put(exchange);
    released.acquire();
  }

  /** Stops the poll under way, which takes no further file. */
  @Override
  public void close() throws Exception {
    // Stopped first, so a poll interrupted in a hand-off takes no further file.
    ServiceHelper.stopAndShutdownService(consumer);
    poller.shutdownNow();
    if (!poller.awaitTermination(STOP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
      LOG.warn("Timed out waiting for the poll of {} to stop", endpoint);
    }
  }

  /** Tells {@link #receive} whether the poll got through, and what failed it. */
  private final class Outcome implements PollingConsumerPollStrategy {

    private final PollingConsumerPollStrategy delegate;

    Outcome(PollingConsumerPollStrategy delegate) {
      this.delegate = delegate;
    }

    @Override
    public boolean begin(Consumer consumer, Endpoint endpoint) {
      return delegate.begin(consumer, endpoint);
    }

    @Override
    public void commit(Consumer consumer, Endpoint endpoint, int polledMessages) {
      delegate.commit(consumer, endpoint, polledMessages);
      committed = true;
    }

    @Override
    public boolean rollback(Consumer consumer, Endpoint endpoint, int retryCounter, Exception cause)
        throws Exception {
      boolean retry = delegate.rollback(consumer, endpoint, retryCounter, cause);
      if (!retry) {
        failure = cause;
      }
      return retry;
    }
  }
}
