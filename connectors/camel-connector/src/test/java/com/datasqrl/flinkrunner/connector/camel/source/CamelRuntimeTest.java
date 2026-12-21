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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.time.Duration;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.camel.CamelContext;
import org.apache.camel.Endpoint;
import org.apache.camel.Exchange;
import org.apache.camel.component.file.remote.RemoteFileEndpoint;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Runs the runtime against an embedded JMS broker that the tests take down and bring back. */
class CamelRuntimeTest {

  private static final String QUEUE = "shipments";
  private static final long RECEIVE_TIMEOUT_MS = 200;
  private static final int MAX_ATTEMPTS = 2;
  private static final Duration BROKER_TIMEOUT = Duration.ofSeconds(30);
  private static final String UNREACHABLE_SFTP = "sftp://localhost:1/in?maximumReconnectAttempts=0";

  private TestJmsBroker broker;
  private String endpointUri;
  private PollErrors pollErrors;
  private CamelRuntime runtime;

  @BeforeEach
  void start() throws Exception {
    broker = new TestJmsBroker();
    endpointUri = broker.endpointUri("jms", QUEUE);
    pollErrors =
        new PollErrors(endpointUri, new RetrySettings(MAX_ATTEMPTS, Duration.ZERO, Duration.ZERO));
    runtime = CamelRuntime.receiving(contextFactory(), pollErrors, endpointUri, endpoint -> {});
    assertThat(runtime.start(RECEIVE_TIMEOUT_MS)).isTrue();
  }

  @AfterEach
  void stop() throws Exception {
    runtime.close();
    broker.close();
  }

  @Test
  void givenQuietQueue_whenBrokerFailsOnceBetweenEmptyReceives_thenFailuresDoNotAddUp()
      throws Exception {
    assertThat(runtime.receive(RECEIVE_TIMEOUT_MS)).isNull();
    assertThat(runtime.receiveAnswered()).isTrue();

    for (int outage = 0; outage < MAX_ATTEMPTS + 1; outage++) {
      int port = broker.openWirePort();
      broker.close();
      receiveUntilFailuresInARow(1);
      assertThat(runtime.receiveAnswered()).isFalse();

      broker = new TestJmsBroker(port);
      receiveUntilFailuresInARow(0);
      assertThat(runtime.receiveAnswered()).isTrue();
    }
  }

  @Test
  void givenBrokerDownMidBatch_whenDraining_thenFailureIsRecordedAndTheBatchEnds()
      throws Exception {
    broker.send(QUEUE, "a");
    Exchange first = runtime.receive(BROKER_TIMEOUT.toMillis());
    assertThat(first.getMessage().getBody(String.class)).isEqualTo("a");
    broker.close();

    long deadline = System.nanoTime() + BROKER_TIMEOUT.toNanos();
    while (pollErrors.consecutiveFailures() == 0 && System.nanoTime() < deadline) {
      assertThat(runtime.receiveNoWait()).isNull();
    }

    assertThat(pollErrors.consecutiveFailures()).isEqualTo(1);
  }

  @Test
  void givenErrorOnTheAckerThread_whenFetchingNext_thenTheFetchFails() {
    NoClassDefFoundError missingJar = new NoClassDefFoundError("a jar is missing");
    List<Exchange> exchanges =
        new AbstractList<>() {
          @Override
          public Exchange get(int index) {
            throw missingJar;
          }

          @Override
          public int size() {
            return 1;
          }
        };

    runtime.ackAsync(exchanges);

    long deadline = System.nanoTime() + BROKER_TIMEOUT.toNanos();
    assertThatThrownBy(
            () -> {
              while (System.nanoTime() < deadline) {
                runtime.checkAcks();
                Thread.sleep(10);
              }
            })
        .isInstanceOf(IOException.class)
        .hasCause(missingJar);
  }

  @Test
  void givenStartUpThatFailsOnce_whenStartingAgain_thenCountedAsAFailedFetchAndRetried()
      throws Exception {
    List<CamelContext> contexts = new ArrayList<>();
    CamelRuntime failingOnce =
        CamelRuntime.receiving(
            contextFactory(),
            pollErrors,
            endpointUri,
            endpoint -> {
              contexts.add(endpoint.getCamelContext());
              if (contexts.size() == 1) {
                throw new IllegalStateException("login failed");
              }
            });
    try {
      assertThat(failingOnce.start(RECEIVE_TIMEOUT_MS)).isFalse();
      assertThat(pollErrors.consecutiveFailures()).isEqualTo(1);
      assertThat(contexts.get(0).isStopped()).as("the context of the failed start").isTrue();

      assertThat(failingOnce.start(RECEIVE_TIMEOUT_MS)).isTrue();
      assertThat(contexts).hasSize(2);
      assertThat(failingOnce.receive(RECEIVE_TIMEOUT_MS)).isNull();
    } finally {
      failingOnce.close();
    }
  }

  @Test
  void givenStartUpThatKeepsFailing_whenAttemptsRunOut_thenTheFetchFails() throws Exception {
    CamelRuntime failing =
        CamelRuntime.receiving(
            contextFactory(),
            pollErrors,
            endpointUri,
            endpoint -> {
              throw new IllegalStateException("login failed");
            });
    try {
      assertThat(failing.start(RECEIVE_TIMEOUT_MS)).isFalse();

      assertThatThrownBy(() -> failing.start(RECEIVE_TIMEOUT_MS))
          .isInstanceOf(IOException.class)
          .hasMessageContaining(MAX_ATTEMPTS + " failed attempts in a row")
          .hasRootCauseMessage("login failed");
    } finally {
      failing.close();
    }
  }

  @Test
  void givenUnrecoverableStartUpFailure_whenStarting_thenFailsWithoutCountingAnAttempt()
      throws Exception {
    List<CamelContext> contexts = new ArrayList<>();
    UnrecoverableSourceException unrecoverable = new UnrecoverableSourceException("never works");
    CamelRuntime failing =
        CamelRuntime.receiving(
            contextFactory(),
            pollErrors,
            endpointUri,
            endpoint -> {
              contexts.add(endpoint.getCamelContext());
              throw unrecoverable;
            });
    try {
      assertThatThrownBy(() -> failing.start(RECEIVE_TIMEOUT_MS)).isSameAs(unrecoverable);
      assertThat(pollErrors.consecutiveFailures()).isZero();
      assertThat(contexts.get(0).isStopped()).as("the context of the failed start").isTrue();
    } finally {
      failing.close();
    }
  }

  @Test
  void givenRetriesOff_whenStartUpFails_thenTheFetchFailsAndTheContextIsClosed() throws Exception {
    List<CamelContext> contexts = new ArrayList<>();
    CamelRuntime failing =
        CamelRuntime.receiving(
            contextFactory(),
            new PollErrors(endpointUri, RetrySettings.OFF),
            endpointUri,
            endpoint -> {
              contexts.add(endpoint.getCamelContext());
              throw new IllegalStateException("login failed");
            });
    try {
      assertThatThrownBy(() -> failing.start(RECEIVE_TIMEOUT_MS))
          .isInstanceOf(IOException.class)
          .hasRootCauseMessage("login failed");
      assertThat(contexts.get(0).isStopped()).as("the context of the failed start").isTrue();
    } finally {
      failing.close();
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, MAX_ATTEMPTS})
  void givenSftpEndpoint_whenStarting_thenConnectFailuresThrowUnlessTheEndpointSaysOtherwise(
      int maxAttempts) throws Exception {
    RetrySettings retry = new RetrySettings(maxAttempts, Duration.ZERO, Duration.ZERO);
    assertThat(throwsOnConnectFailure("sftp://localhost:1/in", retry)).isTrue();
    // The option's name inside another option's value doesn't count as setting it.
    assertThat(
            throwsOnConnectFailure(
                "sftp://localhost:1/in?include=throwExceptionOnConnectFailed", retry))
        .isTrue();
    assertThat(
            throwsOnConnectFailure(
                "sftp://localhost:1/in?throwExceptionOnConnectFailed=false", retry))
        .isFalse();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void givenRetriesOffAndUnreachableSftpServer_whenReceiving_thenTheFetchFails(boolean listing)
      throws Exception {
    PollErrors retriesOff = new PollErrors(UNREACHABLE_SFTP, RetrySettings.OFF);
    try (CamelRuntime sftp =
        listing
            ? CamelRuntime.listing(contextFactory(), retriesOff, UNREACHABLE_SFTP, endpoint -> {})
            : CamelRuntime.receiving(
                contextFactory(), retriesOff, UNREACHABLE_SFTP, endpoint -> {})) {
      assertThat(sftp.start(RECEIVE_TIMEOUT_MS)).isTrue();

      // A listing polls on a thread of its own, so its receives can return before it fails.
      long deadline = System.nanoTime() + BROKER_TIMEOUT.toNanos();
      assertThatThrownBy(
              () -> {
                while (System.nanoTime() < deadline) {
                  assertThat(sftp.receive(RECEIVE_TIMEOUT_MS)).isNull();
                }
              })
          .isInstanceOf(IOException.class)
          .hasMessageStartingWith("Fetch from sftp://localhost:1/in");
    }
  }

  @Test
  void givenListingRuntime_whenAPollFails_thenItCountsAsOneFailedFetch() throws Exception {
    PollErrors errors =
        new PollErrors(
            UNREACHABLE_SFTP, new RetrySettings(MAX_ATTEMPTS, Duration.ZERO, Duration.ZERO));
    try (CamelRuntime sftp =
        CamelRuntime.listing(contextFactory(), errors, UNREACHABLE_SFTP, endpoint -> {})) {
      assertThat(sftp.start(RECEIVE_TIMEOUT_MS)).isTrue();

      long deadline = System.nanoTime() + BROKER_TIMEOUT.toNanos();
      while (errors.consecutiveFailures() == 0 && System.nanoTime() < deadline) {
        assertThat(sftp.receive(RECEIVE_TIMEOUT_MS)).isNull();
      }

      // Recorded by the poll strategy and seen again by the receive, but counted once.
      assertThat(errors.consecutiveFailures()).isEqualTo(1);
      assertThat(sftp.pollUnderWay()).isFalse();
    }
  }

  private boolean throwsOnConnectFailure(String sftpUri, RetrySettings retry) throws Exception {
    AtomicReference<Endpoint> prepared = new AtomicReference<>();
    try (CamelRuntime sftp =
        CamelRuntime.receiving(
            contextFactory(), new PollErrors(sftpUri, retry), sftpUri, prepared::set)) {
      assertThat(sftp.start(RECEIVE_TIMEOUT_MS)).isTrue();
      return ((RemoteFileEndpoint<?>) prepared.get())
          .getConfiguration()
          .isThrowExceptionOnConnectFailed();
    }
  }

  private CamelContextFactory contextFactory() {
    return new CamelContextFactory(getClass().getClassLoader(), new Object(), Map.of());
  }

  /**
   * Receives until that many receives in a row have failed, which a dead broker takes a moment for.
   */
  private void receiveUntilFailuresInARow(int failures) throws IOException {
    long deadline = System.nanoTime() + BROKER_TIMEOUT.toNanos();
    do {
      assertThat(runtime.receive(RECEIVE_TIMEOUT_MS)).isNull();
    } while (pollErrors.consecutiveFailures() != failures && System.nanoTime() < deadline);
    assertThat(pollErrors.consecutiveFailures()).isEqualTo(failures);
  }
}
