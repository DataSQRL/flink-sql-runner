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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datasqrl.flinkrunner.camel.Bind;
import com.datasqrl.flinkrunner.connector.camel.source.CamelContextFactory;
import com.datasqrl.flinkrunner.connector.camel.source.CamelRuntime;
import com.datasqrl.flinkrunner.connector.camel.source.PollErrors;
import com.datasqrl.flinkrunner.connector.camel.source.RetrySettings;
import com.datasqrl.flinkrunner.connector.camel.source.UnrecoverableSourceException;
import com.datasqrl.flinkrunner.connector.camel.source.ack.CamelAckSource.UnverifiedComponent;
import java.time.Duration;
import java.util.Map;
import org.apache.camel.Component;
import org.apache.camel.Endpoint;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.ScheduledPollEndpoint;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CamelAckSourceTest {

  private static final Duration FETCH_TIMEOUT = Duration.ofMillis(200);
  private static final long UNSET = -1;

  @Test
  void givenScheduledPollEndpoint_whenPreparing_thenItsDelaysAreCutToTheFetchTimeout()
      throws Exception {
    try (DefaultCamelContext camel = new DefaultCamelContext()) {
      ScheduledPollEndpoint endpoint = camel.getEndpoint("file:inbox", ScheduledPollEndpoint.class);

      CamelAckSource.prepare(endpoint, FETCH_TIMEOUT, UnverifiedComponent.FAIL);

      assertThat(endpoint.getDelay()).isEqualTo(FETCH_TIMEOUT.toMillis());
      assertThat(endpoint.getInitialDelay()).isEqualTo(FETCH_TIMEOUT.toMillis());
    }
  }

  @Test
  void givenEndpointThatSetsItsDelays_whenPreparing_thenTheyAreKept() throws Exception {
    try (DefaultCamelContext camel = new DefaultCamelContext()) {
      ScheduledPollEndpoint endpoint =
          camel.getEndpoint("file:inbox?delay=3000&initialDelay=2000", ScheduledPollEndpoint.class);

      CamelAckSource.prepare(endpoint, FETCH_TIMEOUT, UnverifiedComponent.FAIL);

      assertThat(endpoint.getDelay()).isEqualTo(3000);
      assertThat(endpoint.getInitialDelay()).isEqualTo(2000);
    }
  }

  @Test
  void givenDelaysBelowTheFetchTimeout_whenPreparing_thenTheyAreKept() throws Exception {
    try (DefaultCamelContext camel = new DefaultCamelContext()) {
      ScheduledPollEndpoint endpoint = camel.getEndpoint("file:inbox", ScheduledPollEndpoint.class);

      CamelAckSource.prepare(endpoint, Duration.ofSeconds(30), UnverifiedComponent.FAIL);

      assertThat(endpoint.getDelay()).isEqualTo(UNSET);
      assertThat(endpoint.getInitialDelay()).isEqualTo(UNSET);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"file", "ftp", "ftps", "sftp", "jms", "activemq", "activemq6", "amqp"})
  void givenFileOrJmsComponent_whenCheckingItsCommit_thenVerified(String component) {
    assertThat(CamelAckSource.isVerified(component)).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"aws2-sqs", "google-pubsub", "spring-rabbitmq", "timer", "mq"})
  void givenAnyOtherComponent_whenCheckingItsCommit_thenNotVerified(String component) {
    assertThat(CamelAckSource.isVerified(component)).isFalse();
  }

  @Test
  void givenUnverifiedComponent_whenPreparing_thenRejectedUnlessAllowed() throws Exception {
    try (DefaultCamelContext camel = new DefaultCamelContext()) {
      Endpoint endpoint = camel.getEndpoint("timer:tick");

      assertThatThrownBy(
              () -> CamelAckSource.prepare(endpoint, FETCH_TIMEOUT, UnverifiedComponent.FAIL))
          .isInstanceOf(UnrecoverableSourceException.class)
          .hasMessageContaining("Camel component 'timer'")
          .hasMessageContaining("not verified");

      CamelAckSource.prepare(endpoint, FETCH_TIMEOUT, UnverifiedComponent.ALLOW);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1})
  void givenNoEmptyPolls_whenMakingTheSourceBounded_thenRejected(int emptyPolls) {
    CamelAckSource.Builder<String, String> builder =
        CamelAckSource.builder(new BodyAckSource("file:inbox", body -> body));

    assertThatThrownBy(() -> builder.stopAfterEmptyPolls(emptyPolls))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("stopAfterEmptyPolls must be positive, got " + emptyPolls);
  }

  @Test
  void givenComponentThatPollsRarely_whenReceiving_thenTheReceiveReturnsWithinTheFetchTimeout()
      throws Exception {
    String endpointUri = "idle:inbox";
    try (CamelRuntime runtime =
        CamelRuntime.receiving(
            new CamelContextFactory(getClass().getClassLoader(), new IdleSource(), Map.of()),
            new PollErrors(endpointUri, RetrySettings.OFF),
            endpointUri,
            endpoint ->
                CamelAckSource.prepare(endpoint, FETCH_TIMEOUT, UnverifiedComponent.ALLOW))) {
      assertThat(runtime.start(FETCH_TIMEOUT.toMillis())).isTrue();

      long before = System.nanoTime();
      assertThat(runtime.receive(FETCH_TIMEOUT.toMillis())).isNull();
      assertThat(runtime.receiveNoWait()).isNull();
      long tookMs = (System.nanoTime() - before) / 1_000_000;

      assertThat(tookMs)
          .as("a receive and a no-wait receive, each of which waits the consumer's delay")
          .isLessThan(IdlePollComponent.DEFAULT_DELAY_MS / 2);
    }
  }

  /** Binds the idle poll component under the scheme its endpoint uses. */
  public static final class IdleSource {

    @Bind("idle")
    public Component idle() {
      return new IdlePollComponent();
    }
  }
}
