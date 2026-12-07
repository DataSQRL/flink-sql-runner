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
import static org.assertj.core.api.Assertions.fail;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Runs the consumer against an embedded broker, which holds a message until it is committed. */
class TransactedJmsConsumerTest {

  private static final String QUEUE = "shipments";
  private static final long RECEIVE_TIMEOUT_MS = 2_000;
  private static final int MAX_COMMIT_FAILURES = 2;

  private TestJmsBroker broker;
  private int port;
  private DefaultCamelContext camel;
  private TransactedJmsConsumer consumer;

  @BeforeEach
  void start() throws Exception {
    broker = new TestJmsBroker();
    camel = new DefaultCamelContext();
    camel.start();
    consumer =
        new TransactedJmsConsumer(
            camel.getEndpoint(broker.endpointUri("jms", QUEUE)), MAX_COMMIT_FAILURES);
  }

  @AfterEach
  void stop() throws Exception {
    consumer.close();
    camel.close();
    broker.close();
  }

  @Test
  void givenReceivedMessages_whenAllAreAcknowledged_thenTheyAreCommitted() throws Exception {
    broker.send(QUEUE, "a", "b", "c");
    assertThat(receive(3)).containsExactly("a", "b", "c");

    consumer.acknowledged(3);

    assertThat(broker.depth(QUEUE)).isZero();
  }

  @Test
  void givenReceivedMessages_whenOneIsUnacknowledged_thenNothingIsCommitted() throws Exception {
    broker.send(QUEUE, "a", "b", "c");
    receive(3);

    // The third message is still on its way to a checkpoint, and a commit would take it too.
    consumer.acknowledged(2);
    consumer.close();

    assertThat(broker.depth(QUEUE)).isEqualTo(3);
  }

  @Test
  void givenReceivedMessage_whenACheckpointStarts_thenPausedUntilTheCommit() throws Exception {
    broker.send(QUEUE, "a");
    receive(1);
    assertThat(consumer.paused()).isFalse();

    consumer.checkpointStarted();
    assertThat(consumer.paused()).isTrue();

    consumer.acknowledged(1);
    assertThat(consumer.paused()).isFalse();
  }

  @Test
  void givenNothingToCommit_whenACheckpointStarts_thenReceivingContinues() {
    consumer.checkpointStarted();

    assertThat(consumer.paused()).isFalse();
  }

  @Test
  void givenRestartedBroker_whenReceivingAfterAFailedReceive_thenReconnects() throws Exception {
    broker.send(QUEUE, "a");
    receive(1);
    int port = broker.openWirePort();
    broker.close();

    broker = new TestJmsBroker(port);
    broker.send(QUEUE, "b");

    assertThat(awaitBody()).isEqualTo("b");
  }

  @Test
  void givenClosedBroker_whenTheCommitFails_thenTheConsumerSurvives() throws Exception {
    broker.send(QUEUE, "a");
    receive(1);
    broker.close();

    // Throwing here would take down the thread that acknowledges, and the task manager with it.
    consumer.acknowledged(1);

    assertThat(consumer.paused()).isFalse();
  }

  @Test
  void givenCommitsThatKeepFailing_whenTheLimitIsReached_thenAcknowledgingFails() throws Exception {
    failACommit();
    restartBroker();
    broker.send(QUEUE, "b");
    assertThat(awaitBody()).isEqualTo("b");
    broker.close();

    assertThatThrownBy(() -> consumer.acknowledged(1))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(MAX_COMMIT_FAILURES + " times in a row");
  }

  @Test
  void givenFailedCommit_whenTheNextCommitSucceeds_thenFailuresInARowStartAgain() throws Exception {
    failACommit();
    restartBroker();
    broker.send(QUEUE, "b");
    assertThat(awaitBody()).isEqualTo("b");
    consumer.acknowledged(1);
    assertThat(broker.depth(QUEUE)).isZero();

    broker.send(QUEUE, "c");
    assertThat(awaitBody()).isEqualTo("c");
    broker.close();

    consumer.acknowledged(1);
  }

  @Test
  void givenTopicEndpoint_whenCreatingTheConsumer_thenRejected() throws Exception {
    String topicUri = broker.endpointUri("jms", QUEUE).replace(":queue:", ":topic:");

    assertThatThrownBy(
            () -> new TransactedJmsConsumer(camel.getEndpoint(topicUri), MAX_COMMIT_FAILURES))
        .isInstanceOf(IllegalArgumentException.class);
  }

  /** Receives a message and loses the broker before its commit. */
  private void failACommit() throws Exception {
    broker.send(QUEUE, "a");
    receive(1);
    port = broker.openWirePort();
    broker.close();
    consumer.acknowledged(1);
  }

  private void restartBroker() throws Exception {
    broker = new TestJmsBroker(port);
  }

  private List<String> receive(int count) {
    List<String> bodies = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      bodies.add(consumer.receive(RECEIVE_TIMEOUT_MS).getMessage().getBody(String.class));
    }
    return bodies;
  }

  /** The next message, receiving again for as long as the consumer finds its connection dead. */
  private String awaitBody() {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (System.nanoTime() < deadline) {
      try {
        Exchange exchange = consumer.receive(RECEIVE_TIMEOUT_MS);
        if (exchange != null) {
          return exchange.getMessage().getBody(String.class);
        }
      } catch (IllegalStateException connectionLost) {
        // The next receive connects again.
      }
    }
    return fail("nothing received after the broker came back");
  }
}
