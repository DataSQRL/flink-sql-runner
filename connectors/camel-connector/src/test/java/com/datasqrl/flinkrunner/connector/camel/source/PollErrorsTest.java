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
import org.apache.camel.RuntimeCamelException;
import org.junit.jupiter.api.Test;

class PollErrorsTest {

  @Test
  void givenMaxAttempts_whenPollsKeepFailing_thenGivesUpAndSuccessResetsCount() throws Exception {
    PollErrors errors =
        new PollErrors(
            "sftp://u@h/in?password=secret", new RetrySettings(3, Duration.ZERO, Duration.ZERO));
    IllegalStateException cause = new IllegalStateException("login failed");

    // Camel must not retry within the poll; the backoff decides when the next attempt is.
    assertThat(errors.rollback(null, null, 0, cause)).isFalse();
    errors.failed(cause);
    errors.checkAttempts();

    // A successful poll, even an empty one, starts the count again.
    errors.commit(null, null, 0);
    assertThat(errors.consecutiveFailures()).isZero();

    errors.failed(cause);
    errors.failed(cause);
    errors.checkAttempts();
    errors.failed(cause);
    assertThatThrownBy(errors::checkAttempts)
        .isInstanceOf(IOException.class)
        .hasCauseReference(cause)
        .hasMessageContaining("after 3 failed attempts")
        .as("password leaked")
        .hasMessageNotContaining("secret");
  }

  @Test
  void givenRetryDelays_whenAPollFails_thenPollsBackOffUntilSuccess() {
    PollErrors errors =
        new PollErrors(
            "file:/in", new RetrySettings(100, Duration.ofSeconds(10), Duration.ofSeconds(25)));
    assertThat(errors.begin(null, null)).isTrue();

    errors.failed(new RuntimeException());
    assertThat(errors.begin(null, null)).as("polls are skipped while backing off").isFalse();
    assertThat(errors.attemptAllowed()).isFalse();

    errors.succeeded();
    assertThat(errors.begin(null, null)).isTrue();
  }

  @Test
  void givenRetriesOff_whenAFetchFails_thenTheFirstFailureFailsTheFetch() throws Exception {
    PollErrors errors = new PollErrors("file:/in", RetrySettings.OFF);
    errors.checkAttempts();
    IllegalStateException cause = new IllegalStateException("broker down");

    errors.failed(cause);

    assertThat(errors.attemptAllowed()).as("no backoff without retries").isTrue();
    assertThatThrownBy(errors::checkAttempts)
        .isInstanceOf(IOException.class)
        .hasMessage("Fetch from file:/in failed")
        .hasCause(cause);
  }

  @Test
  void givenFailedPoll_whenTheFailureIsRethrown_thenItIsCountedOnce() {
    PollErrors errors =
        new PollErrors("file:/in", new RetrySettings(10, Duration.ZERO, Duration.ZERO));
    Exception cause = new Exception("directory does not exist");
    errors.rollback(null, null, 0, cause);
    // File endpoints poll on the receiving thread and rethrow the failure, wrapped.
    errors.receiveFailed(RuntimeCamelException.wrapRuntimeCamelException(cause));
    assertThat(errors.consecutiveFailures()).isEqualTo(1);

    errors.receiveFailed(new IllegalStateException("broker down"));
    assertThat(errors.consecutiveFailures()).isEqualTo(2);
  }
}
