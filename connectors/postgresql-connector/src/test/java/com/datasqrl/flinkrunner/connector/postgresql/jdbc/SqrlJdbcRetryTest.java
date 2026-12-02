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
package com.datasqrl.flinkrunner.connector.postgresql.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.time.Duration;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SqrlJdbcRetryTest {

  @ParameterizedTest
  @ValueSource(strings = {"08001", "08006", "25006", "40001", "40P01", "53300", "57P01", "57P03"})
  void givenTransientSqlState_thenIsTransient(String sqlState) {
    assertThat(SqrlJdbcRetry.isTransient(new SQLException("x", sqlState))).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"23505", "42P01", "22001", "57P04"})
  void givenPermanentSqlState_thenIsNotTransient(String sqlState) {
    assertThat(SqrlJdbcRetry.isTransient(new SQLException("x", sqlState))).isFalse();
  }

  @Test
  void givenBatchFailureWrappingConnectionLoss_thenIsTransient() {
    var batch = new BatchUpdateException("Batch entry 0 was aborted", "42601", new int[0]);
    batch.setNextException(new SQLException("terminating connection", "57P01"));

    assertThat(SqrlJdbcRetry.isTransient(batch)).isTrue();
    assertThat(SqrlJdbcRetry.isConnectionLost(batch)).isTrue();
  }

  @Test
  void givenDeadlock_thenConnectionIsNotLost() {
    assertThat(SqrlJdbcRetry.isConnectionLost(new SQLException("x", "40P01"))).isFalse();
  }

  @Test
  void givenPermanentError_thenRetriedMaxRetriesTimes() {
    var retry = new SqrlJdbcRetry(2, Duration.ofMinutes(5));
    var error = new SQLException("x", "23505");

    assertThat(retry.allowsRetryAfter(error)).isTrue();
    assertThat(retry.allowsRetryAfter(error)).isTrue();
    assertThat(retry.allowsRetryAfter(error)).isFalse();
  }

  @Test
  void givenTransientError_thenRetriedPastMaxRetriesUntilTimeout() {
    var retry = new SqrlJdbcRetry(0, Duration.ofMinutes(5));
    var error = new SQLException("x", "08006");

    for (var i = 0; i < 50; i++) {
      assertThat(retry.allowsRetryAfter(error)).isTrue();
    }
    assertThat(new SqrlJdbcRetry(0, Duration.ZERO).allowsRetryAfter(error)).isFalse();
  }

  @Test
  void givenRepeatedFailures_thenBackoffDoublesUpToCap() {
    var retry = new SqrlJdbcRetry(0, Duration.ofMinutes(5));
    var error = new SQLException("x", "08006");

    var backoffs =
        IntStream.range(0, 6)
            .mapToObj(
                i -> {
                  retry.allowsRetryAfter(error);
                  return retry.nextBackoff().toSeconds();
                })
            .toList();

    assertThat(backoffs).containsExactly(1L, 2L, 4L, 8L, 15L, 15L);
  }
}
