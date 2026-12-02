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

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Retry budget for a single flush: any error is retried {@code maxRetries} times, transient errors
 * keep being retried until the timeout elapses.
 */
class SqrlJdbcRetry {

  static final Duration INITIAL_BACKOFF = Duration.ofSeconds(1);
  static final Duration MAX_BACKOFF = Duration.ofSeconds(15);

  private static final Set<String> TRANSIENT_SQL_STATES =
      Set.of(
          "25006", // read_only_sql_transaction: still connected to a demoted primary
          "40001", // serialization_failure
          "40P01", // deadlock_detected
          "53300", // too_many_connections
          "57P01", // admin_shutdown
          "57P02", // crash_shutdown
          "57P03", // cannot_connect_now
          "57P05"); // idle_session_timeout

  private final int maxRetries;
  private final long deadlineNanos;
  private int attempts;

  SqrlJdbcRetry(int maxRetries, Duration timeout) {
    this.maxRetries = maxRetries;
    this.deadlineNanos = System.nanoTime() + timeout.toNanos();
  }

  boolean allowsRetryAfter(SQLException e) {
    attempts++;
    return attempts <= maxRetries || isTransient(e) && remainingNanos() > 0;
  }

  Duration nextBackoff() {
    var exponential = INITIAL_BACKOFF.multipliedBy(1L << Math.min(attempts - 1, 4));
    var backoff = exponential.compareTo(MAX_BACKOFF) > 0 ? MAX_BACKOFF : exponential;
    var remaining = remainingNanos();
    return remaining > 0 && remaining < backoff.toNanos() ? Duration.ofNanos(remaining) : backoff;
  }

  int attempts() {
    return attempts;
  }

  private long remainingNanos() {
    return deadlineNanos - System.nanoTime();
  }

  static boolean isTransient(SQLException e) {
    return causalChain(e).stream().anyMatch(SqrlJdbcRetry::isTransientCause);
  }

  static boolean isConnectionLost(SQLException e) {
    return causalChain(e).stream()
        .anyMatch(
            t ->
                t instanceof SQLRecoverableException
                    || t instanceof SQLException s
                        && s.getSQLState() != null
                        && (s.getSQLState().startsWith("08") || s.getSQLState().startsWith("57P")));
  }

  private static boolean isTransientCause(Throwable t) {
    if (t instanceof SQLTransientException || t instanceof SQLRecoverableException) {
      return true;
    }
    if (t instanceof SQLException s && s.getSQLState() != null) {
      return s.getSQLState().startsWith("08") || TRANSIENT_SQL_STATES.contains(s.getSQLState());
    }
    return false;
  }

  private static Set<Throwable> causalChain(SQLException e) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    var pending = new ArrayDeque<Throwable>();
    pending.add(e);
    while (!pending.isEmpty()) {
      var t = pending.poll();
      if (!seen.add(t)) {
        continue;
      }
      if (t.getCause() != null) {
        pending.add(t.getCause());
      }
      if (t instanceof SQLException s && s.getNextException() != null) {
        pending.add(s.getNextException());
      }
    }
    return seen;
  }
}
