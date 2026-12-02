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
package com.datasqrl.flinkrunner.connector.duckdb;

import java.sql.SQLException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.apache.flink.annotation.VisibleForTesting;

/** Classifies and formats errors of DuckDB queries. */
final class QueryErrors {

  @VisibleForTesting static final int MAX_MESSAGE_LENGTH = 1000;
  private static final int MAX_LOGGED_QUERY_LENGTH = 500;

  private QueryErrors() {}

  /** Strips the wrappers that futures put around the error a query failed with. */
  static Throwable unwrap(Throwable error) {
    var current = error;
    while ((current instanceof CompletionException || current instanceof ExecutionException)
        && current.getCause() != null) {
      current = current.getCause();
    }
    return current;
  }

  /**
   * Whether a lookup has to fail even when its table reports failed queries as rows. After a fatal
   * error DuckDB runs no more queries on the database, and an {@link Error} is the JVM's problem,
   * not the query's.
   */
  static boolean failsLookup(Throwable error) {
    return unwrap(error) instanceof Error || isFatalDuckDbError(error);
  }

  /** A fatal error of DuckDB, after which it refuses every query until the database is reopened. */
  static boolean isFatalDuckDbError(Throwable error) {
    var cause = unwrap(error);
    return cause instanceof SQLException
        && cause.getMessage() != null
        && cause.getMessage().startsWith("FATAL Error");
  }

  /** The message reported in the execution row of a failed query. */
  static String format(Throwable error) {
    var cause = unwrap(error);
    String message;
    if (cause instanceof SQLException || cause instanceof QueryRejectedException) {
      message = String.valueOf(cause.getMessage());
    } else {
      message = cause.getClass().getSimpleName() + ": " + cause.getMessage();
    }
    return truncate(message, MAX_MESSAGE_LENGTH);
  }

  /** A single-line, shortened form of a query for log messages. */
  static String forLog(String query) {
    return truncate(query.replaceAll("\\s+", " ").trim(), MAX_LOGGED_QUERY_LENGTH);
  }

  private static String truncate(String value, int maxLength) {
    return value.length() <= maxLength ? value : value.substring(0, maxLength) + "...";
  }

  /**
   * A query that the connector or its extension refused or stopped; DuckDB did not fail it. It has
   * no stack trace, which would keep the classes on the creating thread's stack, possibly the
   * job's, loaded for as long as a stuck lookup holds the exception.
   */
  static final class QueryRejectedException extends Exception {
    QueryRejectedException(String message) {
      super(message, null, false, false);
    }
  }

  /**
   * What a lookup that is still queued or running ends with when its database closes. It has no
   * stack trace, for the reason {@link QueryRejectedException} has none.
   */
  static final class DatabaseClosedException extends Exception {
    DatabaseClosedException() {
      super("The DuckDB database is closed", null, false, false);
    }
  }
}
