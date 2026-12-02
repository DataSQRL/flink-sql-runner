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

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.flinkrunner.connector.duckdb.QueryErrors.QueryRejectedException;
import java.sql.SQLException;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class QueryErrorsTest {

  @Test
  void givenQueryErrors_whenFormatted_thenDuckDbMessagesAreKeptAndOtherExceptionsNamed() {
    assertThat(QueryErrors.format(new CompletionException(new SQLException("Binder Error: x"))))
        .isEqualTo("Binder Error: x");
    assertThat(QueryErrors.format(new QueryRejectedException("too old"))).isEqualTo("too old");
    assertThat(QueryErrors.format(new IllegalStateException("boom")))
        .isEqualTo("IllegalStateException: boom");
    assertThat(QueryErrors.format(new SQLException("e".repeat(5000))))
        .hasSize(QueryErrors.MAX_MESSAGE_LENGTH + 3);
  }

  @Test
  void givenFatalDuckDbErrorOrJvmError_whenClassified_thenLookupFails() {
    var invalidated =
        new SQLException(
            "FATAL Error: Failed: database has been invalidated because of a previous fatal error.");
    assertThat(QueryErrors.isFatalDuckDbError(new CompletionException(invalidated))).isTrue();
    assertThat(QueryErrors.failsLookup(invalidated)).isTrue();
    assertThat(QueryErrors.failsLookup(new OutOfMemoryError("Java heap space"))).isTrue();

    // A query can raise any message it likes, but DuckDB puts the real error type in front of it.
    assertThat(QueryErrors.failsLookup(new SQLException("Invalid Input Error: FATAL Error: x")))
        .isFalse();
    assertThat(QueryErrors.failsLookup(new SQLException("Binder Error: x"))).isFalse();
    assertThat(QueryErrors.failsLookup(new IllegalArgumentException("Cannot convert"))).isFalse();
    assertThat(QueryErrors.failsLookup(new QueryRejectedException("timed out"))).isFalse();
  }

  @Test
  void givenMultiLineQuery_whenFormattedForLog_thenItIsOnOneLine() {
    assertThat(QueryErrors.forLog("SELECT 1\n  FROM t")).isEqualTo("SELECT 1 FROM t");
  }
}
