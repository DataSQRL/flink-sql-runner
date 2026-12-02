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

import org.junit.jupiter.api.Test;

class SqrlPostgresUrlTest {

  private static final String DEFAULTS =
      "targetServerType=primary&tcpKeepAlive=true&connectTimeout=10&socketTimeout=900";

  @Test
  void givenUrlWithoutParams_thenDefaultsAreAppended() {
    assertThat(SqrlPostgresUrl.withSinkDefaults("jdbc:postgresql://db-rw:5432/datasqrl"))
        .isEqualTo("jdbc:postgresql://db-rw:5432/datasqrl?" + DEFAULTS);
  }

  @Test
  void givenUrlWithOtherParams_thenDefaultsAreAddedAfterThem() {
    assertThat(SqrlPostgresUrl.withSinkDefaults("jdbc:postgresql://db/x?sslmode=require"))
        .isEqualTo("jdbc:postgresql://db/x?sslmode=require&" + DEFAULTS);
  }

  @Test
  void givenUrlOverridingADefault_thenItsValueIsKept() {
    assertThat(
            SqrlPostgresUrl.withSinkDefaults(
                "jdbc:postgresql://db/x?socketTimeout=0&targetServerType=any"))
        .isEqualTo(
            "jdbc:postgresql://db/x?socketTimeout=0&targetServerType=any"
                + "&tcpKeepAlive=true&connectTimeout=10");
  }

  @Test
  void givenUrlEndingWithQuestionMark_thenNoExtraSeparator() {
    assertThat(SqrlPostgresUrl.withSinkDefaults("jdbc:postgresql://db/x?"))
        .isEqualTo("jdbc:postgresql://db/x?" + DEFAULTS);
  }

  @Test
  void givenNonPostgresUrl_thenUnchanged() {
    assertThat(SqrlPostgresUrl.withSinkDefaults("jdbc:mysql://db/x"))
        .isEqualTo("jdbc:mysql://db/x");
  }
}
