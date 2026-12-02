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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;

class DuckDbConfigTest {

  @Test
  void givenInvalidValues_whenConfigIsCreated_thenRejected() {
    assertThatThrownBy(() -> TestDuckDbConfig.withSettings(Map.of("threads; DROP", "1")))
        .hasMessageContaining("Invalid DuckDB setting name");
    assertThatThrownBy(() -> new DuckDbConfig("default", Map.of(), null, 0, Map.of()))
        .hasMessageContaining("query.max-concurrent");
    assertThatThrownBy(() -> new DuckDbConfig(" ", Map.of(), null, 2, Map.of()))
        .hasMessageContaining("database must not be empty");
  }

  @Test
  void givenTwoConfigs_whenCompared_thenDifferingOptionsAreNamed() {
    var config =
        new DuckDbConfig(
            "default",
            Map.of("threads", "4", "memory_limit", "1GB"),
            "SELECT 1",
            2,
            Map.of(
                "profiling.enabled", "true",
                "aws.credential-chain", "true",
                "aws.region", "us-east-1"));
    var other =
        new DuckDbConfig(
            "other",
            Map.of("threads", "8", "memory_limit", "1GB"),
            null,
            1,
            Map.of(
                "query.cancel-memory-percent", "80",
                "aws.credential-chain", "true",
                "aws.region", "eu-west-1",
                "aws.s3-endpoint", "http://minio:9000"));

    assertThat(config.differingOptions(other))
        .containsExactly(
            "aws.region",
            "aws.s3-endpoint",
            "duckdb.threads",
            "init-sql",
            "profiling.enabled",
            "query.cancel-memory-percent",
            "query.max-concurrent");
    assertThat(config.differingOptions(TestDuckDbConfig.defaults()))
        .contains("aws.credential-chain", "duckdb.memory_limit");
    // A table that spells out the default of an enterprise option asks for the same database.
    assertThat(
            TestDuckDbConfig.defaults()
                .differingOptions(
                    new DuckDbConfig(
                        "default",
                        Map.of(),
                        null,
                        2,
                        Map.of(
                            "aws.credential-chain", "false",
                            "profiling.enabled", "false",
                            "profiling.directory", "/tmp",
                            "query.cancel-memory-percent", "0"))))
        .isEmpty();
    // The name is not an option of the database.
    assertThat(
            config.differingOptions(
                new DuckDbConfig(
                    "other",
                    config.settings(),
                    config.initSql(),
                    config.maxConcurrentQueries(),
                    config.enterpriseOptions())))
        .isEmpty();
  }
}
