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

import java.time.Duration;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;

class DuckDbQueryTableFactoryTest {

  @Test
  void givenEnterpriseOptions_whenSplit_thenDatabaseAndQueryOptionsAreSeparate() {
    var table =
        Configuration.fromMap(
            Map.of(
                "query.timeout", "300 s",
                "query.cancel-memory-percent", "85",
                "profiling.enabled", "true",
                "query.max-rows", "5",
                "duckdb.threads", "4"));

    var forDatabase = DuckDbQueryTableFactory.databaseEnterpriseOptions(table);
    var forQueries = DuckDbQueryTableFactory.queryEnterpriseOptions(table);

    // Not the connector's own options, and not the defaults of options the table leaves out.
    assertThat(forDatabase).containsOnlyKeys("query.cancel-memory-percent", "profiling.enabled");
    assertThat(forQueries).containsOnlyKeys("query.timeout");
    // What an extension reads from them.
    var database = Configuration.fromMap(forDatabase);
    assertThat(database.get(DuckDbQueryTableFactory.QUERY_CANCEL_MEMORY_PERCENT)).isEqualTo(85);
    assertThat(database.get(DuckDbQueryTableFactory.PROFILING_ENABLED)).isTrue();
    assertThat(database.get(DuckDbQueryTableFactory.PROFILING_DIRECTORY)).isEqualTo("/tmp");
    var query = Configuration.fromMap(forQueries);
    assertThat(query.get(DuckDbQueryTableFactory.QUERY_TIMEOUT)).isEqualTo(Duration.ofMinutes(5));
    assertThat(query.get(DuckDbQueryTableFactory.QUERY_MAX_AGE)).isEqualTo(Duration.ZERO);
  }

  @Test
  void givenEqualValuesInDifferentSpellings_whenRead_thenOptionsAreEqual() {
    var minutes = Configuration.fromMap(Map.of("query.timeout", "5 min", "query.max-age", "2 h"));
    var seconds =
        Configuration.fromMap(Map.of("query.timeout", "300 s", "query.max-age", "120 min"));

    assertThat(DuckDbQueryTableFactory.queryEnterpriseOptions(minutes))
        .isEqualTo(DuckDbQueryTableFactory.queryEnterpriseOptions(seconds));
    // Tables that spell a database option differently still share the database.
    assertThat(
            DuckDbQueryTableFactory.databaseEnterpriseOptions(
                Configuration.fromMap(Map.of("profiling.enabled", "TRUE"))))
        .isEqualTo(
            DuckDbQueryTableFactory.databaseEnterpriseOptions(
                Configuration.fromMap(Map.of("profiling.enabled", "true"))));
  }

  @Test
  void givenAwsOptions_whenSplit_thenTheyAreDatabaseEnterpriseOptions() {
    var table =
        Configuration.fromMap(
            Map.of(
                "aws.credential-chain", "true",
                "aws.region", "eu-west-1",
                "aws.s3-endpoint", "http://minio:9000"));

    assertThat(DuckDbQueryTableFactory.databaseEnterpriseOptions(table))
        .containsOnlyKeys("aws.credential-chain", "aws.region", "aws.s3-endpoint");
    assertThat(DuckDbQueryTableFactory.queryEnterpriseOptions(table)).isEmpty();
    // Options without a default have none to compare with.
    assertThat(DuckDbQueryTableFactory.databaseEnterpriseDefaults())
        .containsEntry("aws.credential-chain", "false")
        .doesNotContainKeys("aws.region", "aws.s3-endpoint");
  }

  @Test
  void givenTableWithoutEnterpriseOptions_whenSplit_thenThereAreNone() {
    var table = Configuration.fromMap(Map.of("query.max-rows", "5", "init-sql", "SELECT 1"));

    assertThat(DuckDbQueryTableFactory.databaseEnterpriseOptions(table)).isEmpty();
    assertThat(DuckDbQueryTableFactory.queryEnterpriseOptions(table)).isEmpty();
  }
}
