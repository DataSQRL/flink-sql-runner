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

import com.datasqrl.flinkrunner.connector.duckdb.InitStatements.InitStatement;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class InitStatementsTest {

  // As InitStatements.sessionSettings reads them from DuckDB, in lower case.
  private static final Set<String> SESSION_SETTINGS =
      Set.of("search_path", "streaming_buffer_size");

  @Test
  void givenSettingsAndInitSql_whenStatementsAreBuilt_thenTheyAreInOrder() {
    var config =
        TestDuckDbConfig.of(
            Map.of(
                "memory_limit", "2GB",
                "extension_directories", "[/ext, /more]",
                "search_path", "c.db",
                "Streaming_Buffer_Size", "1MB",
                "s3_url_style", "path"),
            "ATTACH 'x' AS c (TYPE iceberg)");

    assertThat(InitStatements.forDatabase(config, "/env-ext", SESSION_SETTINGS))
        .extracting(InitStatement::sql)
        .containsExactly(
            "SET GLOBAL extension_directories = '[/ext, /more]'",
            "SET GLOBAL TimeZone = 'UTC'",
            "SET GLOBAL memory_limit = '2GB'",
            "SET GLOBAL preserve_insertion_order = 'false'",
            "SET GLOBAL s3_url_style = 'path'");
    // An extension opens its session here, so init SQL can use the secret it creates.
    assertThat(InitStatements.initSql(config))
        .extracting(InitStatement::sql)
        .containsExactly("ATTACH 'x' AS c (TYPE iceberg)");
    assertThat(InitStatements.initSql(TestDuckDbConfig.withSettings(Map.of()))).isEmpty();
    // What DuckDB keeps per connection is set on every connection, after the init SQL.
    assertThat(InitStatements.forConnection(config, SESSION_SETTINGS))
        .extracting(InitStatement::sql)
        .containsExactly("SET Streaming_Buffer_Size = '1MB'", "SET search_path = 'c.db'");
  }

  @Test
  void givenNoSessionSettings_whenConnectionStatementsAreBuilt_thenThereAreNone() {
    var config = TestDuckDbConfig.withSettings(Map.of("memory_limit", "2GB"));
    assertThat(InitStatements.forConnection(config, SESSION_SETTINGS)).isEmpty();
  }

  @Test
  void givenDefaultExtensionDirectory_whenStatementsAreBuilt_thenItIsSetAndAutoinstallIsOff() {
    assertThat(
            InitStatements.forDatabase(
                TestDuckDbConfig.defaults(), "/opt/duckdb/extensions", SESSION_SETTINGS))
        .extracting(InitStatement::sql)
        .containsExactly(
            "SET GLOBAL extension_directories = ['/opt/duckdb/extensions']",
            "SET GLOBAL TimeZone = 'UTC'",
            "SET GLOBAL autoinstall_known_extensions = 'false'",
            "SET GLOBAL preserve_insertion_order = 'false'");
    assertThat(InitStatements.forDatabase(TestDuckDbConfig.defaults(), " ", SESSION_SETTINGS))
        .extracting(InitStatement::sql)
        .containsExactly(
            "SET GLOBAL TimeZone = 'UTC'", "SET GLOBAL preserve_insertion_order = 'false'");
  }

  @Test
  void givenSettingValues_whenStatementsAreBuilt_thenValuesAreQuoted() {
    var config =
        TestDuckDbConfig.withSettings(
            Map.of("temp_directory", "/tmp/it's", "preserve_insertion_order", "true"));
    assertThat(InitStatements.forDatabase(config, null, SESSION_SETTINGS))
        .extracting(InitStatement::sql)
        .containsExactly(
            "SET GLOBAL TimeZone = 'UTC'",
            "SET GLOBAL preserve_insertion_order = 'true'",
            "SET GLOBAL temp_directory = '/tmp/it''s'");
  }

  @Test
  void givenTableSettingsInAnyCase_whenStatementsAreBuilt_thenTheyReplaceTheDefaults() {
    assertThat(
            InitStatements.forDatabase(
                TestDuckDbConfig.withSettings(Map.of("timezone", "Europe/Budapest")),
                null,
                SESSION_SETTINGS))
        .extracting(InitStatement::sql)
        .containsExactly(
            "SET GLOBAL preserve_insertion_order = 'false'",
            "SET GLOBAL timezone = 'Europe/Budapest'");
    assertThat(
            InitStatements.forDatabase(
                TestDuckDbConfig.withSettings(Map.of("PRESERVE_INSERTION_ORDER", "true")),
                null,
                SESSION_SETTINGS))
        .extracting(InitStatement::sql)
        .containsExactly(
            "SET GLOBAL PRESERVE_INSERTION_ORDER = 'true'", "SET GLOBAL TimeZone = 'UTC'");
  }
}
