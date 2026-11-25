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

import java.io.Serial;
import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * The name of an embedded DuckDB database and the table options that shape it.
 *
 * @param database the name of the database, from the {@code database} option
 * @param settings DuckDB settings, by name
 * @param initSql statements run once after the settings and after an extension opened its session
 * @param maxConcurrentQueries number of queries that run at once; the rest wait in a queue
 * @param enterpriseOptions the enterprise options of the table that apply to its database, by key
 */
record DuckDbConfig(
    String database,
    Map<String, String> settings,
    @Nullable String initSql,
    int maxConcurrentQueries,
    Map<String, String> enterpriseOptions)
    implements Serializable {

  @Serial private static final long serialVersionUID = 1L;

  private static final Pattern SETTING_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

  DuckDbConfig {
    if (database == null || database.isBlank()) {
      throw new IllegalArgumentException("database must not be empty");
    }
    settings = Map.copyOf(Objects.requireNonNull(settings, "settings"));
    enterpriseOptions = Map.copyOf(Objects.requireNonNull(enterpriseOptions, "enterpriseOptions"));
    for (var name : settings.keySet()) {
      if (!SETTING_NAME.matcher(name).matches()) {
        throw new IllegalArgumentException("Invalid DuckDB setting name: '" + name + "'");
      }
    }
    if (maxConcurrentQueries < 1) {
      throw new IllegalArgumentException("query.max-concurrent must be at least 1");
    }
  }

  /**
   * The keys of the table options in which this config differs from another one, sorted. Empty when
   * both shape the same database. The name does not count.
   */
  List<String> differingOptions(DuckDbConfig other) {
    var mine = tableOptions();
    var theirs = other.tableOptions();
    var keys = new TreeSet<>(mine.keySet());
    keys.addAll(theirs.keySet());
    keys.removeIf(key -> Objects.equals(mine.get(key), theirs.get(key)));
    return List.copyOf(keys);
  }

  // The config as the table options it comes from, with the defaults of the enterprise options
  // the table leaves out: a table that spells out a default asks for the same database as one
  // that does not.
  private Map<String, String> tableOptions() {
    var options = new TreeMap<String, String>(DuckDbQueryTableFactory.databaseEnterpriseDefaults());
    options.putAll(enterpriseOptions);
    settings.forEach(
        (name, value) -> options.put(DuckDbQueryTableFactory.DUCKDB_SETTING_PREFIX + name, value));
    if (initSql != null) {
      options.put(DuckDbQueryTableFactory.INIT_SQL.key(), initSql);
    }
    options.put(
        DuckDbQueryTableFactory.QUERY_MAX_CONCURRENT.key(), String.valueOf(maxConcurrentQueries));
    return options;
  }
}
