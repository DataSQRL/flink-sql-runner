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

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

/**
 * The statements that set up a new database, in order: settings, init SQL, the settings DuckDB
 * keeps per connection. A {@link DuckDbQueryExtension} opens its session between the settings and
 * init SQL. Settings come first because extension_directories decides where DuckDB autoloads
 * extensions from: the first function, file system, secret or setting of a known extension loads
 * it, from the image's pre-installed copies.
 *
 * <p>DuckDB keeps a few settings, such as search_path and streaming_buffer_size, per connection and
 * refuses to set them globally. Those are set on the root connection and on every query connection.
 * They follow init SQL, so that search_path can name a catalog that init SQL attaches.
 */
final class InitStatements {

  /** An init statement, and how to name it in an error. */
  record InitStatement(String description, String sql) {}

  private InitStatements() {}

  /** The names, in lower case, of the settings that DuckDB keeps per connection. */
  static Set<String> sessionSettings(Connection root) throws SQLException {
    var names = new HashSet<String>();
    try (Statement statement = root.createStatement();
        ResultSet settings =
            statement.executeQuery(
                "SELECT lower(name) FROM duckdb_settings() WHERE scope = 'LOCAL'")) {
      while (settings.next()) {
        names.add(settings.getString(1));
      }
    }
    return names;
  }

  /** For the root connection, first of all: the settings of the whole database. */
  static List<InitStatement> forDatabase(
      DuckDbConfig config,
      @Nullable String defaultExtensionDirectory,
      Set<String> sessionSettings) {
    var statements = new ArrayList<InitStatement>();
    var settings = new TreeMap<>(config.settings());

    // Before every other setting: a setting of an extension loads the extension.
    var extensionDirectories = take(settings, "extension_directories");
    if (extensionDirectories != null) {
      statements.add(setting("GLOBAL ", "extension_directories", extensionDirectories));
    } else if (defaultExtensionDirectory != null && !defaultExtensionDirectory.isBlank()) {
      statements.add(
          new InitStatement(
              "setting 'extension_directories'",
              "SET GLOBAL extension_directories = ["
                  + Sql.literal(defaultExtensionDirectory)
                  + "]"));
      // The image ships its extensions, so DuckDB should not download one that is missing.
      putDefault(settings, "autoinstall_known_extensions", "false");
    }
    // Lets DuckDB reorder rows of queries without ORDER BY, which needs less memory.
    putDefault(settings, "preserve_insertion_order", "false");
    // DuckDB takes its time zone from the process, so TIMESTAMP WITH TIME ZONE values would render
    // differently on TaskManagers in different time zones.
    putDefault(settings, "TimeZone", "UTC");
    settings.forEach(
        (name, value) -> {
          if (!isSessionSetting(name, sessionSettings)) {
            statements.add(setting("GLOBAL ", name, value));
          }
        });
    return statements;
  }

  /**
   * For the root connection, after the extension opened its session and before the query
   * connections are opened: init SQL.
   */
  static List<InitStatement> initSql(DuckDbConfig config) {
    if (config.initSql() == null || config.initSql().isBlank()) {
      return List.of();
    }
    return List.of(new InitStatement("init-sql", config.initSql()));
  }

  /**
   * For the root connection and every query connection: the settings DuckDB keeps per connection.
   */
  static List<InitStatement> forConnection(DuckDbConfig config, Set<String> sessionSettings) {
    var statements = new ArrayList<InitStatement>();
    new TreeMap<>(config.settings())
        .forEach(
            (name, value) -> {
              if (isSessionSetting(name, sessionSettings)) {
                statements.add(setting("", name, value));
              }
            });
    return statements;
  }

  /**
   * Runs the statements on a connection. An error names the statement that failed, without DuckDB's
   * excerpt of it, because init SQL can hold credentials.
   */
  static void run(Connection connection, List<InitStatement> statements) throws SQLException {
    for (var init : statements) {
      try (Statement statement = connection.createStatement()) {
        statement.execute(init.sql());
      } catch (SQLException e) {
        // Not chained: the cause's message quotes the statement.
        throw new SQLException(
            "DuckDB initialization failed at "
                + init.description()
                + ": "
                + withoutStatementExcerpt(e.getMessage()));
      }
    }
  }

  /** DuckDB ends parser, binder and catalog errors with the statement's line and a caret. */
  static String withoutStatementExcerpt(String message) {
    if (message == null) {
      return "";
    }
    int excerpt = message.indexOf("\nLINE ");
    return (excerpt < 0 ? message : message.substring(0, excerpt)).strip();
  }

  /** DuckDB setting names ignore case, so a table's setting in any case replaces the default. */
  private static void putDefault(Map<String, String> settings, String name, String value) {
    if (settings.keySet().stream().noneMatch(name::equalsIgnoreCase)) {
      settings.put(name, value);
    }
  }

  /** Removes a setting, whatever its case, and returns its value. */
  @Nullable
  private static String take(Map<String, String> settings, String name) {
    for (var key : settings.keySet()) {
      if (key.equalsIgnoreCase(name)) {
        return settings.remove(key);
      }
    }
    return null;
  }

  private static boolean isSessionSetting(String name, Set<String> sessionSettings) {
    return sessionSettings.contains(name.toLowerCase(Locale.ROOT));
  }

  private static InitStatement setting(String scope, String name, String value) {
    return new InitStatement(
        "setting '" + name + "'", "SET " + scope + name + " = " + Sql.literal(value));
  }
}
