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
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.annotation.VisibleForTesting;

/**
 * Shares one {@link DuckDbDatabase} per database name in the JVM, so its {@code memory_limit} and
 * query threads cover all lookup functions of that name. A table that names an open database and
 * sets other options is refused. The database closes with its last lease, and one that DuckDB
 * refuses to use after a fatal error is replaced for the next lookup function that opens.
 */
final class DuckDbDatabases {

  // By database name.
  private static final Map<String, Shared> OPEN = new HashMap<>();

  private DuckDbDatabases() {}

  /**
   * @throws IllegalArgumentException when the database is open with other options than this config
   */
  static Lease acquire(DuckDbConfig config) throws SQLException {
    synchronized (OPEN) {
      var shared = OPEN.get(config.database());
      if (shared != null) {
        var differing = shared.database.config().differingOptions(config);
        if (!differing.isEmpty()) {
          throw new IllegalArgumentException(
              "The DuckDB database '"
                  + config.database()
                  + "' is already open for another duckdb-query table with different values of the"
                  + " options "
                  + String.join(", ", differing)
                  + ". Tables with the same 'database' option share one DuckDB database and must"
                  + " set the same options, except query.max-rows, query.timeout and query.max-age."
                  + " To run a second DuckDB database, with a memory_limit of its own, give one of"
                  + " the tables another 'database' name.");
        }
      }
      // A database that DuckDB refuses to use is replaced. It closes with its last lease.
      if (shared == null || shared.database.isBroken()) {
        shared = new Shared(DuckDbDatabase.open(config));
        OPEN.put(config.database(), shared);
      }
      shared.leases++;
      return new Lease(shared);
    }
  }

  @VisibleForTesting
  static int openDatabaseCount() {
    synchronized (OPEN) {
      return OPEN.size();
    }
  }

  private static void release(Shared shared) {
    synchronized (OPEN) {
      if (--shared.leases > 0) {
        return;
      }
      OPEN.remove(shared.database.config().database(), shared);
    }
    shared.database.close();
  }

  private static final class Shared {
    private final DuckDbDatabase database;
    private int leases;

    private Shared(DuckDbDatabase database) {
      this.database = database;
    }
  }

  /** A claim on a shared database; closing the last lease closes the database. */
  static final class Lease implements AutoCloseable {
    private final Shared shared;
    private boolean closed;

    private Lease(Shared shared) {
      this.shared = shared;
    }

    DuckDbDatabase database() {
      return shared.database;
    }

    @Override
    public void close() {
      if (closed) {
        return;
      }
      closed = true;
      release(shared);
    }
  }
}
