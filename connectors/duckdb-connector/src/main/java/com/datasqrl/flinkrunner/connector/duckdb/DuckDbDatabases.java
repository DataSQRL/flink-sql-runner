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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import javax.annotation.Nullable;
import org.apache.flink.annotation.VisibleForTesting;

/**
 * Shares one {@link DuckDbDatabase} per database name in the JVM, so its {@code memory_limit} and
 * query threads cover all lookup functions of that name. A table that names an open database and
 * sets other options is refused. The database closes with its last lease, and one that DuckDB
 * refuses to use after a fatal error is replaced for the next lookup function that opens.
 *
 * <p>Databases open and close outside the lock on the map, because init SQL that ATTACHes a remote
 * catalog or INSTALLs an extension waits on the network. Only the lookup functions that need the
 * database that is opening wait for it, and Flink can interrupt them while they wait: a thread that
 * waits for a monitor ignores interrupts, and Flink kills the TaskManager when a cancelled task has
 * not ended after task.cancellation.timeout. When the open fails, the lookup functions that waited
 * for it fail too, and the next one to acquire the database opens it again.
 */
final class DuckDbDatabases {

  /** Opens a database. {@link DuckDbDatabase#open(DuckDbConfig)}, except in tests. */
  @FunctionalInterface
  interface Opener {
    DuckDbDatabase open(DuckDbConfig config) throws SQLException;
  }

  // By database name. Nobody holds the lock while a database opens or closes.
  private static final Map<String, Shared> OPEN = new HashMap<>();

  private DuckDbDatabases() {}

  /**
   * @throws IllegalArgumentException when the database is open with other options than this config
   * @throws SQLException when the database fails to open, in this lookup function or in the one
   *     that opens it
   * @throws InterruptedException when interrupted while another lookup function opens the database
   */
  static Lease acquire(DuckDbConfig config) throws SQLException, InterruptedException {
    return acquire(config, DuckDbDatabase::open);
  }

  @VisibleForTesting
  static Lease acquire(DuckDbConfig config, Opener opener)
      throws SQLException, InterruptedException {
    Shared shared;
    boolean opens;
    synchronized (OPEN) {
      shared = OPEN.get(config.database());
      if (shared != null) {
        var differing = shared.config.differingOptions(config);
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
      opens = shared == null || shared.isBroken();
      if (opens) {
        shared = new Shared(config);
        OPEN.put(config.database(), shared);
      }
      shared.leases++;
    }
    if (opens) {
      open(shared, opener);
    } else {
      awaitOpen(shared);
    }
    return new Lease(shared);
  }

  /** The database names that are open or opening. */
  @VisibleForTesting
  static int openDatabaseCount() {
    synchronized (OPEN) {
      return OPEN.size();
    }
  }

  private static void open(Shared shared, Opener opener) throws SQLException {
    DuckDbDatabase database;
    try {
      database = opener.open(shared.config);
    } catch (SQLException | RuntimeException | Error e) {
      // Before the waiting lookup functions fail, so that the next one to acquire opens again. The
      // lease this one took is never released, which does not matter once the entry is gone.
      synchronized (OPEN) {
        OPEN.remove(shared.config.database(), shared);
      }
      shared.database.completeExceptionally(e);
      throw e;
    }
    shared.database.complete(database);
  }

  private static void awaitOpen(Shared shared) throws SQLException, InterruptedException {
    try {
      shared.database.get();
    } catch (InterruptedException e) {
      release(shared);
      throw e;
    } catch (ExecutionException e) {
      release(shared);
      throw new SQLException(
          "Another lookup function failed to open the DuckDB database '"
              + shared.config.database()
              + "': "
              + e.getCause().getMessage(),
          e.getCause());
    }
  }

  private static void release(Shared shared) {
    synchronized (OPEN) {
      if (--shared.leases > 0) {
        return;
      }
      OPEN.remove(shared.config.database(), shared);
    }
    // The lookup function that opens the database holds a lease until the open is done, so the
    // last lease goes after it.
    var database = shared.opened();
    if (database != null) {
      database.close();
    }
  }

  private static final class Shared {
    // Of the lookup function that opens the database.
    private final DuckDbConfig config;
    private final CompletableFuture<DuckDbDatabase> database = new CompletableFuture<>();
    // Guarded by OPEN.
    private int leases;

    private Shared(DuckDbConfig config) {
      this.config = config;
    }

    /** The database, or null while it opens or when its open failed. */
    @Nullable
    private DuckDbDatabase opened() {
      return database.isDone() && !database.isCompletedExceptionally() ? database.join() : null;
    }

    private boolean isBroken() {
      var opened = opened();
      return opened != null && opened.isBroken();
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
      // Opened: acquire returns a lease only then.
      return shared.database.join();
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
