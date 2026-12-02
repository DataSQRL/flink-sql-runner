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

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datasqrl.flinkrunner.connector.duckdb.DuckDbDatabases.Lease;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class DuckDbDatabasesTest {

  private static final DuckDbDatabases.Opener OPENER =
      config -> DuckDbDatabase.open(config, null, null);

  private final List<GatedOpener> gates = new ArrayList<>();
  private final List<Background<?>> threads = new ArrayList<>();
  private final List<Lease> leases = new ArrayList<>();

  @AfterEach
  void tearDown() throws Exception {
    gates.forEach(gate -> gate.proceed.countDown());
    for (var thread : threads) {
      thread.thread.join(SECONDS.toMillis(30));
      thread.result.thenAccept(
          value -> {
            if (value instanceof Lease lease) {
              lease.close();
            }
          });
    }
    leases.forEach(Lease::close);
  }

  @Test
  void givenDatabaseOpening_whenOtherDatabaseIsAcquiredOrReleased_thenNeitherWaits()
      throws Exception {
    int before = DuckDbDatabases.openDatabaseCount();
    var other = acquire(config("other"), OPENER);
    var gate = gate(null);
    inBackground(() -> DuckDbDatabases.acquire(config("slow"), gate));
    gate.awaitStarted();

    var third = inBackground(() -> DuckDbDatabases.acquire(config("third"), OPENER));
    assertThat(third.result.get(30, SECONDS).database().isBroken()).isFalse();
    var released =
        inBackground(
            () -> {
              other.close();
              return null;
            });
    released.result.get(30, SECONDS);
    assertThat(DuckDbDatabases.openDatabaseCount()).isEqualTo(before + 2);
  }

  @Test
  void givenDatabaseOpening_whenSameNameWithOtherOptions_thenRefusedWithoutWaiting()
      throws Exception {
    var gate = gate(null);
    inBackground(() -> DuckDbDatabases.acquire(config("slow"), gate));
    gate.awaitStarted();

    var conflicting =
        inBackground(() -> DuckDbDatabases.acquire(config("slow", Map.of("threads", "2")), OPENER));
    assertThatThrownBy(() -> conflicting.result.get(30, SECONDS))
        .isInstanceOf(ExecutionException.class)
        .cause()
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("options duckdb.threads.");
  }

  @Test
  void givenDatabaseOpening_whenWaitingFunctionIsInterrupted_thenItGivesUpItsLease()
      throws Exception {
    int before = DuckDbDatabases.openDatabaseCount();
    var gate = gate(null);
    var opening = inBackground(() -> DuckDbDatabases.acquire(config("slow"), gate));
    gate.awaitStarted();
    var waiting = inBackground(() -> DuckDbDatabases.acquire(config("slow"), OPENER));
    waiting.awaitWaiting();

    waiting.thread.interrupt();
    assertThatThrownBy(() -> waiting.result.get(30, SECONDS))
        .cause()
        .isInstanceOf(InterruptedException.class);

    gate.proceed.countDown();
    opening.result.get(30, SECONDS).close();
    // The interrupted function's lease would have kept the database open.
    assertThat(DuckDbDatabases.openDatabaseCount()).isEqualTo(before);
  }

  @Test
  void givenOpenFails_whenOtherFunctionWaits_thenBothFailAndNextAcquireOpensAgain()
      throws Exception {
    int before = DuckDbDatabases.openDatabaseCount();
    var gate = gate(new SQLException("ATTACH timed out"));
    var opening = inBackground(() -> DuckDbDatabases.acquire(config("slow"), gate));
    gate.awaitStarted();
    var waiting = inBackground(() -> DuckDbDatabases.acquire(config("slow"), OPENER));
    waiting.awaitWaiting();

    gate.proceed.countDown();
    assertThatThrownBy(() -> opening.result.get(30, SECONDS))
        .cause()
        .isInstanceOf(SQLException.class)
        .hasMessage("ATTACH timed out");
    assertThatThrownBy(() -> waiting.result.get(30, SECONDS))
        .cause()
        .isInstanceOf(SQLException.class)
        .hasMessage(
            "Another lookup function failed to open the DuckDB database 'databases-test-slow': ATTACH timed out");
    assertThat(DuckDbDatabases.openDatabaseCount()).isEqualTo(before);

    var next = acquire(config("slow"), OPENER);
    assertThat(next.database().isBroken()).isFalse();
    assertThat(DuckDbDatabases.openDatabaseCount()).isEqualTo(before + 1);
  }

  // Names of their own, apart from the databases of other test classes in this JVM.
  private static DuckDbConfig config(String name) {
    return config(name, Map.of());
  }

  private static DuckDbConfig config(String name, Map<String, String> settings) {
    return TestDuckDbConfig.named("databases-test-" + name, settings);
  }

  private Lease acquire(DuckDbConfig config, DuckDbDatabases.Opener opener) throws Exception {
    var lease = DuckDbDatabases.acquire(config, opener);
    leases.add(lease);
    return lease;
  }

  private GatedOpener gate(@Nullable SQLException failure) {
    var gate = new GatedOpener(failure);
    gates.add(gate);
    return gate;
  }

  private <T> Background<T> inBackground(Callable<T> task) {
    var background = new Background<>(task);
    threads.add(background);
    return background;
  }

  /**
   * Opens once the test lets it, or fails then. It waits longer than the test waits for a result.
   */
  private static final class GatedOpener implements DuckDbDatabases.Opener {
    private final CountDownLatch started = new CountDownLatch(1);
    private final CountDownLatch proceed = new CountDownLatch(1);
    @Nullable private final SQLException failure;

    private GatedOpener(@Nullable SQLException failure) {
      this.failure = failure;
    }

    @Override
    public DuckDbDatabase open(DuckDbConfig config) throws SQLException {
      started.countDown();
      try {
        if (!proceed.await(60, SECONDS)) {
          throw new SQLException("The test did not let the open proceed");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new SQLException(e);
      }
      if (failure != null) {
        throw failure;
      }
      return OPENER.open(config);
    }

    void awaitStarted() throws InterruptedException {
      assertThat(started.await(30, SECONDS)).as("open started").isTrue();
    }
  }

  /** A task on a thread of its own, which the test can interrupt. */
  private static final class Background<T> {
    private final CompletableFuture<T> result = new CompletableFuture<>();
    private final Thread thread;

    private Background(Callable<T> task) {
      thread =
          new Thread(
              () -> {
                try {
                  result.complete(task.call());
                } catch (Throwable e) {
                  result.completeExceptionally(e);
                }
              },
              "databases-test");
      thread.setDaemon(true);
      thread.start();
    }

    /** Waits until the thread parks, as it does in a wait for another thread's open. */
    void awaitWaiting() throws InterruptedException {
      long deadline = System.nanoTime() + SECONDS.toNanos(30);
      while (thread.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      assertThat(thread.getState())
          .as("state of the waiting thread")
          .isEqualTo(Thread.State.WAITING);
    }
  }
}
