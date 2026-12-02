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

import java.io.IOException;
import java.sql.SQLException;
import java.time.Duration;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;
import org.apache.flink.connector.jdbc.internal.JdbcOutputFormat;
import org.apache.flink.connector.jdbc.internal.JdbcOutputSerializer;
import org.apache.flink.connector.jdbc.internal.executor.JdbcBatchStatementExecutor;

/**
 * {@link JdbcOutputFormat} that survives the database moving under it, e.g. a Postgres primary
 * switchover when a node is consolidated.
 *
 * <p>A failed flush re-prepares its statements, reconnecting when the connection is gone, and is
 * retried within a {@link SqrlJdbcRetry} budget. Backoff waits release the format's monitor, so the
 * task thread is never stuck behind a background flush and stays cancellable. Once a failure has
 * reached the task, {@link #close()} discards the buffer instead of throwing: the rows are replayed
 * from the last checkpoint, while a throw from close during failover is fatal to the TaskManager.
 */
@Slf4j
public class SqrlJdbcOutputFormat<In, JdbcIn, JdbcExec extends JdbcBatchStatementExecutor<JdbcIn>>
    extends JdbcOutputFormat<In, JdbcIn, JdbcExec> {

  private static final long serialVersionUID = 1L;

  private final int maxRetries;
  private final Duration retryTimeout;

  private transient Thread taskThread;
  private transient boolean statementsBroken;
  private transient boolean connectionBroken;
  private transient volatile boolean failureSurfaced;
  private transient volatile boolean closing;

  public SqrlJdbcOutputFormat(
      @Nonnull JdbcConnectionProvider connectionProvider,
      @Nonnull JdbcExecutionOptions executionOptions,
      @Nonnull StatementExecutorFactory<JdbcExec> statementExecutorFactory,
      @Nonnull Duration retryTimeout) {
    super(connectionProvider, withoutRetries(executionOptions), statementExecutorFactory);
    this.maxRetries = executionOptions.getMaxRetries();
    this.retryTimeout = retryTimeout;
  }

  private static JdbcExecutionOptions withoutRetries(JdbcExecutionOptions options) {
    return JdbcExecutionOptions.builder()
        .withBatchSize(options.getBatchSize())
        .withBatchIntervalMs(options.getBatchIntervalMs())
        .withMaxRetries(0)
        .build();
  }

  @Override
  public void open(@Nonnull JdbcOutputSerializer<In> serializer) throws IOException {
    taskThread = Thread.currentThread();
    var retry = new SqrlJdbcRetry(maxRetries, retryTimeout);
    while (true) {
      try {
        super.open(serializer);
        return;
      } catch (IOException e) {
        if (!(e.getCause() instanceof SQLException cause) || !retry.allowsRetryAfter(cause)) {
          throw e;
        }
        log.warn("Opening JDBC sink failed, attempt {}; retrying", retry.attempts(), e);
        connectionProvider.closeConnection();
        awaitBackoff(retry, e);
      }
    }
  }

  @Override
  public synchronized void flush() throws IOException {
    try {
      super.flush();
    } catch (IOException | RuntimeException e) {
      markFailureSurfaced();
      throw e;
    }
  }

  @Override
  public void checkFlushException() {
    try {
      super.checkFlushException();
    } catch (RuntimeException e) {
      markFailureSurfaced();
      throw e;
    }
  }

  @Override
  protected void attemptFlush() throws SQLException {
    if (closing && failureSurfaced) {
      log.warn("Discarding buffered rows of a failed JDBC sink; they replay from the checkpoint");
      return;
    }
    var retry = new SqrlJdbcRetry(maxRetries, retryTimeout);
    while (true) {
      try {
        recoverStatements();
        super.attemptFlush();
        return;
      } catch (SQLException e) {
        statementsBroken = true;
        connectionBroken |= SqrlJdbcRetry.isConnectionLost(e);
        if (!retry.allowsRetryAfter(e)) {
          throw e;
        }
        log.warn("JDBC flush failed, attempt {}; retrying", retry.attempts(), e);
        awaitBackoff(retry, e);
        if (backgroundFlushOfClosedSink()) {
          throw e;
        }
      }
    }
  }

  private boolean backgroundFlushOfClosedSink() {
    return closing && Thread.currentThread() != taskThread;
  }

  private void recoverStatements() throws SQLException {
    if (!statementsBroken) {
      return;
    }
    try {
      updateExecutor(connectionBroken || !connectionProvider.isConnectionValid());
    } catch (ClassNotFoundException e) {
      throw new SQLException("JDBC driver class not found", e);
    }
    statementsBroken = false;
    connectionBroken = false;
  }

  private <E extends Exception> void awaitBackoff(SqrlJdbcRetry retry, E failure) throws E {
    var deadline = System.nanoTime() + retry.nextBackoff().toNanos();
    try {
      for (var left = deadline - System.nanoTime();
          left > 0 && !backgroundFlushOfClosedSink();
          left = deadline - System.nanoTime()) {
        var millis = Math.max(1, Duration.ofNanos(left).toMillis());
        if (Thread.holdsLock(this)) {
          wait(millis);
        } else {
          Thread.sleep(millis);
        }
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      failure.addSuppressed(interrupted);
      throw failure;
    }
  }

  private void markFailureSurfaced() {
    if (!closing && Thread.currentThread() == taskThread) {
      failureSurfaced = true;
    }
  }

  @Override
  public synchronized void close() {
    closing = true;
    notifyAll();
    try {
      super.close();
    } catch (RuntimeException e) {
      if (!failureSurfaced) {
        throw e;
      }
      log.warn("Ignoring JDBC sink close failure; the sink already failed the task", e);
      connectionProvider.closeConnection();
    }
  }
}
