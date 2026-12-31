/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.catalog.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import javax.sql.DataSource;
import lombok.experimental.Delegate;

/** Shares the outcome of lazy pool initialization, never the borrowed connection. */
final class JdbcStartupDataSource implements DataSource {
  @Delegate private final DataSource pool;
  private volatile boolean ready;
  private CompletableFuture<Void> startup;

  JdbcStartupDataSource(DataSource pool) {
    this.pool = pool;
  }

  @Override
  public Connection getConnection() throws SQLException {
    if (ready) {
      return pool.getConnection();
    }

    // DBCP serializes lazy initialization and retries it for each queued caller on failure.
    // Elect one borrower without holding a monitor during driver I/O.
    CompletableFuture<Void> attempt;
    boolean first;
    synchronized (this) {
      first = startup == null;
      if (first) {
        startup = new CompletableFuture<>();
      }
      attempt = startup;
    }
    if (first) {
      try {
        Connection connection = pool.getConnection();
        ready = true;
        attempt.complete(null);
        return connection;
      } catch (SQLException | RuntimeException | Error failure) {
        synchronized (this) {
          startup = null;
        }
        attempt.completeExceptionally(failure);
        throw failure;
      }
    }

    try {
      attempt.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new SQLException("Interrupted while waiting for JDBC pool startup", e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof SQLException) {
        SQLException sql = (SQLException) cause;
        throw new SQLException(sql.getMessage(), sql.getSQLState(), sql.getErrorCode(), sql);
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw (RuntimeException) cause;
    }
    return pool.getConnection();
  }
}
