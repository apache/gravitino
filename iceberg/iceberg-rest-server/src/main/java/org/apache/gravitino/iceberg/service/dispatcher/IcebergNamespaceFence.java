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

package org.apache.gravitino.iceberg.service.dispatcher;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.function.Supplier;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.ibatis.session.SqlSessionFactory;

/** Coordinates table publication and namespace removal in Iceberg catalogs on a shared store. */
public final class IcebergNamespaceFence implements AutoCloseable {
  private static final String LOCK_ROW =
      "SELECT slot_id FROM iceberg_namespace_lock WHERE slot_id = 0";
  private final BasicDataSource pool = new BasicDataSource();
  private final String readLock;

  /** Creates an independent lock pool for calls to Iceberg that may outlast a metadata query. */
  @SuppressWarnings("deprecation") // DBCP 2 exposes configured credentials only via these getters.
  public IcebergNamespaceFence(SqlSessionFactory sessions) {
    BasicDataSource store =
        (BasicDataSource) sessions.getConfiguration().getEnvironment().getDataSource();
    pool.setDriverClassName(store.getDriverClassName());
    pool.setDriverClassLoader(store.getDriverClassLoader());
    pool.setUrl(store.getUrl());
    pool.setUsername(store.getUsername());
    pool.setPassword(store.getPassword());
    pool.setMaxTotal(store.getMaxTotal());
    pool.setMaxIdle(store.getMaxIdle());
    pool.setMaxWait(store.getMaxWaitDuration());
    pool.setDefaultAutoCommit(false);
    switch (sessions.getConfiguration().getDatabaseId()) {
      case "postgresql":
        readLock = " FOR SHARE";
        break;
      case "mysql":
        readLock = " LOCK IN SHARE MODE";
        break;
      default:
        readLock = " FOR UPDATE";
    }
  }

  <T> T publish(Supplier<T> operation) {
    return run(readLock, operation);
  }

  void drop(Runnable operation) {
    run(
        " FOR UPDATE",
        () -> {
          operation.run();
          return null;
        });
  }

  private <T> T run(String lockClause, Supplier<T> operation) {
    // SQL collations, catalog aliases and implicit parent removal can map different requested
    // names to the same physical namespace. Concurrent publishers can share this one row.
    try (Connection connection = pool.getConnection()) {
      try (PreparedStatement statement = connection.prepareStatement(LOCK_ROW + lockClause);
          ResultSet rows = statement.executeQuery()) {
        if (!rows.next()) {
          throw new IllegalStateException("Missing Iceberg namespace lock row");
        }
        return operation.get();
      } finally {
        // Iceberg commits the external operation. This transaction only holds the coordination
        // lock.
        connection.rollback();
      }
    } catch (SQLException e) {
      throw new IllegalStateException("Cannot coordinate Iceberg namespace mutation", e);
    }
  }

  /** Releases the fence's JDBC connections when the REST service stops. */
  @Override
  public void close() throws SQLException {
    pool.close();
  }
}
