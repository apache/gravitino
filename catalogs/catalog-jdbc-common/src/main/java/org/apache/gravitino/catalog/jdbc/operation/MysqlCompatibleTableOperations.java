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
package org.apache.gravitino.catalog.jdbc.operation;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import javax.annotation.Nullable;
import org.apache.gravitino.exceptions.NoSuchTableException;

/** Table operations for catalogs using MySQL-compatible JDBC column metadata. */
public abstract class MysqlCompatibleTableOperations extends JdbcTableOperations {

  /** Only allow purge for native tables. StarRocks also reports external tables as BASE TABLE. */
  protected static void requireNativeTable(Connection connection, String tableName, String engine)
      throws SQLException {
    String sql =
        "SELECT TABLE_TYPE, ENGINE FROM information_schema.tables "
            + "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?";
    try (PreparedStatement query = connection.prepareStatement(sql)) {
      query.setString(1, tableName);
      try (ResultSet rows = query.executeQuery()) {
        if (!rows.next()) {
          throw new NoSuchTableException("Table %s does not exist.", tableName);
        }
        if (!"BASE TABLE".equalsIgnoreCase(rows.getString("TABLE_TYPE"))
            || !engine.equalsIgnoreCase(rows.getString("ENGINE"))
            || rows.next()) {
          throw new UnsupportedOperationException("Cannot purge non-native table " + tableName);
        }
      }
    }
  }

  @Override
  protected boolean isGeneratedColumn(@Nullable String columnDef) {
    // Connector/J also marks DEFAULT_GENERATED expressions. Only those have a COLUMN_DEF.
    return columnDef == null;
  }
}
