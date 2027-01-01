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
package org.apache.gravitino.catalog.sqlserver;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import javax.annotation.Nullable;
import org.apache.gravitino.exceptions.NoSuchSchemaException;

final class SqlServerSql {
  private SqlServerSql() {}

  static String identifier(String name) {
    if (name.isEmpty() || name.length() > 128 || name.indexOf('\0') >= 0) {
      throw new IllegalArgumentException("Invalid SQL Server identifier: " + name);
    }
    return "[" + name.replace("]", "]]") + "]";
  }

  static String qualified(String schema, String table) {
    return identifier(schema) + "." + identifier(table);
  }

  static void execute(Connection connection, String sql) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  static boolean schemaExists(Connection connection, String schema) throws SQLException {
    try (PreparedStatement statement =
        connection.prepareStatement("SELECT 1 FROM sys.schemas WHERE name = ?")) {
      statement.setNString(1, schema);
      try (ResultSet rows = statement.executeQuery()) {
        return rows.next();
      }
    }
  }

  static void requireSchema(Connection connection, String schema) throws SQLException {
    if (!schemaExists(connection, schema)) {
      throw new NoSuchSchemaException("SQL Server schema %s does not exist", schema);
    }
  }

  static void transaction(Connection connection, SqlAction action) throws SQLException {
    connection.setAutoCommit(false);
    try {
      action.run();
      connection.commit();
    } catch (SQLException | RuntimeException e) {
      try {
        connection.rollback();
      } catch (SQLException rollbackError) {
        e.addSuppressed(rollbackError);
      }
      throw e;
    }
  }

  static String unicodeLiteral(String value) {
    if (value.indexOf('\0') >= 0) {
      throw new IllegalArgumentException("SQL Server text must not contain NUL");
    }
    return "N'" + value.replace("'", "''") + "'";
  }

  static void comment(
      Connection connection,
      String schema,
      @Nullable String table,
      @Nullable String column,
      @Nullable String oldComment,
      @Nullable String newComment)
      throws SQLException {
    String sql = commentSql(schema, table, column, oldComment, newComment);
    if (!sql.isEmpty()) {
      execute(connection, sql);
    }
  }

  static String commentSql(
      String schema,
      @Nullable String table,
      @Nullable String column,
      @Nullable String oldComment,
      @Nullable String newComment) {
    if (oldComment == null && newComment == null) {
      return "";
    }
    String procedure =
        newComment == null
            ? "sp_dropextendedproperty"
            : oldComment == null ? "sp_addextendedproperty" : "sp_updateextendedproperty";
    String sql =
        "EXEC sys."
            + procedure
            + " @name=N'MS_Description'"
            + (newComment == null ? "" : ", @value=" + unicodeLiteral(newComment))
            + ", @level0type=N'SCHEMA', @level0name="
            + unicodeLiteral(schema);
    if (table != null) {
      sql += ", @level1type=N'TABLE', @level1name=" + unicodeLiteral(table);
    }
    if (column != null) {
      sql += ", @level2type=N'COLUMN', @level2name=" + unicodeLiteral(column);
    }
    return sql;
  }

  static String renameSql(String qualifiedName, String newName, String kind) {
    identifier(newName);
    return "EXEC sys.sp_rename "
        + unicodeLiteral(qualifiedName)
        + ", "
        + unicodeLiteral(newName)
        + ", "
        + unicodeLiteral(kind);
  }

  @FunctionalInterface
  interface SqlAction {
    void run() throws SQLException;
  }
}
