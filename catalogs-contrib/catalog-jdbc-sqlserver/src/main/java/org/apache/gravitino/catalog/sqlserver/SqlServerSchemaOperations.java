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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.catalog.jdbc.JdbcSchema;
import org.apache.gravitino.catalog.jdbc.operation.JdbcDatabaseOperations;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.meta.AuditInfo;

final class SqlServerSchemaOperations extends JdbcDatabaseOperations {
  private static final Set<String> SYSTEM_SCHEMAS =
      Set.of(
          "guest",
          "INFORMATION_SCHEMA",
          "sys",
          "db_owner",
          "db_accessadmin",
          "db_securityadmin",
          "db_ddladmin",
          "db_backupoperator",
          "db_datareader",
          "db_datawriter",
          "db_denydatareader",
          "db_denydatawriter");

  @Override
  public void create(String schema, String comment, Map<String, String> properties) {
    if (!properties.isEmpty()) {
      throw new UnsupportedOperationException("SQL Server schema properties are unsupported");
    }
    try (Connection connection = getConnection()) {
      if (SqlServerSql.schemaExists(connection, schema)) {
        throw new SchemaAlreadyExistsException("SQL Server schema %s already exists", schema);
      }
      SqlServerSql.transaction(
          connection,
          () -> {
            SqlServerSql.execute(connection, "CREATE SCHEMA " + SqlServerSql.identifier(schema));
            SqlServerSql.comment(connection, schema, null, null, null, comment);
          });
    } catch (SQLException e) {
      if (e.getErrorCode() == 2714) {
        throw new SchemaAlreadyExistsException(e, "SQL Server schema %s already exists", schema);
      }
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  public boolean delete(String schema, boolean cascade) {
    if (cascade) {
      throw new UnsupportedOperationException("SQL Server supports dropping empty schemas only");
    }
    try (Connection connection = getConnection()) {
      if (!SqlServerSql.schemaExists(connection, schema)) {
        return false;
      }
      SqlServerSql.execute(connection, "DROP SCHEMA " + SqlServerSql.identifier(schema));
      return true;
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  public List<String> listDatabases() {
    try (Connection connection = getConnection();
        PreparedStatement statement =
            connection.prepareStatement("SELECT name FROM sys.schemas ORDER BY name");
        ResultSet rows = statement.executeQuery()) {
      List<String> schemas = new ArrayList<>();
      while (rows.next()) {
        String name = rows.getNString(1);
        if (!SYSTEM_SCHEMAS.contains(name)) {
          schemas.add(name);
        }
      }
      return schemas;
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  public JdbcSchema load(String schema) {
    String query =
        "SELECT s.name, CONVERT(nvarchar(4000), p.value) AS description"
            + " FROM sys.schemas s LEFT JOIN sys.extended_properties p"
            + " ON p.class = 3 AND p.major_id = s.schema_id AND p.minor_id = 0"
            + " AND p.name = N'MS_Description' WHERE s.name = ?";
    try (Connection connection = getConnection();
        PreparedStatement statement = connection.prepareStatement(query)) {
      statement.setNString(1, schema);
      try (ResultSet rows = statement.executeQuery()) {
        if (!rows.next()) {
          throw new NoSuchSchemaException("SQL Server schema %s does not exist", schema);
        }
        return JdbcSchema.builder()
            .withName(rows.getNString("name"))
            .withComment(rows.getNString("description"))
            .withAuditInfo(AuditInfo.EMPTY)
            .withProperties(Map.of())
            .build();
      }
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  protected boolean supportSchemaComment() {
    return true;
  }

  @Override
  protected Set<String> createSysDatabaseNameSet() {
    return SYSTEM_SCHEMAS;
  }
}
