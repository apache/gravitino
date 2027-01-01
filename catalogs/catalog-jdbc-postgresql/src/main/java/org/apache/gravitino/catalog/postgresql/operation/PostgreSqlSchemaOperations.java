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
package org.apache.gravitino.catalog.postgresql.operation;

import static org.apache.gravitino.catalog.jdbc.utils.JdbcConnectorUtils.escapeSqlLiteral;
import static org.apache.gravitino.catalog.postgresql.operation.PostgreSqlTableOperations.PG_QUOTE;

import com.google.common.collect.ImmutableSet;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.sql.DataSource;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.catalog.jdbc.JdbcSchema;
import org.apache.gravitino.catalog.jdbc.config.JdbcConfig;
import org.apache.gravitino.catalog.jdbc.converter.JdbcExceptionConverter;
import org.apache.gravitino.catalog.jdbc.operation.JdbcDatabaseOperations;
import org.apache.gravitino.catalog.jdbc.utils.JdbcConnectorUtils;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.meta.AuditInfo;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;

/** Database operations for PostgreSQL. */
public class PostgreSqlSchemaOperations extends JdbcDatabaseOperations {

  private static final String DEPENDENT_OBJECTS_STILL_EXIST = "2BP01";

  private String database;

  @Override
  public void initialize(
      DataSource dataSource, JdbcExceptionConverter exceptionMapper, Map<String, String> conf) {
    super.initialize(dataSource, exceptionMapper, conf);
    database = new JdbcConfig(conf).getJdbcDatabase();
  }

  @Override
  public JdbcSchema load(String schema) throws NoSuchSchemaException {
    try (Connection connection = getConnection()) {
      if (!schemaExists(connection, schema)) {
        throw new NoSuchSchemaException("No such schema: %s", schema);
      }

      String comment = getSchemaComment(schema, connection);
      return JdbcSchema.builder()
          .withName(schema)
          .withComment(comment)
          .withAuditInfo(AuditInfo.EMPTY)
          .withProperties(Collections.emptyMap())
          .build();
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  public List<String> listDatabases() {
    List<String> result = new ArrayList<>();
    try (Connection connection = getConnection();
        ResultSet resultSet = getSchema(connection, null)) {
      while (resultSet.next()) {
        String schemaName = resultSet.getString(1);
        if (!isSystemDatabase(schemaName)) {
          result.add(resultSet.getString(1));
        }
      }
    } catch (final SQLException se) {
      throw this.exceptionMapper.toGravitinoException(se);
    }
    return result;
  }

  @Override
  public String generateCreateDatabaseSql(
      String schema, String comment, Map<String, String> properties) {
    if (MapUtils.isNotEmpty(properties)) {
      throw new UnsupportedOperationException(
          "PostgreSQL does not support properties on database create.");
    }

    StringBuilder sqlBuilder = new StringBuilder("CREATE SCHEMA \"" + schema + "\";");
    if (StringUtils.isNotEmpty(comment)) {
      sqlBuilder
          .append("COMMENT ON SCHEMA ")
          .append(PG_QUOTE)
          .append(schema)
          .append(PG_QUOTE)
          .append(" IS E'")
          .append(escapeSqlLiteral(comment, '\''))
          .append("'");
    }
    return sqlBuilder.toString();
  }

  /**
   * Get the schema with the given name.
   *
   * <p>Note: This method will return a result set that may contain multiple rows as the schemaName
   * in `getSchemas` is a pattern. The result set will contain all schemas that match the pattern.
   *
   * <p>Database in PG corresponds to Catalog in JDBC. Schema in PG corresponds to Schema in JDBC.
   *
   * <p>The catalog parameter is sourced from {@link Connection#getCatalog()} rather than the
   * configured database field, because PostgreSQL JDBC driver 42.7+ strictly matches the catalog
   * parameter against the connection's actual catalog. In PostgreSQL, a connection can only connect
   * to a single database, and {@code setCatalog()} is effectively a no-op.
   *
   * @param connection the connection to the database
   * @param schemaName the name of the schema
   */
  private ResultSet getSchema(Connection connection, String schemaName) throws SQLException {
    final DatabaseMetaData metaData = connection.getMetaData();
    String escape = metaData.getSearchStringEscape();
    String pattern =
        schemaName == null
            ? null
            : schemaName
                .replace(escape, escape + escape)
                .replace("%", escape + "%")
                .replace("_", escape + "_");
    return metaData.getSchemas(connection.getCatalog(), pattern);
  }

  /**
   * Generates an atomic, restrictive schema drop even when cascade is requested.
   *
   * <p>PostgreSQL cascade can remove objects outside this schema. Until schema-local cascade is
   * supported safely, the generated statement refuses every non-empty schema.
   *
   * @param schema the schema to drop
   * @param cascade whether cascade was requested; it does not enable PostgreSQL native cascade
   * @return the restrictive drop statement
   */
  @Override
  public String generateDropDatabaseSql(String schema, boolean cascade) {
    // PostgreSQL CASCADE also removes objects outside the schema. A client-side dependency
    // preflight cannot close the race with concurrent DDL, so always let PostgreSQL enforce
    // RESTRICT atomically. Non-empty cascade requests are refused until a schema-local cascade
    // can be guaranteed for every object kind and dependency type.
    return "DROP SCHEMA " + quoteName(schema) + " RESTRICT";
  }

  /**
   * Drops an empty schema without requiring explicit locks on its relations.
   *
   * @param schema the schema to drop
   * @param cascade whether cascade was requested
   * @throws NonEmptySchemaException if the schema is non-empty, including when cascade is requested
   */
  @Override
  protected void dropDatabase(String schema, boolean cascade) {
    try (Connection connection = getConnection()) {
      JdbcConnectorUtils.executeUpdate(connection, generateDropDatabaseSql(schema, cascade));
    } catch (SQLException e) {
      if (DEPENDENT_OBJECTS_STILL_EXIST.equals(e.getSQLState())) {
        throw new NonEmptySchemaException(
            e,
            "Cannot drop non-empty PostgreSQL schema %s: a schema-local cascade cannot be "
                + "guaranteed. Remove its objects explicitly, then retry dropping the empty schema. "
                + "PostgreSQL reason: %s",
            schema,
            singleLineReason(e));
      }
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  // pgjdbc renders a server error over several lines, and the DETAIL line that names the dependent
  // object comes after the first one. A client keeps only the first line of a message, because the
  // rest of what it receives is the server stack trace, so fold the reason and its detail into one
  // line to keep the blocking object visible.
  private static String singleLineReason(SQLException e) {
    if (e instanceof PSQLException) {
      ServerErrorMessage server = ((PSQLException) e).getServerErrorMessage();
      if (server != null) {
        String reason = singleLine(server.getMessage());
        String detail = singleLine(server.getDetail());
        if (!reason.isEmpty()) {
          return detail.isEmpty() ? reason : reason + " (" + detail + ")";
        }
      }
    }
    return singleLine(e.getMessage());
  }

  private static String singleLine(@Nullable String text) {
    if (text == null) {
      return "";
    }
    return text.lines()
        .map(String::strip)
        .filter(StringUtils::isNotEmpty)
        .collect(Collectors.joining("; "));
  }

  private static String quoteName(String name) {
    return "\"" + name.replace("\"", "\"\"") + "\"";
  }

  @Override
  protected Connection getConnection() throws SQLException {
    Connection connection = dataSource.getConnection();
    try {
      connection.setCatalog(database);
      return connection;
    } catch (Throwable e) {
      try {
        connection.close();
      } catch (Throwable closeException) {
        e.addSuppressed(closeException);
      }
      throw e;
    }
  }

  @Override
  protected String generateDatabaseExistSql() {
    return "SELECT n.datname FROM pg_catalog.pg_database n where n.datname = ?";
  }

  @Override
  protected boolean supportSchemaComment() {
    return true;
  }

  @Override
  protected Set<String> createSysDatabaseNameSet() {
    return ImmutableSet.of("pg_toast", "pg_catalog", "information_schema");
  }

  public boolean schemaExists(Connection connection, String schema) throws SQLException {
    try (ResultSet resultSet = getSchema(connection, schema)) {
      while (resultSet.next()) {
        if (Objects.equals(resultSet.getString(1), schema)) {
          return true;
        }
      }
    }
    return false;
  }

  private String getShowSchemaCommentSql() {
    return ("SELECT obj_description(n.oid, 'pg_namespace') AS comment\n"
        + "FROM pg_catalog.pg_namespace n\n"
        + "WHERE n.nspname = ?;\n");
  }

  private String getSchemaComment(String schema, Connection connection) throws SQLException {
    try (PreparedStatement preparedStatement =
        connection.prepareStatement(getShowSchemaCommentSql())) {
      preparedStatement.setString(1, schema);
      try (ResultSet resultSet = preparedStatement.executeQuery()) {
        if (resultSet.next()) {
          return resultSet.getString("comment");
        }
      }
    }
    return null;
  }
}
