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
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.catalog.jdbc.JdbcColumn;
import org.apache.gravitino.catalog.jdbc.JdbcTable;
import org.apache.gravitino.catalog.jdbc.operation.JdbcTableOperations;
import org.apache.gravitino.exceptions.NoSuchColumnException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;

final class SqlServerTableOperations extends JdbcTableOperations {
  private static final String TABLE_COLUMNS =
      """
      SELECT t.object_id, t.name AS table_name, c.name AS column_name, ut.name AS type_name,
          SCHEMA_NAME(ut.schema_id) AS type_schema, ut.is_user_defined, ut.is_assembly_type,
          c.max_length, c.precision, c.scale, c.is_nullable, c.is_identity, c.is_computed,
          c.collation_name, CONVERT(int, COLLATIONPROPERTY(c.collation_name, 'CodePage')) AS code_page,
          CONVERT(int, COLLATIONPROPERTY(c.collation_name, 'Version')) AS collation_version,
          c.default_object_id, OBJECT_NAME(c.default_object_id) AS default_name,
          dc.definition AS default_value,
          CONVERT(nvarchar(4000), tp.value) AS table_comment,
          CONVERT(nvarchar(4000), cp.value) AS column_comment
      FROM sys.tables t
      JOIN sys.schemas s ON s.schema_id = t.schema_id
      JOIN sys.columns c ON c.object_id = t.object_id
      JOIN sys.types ut ON ut.user_type_id = c.user_type_id
      LEFT JOIN sys.default_constraints dc
          ON dc.parent_object_id = c.object_id AND dc.parent_column_id = c.column_id
      LEFT JOIN sys.extended_properties tp
          ON tp.class = 1 AND tp.major_id = t.object_id AND tp.minor_id = 0
          AND tp.name = N'MS_Description'
      LEFT JOIN sys.extended_properties cp
          ON cp.class = 1 AND cp.major_id = t.object_id AND cp.minor_id = c.column_id
          AND cp.name = N'MS_Description'
      WHERE s.name = ? AND t.name = ?
      ORDER BY c.column_id
      """;

  private static final String KEY_COLUMNS =
      """
      SELECT k.name, k.type, c.name AS column_name
      FROM sys.key_constraints k
      JOIN sys.index_columns i ON i.object_id = k.parent_object_id
          AND i.index_id = k.unique_index_id AND i.key_ordinal > 0
      JOIN sys.columns c ON c.object_id = i.object_id AND c.column_id = i.column_id
      WHERE k.parent_object_id = ?
      ORDER BY k.name, i.key_ordinal
      """;

  @Override
  protected Connection getConnection(String schema) throws SQLException {
    return dataSource.getConnection();
  }

  @Override
  public List<String> listTables(String schema) {
    String sql =
        "SELECT t.name FROM sys.tables t JOIN sys.schemas s ON t.schema_id = s.schema_id"
            + " WHERE s.name = ? ORDER BY t.name";
    try (Connection connection = getConnection(schema);
        PreparedStatement statement = connection.prepareStatement(sql)) {
      SqlServerSql.requireSchema(connection, schema);
      statement.setNString(1, schema);
      try (ResultSet rows = statement.executeQuery()) {
        List<String> names = new ArrayList<>();
        while (rows.next()) {
          names.add(rows.getNString(1));
        }
        return names;
      }
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  public JdbcTable load(String schema, String table) {
    try (Connection connection = getConnection(schema)) {
      TableMetadata metadata = readTable(connection, schema, table);
      return JdbcTable.builder()
          .withName(metadata.name)
          .withDatabaseName(schema)
          .withTableOperation(this)
          .withAuditInfo(AuditInfo.EMPTY)
          .withComment(metadata.comment)
          .withProperties(Map.of())
          .withColumns(
              metadata.columns.values().stream()
                  .map(entry -> entry.column)
                  .toArray(JdbcColumn[]::new))
          .withIndexes(readKeys(connection, metadata.objectId))
          .withDistribution(Distributions.NONE)
          .withPartitioning(Transforms.EMPTY_TRANSFORM)
          .withSortOrders(new SortOrder[0])
          .build();
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  protected void dropTable(String schema, String table) {
    try (Connection connection = getConnection(schema)) {
      SqlServerSql.requireSchema(connection, schema);
      SqlServerSql.execute(connection, "DROP TABLE " + SqlServerSql.qualified(schema, table));
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  public void rename(String schema, String table, String newName) {
    try (Connection connection = getConnection(schema)) {
      TableMetadata metadata = readTable(connection, schema, table);
      SqlServerSql.execute(
          connection,
          SqlServerSql.renameSql(SqlServerSql.qualified(schema, metadata.name), newName, "OBJECT"));
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  public void create(
      String schema,
      String table,
      JdbcColumn[] columns,
      @Nullable String comment,
      Map<String, String> properties,
      @Nullable Transform[] partitioning,
      Distribution distribution,
      Index[] indexes,
      @Nullable SortOrder[] sortOrders) {
    if (sortOrders != null && sortOrders.length != 0) {
      throw new UnsupportedOperationException(
          "SQL Server catalog table sort orders are unsupported");
    }
    try (Connection connection = getConnection(schema)) {
      SqlServerSql.requireSchema(connection, schema);
      String sql =
          createSql(
              connection,
              SqlServerSql.qualified(schema, table),
              columns,
              properties,
              partitioning,
              distribution,
              indexes);
      SqlServerSql.transaction(
          connection,
          () -> {
            SqlServerSql.execute(connection, sql);
            SqlServerSql.comment(connection, schema, table, null, null, comment);
            for (JdbcColumn column : columns) {
              SqlServerSql.comment(
                  connection, schema, table, column.name(), null, column.comment());
            }
          });
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  protected String generateCreateTableSql(
      String table,
      JdbcColumn[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitioning,
      Distribution distribution,
      Index[] indexes) {
    try (Connection connection = dataSource.getConnection()) {
      return createSql(
          connection,
          SqlServerSql.identifier(table),
          columns,
          properties,
          partitioning,
          distribution,
          indexes);
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  protected String generatePurgeTableSql(String table) {
    throw new UnsupportedOperationException("SQL Server catalog does not support PURGE TABLE");
  }

  @Override
  public void alterTable(String schema, String table, TableChange... changes) {
    if (changes.length == 0) {
      return;
    }
    try (Connection connection = getConnection(schema)) {
      SqlServerSql.transaction(
          connection,
          () -> {
            // Resolve each change against the state left by the preceding one in the same
            // transaction.
            for (TableChange change : changes) {
              String sql =
                  alterSql(connection, schema, readTable(connection, schema, table), change);
              if (!sql.isEmpty()) {
                SqlServerSql.execute(connection, sql);
              }
            }
          });
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  protected String generateAlterTableSql(String schema, String table, TableChange... changes) {
    if (changes.length != 1) {
      throw new UnsupportedOperationException(
          "SQL Server plans each ALTER change after the preceding one");
    }
    try (Connection connection = getConnection(schema)) {
      return alterSql(connection, schema, readTable(connection, schema, table), changes[0]);
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  private String createSql(
      Connection connection,
      String target,
      JdbcColumn[] columns,
      Map<String, String> properties,
      @Nullable Transform[] partitioning,
      Distribution distribution,
      Index[] indexes)
      throws SQLException {
    if (!properties.isEmpty()
        || (partitioning != null && partitioning.length != 0)
        || !Distributions.NONE.equals(distribution)) {
      throw new UnsupportedOperationException(
          "SQL Server table properties, partitioning, and distribution are unsupported");
    }
    if (columns.length == 0) {
      throw new IllegalArgumentException("SQL Server requires at least one column");
    }
    List<String> definitions = new ArrayList<>();
    for (JdbcColumn column : columns) {
      definitions.add(
          columnDefinition(
              connection,
              column.name(),
              column.dataType(),
              column.nullable(),
              column.autoIncrement(),
              column.defaultValue()));
    }
    for (Index index : indexes) {
      definitions.add(keyDefinition(index));
    }
    return "CREATE TABLE " + target + " (" + String.join(", ", definitions) + ")";
  }

  private String alterSql(
      Connection connection, String schema, TableMetadata metadata, TableChange change)
      throws SQLException {
    String table = metadata.name;
    String target = SqlServerSql.qualified(schema, table);
    String alter = "ALTER TABLE " + target;
    if (change instanceof TableChange.UpdateComment update) {
      String comment = update.getNewComment();
      StringIdentifier id = StringIdentifier.fromComment(metadata.comment);
      return SqlServerSql.commentSql(
          schema,
          table,
          null,
          metadata.comment,
          id == null ? comment : StringIdentifier.addToComment(id, comment));
    }
    if (change instanceof TableChange.AddColumn add) {
      if (!(add.getPosition() instanceof TableChange.Default)) {
        throw new UnsupportedOperationException("SQL Server catalog only appends columns");
      }
      String name = flatName(add.fieldName());
      String sql =
          alter
              + " ADD "
              + columnDefinition(
                  connection,
                  name,
                  add.getDataType(),
                  add.isNullable(),
                  add.isAutoIncrement(),
                  add.getDefaultValue());
      if (add.getComment() != null) {
        sql += "; " + SqlServerSql.commentSql(schema, table, name, null, add.getComment());
      }
      return sql;
    }
    if (change instanceof TableChange.ColumnChange columnChange) {
      String name = flatName(columnChange.fieldName());
      ColumnMetadata current = metadata.columns.get(name);
      if (current == null) {
        if (change instanceof TableChange.DeleteColumn delete
            && Boolean.TRUE.equals(delete.getIfExists())) {
          return "";
        }
        throw new NoSuchColumnException("SQL Server column %s does not exist", name);
      }
      JdbcColumn column = current.column;
      String field = SqlServerSql.identifier(name);
      if (change instanceof TableChange.UpdateColumnType update) {
        if (column.generated()) {
          throw new UnsupportedOperationException(
              "SQL Server computed column types cannot be altered");
        }
        return alter
            + " ALTER COLUMN "
            + field
            + " "
            + sqlType(connection, update.getNewDataType(), column.dataType())
            + nullability(column.nullable());
      }
      if (change instanceof TableChange.UpdateColumnNullability update) {
        return alter
            + " ALTER COLUMN "
            + field
            + " "
            + sqlType(connection, column.dataType(), null)
            + nullability(update.nullable());
      }
      if (change instanceof TableChange.RenameColumn rename) {
        return SqlServerSql.renameSql(target + "." + field, rename.getNewName(), "COLUMN");
      }
      if (change instanceof TableChange.UpdateColumnComment update) {
        return SqlServerSql.commentSql(
            schema, table, name, column.comment(), update.getNewComment());
      }
      if (change instanceof TableChange.UpdateColumnDefaultValue update) {
        String remove = dropDefaultSql(alter, current);
        if (Column.DEFAULT_VALUE_NOT_SET.equals(update.getNewDefaultValue())) {
          return remove;
        }
        return joinStatements(
            remove,
            alter
                + " ADD DEFAULT "
                + columnDefaultValueConverter.fromGravitino(update.getNewDefaultValue())
                + " FOR "
                + field);
      }
      if (change instanceof TableChange.DeleteColumn) {
        return joinStatements(dropDefaultSql(alter, current), alter + " DROP COLUMN " + field);
      }
    }
    throw new UnsupportedOperationException(
        "Unsupported SQL Server table change: " + change.getClass().getSimpleName());
  }

  private String columnDefinition(
      Connection connection,
      String name,
      Type type,
      boolean nullable,
      boolean identity,
      Expression defaultValue)
      throws SQLException {
    String sqlType = sqlType(connection, type, null);
    if (identity
        && (nullable
            || !Column.DEFAULT_VALUE_NOT_SET.equals(defaultValue)
            || !(type instanceof Type.IntegralType))) {
      throw new IllegalArgumentException(
          "SQL Server IDENTITY requires a non-null integer with no default");
    }
    String definition =
        SqlServerSql.identifier(name)
            + " "
            + sqlType
            + (identity ? " IDENTITY(1,1)" : "")
            + nullability(nullable);
    if (!Column.DEFAULT_VALUE_NOT_SET.equals(defaultValue)) {
      definition += " DEFAULT " + columnDefaultValueConverter.fromGravitino(defaultValue);
    }
    return definition;
  }

  private String sqlType(Connection connection, Type type, @Nullable Type previous)
      throws SQLException {
    return ((SqlServerTypeConverter) typeConverter).render(connection, type, previous);
  }

  private static String keyDefinition(Index index) {
    if (!index.properties().isEmpty()) {
      throw new UnsupportedOperationException("SQL Server index properties are unsupported");
    }
    String kind =
        switch (index.type()) {
          case PRIMARY_KEY -> "PRIMARY KEY";
          case UNIQUE_KEY -> "UNIQUE";
          default ->
              throw new UnsupportedOperationException(
                  "SQL Server catalog only supports key constraints");
        };
    String fields =
        Arrays.stream(index.fieldNames())
            .map(SqlServerTableOperations::flatName)
            .map(SqlServerSql::identifier)
            .collect(Collectors.joining(", "));
    return "CONSTRAINT " + SqlServerSql.identifier(index.name()) + " " + kind + " (" + fields + ")";
  }

  private static TableMetadata readTable(Connection connection, String schema, String table)
      throws SQLException {
    try (PreparedStatement statement = connection.prepareStatement(TABLE_COLUMNS)) {
      statement.setNString(1, schema);
      statement.setNString(2, table);
      try (ResultSet rows = statement.executeQuery()) {
        if (!rows.next()) {
          SqlServerSql.requireSchema(connection, schema);
          throw new NoSuchTableException("SQL Server table %s.%s does not exist", schema, table);
        }
        String name = rows.getNString("table_name");
        String comment = rows.getNString("table_comment");
        int objectId = rows.getInt("object_id");
        Map<String, ColumnMetadata> columns = new LinkedHashMap<>();
        do {
          ColumnMetadata column = readColumn(rows);
          columns.put(column.column.name(), column);
        } while (rows.next());
        return new TableMetadata(objectId, name, comment, columns);
      }
    }
  }

  private static ColumnMetadata readColumn(ResultSet rows) throws SQLException {
    String nativeType = rows.getNString("type_name");
    String collationName = rows.getNString("collation_name");
    SqlServerTypeConverter.Collation collation =
        collationName == null
            ? null
            : new SqlServerTypeConverter.Collation(
                collationName, rows.getInt("code_page"), rows.getInt("collation_version"));
    Type type;
    if (rows.getBoolean("is_user_defined") || rows.getBoolean("is_assembly_type")) {
      type =
          Types.ExternalType.of(SqlServerSql.qualified(rows.getNString("type_schema"), nativeType));
    } else {
      type =
          SqlServerTypeConverter.readType(
              nativeType,
              rows.getInt("max_length"),
              rows.getInt("precision"),
              rows.getInt("scale"),
              collation);
    }
    boolean computed = rows.getBoolean("is_computed");
    String defaultValue = rows.getNString("default_value");
    JdbcColumn column =
        JdbcColumn.builder()
            .withName(rows.getNString("column_name"))
            .withType(type)
            .withComment(rows.getNString("column_comment"))
            .withNullable(rows.getBoolean("is_nullable"))
            .withGenerated(computed)
            .withAutoIncrement(rows.getBoolean("is_identity"))
            .withDefaultValue(
                computed
                    ? Column.DEFAULT_VALUE_NOT_SET
                    : SqlServerDefaultValues.read(defaultValue, type))
            .build();
    return new ColumnMetadata(
        column,
        rows.getNString("default_name"),
        rows.getInt("default_object_id") != 0 && defaultValue == null);
  }

  private static Index[] readKeys(Connection connection, int objectId) throws SQLException {
    Map<String, KeyMetadata> keys = new LinkedHashMap<>();
    try (PreparedStatement statement = connection.prepareStatement(KEY_COLUMNS)) {
      statement.setInt(1, objectId);
      try (ResultSet rows = statement.executeQuery()) {
        while (rows.next()) {
          String name = rows.getNString("name");
          boolean primary = "PK".equals(rows.getString("type").strip());
          KeyMetadata key =
              keys.computeIfAbsent(name, keyName -> new KeyMetadata(primary, new ArrayList<>()));
          key.columns.add(new String[] {rows.getNString("column_name")});
        }
      }
    }
    return keys.entrySet().stream()
        .map(
            entry -> {
              KeyMetadata key = entry.getValue();
              String[][] fields = key.columns.toArray(String[][]::new);
              return key.primary
                  ? Indexes.primary(entry.getKey(), fields, Map.of())
                  : Indexes.unique(entry.getKey(), fields, Map.of());
            })
        .toArray(Index[]::new);
  }

  private static String dropDefaultSql(String alter, ColumnMetadata column) {
    if (column.boundDefault) {
      throw new UnsupportedOperationException("Legacy SQL Server bound defaults are unsupported");
    }
    return column.defaultName == null
        ? ""
        : alter + " DROP CONSTRAINT " + SqlServerSql.identifier(column.defaultName);
  }

  private static String joinStatements(String first, String second) {
    return first.isEmpty() ? second : first + "; " + second;
  }

  private static String flatName(String[] field) {
    if (field.length != 1) {
      throw new UnsupportedOperationException("SQL Server does not support nested column changes");
    }
    return field[0];
  }

  private static String nullability(boolean nullable) {
    return nullable ? " NULL" : " NOT NULL";
  }

  record ColumnMetadata(JdbcColumn column, @Nullable String defaultName, boolean boundDefault) {}

  record KeyMetadata(boolean primary, List<String[]> columns) {}

  record TableMetadata(
      int objectId, String name, @Nullable String comment, Map<String, ColumnMetadata> columns) {}
}
