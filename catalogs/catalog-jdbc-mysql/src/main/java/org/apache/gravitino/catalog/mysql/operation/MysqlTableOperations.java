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
package org.apache.gravitino.catalog.mysql.operation;

import static org.apache.gravitino.catalog.jdbc.converter.JdbcColumnDefaultValueConverter.CURRENT_TIMESTAMP;
import static org.apache.gravitino.catalog.jdbc.utils.JdbcConnectorUtils.escapeSqlLiteral;
import static org.apache.gravitino.catalog.mysql.MysqlTablePropertiesMetadata.MYSQL_AUTO_INCREMENT_OFFSET_KEY;
import static org.apache.gravitino.catalog.mysql.MysqlTablePropertiesMetadata.MYSQL_DEFAULT_CHARSET;
import static org.apache.gravitino.catalog.mysql.MysqlTablePropertiesMetadata.MYSQL_DEFAULT_COLLATION;
import static org.apache.gravitino.catalog.mysql.MysqlTablePropertiesMetadata.MYSQL_ENGINE_KEY;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.catalog.jdbc.JdbcColumn;
import org.apache.gravitino.catalog.jdbc.JdbcTable;
import org.apache.gravitino.catalog.jdbc.operation.MysqlCompatibleTableOperations;
import org.apache.gravitino.catalog.jdbc.utils.JdbcConnectorUtils;
import org.apache.gravitino.catalog.mysql.MysqlTablePropertiesMetadata;
import org.apache.gravitino.exceptions.NoSuchColumnException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.literals.Literal;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;

/** Table operations for MySQL. */
public class MysqlTableOperations extends MysqlCompatibleTableOperations {

  private static final MysqlTablePropertiesMetadata TABLE_PROPERTIES_METADATA =
      new MysqlTablePropertiesMetadata();
  private static final String MYSQL_AUTO_INCREMENT = "AUTO_INCREMENT";
  private static final String MYSQL_NOT_SUPPORT_NESTED_COLUMN_MSG =
      "Mysql does not support nested column names.";

  // MySQL's JDBC driver reduces these types to a bare name and/or an unusable COLUMN_SIZE via
  // DatabaseMetaData.getColumns. See correctLossyTypeColumns.
  private static final String VARBINARY = "varbinary";
  private static final String ENUM = "enum";
  private static final String SET = "set";
  private static final Pattern LENGTH_PATTERN = Pattern.compile("\\((\\d+)\\)");

  @Override
  protected String generateCreateTableSql(
      String tableName,
      JdbcColumn[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitioning,
      Distribution distribution,
      Index[] indexes) {
    if (ArrayUtils.isNotEmpty(partitioning)) {
      throw new UnsupportedOperationException("Currently we do not support Partitioning in mysql");
    }

    Preconditions.checkArgument(
        Distributions.isNone(distribution), "MySQL does not support distribution");

    validateIncrementCol(columns, indexes);
    StringBuilder sqlBuilder = new StringBuilder();
    sqlBuilder.append("CREATE TABLE ").append(quote(tableName)).append(" (\n");

    // Add columns
    for (int i = 0; i < columns.length; i++) {
      JdbcColumn column = columns[i];
      sqlBuilder.append(SPACE).append(SPACE).append(quote(column.name()));

      appendColumnDefinition(column, sqlBuilder);
      // Add a comma for the next column, unless it's the last one
      if (i < columns.length - 1) {
        sqlBuilder.append(",\n");
      }
    }

    validateIndexes(indexes, columns);
    appendIndexesSql(indexes, sqlBuilder);

    sqlBuilder.append("\n)");

    // Add table comment if specified
    if (StringUtils.isNotEmpty(comment)) {
      sqlBuilder.append(" COMMENT='").append(escapeSqlLiteral(comment, '\'')).append("'");
    }

    // Add table properties if any
    if (MapUtils.isNotEmpty(properties)) {
      sqlBuilder.append(
          properties.entrySet().stream()
              .map(entry -> generateTableProperty(entry.getKey(), entry.getValue()))
              .collect(Collectors.joining(",\n", "\n", "")));
    }

    // Return the generated SQL statement
    String result = sqlBuilder.append(";").toString();

    LOG.info("Generated create table:{} sql: {}", tableName, result);
    return result;
  }

  public static void appendIndexesSql(Index[] indexes, StringBuilder sqlBuilder) {
    for (Index index : indexes) {
      String fieldStr = getIndexFieldStr(index.fieldNames());
      sqlBuilder.append(",\n");
      switch (index.type()) {
        case PRIMARY_KEY:
          if (null != index.name()
              && !StringUtils.equalsIgnoreCase(index.name(), Indexes.DEFAULT_PRIMARY_KEY_NAME)) {
            throw new IllegalArgumentException("Primary key name must be PRIMARY in MySQL");
          }
          sqlBuilder.append("CONSTRAINT ").append("PRIMARY KEY (").append(fieldStr).append(")");
          break;
        case UNIQUE_KEY:
          sqlBuilder.append("CONSTRAINT ");
          if (null != index.name()) {
            sqlBuilder.append(quote(index.name()));
          }
          sqlBuilder.append(" UNIQUE (").append(fieldStr).append(")");
          break;
        default:
          throw new IllegalArgumentException("MySQL doesn't support index : " + index.type());
      }
    }
  }

  @Override
  protected boolean getAutoIncrementInfo(ResultSet resultSet) throws SQLException {
    return "YES".equalsIgnoreCase(resultSet.getString("IS_AUTOINCREMENT"));
  }

  @Override
  protected Map<String, String> getTableProperties(Connection connection, String tableName)
      throws SQLException {
    // MySQL in CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci is case-insensitive, when the name is
    // hello, the result can be 'HELLO', 'Hello', 'hello' and so on.
    try (PreparedStatement statement = connection.prepareStatement("SHOW TABLE STATUS LIKE ?")) {
      statement.setString(1, tableName);
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          String name = resultSet.getString("NAME");
          if (Objects.equals(name, tableName)) {
            return Collections.unmodifiableMap(
                new HashMap<String, String>() {
                  {
                    put(COMMENT, resultSet.getString(COMMENT));
                    put(MYSQL_ENGINE_KEY, resultSet.getString(MYSQL_ENGINE_KEY));
                    String collation = resultSet.getString("COLLATION");
                    if (StringUtils.isNotEmpty(collation)) {
                      // SHOW TABLE STATUS provides the table collation, whose prefix is its
                      // charset.
                      put(MYSQL_DEFAULT_CHARSET, StringUtils.substringBefore(collation, "_"));
                      put(MYSQL_DEFAULT_COLLATION, collation);
                    }
                    String autoIncrement = resultSet.getString(MYSQL_AUTO_INCREMENT_OFFSET_KEY);
                    if (StringUtils.isNotEmpty(autoIncrement)) {
                      put(MYSQL_AUTO_INCREMENT_OFFSET_KEY, autoIncrement);
                    }
                  }
                });
          }
        }

        throw new NoSuchTableException(
            "Table %s does not exist in %s.", tableName, connection.getCatalog());
      }
    }
  }

  @Override
  protected void correctJdbcTableFields(
      Connection connection, String databaseName, String tableName, JdbcTable.Builder tableBuilder)
      throws SQLException {
    if (StringUtils.isEmpty(tableBuilder.comment())) {
      // In Mysql version 5.7, the comment field value cannot be obtained in the driver API.
      LOG.warn("Not found comment in mysql driver api. Will try to get comment from sql");
      tableBuilder.withComment(
          tableBuilder.properties().getOrDefault(COMMENT, tableBuilder.comment()));
    }
    correctColumnTypes(connection, databaseName, tableName, tableBuilder);
  }

  /**
   * Recover VARBINARY lengths, ENUM/SET values and temporal precision missing from older drivers.
   * Query information_schema.columns once per table only if a column needs correction. Includes
   * character set and collation for character columns.
   */
  private static void correctColumnTypes(
      Connection connection, String databaseName, String tableName, JdbcTable.Builder tableBuilder)
      throws SQLException {
    Column[] columns = tableBuilder.columns();
    if (ArrayUtils.isEmpty(columns)
        || Arrays.stream(columns).noneMatch(MysqlTableOperations::needsColumnTypeMetadata)) {
      return;
    }

    Map<String, MysqlColumnTypeMetadata> metadataByColumn =
        fetchColumnTypeMetadata(connection, databaseName, tableName);
    String tableCharset = tableBuilder.properties().get(MYSQL_DEFAULT_CHARSET);
    String tableCollation = tableBuilder.properties().get(MYSQL_DEFAULT_COLLATION);
    JdbcColumn[] correctedColumns = new JdbcColumn[columns.length];
    for (int i = 0; i < columns.length; i++) {
      JdbcColumn column = (JdbcColumn) columns[i];
      correctedColumns[i] =
          needsColumnTypeMetadata(column)
              ? correctColumnType(
                  column, metadataByColumn.get(column.name()), tableCharset, tableCollation)
              : column;
    }
    tableBuilder.withColumns(correctedColumns);
  }

  private static boolean needsColumnTypeMetadata(Column column) {
    Type type = column.dataType();
    if (type instanceof Type.CharacterType || hasUnknownDatetimePrecision(type)) {
      return true;
    }
    if (type instanceof Types.ExternalType) {
      String catalogString = ((Types.ExternalType) type).catalogString();
      return VARBINARY.equalsIgnoreCase(catalogString)
          || ENUM.equalsIgnoreCase(catalogString)
          || SET.equalsIgnoreCase(catalogString);
    }
    return false;
  }

  private static JdbcColumn correctColumnType(
      JdbcColumn column,
      @Nullable MysqlColumnTypeMetadata metadata,
      @Nullable String tableCharset,
      @Nullable String tableCollation) {
    if (metadata == null) {
      return column;
    }
    Type type = column.dataType();
    if (type instanceof Type.CharacterType) {
      if (Objects.equals(tableCharset, metadata.charset)
          && Objects.equals(tableCollation, metadata.collation)) {
        return column;
      }
      return copyWithType(
          column,
          withCharacterMetadata((Type.CharacterType) type, metadata.charset, metadata.collation));
    }
    String fullType = metadata.fullType;
    if (StringUtils.isEmpty(fullType)) {
      return column;
    }
    if (hasUnknownDatetimePrecision(type)) {
      // MySQL leaves the precision out of the declaration when it is 0, e.g. "datetime".
      return copyWithType(column, withDatetimePrecision(type, parseLength(fullType, 0)));
    }
    return copyWithType(column, Types.ExternalType.of(fullType));
  }

  private static Type.CharacterType withCharacterMetadata(
      Type.CharacterType type, @Nullable String charset, @Nullable String collation) {
    switch (type.name()) {
      case STRING:
        return Types.StringType.of(charset, collation);
      case VARCHAR:
        return Types.VarCharType.of(((Types.VarCharType) type).length(), charset, collation);
      case FIXEDCHAR:
        return Types.FixedCharType.of(((Types.FixedCharType) type).length(), charset, collation);
      default:
        throw new IllegalArgumentException("Unsupported character type: " + type.name());
    }
  }

  private static boolean hasUnknownDatetimePrecision(Type type) {
    if (type instanceof Types.TimeType) {
      return !((Types.TimeType) type).hasPrecisionSet();
    }
    if (type instanceof Types.TimestampType) {
      return !((Types.TimestampType) type).hasPrecisionSet();
    }
    return false;
  }

  private static Type withDatetimePrecision(Type type, int precision) {
    if (type instanceof Types.TimeType) {
      return Types.TimeType.of(precision);
    }
    return ((Types.TimestampType) type).hasTimeZone()
        ? Types.TimestampType.withTimeZone(precision)
        : Types.TimestampType.withoutTimeZone(precision);
  }

  /** Parses the "(n)" of a column declaration such as "datetime(6)". */
  private static int parseLength(String fullType, int defaultLength) {
    Matcher matcher = LENGTH_PATTERN.matcher(fullType);
    return matcher.find() ? Integer.parseInt(matcher.group(1)) : defaultLength;
  }

  private static JdbcColumn copyWithType(JdbcColumn column, Type type) {
    return JdbcColumn.builder()
        .withName(column.name())
        .withType(type)
        .withComment(column.comment())
        .withNullable(column.nullable())
        .withGenerated(column.generated())
        .withAutoIncrement(column.autoIncrement())
        .withDefaultValue(defaultValueWithType(column.defaultValue(), type))
        .build();
  }

  private static Expression defaultValueWithType(Expression defaultValue, Type type) {
    if (type instanceof Type.CharacterType
        && defaultValue instanceof Literal
        && ((Literal<?>) defaultValue).dataType() instanceof Type.CharacterType) {
      return Literals.of(((Literal<?>) defaultValue).value(), type);
    }
    return defaultValue;
  }

  private static Map<String, MysqlColumnTypeMetadata> fetchColumnTypeMetadata(
      Connection connection, String databaseName, String tableName) throws SQLException {
    // TABLE_SCHEMA/TABLE_NAME comparisons in information_schema use a case-insensitive collation.
    // TABLE_NAME is re-checked exactly, matching the pattern used in getColumnBuilder. The rows are
    // grouped by their exact TABLE_SCHEMA: with lower_case_table_names=0 both "a_b" and "A_B" may
    // exist and only the exact one is wanted, while with lower_case_table_names=1 the stored name
    // may differ in case from the requested one and is then the only candidate.
    Map<String, Map<String, MysqlColumnTypeMetadata>> columnTypesBySchema = new HashMap<>();
    String query =
        "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, CHARACTER_SET_NAME, "
            + "COLLATION_NAME FROM information_schema.columns "
            + "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
    try (PreparedStatement statement = connection.prepareStatement(query)) {
      statement.setString(1, databaseName);
      statement.setString(2, tableName);
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          if (Objects.equals(resultSet.getString("TABLE_NAME"), tableName)) {
            columnTypesBySchema
                .computeIfAbsent(resultSet.getString("TABLE_SCHEMA"), schema -> new HashMap<>())
                .put(
                    resultSet.getString("COLUMN_NAME"),
                    new MysqlColumnTypeMetadata(
                        resultSet.getString("COLUMN_TYPE"),
                        resultSet.getString("CHARACTER_SET_NAME"),
                        resultSet.getString("COLLATION_NAME")));
          }
        }
      }
    }
    Map<String, MysqlColumnTypeMetadata> exactSchemaTypes = columnTypesBySchema.get(databaseName);
    if (exactSchemaTypes != null) {
      return exactSchemaTypes;
    }
    if (columnTypesBySchema.size() == 1) {
      return columnTypesBySchema.values().iterator().next();
    }
    if (columnTypesBySchema.size() > 1) {
      LOG.warn(
          "Schemas {} differ only in case from {} and none matches exactly, leaving the column "
              + "types of {} as reported by the driver",
          columnTypesBySchema.keySet(),
          databaseName,
          tableName);
    }
    return Collections.emptyMap();
  }

  private static class MysqlColumnTypeMetadata {
    private final String fullType;
    @Nullable private final String charset;
    @Nullable private final String collation;

    private MysqlColumnTypeMetadata(
        String fullType, @Nullable String charset, @Nullable String collation) {
      this.fullType = fullType;
      this.charset = charset;
      this.collation = collation;
    }
  }

  @Override
  protected String generatePurgeTableSql(String tableName) {
    throw new UnsupportedOperationException(
        "MySQL does not support purge table in Gravitino, please use drop table");
  }

  @Override
  protected String generateAlterTableSql(
      String databaseName, String tableName, TableChange... changes) {
    // Not all operations require the original table information, so lazy loading is used here
    JdbcTable lazyLoadTable = null;
    TableChange.UpdateComment updateComment = null;
    List<TableChange.SetProperty> setProperties = new ArrayList<>();
    List<String> alterSql = new ArrayList<>();
    for (int i = 0; i < changes.length; i++) {
      TableChange change = changes[i];
      if (change instanceof TableChange.UpdateComment) {
        updateComment = (TableChange.UpdateComment) change;
      } else if (change instanceof TableChange.SetProperty) {
        // The set attribute needs to be added at the end.
        setProperties.add(((TableChange.SetProperty) change));
      } else if (change instanceof TableChange.RemoveProperty) {
        // mysql does not support deleting table attributes, it can be replaced by Set Property
        throw new UnsupportedOperationException("Remove property is not supported yet");
      } else if (change instanceof TableChange.AddColumn) {
        TableChange.AddColumn addColumn = (TableChange.AddColumn) change;
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        alterSql.add(addColumnFieldDefinition(addColumn));
      } else if (change instanceof TableChange.RenameColumn) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        TableChange.RenameColumn renameColumn = (TableChange.RenameColumn) change;
        alterSql.add(renameColumnFieldDefinition(renameColumn, lazyLoadTable));
      } else if (change instanceof TableChange.UpdateColumnDefaultValue) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        TableChange.UpdateColumnDefaultValue updateColumnDefaultValue =
            (TableChange.UpdateColumnDefaultValue) change;
        alterSql.add(
            updateColumnDefaultValueFieldDefinition(
                updateColumnDefaultValue, lazyLoadTable, changes));
      } else if (change instanceof TableChange.UpdateColumnType) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        TableChange.UpdateColumnType updateColumnType = (TableChange.UpdateColumnType) change;
        alterSql.add(updateColumnTypeFieldDefinition(updateColumnType, lazyLoadTable));
      } else if (change instanceof TableChange.UpdateColumnComment) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        TableChange.UpdateColumnComment updateColumnComment =
            (TableChange.UpdateColumnComment) change;
        alterSql.add(updateColumnCommentFieldDefinition(updateColumnComment, lazyLoadTable));
      } else if (change instanceof TableChange.UpdateColumnPosition) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        TableChange.UpdateColumnPosition updateColumnPosition =
            (TableChange.UpdateColumnPosition) change;
        alterSql.add(updateColumnPositionFieldDefinition(updateColumnPosition, lazyLoadTable));
      } else if (change instanceof TableChange.DeleteColumn) {
        TableChange.DeleteColumn deleteColumn = (TableChange.DeleteColumn) change;
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        String deleteColSql = deleteColumnFieldDefinition(deleteColumn, lazyLoadTable);
        if (StringUtils.isNotEmpty(deleteColSql)) {
          alterSql.add(deleteColSql);
        }
      } else if (change instanceof TableChange.UpdateColumnNullability) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        alterSql.add(
            updateColumnNullabilityDefinition(
                (TableChange.UpdateColumnNullability) change, lazyLoadTable, changes));
      } else if (change instanceof TableChange.AddIndex) {
        alterSql.add(addIndexDefinition((TableChange.AddIndex) change));
      } else if (change instanceof TableChange.DeleteIndex) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        String deleteIndexSql =
            deleteIndexDefinition(lazyLoadTable, (TableChange.DeleteIndex) change);
        if (StringUtils.isNotEmpty(deleteIndexSql)) {
          alterSql.add(deleteIndexSql);
        }
      } else if (change instanceof TableChange.UpdateColumnAutoIncrement) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        alterSql.add(
            updateColumnAutoIncrementDefinition(
                lazyLoadTable, (TableChange.UpdateColumnAutoIncrement) change));
      } else {
        throw new IllegalArgumentException(
            "Unsupported table change type: " + change.getClass().getName());
      }
    }

    // Last modified comment
    if (null != updateComment) {
      String newComment = StringUtils.defaultString(updateComment.getNewComment());
      if (null == StringIdentifier.fromComment(newComment)) {
        // Detect and add Gravitino id.
        JdbcTable jdbcTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        StringIdentifier identifier = StringIdentifier.fromComment(jdbcTable.comment());
        if (null != identifier) {
          newComment = StringIdentifier.addToComment(identifier, newComment);
        }
      }
      alterSql.add("COMMENT '" + escapeSqlLiteral(newComment, '\'') + "'");
    }

    if (!setProperties.isEmpty()) {
      alterSql.add(generateTableProperties(setProperties));
    }

    if (CollectionUtils.isEmpty(alterSql)) {
      return "";
    }
    // Return the generated SQL statement
    String result = "ALTER TABLE " + quote(tableName) + "\n" + String.join(",\n", alterSql) + ";";
    LOG.info("Generated alter table:{}.{} sql: {}", databaseName, tableName, result);
    return result;
  }

  /**
   * {@inheritDoc}
   *
   * <p>MySQL requires the fractional seconds precision of CURRENT_TIMESTAMP to match the one of the
   * column: {@code DATETIME(6) DEFAULT CURRENT_TIMESTAMP} is rejected while {@code DATETIME(6)
   * DEFAULT CURRENT_TIMESTAMP(6)} is accepted. Columns without a precision, or with precision 0,
   * keep the bare CURRENT_TIMESTAMP.
   *
   * @see <a href="https://dev.mysql.com/doc/refman/8.0/en/timestamp-initialization.html">Automatic
   *     Initialization and Updating for TIMESTAMP and DATETIME</a>
   */
  @Override
  protected String renderDefaultValue(Type type, Expression defaultValue) {
    String rendered = super.renderDefaultValue(type, defaultValue);
    if (CURRENT_TIMESTAMP.equals(rendered) && type instanceof Types.TimestampType) {
      int precision = ((Types.TimestampType) type).precision();
      if (precision > 0) {
        return String.format("%s(%d)", rendered, precision);
      }
    }
    return rendered;
  }

  private String updateColumnAutoIncrementDefinition(
      JdbcTable table, TableChange.UpdateColumnAutoIncrement change) {
    if (change.fieldName().length > 1) {
      throw new UnsupportedOperationException("Nested column names are not supported");
    }
    String col = change.fieldName()[0];
    JdbcColumn column = getJdbcColumnFromTable(table, col);
    if (change.isAutoIncrement()) {
      Preconditions.checkArgument(
          Types.allowAutoIncrement(column.dataType()),
          "Auto increment is not allowed, type: " + column.dataType());
    }
    JdbcColumn updateColumn =
        JdbcColumn.builder()
            .withName(col)
            .withDefaultValue(column.defaultValue())
            .withNullable(column.nullable())
            .withType(column.dataType())
            .withComment(column.comment())
            .withAutoIncrement(change.isAutoIncrement())
            .build();
    return MODIFY_COLUMN + quote(col) + appendColumnDefinition(updateColumn, new StringBuilder());
  }

  @VisibleForTesting
  static String deleteIndexDefinition(
      JdbcTable lazyLoadTable, TableChange.DeleteIndex deleteIndex) {
    // Index names are case-insensitive in MySQL.
    boolean indexExists =
        Arrays.stream(lazyLoadTable.index())
            .anyMatch(index -> index.name().equalsIgnoreCase(deleteIndex.getName()));
    if (!indexExists) {
      // A missing index is a no-op when ifExists is set; return empty SQL to skip it.
      Preconditions.checkArgument(deleteIndex.isIfExists(), "Index does not exist");
      return "";
    }
    return "DROP INDEX " + quote(deleteIndex.getName());
  }

  private String updateColumnNullabilityDefinition(
      TableChange.UpdateColumnNullability change, JdbcTable table, TableChange... changes) {
    JdbcColumn column = validateUpdateColumnNullable(change, table);
    String col = change.fieldName()[0];
    JdbcColumn updateColumn = withPendingDefaultValueAndNullability(column, changes);
    return MODIFY_COLUMN + quote(col) + appendColumnDefinition(updateColumn, new StringBuilder());
  }

  @VisibleForTesting
  static String addIndexDefinition(TableChange.AddIndex addIndex) {
    StringBuilder sqlBuilder = new StringBuilder();
    sqlBuilder.append("ADD ");
    switch (addIndex.getType()) {
      case PRIMARY_KEY:
        if (null != addIndex.getName()
            && !StringUtils.equalsIgnoreCase(
                addIndex.getName(), Indexes.DEFAULT_PRIMARY_KEY_NAME)) {
          throw new IllegalArgumentException("Primary key name must be PRIMARY in MySQL");
        }
        sqlBuilder.append("PRIMARY KEY ");
        break;
      case UNIQUE_KEY:
        sqlBuilder.append("UNIQUE INDEX ").append(quote(addIndex.getName()));
        break;
      default:
        break;
    }
    sqlBuilder.append(" (").append(getIndexFieldStr(addIndex.getFieldNames())).append(")");
    return sqlBuilder.toString();
  }

  private String generateTableProperties(List<TableChange.SetProperty> setProperties) {
    return setProperties.stream()
        .map(
            setProperty -> generateTableProperty(setProperty.getProperty(), setProperty.getValue()))
        .collect(Collectors.joining(",\n"));
  }

  private String generateTableProperty(String key, String value) {
    Map<String, String> logicalProperties =
        TABLE_PROPERTIES_METADATA.convertFromJdbcProperties(Collections.singletonMap(key, value));
    Preconditions.checkArgument(
        !logicalProperties.isEmpty(),
        "Unsupported MySQL table option: %s. Supported options: %s",
        key,
        String.join(", ", MysqlTablePropertiesMetadata.GRAVITINO_CONFIG_TO_MYSQL.values()));
    String encoded =
        TABLE_PROPERTIES_METADATA.transformToJdbcProperties(logicalProperties).get(key);
    Preconditions.checkArgument(encoded != null, "MySQL table option %s cannot be null", key);
    return key + " = " + encoded;
  }

  private String updateColumnCommentFieldDefinition(
      TableChange.UpdateColumnComment updateColumnComment, JdbcTable jdbcTable) {
    String newComment = updateColumnComment.getNewComment();
    if (updateColumnComment.fieldName().length > 1) {
      throw new UnsupportedOperationException(MYSQL_NOT_SUPPORT_NESTED_COLUMN_MSG);
    }
    String col = updateColumnComment.fieldName()[0];
    JdbcColumn column = getJdbcColumnFromTable(jdbcTable, col);
    JdbcColumn updateColumn =
        JdbcColumn.builder()
            .withName(col)
            .withDefaultValue(column.defaultValue())
            .withNullable(column.nullable())
            .withType(column.dataType())
            .withComment(newComment)
            .withAutoIncrement(column.autoIncrement())
            .build();
    return MODIFY_COLUMN + quote(col) + appendColumnDefinition(updateColumn, new StringBuilder());
  }

  private String addColumnFieldDefinition(TableChange.AddColumn addColumn) {
    String dataType = typeConverter.fromGravitino(addColumn.getDataType());
    if (addColumn.fieldName().length > 1) {
      throw new UnsupportedOperationException(MYSQL_NOT_SUPPORT_NESTED_COLUMN_MSG);
    }
    String col = addColumn.fieldName()[0];

    StringBuilder columnDefinition = new StringBuilder();
    columnDefinition
        .append("ADD COLUMN ")
        .append(quote(col))
        .append(SPACE)
        .append(dataType)
        .append(SPACE);

    if (addColumn.isAutoIncrement()) {
      Preconditions.checkArgument(
          Types.allowAutoIncrement(addColumn.getDataType()),
          "Auto increment is not allowed, type: " + addColumn.getDataType());
      columnDefinition.append(MYSQL_AUTO_INCREMENT).append(SPACE);
    }

    if (!addColumn.isNullable()) {
      columnDefinition.append("NOT NULL ");
    }
    // Append comment if available
    if (StringUtils.isNotEmpty(addColumn.getComment())) {
      columnDefinition
          .append("COMMENT '")
          .append(escapeSqlLiteral(addColumn.getComment(), '\''))
          .append("' ");
    }

    // Append default value if available
    if (!Column.DEFAULT_VALUE_NOT_SET.equals(addColumn.getDefaultValue())) {
      columnDefinition
          .append("DEFAULT ")
          .append(renderDefaultValue(addColumn.getDataType(), addColumn.getDefaultValue()))
          .append(SPACE);
    }

    // Append position if available
    if (addColumn.getPosition() instanceof TableChange.First) {
      columnDefinition.append("FIRST");
    } else if (addColumn.getPosition() instanceof TableChange.After) {
      TableChange.After afterPosition = (TableChange.After) addColumn.getPosition();
      columnDefinition.append(AFTER).append(quote(afterPosition.getColumn()));
    } else if (addColumn.getPosition() instanceof TableChange.Default) {
      // do nothing, follow the default behavior of mysql
    } else {
      throw new IllegalArgumentException("Invalid column position.");
    }
    return columnDefinition.toString();
  }

  private String renameColumnFieldDefinition(
      TableChange.RenameColumn renameColumn, JdbcTable jdbcTable) {
    if (renameColumn.fieldName().length > 1) {
      throw new UnsupportedOperationException(MYSQL_NOT_SUPPORT_NESTED_COLUMN_MSG);
    }

    String oldColumnName = renameColumn.fieldName()[0];
    String newColumnName = renameColumn.getNewName();
    JdbcColumn column = getJdbcColumnFromTable(jdbcTable, oldColumnName);
    StringBuilder sqlBuilder =
        new StringBuilder("CHANGE COLUMN " + quote(oldColumnName) + SPACE + quote(newColumnName));
    JdbcColumn newColumn =
        JdbcColumn.builder()
            .withName(newColumnName)
            .withType(column.dataType())
            .withComment(column.comment())
            .withDefaultValue(column.defaultValue())
            .withNullable(column.nullable())
            .withAutoIncrement(column.autoIncrement())
            .build();
    return appendColumnDefinition(newColumn, sqlBuilder).toString();
  }

  private String updateColumnPositionFieldDefinition(
      TableChange.UpdateColumnPosition updateColumnPosition, JdbcTable jdbcTable) {
    if (updateColumnPosition.fieldName().length > 1) {
      throw new UnsupportedOperationException(MYSQL_NOT_SUPPORT_NESTED_COLUMN_MSG);
    }
    String col = updateColumnPosition.fieldName()[0];
    JdbcColumn column = getJdbcColumnFromTable(jdbcTable, col);
    StringBuilder columnDefinition = new StringBuilder();
    columnDefinition.append(MODIFY_COLUMN).append(quote(col));
    appendColumnDefinition(column, columnDefinition);
    if (updateColumnPosition.getPosition() instanceof TableChange.First) {
      columnDefinition.append("FIRST");
    } else if (updateColumnPosition.getPosition() instanceof TableChange.After) {
      TableChange.After afterPosition = (TableChange.After) updateColumnPosition.getPosition();
      columnDefinition.append(AFTER).append(quote(afterPosition.getColumn()));
    } else {
      Arrays.stream(jdbcTable.columns())
          .reduce((column1, column2) -> column2)
          .map(Column::name)
          .ifPresent(s -> columnDefinition.append(AFTER).append(quote(s)));
    }
    return columnDefinition.toString();
  }

  private String deleteColumnFieldDefinition(
      TableChange.DeleteColumn deleteColumn, JdbcTable jdbcTable) {
    if (deleteColumn.fieldName().length > 1) {
      throw new UnsupportedOperationException(MYSQL_NOT_SUPPORT_NESTED_COLUMN_MSG);
    }
    String col = deleteColumn.fieldName()[0];
    boolean colExists = true;
    try {
      getJdbcColumnFromTable(jdbcTable, col);
    } catch (NoSuchColumnException noSuchColumnException) {
      colExists = false;
    }
    if (!colExists) {
      if (BooleanUtils.isTrue(deleteColumn.getIfExists())) {
        return "";
      } else {
        throw new IllegalArgumentException("Delete column does not exist: " + col);
      }
    }
    return "DROP COLUMN " + quote(col);
  }

  private String updateColumnDefaultValueFieldDefinition(
      TableChange.UpdateColumnDefaultValue updateColumnDefaultValue,
      JdbcTable jdbcTable,
      TableChange... changes) {
    if (updateColumnDefaultValue.fieldName().length > 1) {
      throw new UnsupportedOperationException(MYSQL_NOT_SUPPORT_NESTED_COLUMN_MSG);
    }
    String col = updateColumnDefaultValue.fieldName()[0];
    JdbcColumn column = getJdbcColumnFromTable(jdbcTable, col);
    StringBuilder sqlBuilder = new StringBuilder(MODIFY_COLUMN + quote(col));
    JdbcColumn newColumn = withPendingDefaultValueAndNullability(column, changes);
    return appendColumnDefinition(newColumn, sqlBuilder).toString();
  }

  private String updateColumnTypeFieldDefinition(
      TableChange.UpdateColumnType updateColumnType, JdbcTable jdbcTable) {
    if (updateColumnType.fieldName().length > 1) {
      throw new UnsupportedOperationException(MYSQL_NOT_SUPPORT_NESTED_COLUMN_MSG);
    }
    String col = updateColumnType.fieldName()[0];
    JdbcColumn column = getJdbcColumnFromTable(jdbcTable, col);
    StringBuilder sqlBuilder = new StringBuilder(MODIFY_COLUMN + quote(col));
    Type newType = updateColumnType.getNewDataType();
    if (newType instanceof Type.CharacterType requested
        && requested.charset().isEmpty()
        && requested.collation().isEmpty()
        && column.dataType() instanceof Type.CharacterType existing) {
      newType =
          withCharacterMetadata(
              requested, existing.charset().orElse(null), existing.collation().orElse(null));
    }
    // The original column definition supplies all attributes unrelated to the type change.
    JdbcColumn newColumn = copyWithType(column, newType);
    return appendColumnDefinition(newColumn, sqlBuilder).toString();
  }

  private StringBuilder appendColumnDefinition(JdbcColumn column, StringBuilder sqlBuilder) {
    // Add data type
    sqlBuilder.append(SPACE).append(typeConverter.fromGravitino(column.dataType())).append(SPACE);

    // Add NOT NULL if the column is marked as such
    if (column.nullable()) {
      sqlBuilder.append("NULL ");
    } else {
      sqlBuilder.append("NOT NULL ");
    }

    // Add DEFAULT value if specified
    appendDefaultValue(column, sqlBuilder);

    // Add column auto_increment if specified
    if (column.autoIncrement()) {
      sqlBuilder.append(MYSQL_AUTO_INCREMENT).append(" ");
    }

    // Add column comment if specified
    if (StringUtils.isNotEmpty(column.comment())) {
      sqlBuilder.append("COMMENT '").append(escapeSqlLiteral(column.comment(), '\'')).append("' ");
    }
    return sqlBuilder;
  }

  private static String quote(String name) {
    return JdbcConnectorUtils.quoteIdentifier(name, '`');
  }

  /**
   * Verify the columns in the index.
   *
   * @param columns jdbc column
   * @param indexes table indexes
   */
  private static void validateIndexes(Index[] indexes, JdbcColumn[] columns) {
    Map<String, JdbcColumn> columnMap =
        Arrays.stream(columns).collect(Collectors.toMap(JdbcColumn::name, c -> c));
    for (Index index : indexes) {
      if (index.type() == Index.IndexType.UNIQUE_KEY) {
        // the auto increment column in the unique index must be not null
        for (String[] colNames : index.fieldNames()) {
          JdbcColumn column = columnMap.get(colNames[0]);
          Preconditions.checkArgument(
              column != null,
              "Column %s in the unique index %s does not exist in the table",
              colNames[0],
              index.name());
          Preconditions.checkArgument(
              !(column.autoIncrement() && column.nullable()),
              "Auto increment column %s in the unique index %s must be a not null column",
              colNames[0],
              index.name());
        }
      }

      if (index.type() == Index.IndexType.PRIMARY_KEY) {
        // the column in the primary key must be not null
        for (String[] colNames : index.fieldNames()) {
          JdbcColumn column = columnMap.get(colNames[0]);
          Preconditions.checkArgument(
              column != null,
              "Column %s in the primary key does not exist in the table",
              colNames[0]);
          Preconditions.checkArgument(
              !column.nullable(),
              "Column %s in the primary key must be a not null column",
              colNames[0]);
        }
      }
    }
  }

  @Override
  public Integer calculateDatetimePrecision(String typeName, int columnSize, int scale) {
    String upperTypeName = typeName.toUpperCase();

    // Check driver version compatibility first
    boolean isDatetimeType =
        "TIME".equals(upperTypeName)
            || "TIMESTAMP".equals(upperTypeName)
            || "DATETIME".equals(upperTypeName);

    if (isDatetimeType) {
      String driverVersion = getMySQLDriverVersion();
      if (driverVersion != null && !isMySQLDriverVersionSupported(driverVersion)) {
        LOG.warn(
            "MySQL driver version {} is below 8.0.16, columnSize may not be accurate for precision "
                + "calculation. Falling back to information_schema for the {} precision.",
            driverVersion,
            upperTypeName);
        return null;
      }
    }

    switch (upperTypeName) {
      case "TIME":
        // TIME format: 'HH:MM:SS' (8 chars) + decimal point + precision
        return columnSize >= TIME_FORMAT_WITH_DOT.length()
            ? columnSize - TIME_FORMAT_WITH_DOT.length()
            : 0;
      case "TIMESTAMP":
      case "DATETIME":
        // TIMESTAMP/DATETIME format: 'YYYY-MM-DD HH:MM:SS' (19 chars) + decimal point + precision
        return columnSize >= DATETIME_FORMAT_WITH_DOT.length()
            ? columnSize - DATETIME_FORMAT_WITH_DOT.length()
            : 0;
    }
    return null;
  }
}
