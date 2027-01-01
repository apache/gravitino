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
package org.apache.gravitino.catalog.doris.operation;

import static org.apache.gravitino.catalog.doris.DorisCatalog.DORIS_TABLE_PROPERTIES_META;
import static org.apache.gravitino.catalog.doris.DorisTablePropertiesMetadata.DEFAULT_REPLICATION_FACTOR_IN_SERVER_SIDE;
import static org.apache.gravitino.catalog.doris.DorisTablePropertiesMetadata.LIGHT_SCHEMA_CHANGE;
import static org.apache.gravitino.catalog.doris.DorisTablePropertiesMetadata.REPLICATION_ALLOCATION;
import static org.apache.gravitino.catalog.doris.DorisTablePropertiesMetadata.REPLICATION_FACTOR;
import static org.apache.gravitino.catalog.doris.utils.DorisUtils.generatePartitionSqlFragment;
import static org.apache.gravitino.catalog.jdbc.utils.JdbcConnectorUtils.escapeSqlLiteral;
import static org.apache.gravitino.rel.Column.DEFAULT_VALUE_NOT_SET;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.sql.rowset.CachedRowSet;
import javax.sql.rowset.RowSetProvider;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.catalog.doris.converter.DorisColumnDefaultValueConverter;
import org.apache.gravitino.catalog.doris.utils.DorisUtils;
import org.apache.gravitino.catalog.jdbc.JdbcColumn;
import org.apache.gravitino.catalog.jdbc.JdbcTable;
import org.apache.gravitino.catalog.jdbc.operation.JdbcTablePartitionOperations;
import org.apache.gravitino.catalog.jdbc.operation.MysqlCompatibleTableOperations;
import org.apache.gravitino.catalog.jdbc.utils.JdbcConnectorUtils;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchColumnException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Strategy;
import org.apache.gravitino.rel.expressions.literals.Literal;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.partitions.ListPartition;
import org.apache.gravitino.rel.partitions.RangePartition;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.utils.ExceptionMessages;

/** Table operations for Apache Doris. */
public class DorisTableOperations extends MysqlCompatibleTableOperations {
  private static final String DORIS_AUTO_INCREMENT = "AUTO_INCREMENT";
  private static final String NEW_LINE = "\n";
  private static final Pattern INDEX_PROPERTY_PATTERN =
      Pattern.compile("\\s*\"([^\"]*)\"\\s*=\\s*\"([^\"]*)\"\\s*(,)?\\s*");
  private static final Pattern DORIS_VERSION_PATTERN =
      Pattern.compile("(\\d+\\.\\d+\\.\\d+\\.?\\d*)");

  @Override
  public JdbcTablePartitionOperations createJdbcTablePartitionOperations(JdbcTable loadedTable) {
    return new DorisTablePartitionOperations(
        dataSource, loadedTable, exceptionMapper, typeConverter);
  }

  /** {@inheritDoc} */
  @Override
  public void create(
      String databaseName,
      String tableName,
      JdbcColumn[] columns,
      @Nullable String comment,
      Map<String, String> properties,
      Transform[] partitioning,
      Distribution distribution,
      Index[] indexes,
      @Nullable SortOrder[] sortOrders) {
    super.create(
        databaseName,
        tableName,
        columns,
        comment,
        properties,
        partitioning,
        distribution,
        indexes,
        sortOrders);
    if (StringUtils.isEmpty(comment)) {
      return;
    }

    // Doris 2.1.0's Nereids CREATE TABLE path can discard the table comment. Repair it only
    // when necessary, without changing the planner on the pooled connection. Keep the full
    // comment, including the Gravitino identifier, so subsequent loads retain table identity.
    //
    // The check runs on every Doris version on purpose: JdbcCatalogOperations always appends the
    // Gravitino identifier, so each CREATE pays one information_schema lookup. Gating on the
    // server version would cost a comparable extra query per CREATE, and comparing the stored
    // comment also covers other versions or planner settings that drop it. ALTER privilege is
    // needed only when the stored comment actually differs.
    try (Connection connection = getConnection(databaseName)) {
      if (!comment.equals(loadTableComment(connection, databaseName, tableName))) {
        JdbcConnectorUtils.executeUpdate(
            connection,
            "ALTER TABLE "
                + quote(tableName)
                + " MODIFY COMMENT \""
                + escapeSqlLiteral(comment, '"')
                + "\"");
      }
    } catch (SQLException | NoSuchTableException e) {
      throw new GravitinoRuntimeException(
          e,
          "Table %s.%s was created in Doris, but its comment could not be verified or restored. "
              + "The table may be missing its Gravitino identifier. "
              + "Drop the created table in Doris before retrying creation.",
          databaseName,
          tableName);
    }
  }

  @Override
  protected String generateCreateTableSql(
      String tableName,
      JdbcColumn[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitioning,
      Distribution distribution,
      Index[] indexes) {

    if (LOG.isDebugEnabled()) {
      LOG.debug("generateCreateTableSql: tableName={}, indexCount={}", tableName, indexes.length);
    }

    validateIncrementCol(columns, indexes);
    validateDistribution(distribution, columns);

    // Doris auto-increment requires 2.1.0+. Validate before delegating to base class.
    Optional<String> createTableDorisVersion = validateAutoIncrementVersion(columns);
    boolean useDoubleQuotedStringDefaults =
        useDoubleQuotedCreateTableStringDefaults(columns, createTableDorisVersion);

    StringBuilder sqlBuilder = new StringBuilder();

    sqlBuilder.append(String.format("CREATE TABLE %s (", quote(tableName))).append(NEW_LINE);

    // Add columns
    sqlBuilder.append(
        Arrays.stream(columns)
            .map(
                column -> {
                  StringBuilder columnsSql = new StringBuilder();
                  columnsSql.append(SPACE).append(quote(column.name()));
                  appendColumnDefinition(column, columnsSql, useDoubleQuotedStringDefaults);
                  return columnsSql.toString();
                })
            .collect(Collectors.joining(",\n")));

    appendIndexesSql(indexes, sqlBuilder);

    sqlBuilder.append(NEW_LINE).append(")");

    // Add Doris table model key declaration (UNIQUE KEY / DUPLICATE KEY).
    // PRIMARY_KEY and UNIQUE_KEY indexes are filtered from the INDEX clause and instead emitted
    // here as table-model keys, which is the correct Doris DDL position.
    // This must appear AFTER the closing ')' and BEFORE DISTRIBUTED BY, per Doris grammar:
    // LEFT_PAREN columnDefs indexDefs? RIGHT_PAREN (UNIQUE KEY keys)? DISTRIBUTED BY ...
    appendTableModelKeySql(indexes, sqlBuilder);

    // Add table comment if specified
    if (StringUtils.isNotEmpty(comment)) {
      sqlBuilder.append(" COMMENT \"").append(escapeSqlLiteral(comment, '"')).append("\"");
    }

    // Add Partition Info
    appendPartitionSql(partitioning, columns, sqlBuilder);

    // Add distribution info
    if (distribution.strategy() == Strategy.HASH) {
      sqlBuilder.append(NEW_LINE).append(" DISTRIBUTED BY HASH(");
      sqlBuilder.append(
          Arrays.stream(distribution.expressions())
              .map(column -> quote(column.toString()))
              .collect(Collectors.joining(", ")));
      sqlBuilder.append(")");
    } else if (distribution.strategy() == Strategy.EVEN) {
      sqlBuilder.append(NEW_LINE).append(" DISTRIBUTED BY ").append("RANDOM");
    }

    if (distribution.number() != 0) {
      sqlBuilder.append(" BUCKETS ").append(DorisUtils.toBucketNumberString(distribution.number()));
    }

    properties = appendNecessaryProperties(properties);
    // Add table properties
    sqlBuilder.append(NEW_LINE).append(DorisUtils.generatePropertiesSql(properties));

    // Return the generated SQL statement
    String result = sqlBuilder.toString();

    LOG.info("Generated create table:{} sql: {}", tableName, result);
    return result;
  }

  @VisibleForTesting
  Map<String, String> appendNecessaryProperties(Map<String, String> properties) {
    Map<String, String> resultMap;
    if (properties == null) {
      resultMap = new HashMap<>();
    } else {
      resultMap = new HashMap<>(properties);
    }

    Preconditions.checkArgument(
        !resultMap.containsKey(REPLICATION_FACTOR)
            || !resultMap.containsKey(REPLICATION_ALLOCATION),
        "Properties '%s' and '%s' cannot be set at the same time",
        REPLICATION_FACTOR,
        REPLICATION_ALLOCATION);

    // If the backend server is less than DEFAULT_REPLICATION_FACTOR_IN_SERVER_SIDE (3), we need to
    // set the property 'replication_num' to 1 explicitly.
    if (!resultMap.containsKey(REPLICATION_FACTOR)
        && !resultMap.containsKey(REPLICATION_ALLOCATION)) {
      // Try to check the number of backend servers using `show backends`, this SQL is supported by
      // all versions of Doris
      String query = "show backends";

      try (Connection connection = dataSource.getConnection();
          Statement statement = connection.createStatement();
          ResultSet resultSet = statement.executeQuery(query)) {
        int backendCount = 0;
        while (resultSet.next()) {
          String alive = resultSet.getString("Alive");
          if ("true".equalsIgnoreCase(alive)) {
            backendCount++;
          }
        }
        if (backendCount < DEFAULT_REPLICATION_FACTOR_IN_SERVER_SIDE) {
          resultMap.put(
              REPLICATION_FACTOR,
              DORIS_TABLE_PROPERTIES_META
                  .propertyEntries()
                  .get(REPLICATION_FACTOR)
                  .getDefaultValue()
                  .toString());
        }
      } catch (Exception e) {
        throw ExceptionMessages.wrap("Failed to get the number of backend servers", e);
      }
    }

    return resultMap;
  }

  private static void validateDistribution(Distribution distribution, JdbcColumn[] columns) {
    Preconditions.checkArgument(null != distribution, "Doris must set distribution");

    Preconditions.checkArgument(
        Strategy.HASH == distribution.strategy() || Strategy.EVEN == distribution.strategy(),
        "Doris only supports HASH or EVEN(RANDOM) distribution strategy");

    if (distribution.strategy() == Strategy.HASH) {
      // Check if the distribution column exists
      Arrays.stream(distribution.expressions())
          .forEach(
              expression ->
                  Preconditions.checkArgument(
                      Arrays.stream(columns)
                          .anyMatch(
                              column -> column.name().equalsIgnoreCase(expression.toString())),
                      "Distribution column "
                          + expression
                          + " does not exist in the table columns"));
    } else if (distribution.strategy() == Strategy.EVEN) {
      Preconditions.checkArgument(
          distribution.expressions().length == 0,
          "Doris does not support distribution column in EVEN distribution strategy");
    }
  }

  /**
   * Validates that the Doris server version supports AUTO_INCREMENT columns. AUTO_INCREMENT was
   * introduced in Doris 2.1.0. On older versions, the SQL parser does not recognize the
   * AUTO_INCREMENT keyword and returns a syntax error.
   */
  private Optional<String> validateAutoIncrementVersion(JdbcColumn[] columns) {
    boolean hasAutoIncrement = Arrays.stream(columns).anyMatch(Column::autoIncrement);
    if (!hasAutoIncrement) {
      return Optional.empty();
    }
    String version = getDorisVersion("AUTO_INCREMENT compatibility check");
    if (!isVersionAtLeast(version, 2, 1, 0)) {
      throw new UnsupportedOperationException(
          "AUTO_INCREMENT requires Doris 2.1.0 or later. Current server version: " + version);
    }
    return Optional.of(version);
  }

  /**
   * Returns whether CREATE TABLE string defaults must use Doris double-quoted literals. The Doris
   * version is looked up only when a string default contains a quote or backslash, since plain
   * strings render the same in both forms.
   */
  private boolean useDoubleQuotedCreateTableStringDefaults(
      JdbcColumn[] columns, Optional<String> dorisVersion) {
    boolean needsVersion =
        Arrays.stream(columns)
            .map(Column::defaultValue)
            .filter(DorisColumnDefaultValueConverter::isNonNullStringLiteral)
            .map(defaultValue -> String.valueOf(((Literal<?>) defaultValue).value()))
            .anyMatch(
                value ->
                    value.indexOf('\'') >= 0
                        || value.indexOf('"') >= 0
                        || value.indexOf('\\') >= 0);
    return needsVersion
        && isVersionAtLeast(
            dorisVersion.orElseGet(
                () -> getDorisVersion("CREATE TABLE default literal compatibility check")),
            2,
            1,
            0);
  }

  private String getDorisVersion(String purpose) {
    Preconditions.checkState(dataSource != null, "dataSource is required for version validation");
    String version = null;
    SQLException frontendsQueryFailure = null;
    try (Connection connection = dataSource.getConnection()) {
      // FRONTENDS() is readable with the default information_schema SELECT privilege on Doris
      // 3.0.6.2, while SHOW FRONTENDS requires ADMIN/OPERATOR there. Older Doris releases such as
      // 1.2.x do not support the table-valued function, so retain SHOW FRONTENDS as a fallback.
      try (Statement stmt = connection.createStatement();
          ResultSet rs = stmt.executeQuery("SELECT Version FROM FRONTENDS()")) {
        if (rs.next()) {
          version = extractDorisVersion(rs.getString(1));
        }
      } catch (SQLException e) {
        frontendsQueryFailure = e;
      }

      if (version == null) {
        try (Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SHOW FRONTENDS")) {
          ResultSetMetaData meta = rs.getMetaData();
          int versionCol = -1;
          for (int i = 1; i <= meta.getColumnCount(); i++) {
            if ("Version".equalsIgnoreCase(meta.getColumnLabel(i))) {
              versionCol = i;
              break;
            }
          }
          if (rs.next() && versionCol > 0) {
            version = extractDorisVersion(rs.getString(versionCol));
          }
        } catch (SQLException e) {
          if (frontendsQueryFailure != null) {
            e.addSuppressed(frontendsQueryFailure);
          }
          throw e;
        }
      }
    } catch (SQLException e) {
      throw new UnsupportedOperationException(
          "Unable to determine Doris version for "
              + purpose
              + ". "
              + "Ensure the connection user can query FRONTENDS() or, on older Doris versions, "
              + "has permission to execute SHOW FRONTENDS, and the Doris FE is reachable.",
          e);
    }
    if (version == null) {
      throw new UnsupportedOperationException(
          "Unable to determine Doris version for "
              + purpose
              + ". "
              + "Ensure the connection user can query FRONTENDS() or, on older Doris versions, "
              + "has permission to execute SHOW FRONTENDS, and the Doris FE is reachable.");
    }
    return version;
  }

  @Nullable
  private static String extractDorisVersion(@Nullable String versionString) {
    if (versionString == null) {
      return null;
    }
    Matcher matcher = DORIS_VERSION_PATTERN.matcher(versionString);
    return matcher.find() ? matcher.group(1) : null;
  }

  @VisibleForTesting
  static boolean isVersionAtLeast(String version, int major, int minor, int patch) {
    if (version == null || version.isEmpty()) {
      return false;
    }
    // Strip any suffix like "-rc01" or "-beta"
    String normalized = version.split("-")[0].trim();
    String[] parts = normalized.split("\\.");
    try {
      int vMajor = Integer.parseInt(parts[0]);
      if (vMajor != major) {
        return vMajor > major;
      }
      int vMinor = parts.length > 1 ? Integer.parseInt(parts[1]) : 0;
      if (vMinor != minor) {
        return vMinor > minor;
      }
      int vPatch = parts.length > 2 ? Integer.parseInt(parts[2]) : 0;
      return vPatch >= patch;
    } catch (NumberFormatException e) {
      LOG.warn("Failed to parse Doris version: {}", version, e);
      return false;
    }
  }

  private static void appendIndexesSql(Index[] indexes, StringBuilder sqlBuilder) {
    if (indexes.length == 0) {
      return;
    }

    // Filter out UNIQUE_KEY indexes — they are table model keys in Doris,
    // defined via UNIQUE KEY(col) syntax. PRIMARY_KEY is kept in the INDEX clause
    // to maintain backward compatibility with Doris 1.2.x (SHOW INDEX returns
    // secondary indexes, not table model keys).
    List<Index> nonKeyIndexes =
        Arrays.stream(indexes)
            .filter(index -> index.type() != Index.IndexType.UNIQUE_KEY)
            .collect(Collectors.toList());

    if (nonKeyIndexes.isEmpty()) {
      return;
    }

    String indexSql =
        nonKeyIndexes.stream()
            .map(
                index -> {
                  String fieldName =
                      requireSingleTopLevelIndexField(index.name(), index.fieldNames());
                  String usingClause = mapIndexTypeToUsingClause(index.type());
                  String propertiesSql =
                      generateIndexPropertiesSql(index.type(), index.properties());
                  if (usingClause.isEmpty()) {
                    return String.format("INDEX %s (%s)", quote(index.name()), quote(fieldName))
                        + propertiesSql;
                  }
                  return String.format(
                          "INDEX %s (%s) %s", quote(index.name()), quote(fieldName), usingClause)
                      + propertiesSql;
                })
            .collect(Collectors.joining(",\n"));

    sqlBuilder.append(",").append(NEW_LINE).append(indexSql);
  }

  private static String mapIndexTypeToUsingClause(Index.IndexType indexType) {
    switch (indexType) {
      case PRIMARY_KEY:
        // PRIMARY_KEY stays in the INDEX clause (not filtered) for backward compatibility
        // with Doris 1.2.x. No USING clause — Doris defaults to the appropriate index type.
        return "";
      case UNIQUE_KEY:
        throw new IllegalStateException(
            "UNIQUE_KEY should be filtered out before index SQL generation, got: " + indexType);
      case INVERTED:
        return "USING INVERTED";
      case BITMAP:
        // Omit the USING clause for BITMAP indexes to maintain backward compatibility.
        // Doris 1.2.x defaults bare INDEX to BITMAP; 3.0+/4.0+ defaults to INVERTED.
        // The read path (mapDorisIndexType) maps BITMAP->INVERTED for cross-version consistency.
        // Note: Doris 4.0.6 removed BITMAP from Nereids grammar (USING only accepts
        // INVERTED/NGRAM_BF/ANN), so emitting USING BITMAP would fail on 4.0.x.
        return "";
      case VECTOR:
        return "USING ANN";
      default:
        // Doris does not support BTREE as an explicit USING clause for non-key indexes.
        // Known types that reach here (e.g. BLOOMFILTER) are table-level properties, not indexes.
        throw new UnsupportedOperationException(
            "Doris does not support index type " + indexType + " via ADD INDEX syntax");
    }
  }

  private static void appendTableModelKeySql(Index[] indexes, StringBuilder sqlBuilder) {
    // Emit UNIQUE KEY table model declaration for UNIQUE_KEY index type.
    // PRIMARY_KEY is kept in the INDEX clause (not here) for backward compatibility
    // with Doris 1.2.x — SHOW INDEX returns secondary indexes, not table model keys.
    // Note: Doris requires key columns to be an ordered prefix of the schema.
    // The caller must ensure the key column is the first column in the table definition.
    long uniqueKeyCount =
        Arrays.stream(indexes).filter(index -> index.type() == Index.IndexType.UNIQUE_KEY).count();
    Preconditions.checkArgument(
        uniqueKeyCount <= 1,
        "Doris table model key can have at most one UNIQUE_KEY index, got: %s",
        uniqueKeyCount);

    Arrays.stream(indexes)
        .filter(index -> index.type() == Index.IndexType.UNIQUE_KEY)
        .findFirst()
        .ifPresent(
            keyIndex -> {
              String cols =
                  Arrays.stream(keyIndex.fieldNames())
                      .map(field -> quote(field[0]))
                      .collect(Collectors.joining(", "));
              sqlBuilder.append(NEW_LINE).append("UNIQUE KEY(").append(cols).append(")");
            });
  }

  private static void appendPartitionSql(
      Transform[] partitioning, JdbcColumn[] columns, StringBuilder sqlBuilder) {
    if (ArrayUtils.isEmpty(partitioning)) {
      return;
    }
    Preconditions.checkArgument(
        partitioning.length == 1, "Composite partition type is not supported");

    StringBuilder partitionSqlBuilder;
    Set<String> columnNames =
        Arrays.stream(columns).map(JdbcColumn::name).collect(Collectors.toSet());

    if (partitioning[0] instanceof Transforms.RangeTransform) {
      // We do not support multi-column range partitioning in doris for now
      Transforms.RangeTransform rangePartition = (Transforms.RangeTransform) partitioning[0];
      partitionSqlBuilder = generateRangePartitionSql(rangePartition, columnNames);
    } else if (partitioning[0] instanceof Transforms.ListTransform) {
      Transforms.ListTransform listPartition = (Transforms.ListTransform) partitioning[0];
      partitionSqlBuilder = generateListPartitionSql(listPartition, columnNames);
    } else {
      throw new IllegalArgumentException("Unsupported partition type of Doris");
    }

    sqlBuilder.append(partitionSqlBuilder);
  }

  private static StringBuilder generateRangePartitionSql(
      Transforms.RangeTransform rangePartition, Set<String> columnNames) {
    Preconditions.checkArgument(
        rangePartition.fieldName().length == 1, "Doris partition does not support nested field");
    Preconditions.checkArgument(
        columnNames.contains(rangePartition.fieldName()[0]),
        "The partition field must be one of the columns");

    StringBuilder partitionSqlBuilder = new StringBuilder(NEW_LINE);
    String partitionDefinition =
        String.format(" PARTITION BY RANGE(%s)", quote(rangePartition.fieldName()[0]));
    partitionSqlBuilder.append(partitionDefinition).append(NEW_LINE).append("(");

    // Assign range partitions
    RangePartition[] assignments = rangePartition.assignments();
    if (!ArrayUtils.isEmpty(assignments)) {
      String partitionSqlFragments =
          Arrays.stream(assignments)
              .map(DorisUtils::generatePartitionSqlFragment)
              .collect(Collectors.joining("," + NEW_LINE));
      partitionSqlBuilder.append(NEW_LINE).append(partitionSqlFragments);
    }

    partitionSqlBuilder.append(NEW_LINE).append(")");
    return partitionSqlBuilder;
  }

  private static StringBuilder generateListPartitionSql(
      Transforms.ListTransform listPartition, Set<String> columnNames) {
    ImmutableList.Builder<String> partitionColumnsBuilder = ImmutableList.builder();
    String[][] filedNames = listPartition.fieldNames();
    for (String[] filedName : filedNames) {
      Preconditions.checkArgument(
          filedName.length == 1, "Doris partition does not support nested field");
      Preconditions.checkArgument(
          columnNames.contains(filedName[0]), "The partition field must be one of the columns");

      partitionColumnsBuilder.add(quote(filedName[0]));
    }
    String partitionColumns =
        partitionColumnsBuilder.build().stream().collect(Collectors.joining(","));

    StringBuilder partitionSqlBuilder = new StringBuilder(NEW_LINE);
    String partitionDefinition = String.format(" PARTITION BY LIST(%s)", partitionColumns);
    partitionSqlBuilder.append(partitionDefinition).append(NEW_LINE).append("(");

    // Assign list partitions
    ListPartition[] assignments = listPartition.assignments();
    if (!ArrayUtils.isEmpty(assignments)) {
      ImmutableList.Builder<String> partitions = ImmutableList.builder();
      for (ListPartition part : assignments) {
        Literal<?>[][] lists = part.lists();
        Preconditions.checkArgument(
            lists.length > 0, "The number of values in list partition must be greater than 0");
        Preconditions.checkArgument(
            Arrays.stream(lists).allMatch(p -> p.length == filedNames.length),
            "The number of partitioning columns must be consistent");

        partitions.add(generatePartitionSqlFragment(part));
      }
      partitionSqlBuilder
          .append(NEW_LINE)
          .append(partitions.build().stream().collect(Collectors.joining("," + NEW_LINE)));
    }

    partitionSqlBuilder.append(NEW_LINE).append(")");
    return partitionSqlBuilder;
  }

  @Override
  protected boolean getAutoIncrementInfo(ResultSet resultSet) throws SQLException {
    return "YES".equalsIgnoreCase(resultSet.getString("IS_AUTOINCREMENT"));
  }

  @Override
  protected Map<String, String> getTableProperties(Connection connection, String tableName)
      throws SQLException {

    String showCreateTableSQL = String.format("SHOW CREATE TABLE %s", quote(tableName));

    StringBuilder createTableSqlSb = new StringBuilder();
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(showCreateTableSQL)) {
      while (resultSet.next()) {
        createTableSqlSb.append(resultSet.getString("Create Table"));
      }
    }

    String createTableSql = createTableSqlSb.toString();

    if (StringUtils.isEmpty(createTableSql)) {
      throw new NoSuchTableException(
          "Table %s does not exist in %s.", tableName, connection.getCatalog());
    }

    return Collections.unmodifiableMap(DorisUtils.extractPropertiesFromSql(createTableSql));
  }

  @Override
  protected List<Index> getIndexes(Connection connection, String databaseName, String tableName)
      throws SQLException {
    String sql = String.format("SHOW INDEX FROM %s FROM %s", quote(tableName), quote(databaseName));

    // get Indexes from SQL
    try (PreparedStatement preparedStatement = connection.prepareStatement(sql);
        ResultSet resultSet = preparedStatement.executeQuery()) {

      // Check which optional columns are available on this Doris version.
      boolean hasIndexType = false;
      boolean hasProperties = false;
      ResultSetMetaData metaData = resultSet.getMetaData();
      for (int i = 1; i <= metaData.getColumnCount(); i++) {
        if ("Index_type".equals(metaData.getColumnName(i))) {
          hasIndexType = true;
        } else if ("Properties".equals(metaData.getColumnName(i))) {
          hasProperties = true;
        }
      }

      List<Index> indexes = new ArrayList<>();
      while (resultSet.next()) {
        String indexName = resultSet.getString("Key_name");
        String columnName = resultSet.getString("Column_name");
        String dorisIndexType = hasIndexType ? resultSet.getString("Index_type") : null;
        // Preserve the legacy PRIMARY mapping unless authoritative metadata identifies NGRAM_BF,
        // which must fail closed.
        Index.IndexType gravitinoIndexType;
        if ("PRIMARY".equals(indexName) && !"NGRAM_BF".equalsIgnoreCase(dorisIndexType)) {
          gravitinoIndexType = Index.IndexType.PRIMARY_KEY;
        } else if (hasIndexType) {
          gravitinoIndexType = mapDorisIndexType(dorisIndexType, indexName);
        } else {
          gravitinoIndexType = mapDorisIndexType(null, indexName);
        }
        Map<String, String> indexProperties = Collections.emptyMap();
        if (hasProperties && "INVERTED".equalsIgnoreCase(dorisIndexType)) {
          indexProperties = parseIndexProperties(resultSet.getString("Properties"), indexName);
        }
        indexes.add(
            Indexes.of(
                gravitinoIndexType, indexName, new String[][] {{columnName}}, indexProperties));
      }
      return indexes;
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @VisibleForTesting
  static Index.IndexType mapDorisIndexType(String indexType, String indexName) {
    if (indexType == null) {
      // Index_type column unavailable (Doris 1.2.x) or returned null.
      // In Doris 1.2.x, all indexes are BTREE-based key indexes. Without Index_type we
      // cannot distinguish UNIQUE_KEY from PRIMARY_KEY, so infer from index name:
      // "PRIMARY" is the primary key, everything else defaults to UNIQUE_KEY (matching
      // the BTREE case below).
      if ("PRIMARY".equals(indexName)) {
        return Index.IndexType.PRIMARY_KEY;
      }
      LOG.warn(
          "Index_type is null for index '{}', defaulting to UNIQUE_KEY. "
              + "Load table metadata from Doris 3.0+ for accurate index type mapping.",
          indexName);
      return Index.IndexType.UNIQUE_KEY;
    }
    switch (indexType.toUpperCase(Locale.ROOT)) {
      case "BTREE":
        if ("PRIMARY".equals(indexName)) {
          return Index.IndexType.PRIMARY_KEY;
        }
        return Index.IndexType.UNIQUE_KEY;
      case "INVERTED":
        return Index.IndexType.INVERTED;
      case "BITMAP":
        // Doris 4.0.6 removed BITMAP from Nereids grammar (USING clause only accepts
        // INVERTED/NGRAM_BF/ANN). Map BITMAP to INVERTED for cross-version compatibility,
        // matching the write path in mapIndexTypeToUsingClause.
        return Index.IndexType.INVERTED;
      case "BLOOMFILTER":
        return Index.IndexType.DATA_SKIPPING_BLOOM_FILTER;
      case "ANN":
        return Index.IndexType.VECTOR;
      case "NGRAM_BF":
        throw new UnsupportedOperationException(
            String.format(
                "Doris index '%s' uses unsupported native index type 'NGRAM_BF'", indexName));
      default:
        LOG.warn(
            "Unknown Doris index type '{}' for index '{}', falling back to INVERTED",
            indexType,
            indexName);
        return Index.IndexType.INVERTED;
    }
  }

  @Override
  protected Transform[] getTablePartitioning(
      Connection connection, String databaseName, String tableName) throws SQLException {
    String showCreateTableSql = String.format("SHOW CREATE TABLE %s", quote(tableName));
    try (Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery(showCreateTableSql)) {
      StringBuilder createTableSql = new StringBuilder();
      if (result.next()) {
        createTableSql.append(result.getString("Create Table"));
      }
      Optional<Transform> transform =
          DorisUtils.extractPartitionInfoFromSql(createTableSql.toString());
      return transform.map(t -> new Transform[] {t}).orElse(Transforms.EMPTY_TRANSFORM);
    }
  }

  /** {@inheritDoc} */
  @Override
  protected ResultSet getColumns(Connection connection, String databaseName, String tableName)
      throws SQLException {
    CachedRowSet columns = RowSetProvider.newFactory().createCachedRowSet();
    try {
      try (ResultSet metadata = super.getColumns(connection, databaseName, tableName)) {
        columns.populate(metadata);
      }

      // Doris 1.2 can expose LARGEINT as INT through MySQL JDBC metadata. Only query native
      // types when the target table has an INT column that may need correction.
      boolean hasIntColumn = false;
      while (columns.next()) {
        // JDBC treats underscores and percent signs in table names as wildcard patterns.
        if (tableName.equals(columns.getString("TABLE_NAME"))
            && "INT".equalsIgnoreCase(columns.getString("TYPE_NAME"))) {
          hasIntColumn = true;
          break;
        }
      }
      columns.beforeFirst();
      if (!hasIntColumn) {
        return columns;
      }

      // Restore the native type before converting both the column type and its default value.
      Set<String> largeIntColumns = new HashSet<>();
      String sql =
          "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS"
              + " WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
      try (PreparedStatement statement = connection.prepareStatement(sql)) {
        statement.setString(1, databaseName);
        statement.setString(2, tableName);
        try (ResultSet result = statement.executeQuery()) {
          while (result.next()) {
            if ("largeint".equalsIgnoreCase(result.getString("COLUMN_TYPE"))) {
              largeIntColumns.add(result.getString("COLUMN_NAME"));
            }
          }
        }
      }
      while (columns.next()) {
        // JDBC treats underscores and percent signs in table names as wildcard patterns.
        if (tableName.equals(columns.getString("TABLE_NAME"))
            && largeIntColumns.contains(columns.getString("COLUMN_NAME"))) {
          columns.updateString("TYPE_NAME", "largeint");
          columns.updateRow();
        }
      }
      columns.beforeFirst();
      return columns;
    } catch (SQLException | RuntimeException e) {
      columns.close();
      throw e;
    }
  }

  @Override
  protected void correctJdbcTableFields(
      Connection connection, String databaseName, String tableName, JdbcTable.Builder tableBuilder)
      throws SQLException {
    if (StringUtils.isNotEmpty(tableBuilder.comment())
        && !"OLAP".equalsIgnoreCase(tableBuilder.comment())) {
      return;
    }

    // Doris JDBC metadata can report the OLAP engine as REMARKS. Query the actual table comment
    // from information_schema when REMARKS is empty or contains that engine name. Preserve the
    // Gravitino ID suffix so JdbcCatalogOperations can extract it when loading the table.
    try {
      tableBuilder.withComment(loadTableComment(connection, databaseName, tableName));
    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }

    getTableStatus(connection, databaseName, tableName);
  }

  protected void getTableStatus(Connection connection, String databaseName, String tableName) {
    // sql is `SHOW ALTER TABLE COLUMN WHERE TableName = 'test_table'`
    // database name must be specified in connection, so the SQL do not need to specify database
    // name
    String sql =
        String.format(
            "SHOW ALTER TABLE COLUMN WHERE TableName = '%s' ORDER BY JobId DESC limit 1",
            escapeSqlLiteral(tableName, '\''));

    // Just print each column name and type from resultSet
    // TODO: add to table properties or other fields
    try (PreparedStatement preparedStatement = connection.prepareStatement(sql);
        ResultSet resultSet = preparedStatement.executeQuery()) {

      StringBuilder jobStatus = new StringBuilder();
      while (resultSet.next()) {
        int columnCount = resultSet.getMetaData().getColumnCount();
        for (int i = 1; i <= columnCount; i++) {
          jobStatus
              .append(resultSet.getMetaData().getColumnName(i))
              .append(" : ")
              .append(resultSet.getString(i))
              .append(", ");
        }
        jobStatus.append(" | ");
      }

      if (jobStatus.length() > 0) {
        LOG.info(
            "Table {}.{} schema-change execution status: {}", databaseName, tableName, jobStatus);
      }

    } catch (SQLException e) {
      throw exceptionMapper.toGravitinoException(e);
    }
  }

  @Override
  protected String generateRenameTableSql(String oldTableName, String newTableName) {
    return String.format("ALTER TABLE %s RENAME %s", quote(oldTableName), quote(newTableName));
  }

  @Override
  protected String generatePurgeTableSql(String tableName) {
    throw new UnsupportedOperationException(
        "Doris does not support purge table in Gravitino, please use drop table");
  }

  @Override
  protected String generateAlterTableSql(
      String databaseName, String tableName, TableChange... changes) {
    /*
     * NOTICE:
     * As described in the Doris documentation, the creation of Schema Change is an asynchronous process.
     * If you load the table immediately after altering it, you might get the old schema.
     * You can see in: https://doris.apache.org/docs/1.2/advanced/alter-table/schema-change/#create-job
     * TODO: return state of the operation to user
     * */

    // Not all operations require the original table information, so lazy loading is used here
    validateIndexChangeConflicts(changes);

    boolean hasRename = Arrays.stream(changes).anyMatch(TableChange.RenameColumn.class::isInstance);
    if (hasRename && changes.length > 1) {
      throw new UnsupportedOperationException(
          "Doris column renames must be submitted individually and cannot be combined"
              + " with other table changes");
    }

    JdbcTable lazyLoadTable = null;
    TableChange.UpdateComment updateComment = null;
    List<TableChange.SetProperty> setProperties = new ArrayList<>();
    List<String> alterSql = new ArrayList<>();
    Optional<String> alterColumnDorisVersion =
        Arrays.stream(changes)
                .filter(TableChange.AddColumn.class::isInstance)
                .map(TableChange.AddColumn.class::cast)
                .map(TableChange.AddColumn::getDefaultValue)
                .anyMatch(DorisTableOperations::requiresVersionAwareAddColumnEscaping)
            ? Optional.of(getDorisVersion("ADD COLUMN default literal compatibility check"))
            : Optional.empty();

    for (int i = 0; i < changes.length; i++) {
      TableChange change = changes[i];
      if (change instanceof TableChange.UpdateComment) {
        updateComment = (TableChange.UpdateComment) change;
      } else if (change instanceof TableChange.SetProperty) {
        // The set attribute needs to be added at the end.
        setProperties.add(((TableChange.SetProperty) change));
      } else if (change instanceof TableChange.RemoveProperty) {
        // Doris only support set properties, remove property is not supported yet
        throw new UnsupportedOperationException("Remove property is not supported yet");
      } else if (change instanceof TableChange.AddColumn) {
        TableChange.AddColumn addColumn = (TableChange.AddColumn) change;
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        alterSql.add(addColumnFieldDefinition(addColumn, alterColumnDorisVersion));
      } else if (change instanceof TableChange.RenameColumn) {
        TableChange.RenameColumn renameColumn = (TableChange.RenameColumn) change;
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        if (alterColumnDorisVersion.isEmpty()) {
          alterColumnDorisVersion =
              Optional.of(getDorisVersion("RENAME COLUMN compatibility check"));
        }
        alterSql.add(renameColumnDefinition(renameColumn, lazyLoadTable, alterColumnDorisVersion));
      } else if (change instanceof TableChange.UpdateColumnType) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        TableChange.UpdateColumnType updateColumnType = (TableChange.UpdateColumnType) change;
        alterColumnDorisVersion =
            resolveModifyColumnVersion(updateColumnType, lazyLoadTable, alterColumnDorisVersion);
        alterSql.add(
            updateColumnTypeFieldDefinition(
                updateColumnType, lazyLoadTable, alterColumnDorisVersion));
      } else if (change instanceof TableChange.UpdateColumnComment) {
        TableChange.UpdateColumnComment updateColumnComment =
            (TableChange.UpdateColumnComment) change;
        alterSql.add(updateColumnCommentFieldDefinition(updateColumnComment));
      } else if (change instanceof TableChange.UpdateColumnPosition) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        TableChange.UpdateColumnPosition updateColumnPosition =
            (TableChange.UpdateColumnPosition) change;
        alterColumnDorisVersion =
            resolveModifyColumnVersion(
                updateColumnPosition, lazyLoadTable, alterColumnDorisVersion);
        alterSql.add(
            updateColumnPositionFieldDefinition(
                updateColumnPosition, lazyLoadTable, alterColumnDorisVersion));
      } else if (change instanceof TableChange.DeleteColumn) {
        TableChange.DeleteColumn deleteColumn = (TableChange.DeleteColumn) change;
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        String deleteColSql = deleteColumnFieldDefinition(deleteColumn, lazyLoadTable);
        if (StringUtils.isNotEmpty(deleteColSql)) {
          alterSql.add(deleteColSql);
        }
      } else if (change instanceof TableChange.UpdateColumnNullability) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        TableChange.UpdateColumnNullability updateColumnNullability =
            (TableChange.UpdateColumnNullability) change;
        JdbcColumn column =
            validateDorisUpdateColumnNullability(updateColumnNullability, lazyLoadTable);
        alterColumnDorisVersion = resolveModifyColumnVersion(column, alterColumnDorisVersion);
        alterSql.add(
            updateColumnNullabilityDefinition(
                updateColumnNullability, column, alterColumnDorisVersion));
      } else if (change instanceof TableChange.AddIndex) {
        alterSql.add(addIndexDefinition((TableChange.AddIndex) change));
      } else if (change instanceof TableChange.DeleteIndex) {
        lazyLoadTable = getOrCreateTable(databaseName, tableName, lazyLoadTable);
        alterSql.add(deleteIndexDefinition(lazyLoadTable, (TableChange.DeleteIndex) change));
      } else {
        throw new IllegalArgumentException(
            "Unsupported table change type: " + change.getClass().getName());
      }
    }
    if (!setProperties.isEmpty()) {
      alterSql.add(generateTableProperties(setProperties));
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
      alterSql.add("MODIFY COMMENT \"" + escapeSqlLiteral(newComment, '"') + "\"");
    }

    List<String> nonEmptyAlterSql =
        alterSql.stream().filter(StringUtils::isNotEmpty).collect(Collectors.toList());
    if (CollectionUtils.isEmpty(nonEmptyAlterSql)) {
      return "";
    }
    // Return the generated SQL statement
    String result =
        "ALTER TABLE " + quote(tableName) + "\n" + String.join(",\n", nonEmptyAlterSql) + ";";
    LOG.info("Generated alter table:{}.{} sql: {}", databaseName, tableName, result);
    return result;
  }

  private static void validateIndexChangeConflicts(TableChange... changes) {
    Set<String> deleteIndexNames = new HashSet<>();
    Set<String> addIndexNames = new HashSet<>();

    for (TableChange change : changes) {
      if (change instanceof TableChange.DeleteIndex) {
        String indexName = ((TableChange.DeleteIndex) change).getName();
        Preconditions.checkArgument(
            deleteIndexNames.add(indexName),
            "Index '%s' cannot be deleted more than once in the same request",
            indexName);
        Preconditions.checkArgument(
            !addIndexNames.contains(indexName),
            "Index '%s' cannot be added and deleted in the same request",
            indexName);
      } else if (change instanceof TableChange.AddIndex) {
        String indexName = ((TableChange.AddIndex) change).getName();
        Preconditions.checkArgument(
            !deleteIndexNames.contains(indexName),
            "Index '%s' cannot be added and deleted in the same request",
            indexName);
        addIndexNames.add(indexName);
      }
    }
  }

  private Optional<String> resolveModifyColumnVersion(
      TableChange.ColumnChange change, JdbcTable table, Optional<String> dorisVersion) {
    if (dorisVersion.isPresent() || change.fieldName().length != 1) {
      return dorisVersion;
    }
    return resolveModifyColumnVersion(
        getJdbcColumnFromTable(table, change.fieldName()[0]), dorisVersion);
  }

  private Optional<String> resolveModifyColumnVersion(
      JdbcColumn column, Optional<String> dorisVersion) {
    if (dorisVersion.isPresent()) {
      return dorisVersion;
    }
    return requiresVersionAwareModifyEscaping(column)
        ? Optional.of(getDorisVersion("MODIFY COLUMN default literal compatibility check"))
        : dorisVersion;
  }

  private JdbcColumn validateDorisUpdateColumnNullability(
      TableChange.UpdateColumnNullability change, JdbcTable table) {
    JdbcColumn column = validateUpdateColumnNullable(change, table);
    String col = change.fieldName()[0];
    // Doris schema change does not allow converting a nullable column to non-nullable.
    Preconditions.checkArgument(
        change.nullable() || !column.nullable(),
        "Doris does not support changing nullable column %s to not null",
        col);
    return column;
  }

  private String updateColumnNullabilityDefinition(
      TableChange.UpdateColumnNullability change,
      JdbcColumn column,
      Optional<String> dorisVersion) {
    String col = change.fieldName()[0];
    JdbcColumn updateColumn =
        JdbcColumn.builder()
            .withName(col)
            .withDefaultValue(column.defaultValue())
            .withNullable(change.nullable())
            .withType(column.dataType())
            .withComment(column.comment())
            .withAutoIncrement(column.autoIncrement())
            .build();
    return "MODIFY COLUMN "
        + quote(col)
        + appendColumnDefinitionForModify(updateColumn, new StringBuilder(), dorisVersion);
  }

  private String generateTableProperties(List<TableChange.SetProperty> setProperties) {
    String properties =
        setProperties.stream()
            .map(
                setProperty ->
                    String.format(
                        "\"%s\" = \"%s\"",
                        escapeSqlLiteral(setProperty.getProperty(), '"'),
                        escapeSqlLiteral(setProperty.getValue(), '"')))
            .collect(Collectors.joining(",\n"));
    return "set (" + properties + ")";
  }

  private String updateColumnCommentFieldDefinition(
      TableChange.UpdateColumnComment updateColumnComment) {
    String newComment = StringUtils.defaultString(updateColumnComment.getNewComment());
    if (updateColumnComment.fieldName().length > 1) {
      throw new IllegalArgumentException("Doris does not support nested column names.");
    }
    String col = updateColumnComment.fieldName()[0];

    return String.format(
        "MODIFY COLUMN %s COMMENT '%s'", quote(col), escapeSqlLiteral(newComment, '\''));
  }

  private String addColumnFieldDefinition(
      TableChange.AddColumn addColumn, Optional<String> dorisVersion) {
    String dataType = typeConverter.fromGravitino(addColumn.getDataType());
    if (addColumn.fieldName().length > 1) {
      throw new IllegalArgumentException("Doris does not support nested column names.");
    }
    String col = addColumn.fieldName()[0];
    // Doris 2.1.5+ and 3.0.1+ reject ADD COLUMN ... AUTO_INCREMENT. Earlier 2.1.x and 3.0.0 accept
    // it and record the flag, but never generate values for the added column.
    if (addColumn.isAutoIncrement()) {
      throw new IllegalArgumentException(
          String.format(
              "Doris does not support adding auto-increment column `%s`; "
                  + "define auto-increment columns when creating the table",
              col));
    }

    StringBuilder columnDefinition = new StringBuilder();
    columnDefinition
        .append("ADD COLUMN ")
        .append(quote(col))
        .append(SPACE)
        .append(dataType)
        .append(SPACE);

    if (!addColumn.isNullable()) {
      columnDefinition.append("NOT NULL ");
    }

    if (!DEFAULT_VALUE_NOT_SET.equals(addColumn.getDefaultValue())) {
      columnDefinition
          .append("DEFAULT ")
          .append(serializeAddColumnDefaultValue(addColumn.getDefaultValue(), dorisVersion))
          .append(SPACE);
    }

    // Append comment if available
    if (StringUtils.isNotEmpty(addColumn.getComment())) {
      columnDefinition
          .append("COMMENT '")
          .append(escapeSqlLiteral(addColumn.getComment(), '\''))
          .append("' ");
    }

    // Append position if available
    if (addColumn.getPosition() instanceof TableChange.First) {
      columnDefinition.append("FIRST");
    } else if (addColumn.getPosition() instanceof TableChange.After) {
      TableChange.After afterPosition = (TableChange.After) addColumn.getPosition();
      columnDefinition.append("AFTER ").append(quote(afterPosition.getColumn()));
    } else if (addColumn.getPosition() instanceof TableChange.Default) {
      // do nothing, follow the default behavior of doris
    } else {
      throw new IllegalArgumentException("Invalid column position.");
    }
    return columnDefinition.toString();
  }

  private String renameColumnDefinition(
      TableChange.RenameColumn renameColumn, JdbcTable jdbcTable, Optional<String> dorisVersion) {
    if (renameColumn.fieldName().length > 1) {
      throw new IllegalArgumentException("Doris does not support nested column names.");
    }
    if (!dorisVersion.map(version -> isVersionAtLeast(version, 1, 2, 0)).orElse(false)) {
      throw new UnsupportedOperationException(
          "RENAME COLUMN requires Doris 1.2.0 or later. Current server version: "
              + dorisVersion.orElse("unknown"));
    }

    Map<String, String> properties = jdbcTable.properties();
    if (properties == null || !Boolean.parseBoolean(properties.get(LIGHT_SCHEMA_CHANGE))) {
      throw new UnsupportedOperationException(
          "RENAME COLUMN requires light_schema_change=true for table " + jdbcTable.name());
    }

    String oldColumn = renameColumn.fieldName()[0];
    if (!columnExistsIgnoreCase(jdbcTable, oldColumn)) {
      throw new IllegalArgumentException("Original column does not exist: " + oldColumn);
    }
    if (columnExistsIgnoreCase(jdbcTable, renameColumn.getNewName())) {
      throw new IllegalArgumentException("Column already exists: " + renameColumn.getNewName());
    }
    return String.format("RENAME COLUMN `%s` `%s`", oldColumn, renameColumn.getNewName());
  }

  private static boolean columnExistsIgnoreCase(JdbcTable table, String columnName) {
    return Arrays.stream(table.columns())
        .anyMatch(column -> column.name().equalsIgnoreCase(columnName));
  }

  private static boolean requiresVersionAwareAddColumnEscaping(Expression defaultValue) {
    if (!(defaultValue instanceof Literal)) {
      return false;
    }
    Object value = ((Literal<?>) defaultValue).value();
    if (value == null) {
      return false;
    }
    String stringValue = String.valueOf(value);
    return stringValue.contains("\\") || stringValue.contains("\"\"");
  }

  private static boolean requiresVersionAwareModifyEscaping(Column column) {
    if (!(column.defaultValue() instanceof Literal)) {
      return false;
    }

    Literal<?> literal = (Literal<?>) column.defaultValue();
    if (!(literal.dataType() instanceof Types.StringType
        || literal.dataType() instanceof Types.VarCharType
        || literal.dataType() instanceof Types.FixedCharType)) {
      return false;
    }
    Object value = literal.value();
    if (value == null) {
      return false;
    }
    String stringValue = String.valueOf(value);
    return stringValue.contains("\\") || stringValue.contains("\"");
  }

  private String serializeAddColumnDefaultValue(
      Expression defaultValue, Optional<String> dorisVersion) {
    Preconditions.checkState(
        columnDefaultValueConverter instanceof DorisColumnDefaultValueConverter,
        "DorisColumnDefaultValueConverter is required for Doris ADD COLUMN");
    DorisColumnDefaultValueConverter converter =
        (DorisColumnDefaultValueConverter) columnDefaultValueConverter;
    boolean requiresDoubleEscaping =
        dorisVersion
            .map(
                version ->
                    isVersionAtLeast(version, 3, 0, 0) && !isVersionAtLeast(version, 4, 0, 0))
            .orElse(false);
    boolean useSingleQuoteDelimiter =
        dorisVersion.map(version -> !isVersionAtLeast(version, 4, 0, 0)).orElse(false);
    return converter.fromGravitinoForAddColumn(
        defaultValue, requiresDoubleEscaping, useSingleQuoteDelimiter);
  }

  private String updateColumnPositionFieldDefinition(
      TableChange.UpdateColumnPosition updateColumnPosition,
      JdbcTable jdbcTable,
      Optional<String> dorisVersion) {
    if (updateColumnPosition.fieldName().length > 1) {
      throw new IllegalArgumentException("Doris does not support nested column names.");
    }
    String col = updateColumnPosition.fieldName()[0];
    JdbcColumn column = getJdbcColumnFromTable(jdbcTable, col);
    StringBuilder columnDefinition = new StringBuilder();
    columnDefinition.append("MODIFY COLUMN ").append(quote(col));
    appendColumnDefinitionForModify(column, columnDefinition, dorisVersion);
    if (updateColumnPosition.getPosition() instanceof TableChange.First) {
      columnDefinition.append("FIRST");
    } else if (updateColumnPosition.getPosition() instanceof TableChange.After) {
      TableChange.After afterPosition = (TableChange.After) updateColumnPosition.getPosition();
      columnDefinition.append("AFTER ").append(quote(afterPosition.getColumn()));
    } else {
      Arrays.stream(jdbcTable.columns())
          .reduce((column1, column2) -> column2)
          .map(Column::name)
          .ifPresent(s -> columnDefinition.append("AFTER ").append(quote(s)));
    }
    return columnDefinition.toString();
  }

  private String deleteColumnFieldDefinition(
      TableChange.DeleteColumn deleteColumn, JdbcTable jdbcTable) {
    if (deleteColumn.fieldName().length > 1) {
      throw new IllegalArgumentException("Doris does not support nested column names.");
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

  private String updateColumnTypeFieldDefinition(
      TableChange.UpdateColumnType updateColumnType,
      JdbcTable jdbcTable,
      Optional<String> dorisVersion) {
    if (updateColumnType.fieldName().length > 1) {
      throw new IllegalArgumentException("Doris does not support nested column names.");
    }
    String col = updateColumnType.fieldName()[0];
    JdbcColumn column = getJdbcColumnFromTable(jdbcTable, col);
    StringBuilder sqlBuilder = new StringBuilder("MODIFY COLUMN " + quote(col));
    JdbcColumn newColumn =
        JdbcColumn.builder()
            .withName(col)
            .withType(updateColumnType.getNewDataType())
            .withComment(column.comment())
            .withDefaultValue(column.defaultValue())
            .withNullable(column.nullable())
            .withAutoIncrement(column.autoIncrement())
            .build();
    return appendColumnDefinitionForModify(newColumn, sqlBuilder, dorisVersion).toString();
  }

  private StringBuilder appendColumnDefinitionForModify(
      JdbcColumn column, StringBuilder sqlBuilder, Optional<String> dorisVersion) {
    sqlBuilder.append(SPACE).append(typeConverter.fromGravitino(column.dataType())).append(SPACE);

    if (column.nullable()) {
      sqlBuilder.append("NULL ");
    } else {
      sqlBuilder.append("NOT NULL ");
    }

    if (!DEFAULT_VALUE_NOT_SET.equals(column.defaultValue())) {
      Preconditions.checkState(
          columnDefaultValueConverter instanceof DorisColumnDefaultValueConverter,
          "DorisColumnDefaultValueConverter is required for Doris MODIFY COLUMN");
      DorisColumnDefaultValueConverter converter =
          (DorisColumnDefaultValueConverter) columnDefaultValueConverter;
      boolean isDoris3x =
          dorisVersion
              .map(
                  version ->
                      isVersionAtLeast(version, 3, 0, 0) && !isVersionAtLeast(version, 4, 0, 0))
              .orElse(false);
      String defaultValue =
          converter.fromGravitinoForModifyColumn(column.defaultValue(), isDoris3x, isDoris3x);
      Preconditions.checkState(defaultValue != null, "Doris default value must not be null");
      sqlBuilder.append("DEFAULT ").append(defaultValue).append(SPACE);
    }

    if (column.autoIncrement()) {
      sqlBuilder.append(DORIS_AUTO_INCREMENT).append(" ");
    }

    if (StringUtils.isNotEmpty(column.comment())) {
      sqlBuilder.append("COMMENT '").append(escapeSqlLiteral(column.comment(), '\'')).append("' ");
    }
    return sqlBuilder;
  }

  private StringBuilder appendColumnDefinition(
      JdbcColumn column, StringBuilder sqlBuilder, boolean useDoubleQuotedStringDefault) {
    // Add data type
    sqlBuilder.append(SPACE).append(typeConverter.fromGravitino(column.dataType())).append(SPACE);

    // Add NOT NULL if the column is marked as such
    if (column.nullable()) {
      sqlBuilder.append("NULL ");
    } else {
      sqlBuilder.append("NOT NULL ");
    }

    // Add DEFAULT value if specified
    if (useDoubleQuotedStringDefault) {
      appendCreateTableDefaultValue(column, sqlBuilder);
    } else {
      appendDefaultValue(column, sqlBuilder);
    }

    // Add column auto_increment if specified
    if (column.autoIncrement()) {
      sqlBuilder.append(DORIS_AUTO_INCREMENT).append(" ");
    }

    // Add column comment if specified
    if (StringUtils.isNotEmpty(column.comment())) {
      sqlBuilder.append("COMMENT '").append(escapeSqlLiteral(column.comment(), '\'')).append("' ");
    }
    return sqlBuilder;
  }

  private void appendCreateTableDefaultValue(JdbcColumn column, StringBuilder sqlBuilder) {
    if (DEFAULT_VALUE_NOT_SET.equals(column.defaultValue())) {
      return;
    }
    Preconditions.checkState(
        columnDefaultValueConverter instanceof DorisColumnDefaultValueConverter,
        "DorisColumnDefaultValueConverter is required for Doris CREATE TABLE");
    String defaultValue =
        ((DorisColumnDefaultValueConverter) columnDefaultValueConverter)
            .fromGravitinoForCreateTable(column.defaultValue(), true);
    sqlBuilder.append("DEFAULT ").append(defaultValue).append(SPACE);
  }

  static String addIndexDefinition(TableChange.AddIndex addIndex) {
    // PRIMARY_KEY and UNIQUE_KEY are table-level concepts in Doris, not index-level
    // They should not be added via ALTER TABLE ADD INDEX
    if (addIndex.getType() == Index.IndexType.PRIMARY_KEY
        || addIndex.getType() == Index.IndexType.UNIQUE_KEY) {
      throw new UnsupportedOperationException(
          "PRIMARY_KEY and UNIQUE_KEY cannot be added via ALTER TABLE ADD INDEX in Doris");
    }
    String fieldName =
        requireSingleTopLevelIndexField(addIndex.getName(), addIndex.getFieldNames());
    String usingClause = mapIndexTypeToUsingClause(addIndex.getType());
    String propertiesSql = generateIndexPropertiesSql(addIndex.getType(), addIndex.getProperties());
    if (usingClause.isEmpty()) {
      return String.format("ADD INDEX %s (%s)", quote(addIndex.getName()), quote(fieldName))
          + propertiesSql;
    }
    return String.format(
            "ADD INDEX %s (%s) %s", quote(addIndex.getName()), quote(fieldName), usingClause)
        + propertiesSql;
  }

  static String deleteIndexDefinition(
      JdbcTable lazyLoadTable, TableChange.DeleteIndex deleteIndex) {
    boolean indexExists =
        Arrays.stream(lazyLoadTable.index())
            .anyMatch(index -> index.name().equals(deleteIndex.getName()));
    if (!indexExists) {
      if (deleteIndex.isIfExists()) {
        return "";
      }
      throw new IllegalArgumentException("Index does not exist: " + deleteIndex.getName());
    }
    return "DROP INDEX " + quote(deleteIndex.getName());
  }

  @Override
  protected Distribution getDistributionInfo(
      Connection connection, String databaseName, String tableName) throws SQLException {

    String showCreateTableSql = String.format("SHOW CREATE TABLE %s", quote(tableName));
    try (Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery(showCreateTableSql)) {
      result.next();
      String createTableSyntax = result.getString("Create Table");
      return DorisUtils.extractDistributionInfoFromSql(createTableSyntax);
    }
  }

  @Override
  public Integer calculateDatetimePrecision(String typeName, int columnSize, int scale) {
    String upperTypeName = typeName.toUpperCase();

    // Handle datetime(N) format from SHOW CREATE TABLE first — precision is parsed directly
    // from the type string and does not depend on JDBC columnSize or driver version.
    if (upperTypeName.startsWith("DATETIME(") && upperTypeName.endsWith(")")) {
      try {
        String precisionStr =
            upperTypeName.substring("DATETIME(".length(), upperTypeName.length() - 1);
        return Integer.parseInt(precisionStr);
      } catch (NumberFormatException e) {
        LOG.warn("Failed to parse datetime precision from type: {}", typeName, e);
        return null;
      }
    }

    // For plain DATETIME, precision is derived from columnSize which depends on the JDBC driver.
    // Check driver version compatibility before using columnSize-based calculation.
    if ("DATETIME".equals(upperTypeName)) {
      String driverVersion = getMySQLDriverVersion();
      if (driverVersion != null && !isMySQLDriverVersionSupported(driverVersion)) {
        LOG.warn(
            "MySQL driver version {} is below 8.0.16, columnSize may not be accurate for precision calculation. "
                + "Returning null for DATETIME type precision.",
            driverVersion);
        return null;
      }
      // DATETIME format: 'YYYY-MM-DD HH:MM:SS' (19 chars) + decimal point + precision
      return columnSize >= DATETIME_FORMAT_WITH_DOT.length()
          ? columnSize - DATETIME_FORMAT_WITH_DOT.length()
          : 0;
    }

    return null;
  }

  @VisibleForTesting
  static Map<String, String> parseIndexProperties(
      @Nullable String propertiesText, String indexName) {
    if (StringUtils.isBlank(propertiesText)) {
      return Collections.emptyMap();
    }

    String trimmed = propertiesText.trim();
    Preconditions.checkArgument(
        trimmed.length() >= 2 && trimmed.startsWith("(") && trimmed.endsWith(")"),
        "Malformed Properties metadata for Doris index '%s'",
        indexName);

    String entries = trimmed.substring(1, trimmed.length() - 1);
    if (StringUtils.isBlank(entries)) {
      return Collections.emptyMap();
    }

    Map<String, String> properties = new HashMap<>();
    Matcher matcher = INDEX_PROPERTY_PATTERN.matcher(entries);
    int position = 0;
    while (position < entries.length()) {
      matcher.region(position, entries.length());
      Preconditions.checkArgument(
          matcher.lookingAt(), "Malformed Properties metadata for Doris index '%s'", indexName);

      String key = matcher.group(1);
      String value = matcher.group(2);
      Preconditions.checkArgument(
          StringUtils.isNotBlank(key),
          "Malformed Properties metadata for Doris index '%s': property key must not be blank",
          indexName);
      Preconditions.checkArgument(
          !properties.containsKey(key),
          "Malformed Properties metadata for Doris index '%s': duplicate property key '%s'",
          indexName,
          key);
      properties.put(key, value);

      position = matcher.end();
      boolean hasSeparator = matcher.group(3) != null;
      Preconditions.checkArgument(
          hasSeparator == (position < entries.length()),
          "Malformed Properties metadata for Doris index '%s'",
          indexName);
    }
    return Collections.unmodifiableMap(properties);
  }

  @Nullable
  private String loadTableComment(Connection connection, String databaseName, String tableName)
      throws SQLException {
    String sql =
        "SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      statement.setString(1, databaseName);
      statement.setString(2, tableName);
      try (ResultSet result = statement.executeQuery()) {
        if (!result.next()) {
          throw new NoSuchTableException(
              "Table %s.%s does not exist in Doris when loading its comment",
              databaseName, tableName);
        }
        return result.getString("TABLE_COMMENT");
      }
    }
  }

  private static String generateIndexPropertiesSql(
      Index.IndexType indexType, @Nullable Map<String, String> properties) {
    if (indexType != Index.IndexType.INVERTED || properties == null || properties.isEmpty()) {
      return "";
    }

    properties.forEach(
        (key, value) -> {
          Preconditions.checkArgument(
              StringUtils.isNotBlank(key), "Doris index property key must not be blank");
          Preconditions.checkArgument(
              value != null, "Doris index property '%s' must not have a null value", key);
          Preconditions.checkArgument(
              key.chars().noneMatch(Character::isISOControl),
              "Doris index property key must not contain control characters");
          Preconditions.checkArgument(
              value.chars().noneMatch(Character::isISOControl),
              "Doris index property '%s' must not contain control characters",
              key);
        });
    return DorisUtils.generatePropertiesSql(new TreeMap<>(properties));
  }

  private static String requireSingleTopLevelIndexField(String indexName, String[][] fieldNames) {
    Preconditions.checkArgument(
        fieldNames != null && fieldNames.length == 1,
        "Index '%s' supports exactly one top-level field in Doris, but got %s",
        indexName,
        fieldNames == null ? "null" : fieldNames.length);

    String[] fieldPath = fieldNames[0];
    Preconditions.checkArgument(
        fieldPath != null && fieldPath.length == 1,
        "Index '%s' supports exactly one top-level field in Doris, but got path %s",
        indexName,
        Arrays.toString(fieldPath));
    Preconditions.checkArgument(
        StringUtils.isNotBlank(fieldPath[0]),
        "Index '%s' requires a non-blank top-level field in Doris",
        indexName);
    return fieldPath[0];
  }

  private static String quote(String identifier) {
    return JdbcConnectorUtils.quoteIdentifier(identifier, '`');
  }
}
