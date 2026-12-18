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
package org.apache.gravitino.catalog.clickhouse.integration.test;

import static org.apache.gravitino.catalog.clickhouse.ClickHouseConstants.IndexConstants.CLICKHOUSE_TYPE_FULL;
import static org.apache.gravitino.catalog.clickhouse.ClickHouseConstants.IndexConstants.GRANULARITY;
import static org.apache.gravitino.catalog.clickhouse.ClickHouseConstants.IndexConstants.SET_MAX_VALUES;
import static org.apache.gravitino.catalog.clickhouse.ClickHouseConstants.IndexConstants.USEARCH_DISTANCE_FUNCTION;
import static org.apache.gravitino.catalog.clickhouse.ClickHouseTablePropertiesMetadata.ENGINE;
import static org.apache.gravitino.catalog.clickhouse.ClickHouseTablePropertiesMetadata.ENGINE.MERGETREE;
import static org.apache.gravitino.catalog.clickhouse.ClickHouseTablePropertiesMetadata.ENGINE.REPLACINGMERGETREE;
import static org.apache.gravitino.catalog.clickhouse.ClickHouseTablePropertiesMetadata.ENGINE.SUMMINGMERGETREE;
import static org.apache.gravitino.catalog.clickhouse.ClickHouseTablePropertiesMetadata.ENGINE.VERSIONEDCOLLAPSINGMERGETREE;
import static org.apache.gravitino.catalog.clickhouse.ClickHouseTablePropertiesMetadata.GRAVITINO_ENGINE_KEY;
import static org.apache.gravitino.catalog.clickhouse.ClickHouseUtils.getSortOrders;
import static org.apache.gravitino.rel.Column.DEFAULT_VALUE_NOT_SET;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.CatalogChange;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.SupportsSchemas;
import org.apache.gravitino.auth.AuthConstants;
import org.apache.gravitino.catalog.clickhouse.ClickHouseConstants.TableConstants;
import org.apache.gravitino.catalog.clickhouse.integration.test.service.ClickHouseService;
import org.apache.gravitino.catalog.jdbc.config.JdbcConfig;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.integration.test.container.ClickHouseContainer;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.apache.gravitino.integration.test.util.BaseIT;
import org.apache.gravitino.integration.test.util.GravitinoITUtils;
import org.apache.gravitino.integration.test.util.ITUtils;
import org.apache.gravitino.integration.test.util.TestDatabaseName;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.FunctionExpression;
import org.apache.gravitino.rel.expressions.FunctionExpression.FuncExpressionImpl;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.UnparsedExpression;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.sorts.SortDirection;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.sorts.SortOrders;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Decimal;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.utils.RandomNameUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.api.condition.EnabledIf;

@Tag("gravitino-docker-test")
@TestInstance(Lifecycle.PER_CLASS)
public class CatalogClickHouseIT extends BaseIT {
  private static final ContainerSuite containerSuite = ContainerSuite.getInstance();
  private static final String provider = "jdbc-clickhouse";

  public String metalakeName = GravitinoITUtils.genRandomName("clickhouse_it_metalake");
  public String catalogName = GravitinoITUtils.genRandomName("clickhouse_it_catalog");
  public String schemaName = GravitinoITUtils.genRandomName("clickhouse_it_schema");
  public String tableName = GravitinoITUtils.genRandomName("clickhouse_it_table");
  public String alertTableName = "alert_table_name";
  public String table_comment = "table_comment";

  public String schema_comment = "test schema";
  public String CLICKHOUSE_COL_NAME1 = "clickhouse_col_name1";
  public String CLICKHOUSE_COL_NAME2 = "clickhouse_col_name2";
  public String CLICKHOUSE_COL_NAME3 = "clickhouse_col_name3";
  public String CLICKHOUSE_COL_NAME4 = "clickhouse_col_name4";
  public String CLICKHOUSE_COL_NAME5 = "clickhouse_col_name5";

  private GravitinoMetalake metalake;

  protected Catalog catalog;

  private ClickHouseService clickhouseService;

  private ClickHouseContainer CLICKHOUSE_CONTAINER;

  private TestDatabaseName TEST_DB_NAME;

  boolean supportColumnDefaultValueExpression() {
    return true;
  }

  @BeforeAll
  public void startup() throws IOException, SQLException {
    TEST_DB_NAME = TestDatabaseName.CLICKHOUSE_CATALOG_CLICKHOUSE_IT;

    containerSuite.startClickHouseContainer(TEST_DB_NAME);
    CLICKHOUSE_CONTAINER = containerSuite.getClickHouseContainer();

    clickhouseService = new ClickHouseService(CLICKHOUSE_CONTAINER, TEST_DB_NAME);
    createMetalake();
    createCatalog();
    createSchema();
  }

  @AfterAll
  public void stop() {
    clearTableAndSchema();
    metalake.disableCatalog(catalogName);
    metalake.dropCatalog(catalogName, true);
    client.disableMetalake(metalakeName);
    client.dropMetalake(metalakeName, true);
    clickhouseService.close();
  }

  @AfterEach
  public void resetSchema() {
    clearTableAndSchema();
    createSchema();
  }

  private void clearTableAndSchema() {
    NameIdentifier[] nameIdentifiers =
        catalog.asTableCatalog().listTables(Namespace.of(schemaName));
    for (NameIdentifier nameIdentifier : nameIdentifiers) {
      catalog.asTableCatalog().dropTable(nameIdentifier);
    }
    catalog.asSchemas().dropSchema(schemaName, false);
  }

  private void createMetalake() {
    GravitinoMetalake[] gravitinoMetalakes = client.listMetalakes();
    Assertions.assertEquals(0, gravitinoMetalakes.length);

    client.createMetalake(metalakeName, "comment", Collections.emptyMap());
    GravitinoMetalake loadMetalake = client.loadMetalake(metalakeName);
    Assertions.assertEquals(metalakeName, loadMetalake.name());

    metalake = loadMetalake;
  }

  private void createCatalog() throws SQLException {
    Map<String, String> catalogProperties = Maps.newHashMap();

    catalogProperties.put(
        JdbcConfig.JDBC_URL.getKey(),
        StringUtils.substring(
            CLICKHOUSE_CONTAINER.getJdbcUrl(TEST_DB_NAME),
            0,
            CLICKHOUSE_CONTAINER.getJdbcUrl(TEST_DB_NAME).lastIndexOf("/")));
    catalogProperties.put(
        JdbcConfig.JDBC_DRIVER.getKey(), CLICKHOUSE_CONTAINER.getDriverClassName(TEST_DB_NAME));
    catalogProperties.put(JdbcConfig.USERNAME.getKey(), CLICKHOUSE_CONTAINER.getUsername());
    catalogProperties.put(JdbcConfig.PASSWORD.getKey(), CLICKHOUSE_CONTAINER.getPassword());

    Catalog createdCatalog =
        metalake.createCatalog(
            catalogName, Catalog.Type.RELATIONAL, provider, "comment", catalogProperties);
    Catalog loadCatalog = metalake.loadCatalog(catalogName);
    Assertions.assertEquals(createdCatalog, loadCatalog);

    catalog = loadCatalog;
  }

  private void createSchema() {
    Map<String, String> prop = Maps.newHashMap();
    Schema createdSchema = null;
    try {
      createdSchema = catalog.asSchemas().createSchema(schemaName, schema_comment, prop);
    } catch (Exception ex) {
      throw new RuntimeException("Create schema failed: " + ex.getMessage(), ex);
    }

    Schema loadSchema = catalog.asSchemas().loadSchema(schemaName);
    Assertions.assertEquals(createdSchema.name(), loadSchema.name());
    prop.forEach((key, value) -> Assertions.assertEquals(loadSchema.properties().get(key), value));
  }

  private Column[] createColumns() {
    Column col1 = Column.of(CLICKHOUSE_COL_NAME1, Types.IntegerType.get(), "col_1_comment");
    Column col2 = Column.of(CLICKHOUSE_COL_NAME2, Types.DateType.get(), "col_2_comment");
    Column col3 =
        Column.of(
            CLICKHOUSE_COL_NAME3,
            Types.StringType.get(),
            "col_3_comment",
            false,
            false,
            DEFAULT_VALUE_NOT_SET);

    return new Column[] {col1, col2, col3};
  }

  private Column[] createColumnsWithDefaultValue() {
    return new Column[] {
      Column.of(
          CLICKHOUSE_COL_NAME1,
          Types.FloatType.get(),
          "col_1_comment",
          false,
          false,
          Literals.of("1.23", Types.FloatType.get())),
      Column.of(
          CLICKHOUSE_COL_NAME2,
          Types.TimestampType.withoutTimeZone(),
          "col_2_comment",
          false,
          false,
          FunctionExpression.of("now")),
      Column.of(
          CLICKHOUSE_COL_NAME3,
          Types.StringType.get(),
          "col_3_comment",
          true,
          false,
          Literals.NULL),
      Column.of(
          CLICKHOUSE_COL_NAME4,
          Types.IntegerType.get(),
          "col_4_comment",
          false,
          false,
          Literals.of("1000", Types.IntegerType.get())),
      Column.of(
          CLICKHOUSE_COL_NAME5,
          Types.DecimalType.of(3, 2),
          "col_5_comment",
          true,
          false,
          Literals.of("1.23", Types.DecimalType.of(3, 2)))
    };
  }

  private Map<String, String> createProperties() {
    Map<String, String> properties = Maps.newHashMap();
    properties.put(GRAVITINO_ENGINE_KEY, MERGETREE.getValue());
    return properties;
  }

  private static String normalizeEnumFormatting(String value) {
    StringBuilder normalized = new StringBuilder(value.length());
    boolean inSingleQuote = false;
    boolean pendingWhitespace = false;
    for (int i = 0; i < value.length(); i++) {
      char current = value.charAt(i);
      boolean escapedQuote =
          current == '\''
              && i > 0
              && value.charAt(i - 1) == '\\'
              && (i < 2 || value.charAt(i - 2) != '\\');
      if (current == '\'' && !escapedQuote) {
        if (pendingWhitespace) {
          appendWhitespaceUnlessSeparator(normalized);
          pendingWhitespace = false;
        }
        normalized.append(current);
        inSingleQuote = !inSingleQuote;
      } else if (!inSingleQuote && Character.isWhitespace(current)) {
        pendingWhitespace = true;
      } else if (!inSingleQuote && (current == '=' || current == ',')) {
        pendingWhitespace = false;
        normalized.append(current);
      } else {
        if (pendingWhitespace) {
          appendWhitespaceUnlessSeparator(normalized);
          pendingWhitespace = false;
        }
        normalized.append(current);
      }
    }
    return normalized.toString().trim();
  }

  private static void appendWhitespaceUnlessSeparator(StringBuilder builder) {
    if (builder.length() == 0) {
      return;
    }
    char previous = builder.charAt(builder.length() - 1);
    if (previous != '=' && previous != ',') {
      builder.append(' ');
    }
  }

  @Test
  void testOperationClickhouseSchema() {
    SupportsSchemas schemas = catalog.asSchemas();
    Namespace namespace = Namespace.of(metalakeName, catalogName);
    // list schema check.
    String[] nameIdentifiers = schemas.listSchemas();
    Set<String> schemaNames = Sets.newHashSet(nameIdentifiers);
    Assertions.assertTrue(schemaNames.contains(schemaName));

    NameIdentifier[] clickhouseNamespaces = clickhouseService.listSchemas(namespace);
    schemaNames =
        Arrays.stream(clickhouseNamespaces).map(NameIdentifier::name).collect(Collectors.toSet());
    Assertions.assertTrue(schemaNames.contains(schemaName));

    // create schema check.
    String testSchemaName = GravitinoITUtils.genRandomName("test_schema_1");
    NameIdentifier schemaIdent = NameIdentifier.of(metalakeName, catalogName, testSchemaName);
    schemas.createSchema(testSchemaName, schema_comment, Collections.emptyMap());
    nameIdentifiers = schemas.listSchemas();
    schemaNames = Sets.newHashSet(nameIdentifiers);
    Assertions.assertTrue(schemaNames.contains(testSchemaName));

    clickhouseNamespaces = clickhouseService.listSchemas(namespace);
    schemaNames =
        Arrays.stream(clickhouseNamespaces).map(NameIdentifier::name).collect(Collectors.toSet());
    Assertions.assertTrue(schemaNames.contains(testSchemaName));

    Map<String, String> emptyMap = Collections.emptyMap();
    Assertions.assertThrows(
        RuntimeException.class,
        () -> {
          schemas.createSchema(testSchemaName, schema_comment, emptyMap);
        });

    // drop schema check.
    schemas.dropSchema(testSchemaName, false);
    Assertions.assertThrows(NoSuchSchemaException.class, () -> schemas.loadSchema(testSchemaName));
    Assertions.assertThrows(
        NoSuchSchemaException.class, () -> clickhouseService.loadSchema(schemaIdent));

    nameIdentifiers = schemas.listSchemas();
    schemaNames = Sets.newHashSet(nameIdentifiers);
    Assertions.assertFalse(schemaNames.contains(testSchemaName));
    Assertions.assertFalse(schemas.dropSchema("no-exits", false));
    TableCatalog tableCatalog = catalog.asTableCatalog();

    // create failed check.
    NameIdentifier table = NameIdentifier.of(testSchemaName, "test_table");
    Assertions.assertThrows(
        NoSuchSchemaException.class,
        () ->
            tableCatalog.createTable(
                table,
                createColumns(),
                table_comment,
                createProperties(),
                null,
                Distributions.NONE,
                getSortOrders(CLICKHOUSE_COL_NAME3)));
    // drop schema failed check.
    Assertions.assertFalse(schemas.dropSchema(schemaIdent.name(), true));
    Assertions.assertFalse(schemas.dropSchema(schemaIdent.name(), false));
    Assertions.assertFalse(() -> tableCatalog.dropTable(table));
    clickhouseNamespaces = clickhouseService.listSchemas(Namespace.empty());
    schemaNames =
        Arrays.stream(clickhouseNamespaces).map(NameIdentifier::name).collect(Collectors.toSet());
    Assertions.assertTrue(schemaNames.contains(schemaName));
  }

  @Test
  void testCreateAndLoadClickhouseTable() {
    // Create table from Gravitino API
    Column[] columns = createColumns();

    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    Distribution distribution = Distributions.NONE;

    Transform[] partitioning = Transforms.EMPTY_TRANSFORM;

    Map<String, String> properties = createProperties();
    TableCatalog tableCatalog = catalog.asTableCatalog();
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        properties,
        partitioning,
        distribution,
        getSortOrders(CLICKHOUSE_COL_NAME3));

    Table loadTable = tableCatalog.loadTable(tableIdentifier);
    Assertions.assertEquals(tableName, loadTable.name());
    Assertions.assertEquals(table_comment, loadTable.comment());
    Map<String, String> resultProp = loadTable.properties();
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      Assertions.assertTrue(resultProp.containsKey(entry.getKey()));
      Assertions.assertEquals(entry.getValue(), resultProp.get(entry.getKey()));
    }
    Assertions.assertEquals(loadTable.columns().length, columns.length);
    for (int i = 0; i < columns.length; i++) {
      ITUtils.assertColumn(columns[i], loadTable.columns()[i]);
    }
  }

  @Test
  void testCreateTableWithComplexOrderBy() {
    Column[] columns =
        new Column[] {
          Column.of(
              CLICKHOUSE_COL_NAME1,
              Types.IntegerType.get(),
              "col_1_comment",
              false,
              false,
              DEFAULT_VALUE_NOT_SET),
          Column.of(
              CLICKHOUSE_COL_NAME2,
              Types.DateType.get(),
              "col_2_comment",
              false,
              false,
              DEFAULT_VALUE_NOT_SET),
          Column.of(
              CLICKHOUSE_COL_NAME3,
              Types.StringType.get(),
              "col_3_comment",
              false,
              false,
              DEFAULT_VALUE_NOT_SET)
        };
    String name = GravitinoITUtils.genRandomName("order_by_table");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, name);
    Map<String, String> properties = createProperties();
    TableCatalog tableCatalog = catalog.asTableCatalog();
    SortOrder[] sortOrders =
        new SortOrder[] {
          SortOrders.of(NamedReference.field("clickhouse_col_name1"), SortDirection.ASCENDING),
          SortOrders.of(
              FunctionExpression.of("toDate", NamedReference.field("clickhouse_col_name2")),
              SortDirection.ASCENDING)
        };

    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        sortOrders);
    Table loaded = tableCatalog.loadTable(tableIdentifier);
    Assertions.assertEquals(2, loaded.sortOrder().length);
    Assertions.assertTrue(loaded.sortOrder()[0].expression() instanceof NamedReference);
    Assertions.assertTrue(loaded.sortOrder()[1].expression() instanceof FuncExpressionImpl);
  }

  @Test
  void testLoadTableMetadataFromNativeSql() {
    String name = GravitinoITUtils.genRandomName("native_table_metadata");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (\n"
                + "  `id` UInt64,\n"
                + "  `event_time` DateTime,\n"
                + "  `user_id` UInt64,\n"
                + "  `region` String,\n"
                + "  `amount` Float64,\n"
                + "  PRIMARY KEY user_id,\n"
                + "  INDEX idx_amount amount TYPE minmax GRANULARITY 1\n"
                + ")\n"
                + "ENGINE = MergeTree\n"
                + "PARTITION BY toYYYYMM(event_time)\n"
                + "ORDER BY (user_id, toYYYYMM(event_time), region)",
            schemaName, name));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, name));
    SortOrder[] sortOrders = loaded.sortOrder();
    Assertions.assertEquals(3, sortOrders.length);
    Assertions.assertTrue(sortOrders[0].expression() instanceof NamedReference);
    Assertions.assertArrayEquals(
        new String[] {"user_id"}, ((NamedReference) sortOrders[0].expression()).fieldName());
    Assertions.assertTrue(sortOrders[1].expression() instanceof FuncExpressionImpl);

    Assertions.assertEquals(
        FunctionExpression.of("toYYYYMM", NamedReference.field("event_time")),
        sortOrders[1].expression());
    Assertions.assertTrue(sortOrders[2].expression() instanceof NamedReference);
    Assertions.assertArrayEquals(
        new String[] {"region"}, ((NamedReference) sortOrders[2].expression()).fieldName());

    Transform[] partitioning = loaded.partitioning();
    Assertions.assertEquals(1, partitioning.length);
    Assertions.assertEquals(Transforms.NAME_OF_MONTH, partitioning[0].name());
    Assertions.assertArrayEquals(
        new String[] {"event_time"}, ((NamedReference) partitioning[0].arguments()[0]).fieldName());
    Assertions.assertEquals(
        "toYYYYMM(event_time)", loaded.properties().get(TableConstants.PARTITION_KEY));

    Index[] indexes = loaded.index();
    Assertions.assertTrue(
        Arrays.stream(indexes)
            .anyMatch(
                idx ->
                    idx.type() == Index.IndexType.PRIMARY_KEY
                        && Arrays.deepEquals(idx.fieldNames(), new String[][] {{"user_id"}})));
    Assertions.assertTrue(
        Arrays.stream(indexes)
            .anyMatch(
                idx ->
                    idx.type() == Index.IndexType.DATA_SKIPPING_MINMAX
                        && Arrays.deepEquals(idx.fieldNames(), new String[][] {{"amount"}})));
  }

  @Test
  void testLoadExpressionIndexDoesNotFabricateColumnIndex() {
    String sourceTableName = GravitinoITUtils.genRandomName("expression_index_source");
    String recreatedTableName = GravitinoITUtils.genRandomName("expression_index_recreated");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` ("
                + "id UInt64, "
                + "name String, "
                + "INDEX idx_name name TYPE minmax GRANULARITY 1, "
                + "INDEX idx_lower lower(name) TYPE minmax GRANULARITY 1"
                + ") ENGINE = MergeTree ORDER BY id",
            schemaName, sourceTableName));

    String sourceCreateSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, sourceTableName));
    String normalizedSourceCreateSql = sourceCreateSql.replace("`", "").replaceAll("\\s+", "");
    Assertions.assertTrue(
        StringUtils.containsIgnoreCase(
            normalizedSourceCreateSql, "INDEXidx_lowerlower(name)TYPEminmax"),
        "Source table should retain its expression index: " + sourceCreateSql);

    TableCatalog tableCatalog = catalog.asTableCatalog();
    Table loaded = tableCatalog.loadTable(NameIdentifier.of(schemaName, sourceTableName));
    Index[] loadedIndexes = loaded.index();
    Index loadedSimpleIndex =
        Arrays.stream(loadedIndexes)
            .filter(index -> "idx_name".equals(index.name()))
            .findFirst()
            .orElseThrow();
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_MINMAX, loadedSimpleIndex.type());
    Assertions.assertArrayEquals(new String[][] {{"name"}}, loadedSimpleIndex.fieldNames());
    Assertions.assertFalse(
        Arrays.stream(loadedIndexes).anyMatch(index -> "idx_lower".equals(index.name())));

    tableCatalog.createTable(
        NameIdentifier.of(schemaName, recreatedTableName),
        loaded.columns(),
        loaded.comment(),
        loaded.properties(),
        loaded.partitioning(),
        loaded.distribution(),
        loaded.sortOrder(),
        loaded.index());

    String recreatedCreateSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, recreatedTableName));
    String normalizedRecreatedCreateSql =
        recreatedCreateSql.replace("`", "").replaceAll("\\s+", "");
    Assertions.assertTrue(
        StringUtils.containsIgnoreCase(normalizedRecreatedCreateSql, "INDEXidx_namenametypeMINMAX"),
        "Recreated table should retain the simple index: " + recreatedCreateSql);
    Assertions.assertFalse(
        StringUtils.containsIgnoreCase(normalizedRecreatedCreateSql, "idx_lower"),
        "Recreated table must not contain a fabricated replacement index: " + recreatedCreateSql);
  }

  @Test
  void testLoadTableWithNativePartitionExpression() {
    // A valid MergeTree table whose PARTITION BY uses a native expression outside the structured
    // identity/year/month/day subset must still be loadable. partitioning() stays empty, and the
    // canonical native expression is exposed through the read-only partition-key property.
    String name = GravitinoITUtils.genRandomName("native_partition_expr");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (\n"
                + "  `id` UInt64,\n"
                + "  `sm4_cipher_msg` String\n"
                + ")\n"
                + "ENGINE = MergeTree\n"
                + "PARTITION BY cityHash64(toString(sm4_cipher_msg)) %% 7\n"
                + "ORDER BY id",
            schemaName, name));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, name));
    Assertions.assertEquals(0, loaded.partitioning().length);
    Assertions.assertEquals(
        "cityHash64(toString(sm4_cipher_msg)) % 7",
        loaded.properties().get(TableConstants.PARTITION_KEY));
  }

  @Test
  void testLoadTableWithoutPartition() {
    // An unpartitioned table exposes an empty partition-key property so the key is always present,
    // and partitioning() stays empty.
    String name = GravitinoITUtils.genRandomName("no_partition");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (\n"
                + "  `id` UInt64\n"
                + ")\n"
                + "ENGINE = MergeTree\n"
                + "ORDER BY id",
            schemaName, name));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, name));
    Assertions.assertEquals(0, loaded.partitioning().length);
    Assertions.assertEquals("", loaded.properties().get(TableConstants.PARTITION_KEY));
  }

  @Test
  void testLoadAndCreateWithStartOfDatePartitionTransforms() {
    TableCatalog tableCatalog = catalog.asTableCatalog();
    Column[] columns =
        new Column[] {
          Column.of(
              "event_time",
              Types.TimestampType.withoutTimeZone(),
              "event time",
              false,
              false,
              DEFAULT_VALUE_NOT_SET)
        };

    for (String functionName :
        new String[] {"toStartOfWeek", "toStartOfMonth", "toStartOfQuarter", "toStartOfYear"}) {
      String nativeTableName = GravitinoITUtils.genRandomName("native_start_partition");
      String createdTableName = GravitinoITUtils.genRandomName("created_start_partition");
      String createNativeSql =
          String.format(
              "CREATE TABLE `%s`.`%s` (`event_time` DateTime) "
                  + "ENGINE = MergeTree PARTITION BY %s(event_time) "
                  + "ORDER BY event_time",
              schemaName, nativeTableName, functionName);
      clickhouseService.executeQuery(createNativeSql);

      Transform expectedTransform =
          Transforms.apply(functionName, new Expression[] {NamedReference.field("event_time")});
      String expectedPartitionKey = functionName + "(event_time)";
      Table nativeLoaded = tableCatalog.loadTable(NameIdentifier.of(schemaName, nativeTableName));
      Assertions.assertArrayEquals(
          new Transform[] {expectedTransform}, nativeLoaded.partitioning());
      Assertions.assertEquals(
          expectedPartitionKey, nativeLoaded.properties().get(TableConstants.PARTITION_KEY));

      tableCatalog.createTable(
          NameIdentifier.of(schemaName, createdTableName),
          columns,
          "start function partition roundtrip",
          createProperties(),
          new Transform[] {expectedTransform},
          Distributions.NONE,
          getSortOrders("event_time"));

      Table createdLoaded = tableCatalog.loadTable(NameIdentifier.of(schemaName, createdTableName));
      Assertions.assertArrayEquals(
          new Transform[] {expectedTransform}, createdLoaded.partitioning());
      Assertions.assertEquals(
          expectedPartitionKey, createdLoaded.properties().get(TableConstants.PARTITION_KEY));

      String showCreateSql =
          clickhouseService.executeQueryForResult(
              String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, createdTableName));
      String normalizedShowCreateSql = StringUtils.deleteWhitespace(showCreateSql).replace("`", "");
      Assertions.assertTrue(
          StringUtils.containsIgnoreCase(
              normalizedShowCreateSql, "PARTITIONBY" + expectedPartitionKey),
          "CREATE should emit the ClickHouse partition function: " + showCreateSql);
    }
  }

  @Test
  void testCreateAndLoadCompositePrimaryKey() {
    String table = GravitinoITUtils.genRandomName("composite_primary_key");
    NameIdentifier ident = NameIdentifier.of(schemaName, table);
    Column[] columns =
        new Column[] {
          Column.of("id", Types.LongType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of(
              "ts",
              Types.TimestampType.withoutTimeZone(),
              "timestamp",
              false,
              false,
              DEFAULT_VALUE_NOT_SET),
          Column.of("value", Types.StringType.get(), "value")
        };
    SortOrder[] sortOrders =
        new SortOrder[] {
          SortOrders.of(NamedReference.field("id"), SortDirection.ASCENDING),
          SortOrders.of(NamedReference.field("ts"), SortDirection.ASCENDING)
        };
    Index[] indexes =
        new Index[] {
          Indexes.primary(Indexes.DEFAULT_PRIMARY_KEY_NAME, new String[][] {{"id"}, {"ts"}})
        };

    catalog
        .asTableCatalog()
        .createTable(
            ident,
            columns,
            "composite primary key roundtrip",
            createProperties(),
            Transforms.EMPTY_TRANSFORM,
            Distributions.NONE,
            sortOrders,
            indexes);

    Index[] loadedIndexes = catalog.asTableCatalog().loadTable(ident).index();
    Assertions.assertEquals(1, loadedIndexes.length);
    Assertions.assertEquals(Index.IndexType.PRIMARY_KEY, loadedIndexes[0].type());
    Assertions.assertEquals(Indexes.DEFAULT_PRIMARY_KEY_NAME, loadedIndexes[0].name());
    Assertions.assertArrayEquals(new String[][] {{"id"}, {"ts"}}, loadedIndexes[0].fieldNames());
  }

  @Test
  void testCreateAndLoadWithPartitionSortAndIndexes() {
    String table = GravitinoITUtils.genRandomName("meta_roundtrip");
    NameIdentifier ident = NameIdentifier.of(schemaName, table);
    Column[] cols =
        new Column[] {
          Column.of("id", Types.LongType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of(
              "event_time",
              Types.TimestampType.withoutTimeZone(),
              "ts",
              false,
              false,
              DEFAULT_VALUE_NOT_SET),
          Column.of("user_id", Types.LongType.get(), "user", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("amount", Types.FloatType.get(), "amt")
        };

    Transform[] partitioning = new Transform[] {Transforms.month("event_time")};
    SortOrder[] sortOrders =
        new SortOrder[] {
          SortOrders.of(NamedReference.field("user_id"), SortDirection.ASCENDING),
          SortOrders.of(
              FunctionExpression.of("toDate", NamedReference.field("event_time")),
              SortDirection.ASCENDING)
        };
    Index[] indexes =
        new Index[] {
          Indexes.primary(Indexes.DEFAULT_PRIMARY_KEY_NAME, new String[][] {{"user_id"}}),
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_MINMAX, "idx_amount", new String[][] {{"amount"}}),
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_SET, "idx_userid_set", new String[][] {{"user_id"}})
        };

    catalog
        .asTableCatalog()
        .createTable(
            ident,
            cols,
            "roundtrip meta",
            createProperties(),
            partitioning,
            Distributions.NONE,
            sortOrders,
            indexes);

    Table loaded = catalog.asTableCatalog().loadTable(ident);
    Assertions.assertEquals(1, loaded.partitioning().length);
    Assertions.assertEquals(Transforms.NAME_OF_MONTH, loaded.partitioning()[0].name());
    Assertions.assertEquals(
        "event_time", ((NamedReference) loaded.partitioning()[0].arguments()[0]).fieldName()[0]);

    Assertions.assertEquals(2, loaded.sortOrder().length);
    Assertions.assertTrue(loaded.sortOrder()[0].expression() instanceof NamedReference);
    Assertions.assertEquals(
        "user_id", ((NamedReference) loaded.sortOrder()[0].expression()).fieldName()[0]);

    Assertions.assertTrue(loaded.sortOrder()[1].expression() instanceof FuncExpressionImpl);
    Assertions.assertEquals(
        "toDate", ((FuncExpressionImpl) loaded.sortOrder()[1].expression()).functionName());
    Assertions.assertEquals(
        1, ((FuncExpressionImpl) loaded.sortOrder()[1].expression()).arguments().length);

    Index[] loadedIndexes = loaded.index();
    Assertions.assertTrue(
        Arrays.stream(loadedIndexes)
            .anyMatch(
                idx ->
                    idx.type() == Index.IndexType.PRIMARY_KEY
                        && Arrays.deepEquals(idx.fieldNames(), new String[][] {{"user_id"}})));
    Assertions.assertTrue(
        Arrays.stream(loadedIndexes)
            .anyMatch(
                idx ->
                    idx.type() == Index.IndexType.DATA_SKIPPING_MINMAX
                        && Arrays.deepEquals(idx.fieldNames(), new String[][] {{"amount"}})));
    Assertions.assertTrue(
        Arrays.stream(loadedIndexes)
            .anyMatch(
                idx ->
                    idx.type() == Index.IndexType.DATA_SKIPPING_SET
                        && idx.name().equals("idx_userid_set")
                        && Arrays.deepEquals(idx.fieldNames(), new String[][] {{"user_id"}})));
  }

  @Test
  void testSetIndexParameterReadbackLifecycle() {
    TableCatalog tableCatalog = catalog.asTableCatalog();
    Column[] columns =
        new Column[] {
          Column.of("id", Types.LongType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("value", Types.StringType.get(), "value", false, false, DEFAULT_VALUE_NOT_SET)
        };
    SortOrder[] sortOrders = getSortOrders("id");
    Map<String, String> setProperties = Map.of(SET_MAX_VALUES, "100", GRANULARITY, "3");

    String tableName = GravitinoITUtils.genRandomName("set_readback");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        "SET index readback",
        createProperties(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        sortOrders,
        new Index[] {
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_SET,
              "idx_set",
              new String[][] {{"value"}},
              setProperties)
        });

    Table loaded = tableCatalog.loadTable(tableIdentifier);
    assertSetIndexMetadata(loaded, "idx_set", setProperties);
    assertSetIndexDdl(tableName, "set(100)", "GRANULARITY 3");
    Index[] loadedIndexes = loaded.index();

    String recreatedTableName = GravitinoITUtils.genRandomName("set_recreated");
    NameIdentifier recreatedIdentifier = NameIdentifier.of(schemaName, recreatedTableName);
    tableCatalog.createTable(
        recreatedIdentifier,
        columns,
        "SET index recreated",
        createProperties(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        sortOrders,
        loadedIndexes);
    Table recreated = tableCatalog.loadTable(recreatedIdentifier);
    assertSetIndexMetadata(recreated, "idx_set", setProperties);
    assertSetIndexDdl(recreatedTableName, "set(100)", "GRANULARITY 3");

    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.addIndex(
            Index.IndexType.DATA_SKIPPING_SET,
            "idx_set_alter",
            new String[][] {{"value"}},
            setProperties));
    Table altered = tableCatalog.loadTable(tableIdentifier);
    assertSetIndexMetadata(altered, "idx_set_alter", setProperties);
    assertSetIndexDdl(tableName, "set(100)", "GRANULARITY 3");

    String defaultTableName = GravitinoITUtils.genRandomName("set_default");
    NameIdentifier defaultIdentifier = NameIdentifier.of(schemaName, defaultTableName);
    tableCatalog.createTable(
        defaultIdentifier,
        columns,
        "SET index default",
        createProperties(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        sortOrders,
        new Index[] {
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_SET, "idx_set_default", new String[][] {{"value"}})
        });
    Table defaultLoaded = tableCatalog.loadTable(defaultIdentifier);
    assertSetIndexMetadata(defaultLoaded, "idx_set_default", Map.of());
    assertSetIndexDdl(defaultTableName, "set(0)");

    String nativeTableName = GravitinoITUtils.genRandomName("set_native");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` ("
                + "  `id` UInt64,"
                + "  `value` String,"
                + "  INDEX `idx_native_set` `value` TYPE set(100) GRANULARITY 3"
                + ") ENGINE = MergeTree ORDER BY id",
            schemaName, nativeTableName));
    Table nativeLoaded = tableCatalog.loadTable(NameIdentifier.of(schemaName, nativeTableName));
    assertSetIndexMetadata(nativeLoaded, "idx_native_set", setProperties);
  }

  @Test
  void testLoadLegacyUsearchIndexMetadata() throws Exception {
    String legacyCatalogName = GravitinoITUtils.genRandomName("clickhouse_legacy_catalog");
    String legacySchemaName = GravitinoITUtils.genRandomName("clickhouse_legacy_schema");
    String legacyTableName = GravitinoITUtils.genRandomName("clickhouse_legacy_usearch");
    ClickHouseContainer legacyContainer =
        ClickHouseContainer.builder()
            .withImage("clickhouse/clickhouse-server:23.8.16.16")
            .withHostName("gravitino-ci-clickhouse-legacy")
            .withEnvVars(Map.of("CLICKHOUSE_PASSWORD", ClickHouseContainer.PASSWORD))
            .withExposePorts(Set.of(ClickHouseContainer.CLICKHOUSE_PORT))
            .withNetwork(containerSuite.getNetwork())
            .build();
    Catalog legacyCatalog = null;
    try {
      legacyContainer.start();
      legacyContainer.createDatabase(TEST_DB_NAME);

      Map<String, String> catalogProperties = Maps.newHashMap();
      String jdbcUrl = legacyContainer.getJdbcUrl(TEST_DB_NAME);
      String baseJdbcUrl = jdbcUrl.substring(0, jdbcUrl.lastIndexOf("/"));
      catalogProperties.put(JdbcConfig.JDBC_URL.getKey(), baseJdbcUrl);
      catalogProperties.put(
          JdbcConfig.JDBC_DRIVER.getKey(), legacyContainer.getDriverClassName(TEST_DB_NAME));
      catalogProperties.put(JdbcConfig.USERNAME.getKey(), legacyContainer.getUsername());
      catalogProperties.put(JdbcConfig.PASSWORD.getKey(), legacyContainer.getPassword());
      legacyCatalog =
          metalake.createCatalog(
              legacyCatalogName,
              Catalog.Type.RELATIONAL,
              provider,
              "legacy ClickHouse index metadata fixture",
              catalogProperties);
      legacyCatalog = metalake.loadCatalog(legacyCatalogName);
      legacyCatalog.asSchemas().createSchema(legacySchemaName, "legacy index metadata", Map.of());

      // This official 23.8 image exposes USearch but not Annoy; Annoy metadata parsing is covered
      // by the catalog unit tests.
      String usearchTypeFull;
      String legacyJdbcUrl = baseJdbcUrl + "?custom_settings=allow_experimental_usearch_index%3D1";
      try (Connection legacyConnection =
              DriverManager.getConnection(
                  legacyJdbcUrl, legacyContainer.getUsername(), legacyContainer.getPassword());
          Statement legacyStatement = legacyConnection.createStatement()) {
        legacyStatement.execute(
            String.format(
                "CREATE TABLE `%s`.`%s` ("
                    + "`id` UInt64, `usearch_embedding` Array(Float32), "
                    + "INDEX `idx_legacy_usearch` `usearch_embedding` TYPE usearch('cosineDistance') GRANULARITY 1"
                    + ") ENGINE = MergeTree ORDER BY `id`",
                legacySchemaName, legacyTableName));

        try (ResultSet resultSet =
            legacyStatement.executeQuery(
                String.format(
                    "SELECT type_full FROM system.data_skipping_indices WHERE database = '%s' "
                        + "AND table = '%s' AND name = 'idx_legacy_usearch'",
                    legacySchemaName, legacyTableName))) {
          Assertions.assertTrue(resultSet.next(), "Expected to find the legacy USearch index");
          usearchTypeFull = resultSet.getString("type_full");
        }
      }
      Assertions.assertEquals("usearch('cosineDistance')", usearchTypeFull);

      Table loaded =
          legacyCatalog
              .asTableCatalog()
              .loadTable(NameIdentifier.of(legacySchemaName, legacyTableName));
      assertLegacyIndexMetadata(
          loaded,
          "idx_legacy_usearch",
          Index.IndexType.DATA_SKIPPING_USEARCH,
          "usearch_embedding",
          Map.of(
              USEARCH_DISTANCE_FUNCTION,
              "cosineDistance",
              CLICKHOUSE_TYPE_FULL,
              usearchTypeFull,
              GRANULARITY,
              "1"));
    } finally {
      try {
        if (legacyCatalog != null) {
          try {
            legacyCatalog.asSchemas().dropSchema(legacySchemaName, true);
          } catch (Exception ignored) {
            // The historical container is discarded below; cleanup failures must not hide test
            // errors.
          }
          metalake.disableCatalog(legacyCatalogName);
          metalake.dropCatalog(legacyCatalogName, true);
        }
      } finally {
        legacyContainer.close();
      }
    }
  }

  @Test
  void testLoadLegacyAnnoyIndexMetadata() throws Exception {
    String legacyCatalogName = GravitinoITUtils.genRandomName("clickhouse_legacy_annoy_catalog");
    String legacySchemaName = GravitinoITUtils.genRandomName("clickhouse_legacy_annoy_schema");
    String legacyTableName = GravitinoITUtils.genRandomName("clickhouse_legacy_annoy_table");
    ClickHouseContainer legacyContainer =
        ClickHouseContainer.builder()
            .withImage("clickhouse/clickhouse-server:24.8.14.39")
            .withHostName("gravitino-ci-clickhouse-legacy-annoy")
            .withEnvVars(Map.of("CLICKHOUSE_PASSWORD", ClickHouseContainer.PASSWORD))
            .withExposePorts(Set.of(ClickHouseContainer.CLICKHOUSE_PORT))
            .withNetwork(containerSuite.getNetwork())
            .build();
    Catalog legacyCatalog = null;
    try {
      legacyContainer.start();
      legacyContainer.createDatabase(TEST_DB_NAME);

      Map<String, String> catalogProperties = Maps.newHashMap();
      String jdbcUrl = legacyContainer.getJdbcUrl(TEST_DB_NAME);
      String baseJdbcUrl = jdbcUrl.substring(0, jdbcUrl.lastIndexOf("/"));
      catalogProperties.put(JdbcConfig.JDBC_URL.getKey(), baseJdbcUrl);
      catalogProperties.put(
          JdbcConfig.JDBC_DRIVER.getKey(), legacyContainer.getDriverClassName(TEST_DB_NAME));
      catalogProperties.put(JdbcConfig.USERNAME.getKey(), legacyContainer.getUsername());
      catalogProperties.put(JdbcConfig.PASSWORD.getKey(), legacyContainer.getPassword());
      legacyCatalog =
          metalake.createCatalog(
              legacyCatalogName,
              Catalog.Type.RELATIONAL,
              provider,
              "legacy Annoy index metadata fixture",
              catalogProperties);
      legacyCatalog = metalake.loadCatalog(legacyCatalogName);
      legacyCatalog.asSchemas().createSchema(legacySchemaName, "legacy Annoy metadata", Map.of());

      String nativeType;
      String nativeTypeFull;
      long nativeGranularity;
      String legacyJdbcUrl =
          baseJdbcUrl + "?custom_settings=allow_experimental_vector_similarity_index%3D1";
      try (Connection legacyConnection =
              DriverManager.getConnection(
                  legacyJdbcUrl, legacyContainer.getUsername(), legacyContainer.getPassword());
          Statement legacyStatement = legacyConnection.createStatement()) {
        // ClickHouse 24.8 retains the legacy Annoy metadata-load compatibility path. Do not insert
        // or search: legacy index operations are intentionally unsupported by this contribution.
        legacyStatement.execute(
            String.format(
                "CREATE TABLE `%s`.`%s` ("
                    + "`id` Int32, `embedding` Array(Float32), "
                    + "INDEX `idx_legacy_annoy` `embedding` TYPE annoy()"
                    + ") ENGINE = MergeTree ORDER BY `id`",
                legacySchemaName, legacyTableName));

        try (ResultSet resultSet =
            legacyStatement.executeQuery(
                String.format(
                    "SELECT type, type_full, granularity FROM system.data_skipping_indices "
                        + "WHERE database = '%s' AND table = '%s' AND name = 'idx_legacy_annoy'",
                    legacySchemaName, legacyTableName))) {
          Assertions.assertTrue(resultSet.next(), "Expected to find the legacy Annoy index");
          nativeType = resultSet.getString("type");
          nativeTypeFull = resultSet.getString("type_full");
          nativeGranularity = resultSet.getLong("granularity");
        }
      }

      Assertions.assertEquals("annoy", nativeType);
      Assertions.assertTrue(
          StringUtils.startsWithIgnoreCase(nativeTypeFull, "annoy"),
          "Expected ClickHouse to preserve the Annoy type expression, but got: " + nativeTypeFull);
      Assertions.assertTrue(nativeGranularity > 0);

      Table loaded =
          legacyCatalog
              .asTableCatalog()
              .loadTable(NameIdentifier.of(legacySchemaName, legacyTableName));
      Index loadedAnnoy =
          Arrays.stream(loaded.index())
              .filter(index -> Objects.equals(index.name(), "idx_legacy_annoy"))
              .findFirst()
              .orElseThrow(() -> new AssertionError("Missing legacy Annoy index"));
      Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_ANNOY, loadedAnnoy.type());
      Assertions.assertArrayEquals(new String[][] {{"embedding"}}, loadedAnnoy.fieldNames());
      Assertions.assertEquals(nativeTypeFull, loadedAnnoy.properties().get(CLICKHOUSE_TYPE_FULL));
      Assertions.assertEquals(
          String.valueOf(nativeGranularity), loadedAnnoy.properties().get(GRANULARITY));
    } finally {
      try {
        if (legacyCatalog != null) {
          try {
            legacyCatalog.asSchemas().dropSchema(legacySchemaName, true);
          } catch (Exception ignored) {
            // The historical container is discarded below; cleanup failures must not hide test
            // errors.
          }
          metalake.disableCatalog(legacyCatalogName);
          metalake.dropCatalog(legacyCatalogName, true);
        }
      } finally {
        legacyContainer.close();
      }
    }
  }

  private void assertLegacyIndexMetadata(
      Table table,
      String indexName,
      Index.IndexType indexType,
      String fieldName,
      Map<String, String> properties) {
    Index index =
        Arrays.stream(table.index())
            .filter(candidate -> Objects.equals(indexName, candidate.name()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Missing index " + indexName));
    Assertions.assertEquals(indexType, index.type());
    Assertions.assertArrayEquals(new String[][] {{fieldName}}, index.fieldNames());
    Assertions.assertEquals(properties, index.properties());
  }

  private void assertSetIndexMetadata(
      Table table, String indexName, Map<String, String> expectedProperties) {
    Index index =
        Arrays.stream(table.index())
            .filter(candidate -> Objects.equals(indexName, candidate.name()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Missing index " + indexName));
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_SET, index.type());
    Assertions.assertArrayEquals(new String[][] {{"value"}}, index.fieldNames());
    Assertions.assertEquals(expectedProperties, index.properties());
  }

  private void assertSetIndexDdl(String tableName, String... expectedFragments) {
    String createSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, tableName));
    String normalizedCreateSql = createSql.replaceAll("\\s+", "");
    for (String expectedFragment : expectedFragments) {
      Assertions.assertTrue(
          normalizedCreateSql.contains(expectedFragment.replaceAll("\\s+", "")),
          "SHOW CREATE TABLE should contain " + expectedFragment + ": " + createSql);
    }
  }

  @Test
  void testCreateAndLoadWithCustomGranularity() {
    String table = GravitinoITUtils.genRandomName("granularity_roundtrip");
    NameIdentifier ident = NameIdentifier.of(schemaName, table);
    Column[] cols =
        new Column[] {
          Column.of("id", Types.LongType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("val", Types.StringType.get(), "val", true, false, DEFAULT_VALUE_NOT_SET),
        };

    Index[] indexes =
        new Index[] {
          Indexes.primary(Indexes.DEFAULT_PRIMARY_KEY_NAME, new String[][] {{"id"}}),
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_MINMAX,
              "idx_minmax",
              new String[][] {{"val"}},
              Map.of("granularity", "5")),
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_BLOOM_FILTER,
              "idx_bloom",
              new String[][] {{"val"}},
              Map.of("granularity", "10")),
        };

    SortOrder[] sortOrders =
        new SortOrder[] {SortOrders.of(NamedReference.field("id"), SortDirection.ASCENDING)};

    catalog
        .asTableCatalog()
        .createTable(
            ident,
            cols,
            "granularity test",
            createProperties(),
            null,
            Distributions.NONE,
            sortOrders,
            indexes);

    Table loaded = catalog.asTableCatalog().loadTable(ident);
    Index[] loadedIndexes = loaded.index();

    // Verify minmax index has custom GRANULARITY
    Optional<Index> minmaxIdx =
        Arrays.stream(loadedIndexes).filter(idx -> "idx_minmax".equals(idx.name())).findFirst();
    Assertions.assertTrue(minmaxIdx.isPresent(), "idx_minmax should exist");
    Assertions.assertEquals("5", minmaxIdx.get().properties().get("granularity"));

    // Verify bloom_filter index has custom GRANULARITY
    Optional<Index> bloomIdx =
        Arrays.stream(loadedIndexes).filter(idx -> "idx_bloom".equals(idx.name())).findFirst();
    Assertions.assertTrue(bloomIdx.isPresent(), "idx_bloom should exist");
    Assertions.assertEquals("10", bloomIdx.get().properties().get("granularity"));
  }

  @Test
  void testCreateAndLoadWithDefaultGranularity() {
    String table = GravitinoITUtils.genRandomName("default_granularity");
    NameIdentifier ident = NameIdentifier.of(schemaName, table);
    Column[] cols =
        new Column[] {
          Column.of("id", Types.LongType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("val", Types.StringType.get(), "val", true, false, DEFAULT_VALUE_NOT_SET),
        };

    // Create index without specifying GRANULARITY — should default to 1
    Index[] indexes =
        new Index[] {
          Indexes.primary(Indexes.DEFAULT_PRIMARY_KEY_NAME, new String[][] {{"id"}}),
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_MINMAX, "idx_minmax_default", new String[][] {{"val"}}),
        };

    SortOrder[] sortOrders =
        new SortOrder[] {SortOrders.of(NamedReference.field("id"), SortDirection.ASCENDING)};

    catalog
        .asTableCatalog()
        .createTable(
            ident,
            cols,
            "default granularity test",
            createProperties(),
            null,
            Distributions.NONE,
            sortOrders,
            indexes);

    Table loaded = catalog.asTableCatalog().loadTable(ident);
    Index[] loadedIndexes = loaded.index();

    // Default GRANULARITY (1) should NOT be persisted in properties
    Optional<Index> minmaxIdx =
        Arrays.stream(loadedIndexes)
            .filter(idx -> "idx_minmax_default".equals(idx.name()))
            .findFirst();
    Assertions.assertTrue(minmaxIdx.isPresent(), "idx_minmax_default should exist");
    Assertions.assertFalse(
        minmaxIdx.get().properties().containsKey("granularity"),
        "Default GRANULARITY (1) should not be stored in properties");
  }

  @Test
  void testLoadSqlCreatedTableWithCustomGranularity() {
    String tableName = GravitinoITUtils.genRandomName("sql_granularity");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` ("
                + "  id UInt64,"
                + "  val String,"
                + "  INDEX idx_sql_gran val TYPE minmax GRANULARITY 7"
                + ") ENGINE = MergeTree ORDER BY id",
            schemaName, tableName));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));
    Index[] loadedIndexes = loaded.index();

    Optional<Index> idx =
        Arrays.stream(loadedIndexes).filter(i -> "idx_sql_gran".equals(i.name())).findFirst();
    Assertions.assertTrue(idx.isPresent(), "idx_sql_gran should exist");
    Assertions.assertEquals(
        "7",
        idx.get().properties().get("granularity"),
        "SQL-created index with GRANULARITY 7 should be readable");
  }

  @Test
  void testAlterTableAddIndexUsesDefaultGranularity() {
    String table = GravitinoITUtils.genRandomName("alter_idx_gran");
    NameIdentifier ident = NameIdentifier.of(schemaName, table);
    Column[] cols =
        new Column[] {
          Column.of("id", Types.LongType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("val", Types.StringType.get(), "val", true, false, DEFAULT_VALUE_NOT_SET),
        };

    catalog
        .asTableCatalog()
        .createTable(
            ident,
            cols,
            "alter index granularity test",
            createProperties(),
            null,
            Distributions.NONE,
            new SortOrder[] {SortOrders.of(NamedReference.field("id"), SortDirection.ASCENDING)},
            Indexes.EMPTY_INDEXES);

    // Add index via ALTER TABLE — GRANULARITY should default to 1
    catalog
        .asTableCatalog()
        .alterTable(
            ident,
            TableChange.addIndex(
                Index.IndexType.DATA_SKIPPING_MINMAX,
                "idx_alter_minmax",
                new String[][] {{"val"}}));

    Table loaded = catalog.asTableCatalog().loadTable(ident);
    Optional<Index> idx =
        Arrays.stream(loaded.index()).filter(i -> "idx_alter_minmax".equals(i.name())).findFirst();
    Assertions.assertTrue(idx.isPresent(), "idx_alter_minmax should exist");
    Assertions.assertFalse(
        idx.get().properties().containsKey("granularity"),
        "ALTER TABLE ADD INDEX should use default GRANULARITY (1), not persisted in properties");
  }

  @Test
  void testCreateAndLoadWithPartitionTransforms() {
    assertPartitionRoundTrip("identity_part", Transforms.identity("event_time"));
    assertPartitionRoundTrip("year_part", Transforms.year("event_time"));
    assertPartitionRoundTrip("month_part", Transforms.month("event_time"));
    assertPartitionRoundTrip("day_part", Transforms.day("event_time"));
  }

  private void assertPartitionRoundTrip(String prefix, Transform partition) {
    String table = GravitinoITUtils.genRandomName(prefix);
    NameIdentifier ident = NameIdentifier.of(schemaName, table);
    Column[] cols =
        new Column[] {
          Column.of("id", Types.LongType.get(), "integer", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of(
              "event_time",
              Types.TimestampType.withoutTimeZone(),
              "ts",
              false,
              false,
              DEFAULT_VALUE_NOT_SET)
        };

    catalog
        .asTableCatalog()
        .createTable(
            ident,
            cols,
            "partition transform roundtrip",
            createProperties(),
            new Transform[] {partition},
            Distributions.NONE,
            getSortOrders("id"));

    Table loaded = catalog.asTableCatalog().loadTable(ident);
    Assertions.assertEquals(1, loaded.partitioning().length);
    Assertions.assertEquals(partition.name(), loaded.partitioning()[0].name());
    Assertions.assertEquals(
        "event_time", ((NamedReference) loaded.partitioning()[0].arguments()[0]).fieldName()[0]);
  }

  @Test
  void testColumnNameWithKeyWords() {
    // Create table from Gravitino API
    Column[] columns = {
      Column.of("integer", Types.IntegerType.get(), "integer", false, false, DEFAULT_VALUE_NOT_SET),
      Column.of("long", Types.LongType.get(), "long"),
      Column.of("float", Types.FloatType.get(), "float"),
      Column.of("double", Types.DoubleType.get(), "double"),
      Column.of("decimal", Types.DecimalType.of(10, 3), "decimal"),
      Column.of("date", Types.DateType.get(), "date"),
      Column.of("time", Types.TimeType.get(), "time")
    };

    String name = GravitinoITUtils.genRandomName("table") + "_keyword";
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, name);
    Distribution distribution = Distributions.NONE;

    Transform[] partitioning = Transforms.EMPTY_TRANSFORM;

    Map<String, String> properties = createProperties();
    TableCatalog tableCatalog = catalog.asTableCatalog();
    Table createdTable =
        tableCatalog.createTable(
            tableIdentifier,
            columns,
            table_comment,
            properties,
            partitioning,
            distribution,
            getSortOrders("integer"));
    Assertions.assertEquals(createdTable.name(), name);
  }

  @Test
  // ClickHouse support column default value expression after 8.0.13
  // see https://dev.clickhouse.com/doc/refman/8.0/en/data-type-defaults.html
  @EnabledIf("supportColumnDefaultValueExpression")
  void testColumnDefaultValue() {
    Column col1 =
        Column.of(
            CLICKHOUSE_COL_NAME1,
            Types.IntegerType.get(),
            "col_1_comment",
            false,
            false,
            FunctionExpression.of("rand"));
    Column col2 =
        Column.of(
            CLICKHOUSE_COL_NAME2,
            Types.TimestampType.withoutTimeZone(),
            "col_2_comment",
            false,
            false,
            FunctionExpression.of("now"));
    Column col3 =
        Column.of(
            CLICKHOUSE_COL_NAME3,
            Types.StringType.get(),
            "col_3_comment",
            true,
            false,
            Literals.NULL);
    Column col4 =
        Column.of(
            CLICKHOUSE_COL_NAME4, Types.StringType.get(), "col_4_comment", false, false, null);
    Column col5 =
        Column.of(
            CLICKHOUSE_COL_NAME5,
            Types.StringType.get(),
            "col_5_comment",
            true,
            false,
            Literals.stringLiteral("now()"));

    Column[] newColumns = new Column[] {col1, col2, col3, col4, col5};

    NameIdentifier tableIdent =
        NameIdentifier.of(schemaName, GravitinoITUtils.genRandomName("clickhouse_it_table"));
    catalog
        .asTableCatalog()
        .createTable(
            tableIdent,
            newColumns,
            null,
            ImmutableMap.of(),
            Transforms.EMPTY_TRANSFORM,
            Distributions.NONE,
            getSortOrders(CLICKHOUSE_COL_NAME1));
    Table createdTable = catalog.asTableCatalog().loadTable(tableIdent);
    Assertions.assertEquals(
        UnparsedExpression.of("rand()"), createdTable.columns()[0].defaultValue());
    Assertions.assertEquals(
        UnparsedExpression.of("now()"), createdTable.columns()[1].defaultValue());
    Assertions.assertEquals(Literals.NULL, createdTable.columns()[2].defaultValue());
    Assertions.assertEquals(DEFAULT_VALUE_NOT_SET, createdTable.columns()[3].defaultValue());
    Assertions.assertEquals(
        Literals.stringLiteral("now()"), createdTable.columns()[4].defaultValue());
  }

  @Test
  void testCreateTableWithCommonTypeLiteralDefaults() {
    String name = GravitinoITUtils.genRandomName("default_literal_table");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, name);

    Column[] columns =
        new Column[] {
          Column.of(
              "int_col", Types.IntegerType.get(), "int", false, false, Literals.integerLiteral(7)),
          Column.of(
              "double_col",
              Types.DoubleType.get(),
              "double",
              false,
              false,
              Literals.doubleLiteral(123.45)),
          Column.of(
              "string_col",
              Types.StringType.get(),
              "string",
              false,
              false,
              Literals.stringLiteral("hello")),
          Column.of(
              "date_col",
              Types.DateType.get(),
              "date",
              false,
              false,
              Literals.dateLiteral(LocalDate.of(2024, 4, 1))),
          Column.of(
              "decimal_col",
              Types.DecimalType.of(5, 2),
              "decimal",
              false,
              false,
              Literals.decimalLiteral(Decimal.of("9.99", 5, 2)))
        };

    catalog
        .asTableCatalog()
        .createTable(
            tableIdentifier,
            columns,
            table_comment,
            createProperties(),
            Transforms.EMPTY_TRANSFORM,
            Distributions.NONE,
            getSortOrders("int_col"));

    Table loadedTable = catalog.asTableCatalog().loadTable(tableIdentifier);
    Assertions.assertEquals(Literals.integerLiteral(7), loadedTable.columns()[0].defaultValue());
    Assertions.assertEquals(
        Literals.doubleLiteral(123.45), loadedTable.columns()[1].defaultValue());
    Assertions.assertEquals(
        Literals.stringLiteral("hello"), loadedTable.columns()[2].defaultValue());
    Assertions.assertEquals(
        Literals.dateLiteral(LocalDate.of(2024, 4, 1)), loadedTable.columns()[3].defaultValue());
    Assertions.assertEquals(
        Literals.decimalLiteral(Decimal.of("9.99", 5, 2)), loadedTable.columns()[4].defaultValue());
  }

  @Test
  void testCreateTableWithQuotedStringDefaultLiteral() {
    String name = GravitinoITUtils.genRandomName("quoted_default_table");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, name);

    Column[] columns =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of(
              "status",
              Types.StringType.get(),
              "Status",
              false,
              false,
              Literals.stringLiteral("'active'"))
        };

    catalog
        .asTableCatalog()
        .createTable(
            tableIdentifier,
            columns,
            table_comment,
            createProperties(),
            Transforms.EMPTY_TRANSFORM,
            Distributions.NONE,
            getSortOrders("id"));

    Table loadedTable = catalog.asTableCatalog().loadTable(tableIdentifier);
    Assertions.assertEquals(
        Literals.stringLiteral("active"), loadedTable.columns()[1].defaultValue());
  }

  @Test
  // see https://dev.clickhouse.com/doc/refman/8.0/en/data-type-defaults.html
  @EnabledIf("supportColumnDefaultValueExpression")
  void testColumnDefaultValueConverter() {
    // test convert from ClickHouse to Gravitino
    String tableName = GravitinoITUtils.genRandomName("test_default_value");
    String fullTableName = schemaName + "." + tableName;
    String sql =
        "CREATE TABLE "
            + fullTableName
            + " (\n"
            + "  int_col_1 int default 0x01AF,\n"
            + "  int_col_2 int default (rand()),\n"
            + "  int_col_3 int default 3,\n"
            + "  unsigned_int_col_1 INT UNSIGNED default 1,\n"
            + "  unsigned_bigint_col_1 BIGINT(20) UNSIGNED default 0,\n"
            + "  double_col_1 double default 123.45,\n"
            + "  varchar20_col_1 varchar(20) default '10',\n"
            + "  varchar100_col_1 varchar(100) default 'now()',\n"
            + "  varchar200_col_1 varchar(200) default 'curdate()',\n"
            + "  varchar200_col_2 varchar(200) default (today()),\n"
            + "  varchar200_col_3 varchar(200) default (now()),\n"
            + "  datetime_col_1 datetime default now(),\n"
            + "  datetime_col_2 datetime default now(),\n"
            + "  datetime_col_3 datetime default null,\n"
            + "  datetime_col_4 datetime default 19830905,\n"
            + "  date_col_1 date default (today()),\n"
            + "  date_col_2 date,\n"
            + "  date_col_3 date DEFAULT (today() + INTERVAL 1 YEAR),\n"
            + "  date_col_4 date DEFAULT (today()),\n"
            + "  date_col_5 date DEFAULT '2024-04-01',\n"
            + "  timestamp_col_1 timestamp default '2012-12-31 11:30:45',\n"
            + "  timestamp_col_2 timestamp default 19830905,\n"
            + "  timestamp_col_3 timestamp(6) default now(),\n"
            + "  decimal_6_2_col_1 decimal(6, 2) default 1.2,\n"
            + "  bit_col_1 bit default '1'\n"
            + ") order by int_col_1;\n";

    clickhouseService.executeQuery(sql);
    Table loadedTable =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    for (Column column : loadedTable.columns()) {
      //      try {
      switch (column.name()) {
        case "int_col_1":
          Assertions.assertEquals(Literals.integerLiteral(431), column.defaultValue());
          break;
        case "int_col_2":
          Assertions.assertEquals(UnparsedExpression.of("rand()"), column.defaultValue());
          break;
        case "int_col_3":
          Assertions.assertEquals(Literals.integerLiteral(3), column.defaultValue());
          break;
        case "unsigned_int_col_1":
          Assertions.assertEquals(Literals.unsignedIntegerLiteral(1L), column.defaultValue());
          break;
        case "unsigned_bigint_col_1":
          Assertions.assertEquals(
              Literals.unsignedLongLiteral(Decimal.of("0")), column.defaultValue());
          break;
        case "double_col_1":
          Assertions.assertEquals(Literals.doubleLiteral(123.45), column.defaultValue());
          break;
        case "varchar20_col_1":
          Assertions.assertEquals(Literals.stringLiteral("10"), column.defaultValue());
          break;
        case "varchar100_col_1":
          Assertions.assertEquals(Literals.stringLiteral("now()"), column.defaultValue());
          break;
        case "varchar200_col_1":
          Assertions.assertEquals(Literals.stringLiteral("curdate()"), column.defaultValue());
          break;
        case "varchar200_col_2":
          Assertions.assertEquals(Literals.stringLiteral("today()"), column.defaultValue());
          break;
        case "varchar200_col_3":
          Assertions.assertEquals(Literals.stringLiteral("now()"), column.defaultValue());
          break;
        case "datetime_col_1":
        case "datetime_col_2":
          Assertions.assertEquals(UnparsedExpression.of("now()"), column.defaultValue());
          break;
        case "datetime_col_3":
          Assertions.assertEquals(Literals.NULL, column.defaultValue());
          break;
        case "datetime_col_4":
          Assertions.assertEquals(UnparsedExpression.of("19830905"), column.defaultValue());
          break;
        case "date_col_1":
          Assertions.assertEquals(UnparsedExpression.of("today()"), column.defaultValue());
          break;
        case "date_col_2":
          Assertions.assertEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          break;
        case "date_col_3":
          Assertions.assertEquals(
              UnparsedExpression.of("today() + toIntervalYear(1)"), column.defaultValue());
          break;
        case "date_col_4":
          Assertions.assertEquals(UnparsedExpression.of("today()"), column.defaultValue());
          break;
        case "date_col_5":
          Assertions.assertEquals(
              Literals.dateLiteral(LocalDate.of(2024, 4, 1)), column.defaultValue());
          break;
        case "timestamp_col_1":
          Assertions.assertEquals(
              Literals.timestampLiteral("2012-12-31T11:30:45"), column.defaultValue());
          break;
        case "timestamp_col_2":
          Assertions.assertEquals(UnparsedExpression.of("19830905"), column.defaultValue());
          break;
        case "timestamp_col_3":
          Assertions.assertEquals(UnparsedExpression.of("now()"), column.defaultValue());
          break;
        case "decimal_6_2_col_1":
          Assertions.assertEquals(
              Literals.decimalLiteral(Decimal.of("1.2", 6, 2)), column.defaultValue());
          break;
        case "bit_col_1":
          Assertions.assertEquals(
              Literals.unsignedLongLiteral(Decimal.of("1")), column.defaultValue());
          break;
        default:
          Assertions.fail(
              "Unexpected column name: "
                  + column.name()
                  + ", default value: "
                  + column.defaultValue());
      }
    }
  }

  @Test
  @EnabledIf("supportColumnDefaultValueExpression")
  void testMATERIALIZEDAndALIASColumnDefaultKinds() {
    // Verify that MATERIALIZED and ALIAS columns are correctly distinguished from DEFAULT
    // columns on round-trip through the Gravitino API. The ClickHouse JDBC driver hardcodes
    // IS_GENERATEDCOLUMN to 'NO', so the catalog must query system.columns.default_kind
    // to correctly identify these column kinds.
    String tableName = GravitinoITUtils.genRandomName("test_default_kind");
    String fullTableName = schemaName + "." + tableName;
    String sql =
        "CREATE TABLE "
            + fullTableName
            + " (\n"
            + "  id Int64,\n"
            + "  created_date Date DEFAULT today(),\n"
            + "  computed_date Date MATERIALIZED today(),\n"
            + "  alias_date Date ALIAS today(),\n"
            + "  computed_int Int64 MATERIALIZED id + 1,\n"
            + "  alias_int Int64 ALIAS id * 2,\n"
            + "  materialized_str String MATERIALIZED concat('prefix_', toString(id)),\n"
            + "  alias_str String ALIAS concat('suffix_', toString(id)),\n"
            + "  nullable_default Nullable(Date) DEFAULT today(),\n"
            + "  nullable_materialized Nullable(Date) MATERIALIZED today(),\n"
            + "  nullable_alias Nullable(Date) ALIAS today()\n"
            + ") ENGINE = MergeTree ORDER BY id;\n";

    clickhouseService.executeQuery(sql);
    Table loadedTable =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    for (Column column : loadedTable.columns()) {
      switch (column.name()) {
        case "id":
          // No default value
          Assertions.assertEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          break;
        case "created_date":
          // DEFAULT column: today() is an expression, not a literal
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          Assertions.assertTrue(column.defaultValue() instanceof UnparsedExpression);
          Assertions.assertEquals(
              "today()", ((UnparsedExpression) column.defaultValue()).unparsedExpression());
          break;
        case "computed_date":
          // MATERIALIZED column: must resolve to UnparsedExpression, not DEFAULT_VALUE_NOT_SET
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          Assertions.assertTrue(column.defaultValue() instanceof UnparsedExpression);
          Assertions.assertEquals(
              "today()", ((UnparsedExpression) column.defaultValue()).unparsedExpression());
          break;
        case "alias_date":
          // ALIAS column: must resolve to UnparsedExpression, not DEFAULT_VALUE_NOT_SET
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          Assertions.assertTrue(column.defaultValue() instanceof UnparsedExpression);
          Assertions.assertEquals(
              "today()", ((UnparsedExpression) column.defaultValue()).unparsedExpression());
          break;
        case "computed_int":
          // MATERIALIZED with arithmetic expression
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          Assertions.assertTrue(column.defaultValue() instanceof UnparsedExpression);
          break;
        case "alias_int":
          // ALIAS with arithmetic expression
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          Assertions.assertTrue(column.defaultValue() instanceof UnparsedExpression);
          break;
        case "materialized_str":
          // MATERIALIZED with function expression
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          Assertions.assertTrue(column.defaultValue() instanceof UnparsedExpression);
          break;
        case "alias_str":
          // ALIAS with function expression
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          Assertions.assertTrue(column.defaultValue() instanceof UnparsedExpression);
          break;
        case "nullable_default":
          // Nullable + DEFAULT: should have a default value
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          break;
        case "nullable_materialized":
          // Nullable + MATERIALIZED: should have a default value, not DEFAULT_VALUE_NOT_SET
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          Assertions.assertTrue(column.defaultValue() instanceof UnparsedExpression);
          break;
        case "nullable_alias":
          // Nullable + ALIAS: should have a default value, not DEFAULT_VALUE_NOT_SET
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          Assertions.assertTrue(column.defaultValue() instanceof UnparsedExpression);
          break;
        default:
          Assertions.fail(
              "Unexpected column name: "
                  + column.name()
                  + ", default value: "
                  + column.defaultValue());
      }
    }
  }

  @Test
  @EnabledIf("supportColumnDefaultValueExpression")
  void testDefaultColumnsNotMismarkedAsMaterialized() {
    // Regression guard: columns with DEFAULT (not MATERIALIZED/ALIAS) must remain as DEFAULT
    // on round-trip. The getDefaultKinds() query should not cause plain DEFAULT columns to be
    // re-processed through the expression branch intended for MATERIALIZED/ALIAS.
    String tableName = GravitinoITUtils.genRandomName("test_default_only");
    String fullTableName = schemaName + "." + tableName;
    String sql =
        "CREATE TABLE "
            + fullTableName
            + " (\n"
            + "  id Int64,\n"
            + "  status UInt8 DEFAULT 0,\n"
            + "  name String DEFAULT 'unknown',\n"
            + "  created_at DateTime DEFAULT now()\n"
            + ") ENGINE = MergeTree ORDER BY id;\n";

    clickhouseService.executeQuery(sql);
    Table loadedTable =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    for (Column column : loadedTable.columns()) {
      switch (column.name()) {
        case "id":
          Assertions.assertEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          break;
        case "status":
          // DEFAULT literal 0 — must NOT be UnparsedExpression
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          Assertions.assertFalse(
              column.defaultValue() instanceof UnparsedExpression,
              "DEFAULT column 'status' should not be treated as MATERIALIZED/ALIAS");
          break;
        case "name":
          // DEFAULT literal 'unknown' — must NOT be UnparsedExpression
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          Assertions.assertFalse(
              column.defaultValue() instanceof UnparsedExpression,
              "DEFAULT column 'name' should not be treated as MATERIALIZED/ALIAS");
          break;
        case "created_at":
          // DEFAULT now() is a function expression → UnparsedExpression is acceptable here
          // (falls back because now() is not a valid timestamp literal).
          // The key assertion: it must NOT be DEFAULT_VALUE_NOT_SET.
          Assertions.assertNotEquals(DEFAULT_VALUE_NOT_SET, column.defaultValue());
          break;
        default:
          Assertions.fail("Unexpected column: " + column.name());
      }
    }
  }

  @Test
  void testColumnTypeConverter() {
    // test convert from ClickHouse to Gravitino
    String tableName = GravitinoITUtils.genRandomName("test_type_converter");
    String fullTableName = schemaName + "." + tableName;
    String sql =
        "CREATE TABLE "
            + fullTableName
            + " (\n"
            + "  tinyint_col tinyint,\n"
            + "  smallint_col smallint,\n"
            + "  int_col int,\n"
            + "  bigint_col bigint,\n"
            + "  float_col float,\n"
            + "  double_col double,\n"
            + "  date_col date,\n"
            + "  time_col time,\n"
            + "  timestamp_col timestamp,\n"
            + "  datetime_col datetime,\n"
            + "  decimal_6_2_col decimal(6, 2),\n"
            + "  varchar20_col varchar(20),\n"
            + "  text_col text,\n"
            + "  blob_col blob\n"
            + ") order by tinyint_col;\n";

    clickhouseService.executeQuery(sql);
    Table loadedTable =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    for (Column column : loadedTable.columns()) {
      switch (column.name()) {
        case "tinyint_col":
          Assertions.assertEquals(Types.ByteType.get(), column.dataType());
          break;
        case "smallint_col":
          Assertions.assertEquals(Types.ShortType.get(), column.dataType());
          break;
        case "int_col":
          Assertions.assertEquals(Types.IntegerType.get(), column.dataType());
          break;
        case "bigint_col":
          Assertions.assertEquals(Types.LongType.get(), column.dataType());
          break;
        case "float_col":
          Assertions.assertEquals(Types.FloatType.get(), column.dataType());
          break;
        case "double_col":
          Assertions.assertEquals(Types.DoubleType.get(), column.dataType());
          break;
        case "date_col":
          Assertions.assertEquals(Types.DateType.get(), column.dataType());
          break;
        case "time_col":
          Assertions.assertEquals(
              StringUtils.isBlank(System.getenv("GRAVITINO_CLICKHOUSE_TEST_IMAGE"))
                  ? Types.LongType.get()
                  : Types.ExternalType.of("Time"),
              column.dataType());
          break;
        case "timestamp_col":
          Assertions.assertEquals(Types.TimestampType.withoutTimeZone(0), column.dataType());
          break;
        case "datetime_col":
          Assertions.assertEquals(Types.TimestampType.withoutTimeZone(0), column.dataType());
          break;
        case "decimal_6_2_col":
          Assertions.assertEquals(Types.DecimalType.of(6, 2), column.dataType());
          break;
        case "varchar20_col":
          Assertions.assertEquals(Types.StringType.get(), column.dataType());
          break;
        case "text_col":
          Assertions.assertEquals(Types.StringType.get(), column.dataType());
          break;
        case "binary_col":
          Assertions.assertEquals(Types.BinaryType.get(), column.dataType());
          break;
        case "blob_col":
          Assertions.assertEquals(Types.StringType.get(), column.dataType());
          break;
        default:
          Assertions.fail("Unexpected column name: " + column.name());
      }
    }
  }

  @Test
  void testAlterAndDropClickhouseTable() {
    Column[] columns = createColumns();
    catalog
        .asTableCatalog()
        .createTable(
            NameIdentifier.of(schemaName, tableName),
            columns,
            table_comment,
            createProperties(),
            Transforms.EMPTY_TRANSFORM,
            Distributions.NONE,
            getSortOrders(CLICKHOUSE_COL_NAME3));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog
              .asTableCatalog()
              .alterTable(
                  NameIdentifier.of(schemaName, tableName),
                  TableChange.rename(alertTableName),
                  TableChange.updateComment(table_comment + "_new"));
        });

    catalog
        .asTableCatalog()
        .alterTable(NameIdentifier.of(schemaName, tableName), TableChange.rename(alertTableName));

    clickhouseService.executeQuery("SYSTEM FLUSH LOGS");
    String renameQuery =
        clickhouseService.executeQueryForResult(
            String.format(
                "SELECT query FROM system.query_log "
                    + "WHERE type = 'QueryFinish' "
                    + "AND startsWith(query, 'RENAME TABLE') "
                    + "AND query LIKE '%%`%s`%%' "
                    + "ORDER BY event_time DESC LIMIT 1",
                tableName));
    Assertions.assertNotNull(renameQuery);
    Assertions.assertTrue(
        renameQuery.contains("RENAME TABLE `%s` TO `%s`".formatted(tableName, alertTableName)));
    Assertions.assertFalse(renameQuery.contains("ON CLUSTER"));

    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, alertTableName),
            TableChange.updateComment(table_comment + "_new"));

    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, alertTableName),
            TableChange.addColumn(new String[] {"col_4"}, Types.StringType.get()));

    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, alertTableName),
            TableChange.renameColumn(new String[] {CLICKHOUSE_COL_NAME2}, "col_2_new"));

    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, alertTableName),
            TableChange.updateColumnType(
                new String[] {CLICKHOUSE_COL_NAME1}, Types.IntegerType.get()));

    Table table = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, alertTableName));
    Assertions.assertEquals(alertTableName, table.name());
    Assertions.assertFalse(table.properties().containsKey(StringIdentifier.ID_KEY));

    Assertions.assertEquals(CLICKHOUSE_COL_NAME1, table.columns()[0].name());
    Assertions.assertEquals(Types.IntegerType.get(), table.columns()[0].dataType());

    Assertions.assertEquals("col_2_new", table.columns()[1].name());
    Assertions.assertEquals(Types.DateType.get(), table.columns()[1].dataType());
    Assertions.assertEquals("col_2_comment", table.columns()[1].comment());

    Assertions.assertEquals(CLICKHOUSE_COL_NAME3, table.columns()[2].name());
    Assertions.assertEquals(Types.StringType.get(), table.columns()[2].dataType());
    Assertions.assertEquals("col_3_comment", table.columns()[2].comment());

    Assertions.assertEquals("col_4", table.columns()[3].name());
    Assertions.assertEquals(Types.StringType.get(), table.columns()[3].dataType());
    Assertions.assertNull(table.columns()[3].comment());
    Assertions.assertNotNull(table.auditInfo());
    Assertions.assertNotNull(table.auditInfo().createTime());
    Assertions.assertNotNull(table.auditInfo().creator());
    Assertions.assertNotNull(table.auditInfo().lastModifiedTime());
    Assertions.assertNotNull(table.auditInfo().lastModifier());

    Column col1 =
        Column.of("name", Types.StringType.get(), "comment", false, false, DEFAULT_VALUE_NOT_SET);
    Column col2 = Column.of("address", Types.StringType.get(), "comment");
    Column col3 = Column.of("date_of_birth", Types.DateType.get(), "comment");

    Column[] newColumns = new Column[] {col1, col2, col3};
    NameIdentifier tableIdentifier =
        NameIdentifier.of(schemaName, GravitinoITUtils.genRandomName("CatalogJdbcIT_table"));
    catalog
        .asTableCatalog()
        .createTable(
            tableIdentifier,
            newColumns,
            table_comment,
            ImmutableMap.of(),
            Transforms.EMPTY_TRANSFORM,
            Distributions.NONE,
            getSortOrders("name"));

    TableCatalog tableCatalog = catalog.asTableCatalog();
    TableChange change =
        TableChange.updateColumnPosition(
            new String[] {"no_column"}, TableChange.ColumnPosition.first());
    NotFoundException notFoundException =
        assertThrows(
            NotFoundException.class, () -> tableCatalog.alterTable(tableIdentifier, change));
    Assertions.assertTrue(notFoundException.getMessage().contains("no_column"));

    catalog
        .asTableCatalog()
        .alterTable(
            tableIdentifier,
            TableChange.updateColumnPosition(
                new String[] {col1.name()}, TableChange.ColumnPosition.after(col2.name())));

    Table updateColumnPositionTable = catalog.asTableCatalog().loadTable(tableIdentifier);

    Column[] updateCols = updateColumnPositionTable.columns();
    Assertions.assertEquals(3, updateCols.length);
    Assertions.assertEquals(col2.name(), updateCols[0].name());
    Assertions.assertEquals(col1.name(), updateCols[1].name());
    Assertions.assertEquals(col3.name(), updateCols[2].name());

    Assertions.assertDoesNotThrow(
        () ->
            catalog
                .asTableCatalog()
                .alterTable(
                    tableIdentifier,
                    TableChange.deleteColumn(new String[] {col3.name()}, true),
                    TableChange.deleteColumn(new String[] {col2.name()}, true)));
    Table delColTable = catalog.asTableCatalog().loadTable(tableIdentifier);
    Assertions.assertEquals(1, delColTable.columns().length);
    Assertions.assertEquals(col1.name(), delColTable.columns()[0].name());

    Assertions.assertDoesNotThrow(
        () -> {
          catalog.asTableCatalog().dropTable(tableIdentifier);
        });
  }

  @Test
  void testRecreateSchemaAndTable() {
    TableCatalog tableCatalog = catalog.asTableCatalog();
    Column[] columns = createColumns();
    String recreateTableName = GravitinoITUtils.genRandomName("recreate_table");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, recreateTableName);

    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        createProperties(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders(CLICKHOUSE_COL_NAME3));

    String updatedComment = table_comment + "_updated";
    tableCatalog.alterTable(tableIdentifier, TableChange.updateComment(updatedComment));

    Table loadedTable = tableCatalog.loadTable(tableIdentifier);
    Assertions.assertEquals(recreateTableName, loadedTable.name());
    Assertions.assertEquals(updatedComment, loadedTable.comment());

    Assertions.assertTrue(tableCatalog.dropTable(tableIdentifier));
    Assertions.assertFalse(tableCatalog.tableExists(tableIdentifier));

    String recreatedComment = table_comment + "_recreated";
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        recreatedComment,
        createProperties(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders(CLICKHOUSE_COL_NAME3));

    Table recreatedTable = tableCatalog.loadTable(tableIdentifier);
    Assertions.assertEquals(recreateTableName, recreatedTable.name());
    Assertions.assertEquals(recreatedComment, recreatedTable.comment());
    Assertions.assertEquals(columns.length, recreatedTable.columns().length);

    SupportsSchemas schemaSupport = catalog.asSchemas();
    String recreateSchemaName = GravitinoITUtils.genRandomName("recreate_schema");
    Map<String, String> schemaProperties = ImmutableMap.of();

    schemaSupport.createSchema(recreateSchemaName, schema_comment, schemaProperties);

    Assertions.assertTrue(schemaSupport.dropSchema(recreateSchemaName, true));
    Assertions.assertFalse(schemaSupport.schemaExists(recreateSchemaName));

    schemaSupport.createSchema(recreateSchemaName, schema_comment, schemaProperties);
    schemaSupport.loadSchema(recreateSchemaName);

    schemaSupport.dropSchema(recreateSchemaName, true);
    tableCatalog.dropTable(tableIdentifier);
  }

  @Test
  void testUpdateColumnDefaultValue() {
    Column[] columns = createColumnsWithDefaultValue();
    Table table =
        catalog
            .asTableCatalog()
            .createTable(
                NameIdentifier.of(schemaName, tableName),
                columns,
                null,
                ImmutableMap.of(),
                Transforms.EMPTY_TRANSFORM,
                Distributions.NONE,
                getSortOrders(CLICKHOUSE_COL_NAME1));

    Assertions.assertEquals(AuthConstants.ANONYMOUS_USER, table.auditInfo().creator());
    Assertions.assertNull(table.auditInfo().lastModifier());

    // Change default value of float
    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, tableName),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[0].name()}, Literals.of("1.2345", Types.FloatType.get())));

    // Change default value of timestamp to function expression
    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, tableName),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[1].name()}, FunctionExpression.of("now")));
    // Change default value of string
    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, tableName),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[2].name()}, Literals.stringLiteral("hello")));

    // Change default value of int
    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, tableName),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[3].name()}, Literals.of("2000", Types.IntegerType.get())));
    // Change default value of decimal
    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, tableName),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[4].name()}, Literals.of("2.34", Types.DecimalType.of(3, 2))));

    // Change default value of all columns at once
    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, tableName),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[0].name()}, Literals.of("1.2345", Types.FloatType.get())),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[1].name()}, FunctionExpression.of("now")),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[2].name()}, Literals.stringLiteral("hello")),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[3].name()}, Literals.of("2000", Types.IntegerType.get())),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[4].name()}, Literals.of("2.34", Types.DecimalType.of(3, 2))));

    // Change default value of all columns at once again to make sure multiple alter table with
    // updateColumnDefaultValue works well together
    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, tableName),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[0].name()}, Literals.of("1.2345", Types.FloatType.get())),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[1].name()}, FunctionExpression.of("now")),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[2].name()}, Literals.stringLiteral("hello")),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[3].name()}, Literals.of("2000", Types.IntegerType.get())),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[4].name()}, Literals.of("2.34", Types.DecimalType.of(3, 2))));

    // Change default value of all columns at once again with different values to make sure multiple
    // alter table with updateColumnDefaultValue works well together
    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, tableName),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[0].name()}, Literals.of("1.2345", Types.FloatType.get())),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[1].name()}, FunctionExpression.of("now")),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[2].name()}, Literals.stringLiteral("hello")),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[3].name()}, Literals.of("2000", Types.IntegerType.get())),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[4].name()}, Literals.of("2.34", Types.DecimalType.of(3, 2))));

    table = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    Assertions.assertEquals(
        Literals.of("1.2345", Types.FloatType.get()), table.columns()[0].defaultValue());
    Assertions.assertEquals(UnparsedExpression.of("now()"), table.columns()[1].defaultValue());
    Assertions.assertEquals(
        Literals.of("hello", Types.StringType.get()), table.columns()[2].defaultValue());
    Assertions.assertEquals(
        Literals.of("2000", Types.IntegerType.get()), table.columns()[3].defaultValue());
    Assertions.assertEquals(
        Literals.of("2.34", Types.DecimalType.of(3, 2)), table.columns()[4].defaultValue());
  }

  @Test
  void testAlterTableBranchCoverage() {
    String branchTableName = GravitinoITUtils.genRandomName("alter_branch");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, branchTableName);
    Column[] columns =
        new Column[] {
          Column.of(
              "id", Types.IntegerType.get(), "id column", false, false, Literals.integerLiteral(1)),
          Column.of(
              "score", Types.IntegerType.get(), "score", false, false, Literals.integerLiteral(10)),
          Column.of("note", Types.StringType.get(), "note")
        };
    Index[] indexes =
        new Index[] {
          Indexes.of(Index.IndexType.DATA_SKIPPING_MINMAX, "idx_note", new String[][] {{"note"}}),
          Indexes.of(Index.IndexType.DATA_SKIPPING_SET, "idx_note_set", new String[][] {{"note"}})
        };
    TableCatalog tableCatalog = catalog.asTableCatalog();
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        createProperties(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders("id"),
        indexes);

    tableCatalog.alterTable(
        tableIdentifier, TableChange.updateColumnNullability(new String[] {"score"}, true));
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.updateColumnComment(new String[] {"score"}, "score column changed"));
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.deleteIndex("idx_note", false),
        TableChange.deleteIndex("idx_note_set", false));
    Table loaded = tableCatalog.loadTable(tableIdentifier);
    Assertions.assertTrue(loaded.columns()[1].nullable());
    Assertions.assertEquals("score column changed", loaded.columns()[1].comment());
    Assertions.assertFalse(
        Arrays.stream(loaded.index()).anyMatch(index -> Objects.equals(index.name(), "idx_note")));
    Assertions.assertFalse(
        Arrays.stream(loaded.index())
            .anyMatch(index -> Objects.equals(index.name(), "idx_note_set")));

    Assertions.assertDoesNotThrow(
        () ->
            tableCatalog.alterTable(
                tableIdentifier,
                TableChange.deleteColumn(new String[] {"missing_col"}, true),
                TableChange.deleteIndex("missing_idx", true)));

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            tableCatalog.alterTable(
                tableIdentifier, TableChange.deleteIndex("missing_idx", false)));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            tableCatalog.alterTable(
                tableIdentifier, TableChange.deleteColumn(new String[] {"missing_col"}, false)));
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> tableCatalog.alterTable(tableIdentifier, TableChange.setProperty("k", "v")));
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> tableCatalog.alterTable(tableIdentifier, TableChange.removeProperty("k")));
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () ->
            tableCatalog.alterTable(
                tableIdentifier, TableChange.updateColumnAutoIncrement(new String[] {"id"}, true)));
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () ->
            tableCatalog.alterTable(
                tableIdentifier,
                TableChange.addColumn(
                    new String[] {"parent", "nested"},
                    Types.IntegerType.get(),
                    "nested",
                    TableChange.ColumnPosition.defaultPos())));
  }

  @Test
  void testAlterIndexAndAutoIncrementBranches() {
    String tableWithIndexes = GravitinoITUtils.genRandomName("alter_idx_branch");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableWithIndexes);
    Column[] columns =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("score", Types.IntegerType.get(), "score", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("note", Types.StringType.get(), "note")
        };
    Index[] indexes =
        new Index[] {
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_MINMAX, "idx_score_minmax", new String[][] {{"score"}}),
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_BLOOM_FILTER,
              "idx_note_bloom",
              new String[][] {{"note"}}),
          Indexes.of(Index.IndexType.DATA_SKIPPING_SET, "idx_score_set", new String[][] {{"score"}})
        };
    TableCatalog tableCatalog = catalog.asTableCatalog();
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        createProperties(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders("id"),
        indexes);

    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.addIndex(
            Index.IndexType.DATA_SKIPPING_MINMAX, "idx_new", new String[][] {{"score"}}));
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.addIndex(
            Index.IndexType.DATA_SKIPPING_SET, "idx_new_set", new String[][] {{"note"}}));
    Table loaded = tableCatalog.loadTable(tableIdentifier);
    Assertions.assertTrue(
        Arrays.stream(loaded.index()).anyMatch(index -> Objects.equals(index.name(), "idx_new")));
    Assertions.assertTrue(
        Arrays.stream(loaded.index())
            .anyMatch(
                index ->
                    Objects.equals(index.name(), "idx_new_set")
                        && index.type() == Index.IndexType.DATA_SKIPPING_SET));

    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.deleteIndex("idx_score_minmax", false),
        TableChange.deleteIndex("idx_note_bloom", false),
        TableChange.deleteIndex("idx_score_set", false),
        TableChange.deleteIndex("idx_new", false),
        TableChange.deleteIndex("idx_new_set", false));
    loaded = tableCatalog.loadTable(tableIdentifier);
    Assertions.assertFalse(
        Arrays.stream(loaded.index())
            .anyMatch(index -> Objects.equals(index.name(), "idx_score_minmax")));
    Assertions.assertFalse(
        Arrays.stream(loaded.index())
            .anyMatch(index -> Objects.equals(index.name(), "idx_note_bloom")));
    Assertions.assertFalse(
        Arrays.stream(loaded.index())
            .anyMatch(index -> Objects.equals(index.name(), "idx_score_set")));
    Assertions.assertFalse(
        Arrays.stream(loaded.index()).anyMatch(index -> Objects.equals(index.name(), "idx_new")));
    Assertions.assertFalse(
        Arrays.stream(loaded.index())
            .anyMatch(index -> Objects.equals(index.name(), "idx_new_set")));

    RuntimeException autoIncrementTrueException =
        Assertions.assertThrows(
            RuntimeException.class,
            () ->
                tableCatalog.alterTable(
                    tableIdentifier,
                    TableChange.updateColumnAutoIncrement(new String[] {"id"}, true)));
    Assertions.assertTrue(
        autoIncrementTrueException.getMessage().contains("auto increment is not supported"));

    RuntimeException autoIncrementFalseException =
        Assertions.assertThrows(
            RuntimeException.class,
            () ->
                tableCatalog.alterTable(
                    tableIdentifier,
                    TableChange.updateColumnAutoIncrement(new String[] {"id"}, false)));
    Assertions.assertTrue(
        autoIncrementFalseException.getMessage().contains("auto increment is not supported"));
  }

  @Test
  void testAlterTableAddIndexWithCustomGranularity() {
    String tableName = GravitinoITUtils.genRandomName("alter_idx_gran");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    Column[] columns =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("val", Types.IntegerType.get(), "val", false, false, DEFAULT_VALUE_NOT_SET)
        };
    TableCatalog tableCatalog = catalog.asTableCatalog();
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        createProperties(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders("id"));

    // ALTER TABLE ADD INDEX with custom GRANULARITY via AddIndex properties
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.addIndex(
            Index.IndexType.DATA_SKIPPING_MINMAX,
            "idx_val_minmax",
            new String[][] {{"val"}},
            Collections.singletonMap("granularity", "5")));

    Table loaded = tableCatalog.loadTable(tableIdentifier);
    Assertions.assertTrue(
        Arrays.stream(loaded.index())
            .anyMatch(
                index ->
                    Objects.equals(index.name(), "idx_val_minmax")
                        && index.type() == Index.IndexType.DATA_SKIPPING_MINMAX));

    // Verify DDL-level: SHOW CREATE TABLE should contain GRANULARITY 5
    String createSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, tableName));
    Assertions.assertNotNull(createSql);
    Assertions.assertTrue(
        createSql.contains("GRANULARITY 5"),
        "SHOW CREATE TABLE output should contain GRANULARITY 5: " + createSql);
  }

  @Test
  void testCreateTableWithAutoIncrementUnsupported() {
    String tableName = GravitinoITUtils.genRandomName("create_auto_inc");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    Column[] columns =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, true, DEFAULT_VALUE_NOT_SET),
          Column.of("name", Types.StringType.get(), "name", true, false, DEFAULT_VALUE_NOT_SET)
        };

    RuntimeException exception =
        Assertions.assertThrows(
            RuntimeException.class,
            () ->
                catalog
                    .asTableCatalog()
                    .createTable(
                        tableIdentifier,
                        columns,
                        table_comment,
                        createProperties(),
                        Transforms.EMPTY_TRANSFORM,
                        Distributions.NONE,
                        getSortOrders("id")));
    Assertions.assertTrue(exception.getMessage().contains("auto increment"));
  }

  @Test
  void testDropClickHouseDatabase() {
    String schemaName = GravitinoITUtils.genRandomName("clickhouse_schema").toLowerCase();
    String tableName = GravitinoITUtils.genRandomName("clickhouse_table").toLowerCase();

    catalog
        .asSchemas()
        .createSchema(schemaName, null, ImmutableMap.<String, String>builder().build());

    catalog
        .asTableCatalog()
        .createTable(
            NameIdentifier.of(schemaName, tableName),
            createColumns(),
            "Created by Gravitino client",
            ImmutableMap.<String, String>builder().build(),
            getSortOrders(CLICKHOUSE_COL_NAME3));

    // Try to drop a database, and cascade equals to false, it should not be
    // allowed.
    Throwable excep =
        Assertions.assertThrows(
            RuntimeException.class, () -> catalog.asSchemas().dropSchema(schemaName, false));
    Assertions.assertTrue(
        excep.getMessage().contains("Database %s is not empty".formatted(schemaName)));

    // Check the database still exists
    catalog.asSchemas().loadSchema(schemaName);

    // Try to drop a database, and cascade equals to true, it should be allowed.
    catalog.asSchemas().dropSchema(schemaName, true);
    // Check database has been dropped
    SupportsSchemas schemas = catalog.asSchemas();
    Assertions.assertThrows(
        NoSuchSchemaException.class,
        () -> {
          schemas.loadSchema(schemaName);
        });
  }

  @Test
  void testCreateSameTableNameAcrossSchemas() {
    String firstSchema = GravitinoITUtils.genRandomName("ck_db1").toLowerCase();
    String secondSchema = GravitinoITUtils.genRandomName("ck_db2").toLowerCase();
    String sharedTableName = GravitinoITUtils.genRandomName("ck_t").toLowerCase();
    String firstTableComment = "first schema table";
    String secondTableComment = "second schema table";

    SupportsSchemas schemaSupport = catalog.asSchemas();
    TableCatalog tableCatalog = catalog.asTableCatalog();
    schemaSupport.createSchema(firstSchema, null, Collections.emptyMap());
    schemaSupport.createSchema(secondSchema, null, Collections.emptyMap());

    try {
      Column[] firstSchemaColumns =
          new Column[] {
            Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
            Column.of(
                "first_value", Types.StringType.get(), "value", true, false, DEFAULT_VALUE_NOT_SET)
          };
      Column[] secondSchemaColumns =
          new Column[] {
            Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
            Column.of(
                "second_value", Types.LongType.get(), "value", true, false, DEFAULT_VALUE_NOT_SET)
          };

      NameIdentifier firstTableIdentifier = NameIdentifier.of(firstSchema, sharedTableName);
      NameIdentifier secondTableIdentifier = NameIdentifier.of(secondSchema, sharedTableName);

      tableCatalog.createTable(
          firstTableIdentifier,
          firstSchemaColumns,
          firstTableComment,
          createProperties(),
          Transforms.EMPTY_TRANSFORM,
          Distributions.NONE,
          getSortOrders("id"));
      Table firstTable = tableCatalog.loadTable(firstTableIdentifier);

      tableCatalog.createTable(
          secondTableIdentifier,
          secondSchemaColumns,
          secondTableComment,
          createProperties(),
          Transforms.EMPTY_TRANSFORM,
          Distributions.NONE,
          getSortOrders("id"));

      Table secondTable = tableCatalog.loadTable(secondTableIdentifier);
      Assertions.assertEquals(sharedTableName, firstTable.name());
      Assertions.assertEquals(sharedTableName, secondTable.name());
      Assertions.assertEquals(firstTableComment, firstTable.comment());
      Assertions.assertEquals(secondTableComment, secondTable.comment());
      Assertions.assertEquals("first_value", firstTable.columns()[1].name());
      Assertions.assertEquals("second_value", secondTable.columns()[1].name());

      Set<String> firstSchemaTables =
          Arrays.stream(tableCatalog.listTables(Namespace.of(firstSchema)))
              .map(NameIdentifier::name)
              .collect(Collectors.toSet());
      Set<String> secondSchemaTables =
          Arrays.stream(tableCatalog.listTables(Namespace.of(secondSchema)))
              .map(NameIdentifier::name)
              .collect(Collectors.toSet());
      Assertions.assertEquals(Collections.singleton(sharedTableName), firstSchemaTables);
      Assertions.assertEquals(Collections.singleton(sharedTableName), secondSchemaTables);
    } finally {
      schemaSupport.dropSchema(firstSchema, true);
      schemaSupport.dropSchema(secondSchema, true);
    }
  }

  @Test
  public void testSchemaComment() {
    final String testSchemaName = GravitinoITUtils.genRandomName("test");
    Assertions.assertDoesNotThrow(
        () -> {
          catalog.asSchemas().createSchema(testSchemaName, "comment", null);
        });

    // test null comment
    String testSchemaName2 = GravitinoITUtils.genRandomName("test");
    Schema schema = catalog.asSchemas().createSchema(testSchemaName2, "", null);
    Assertions.assertTrue(StringUtils.isEmpty(schema.comment()));
    schema = catalog.asSchemas().loadSchema(testSchemaName2);
    Assertions.assertTrue(StringUtils.isEmpty(schema.comment()));
    catalog.asSchemas().dropSchema(testSchemaName2, true);
  }

  @Test
  public void testBackQuoteTable() {
    Column col1 = Column.of("create", Types.LongType.get(), "id", false, false, null);
    Column col2 = Column.of("delete", Types.ByteType.get(), "yes", false, false, null);
    Column col3 = Column.of("show", Types.DateType.get(), "comment", false, false, null);
    Column col4 = Column.of("status", Types.StringType.get(), "code", false, false, null);
    Column[] newColumns = new Column[] {col1, col2, col3, col4};
    TableCatalog tableCatalog = catalog.asTableCatalog();
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, "table");
    Assertions.assertDoesNotThrow(
        () ->
            tableCatalog.createTable(
                tableIdentifier,
                newColumns,
                table_comment,
                Collections.emptyMap(),
                Transforms.EMPTY_TRANSFORM,
                Distributions.NONE,
                getSortOrders("create"),
                Indexes.EMPTY_INDEXES));

    Assertions.assertDoesNotThrow(() -> tableCatalog.loadTable(tableIdentifier));

    Assertions.assertDoesNotThrow(
        () ->
            tableCatalog.alterTable(
                tableIdentifier,
                TableChange.addColumn(
                    new String[] {"int"},
                    Types.StringType.get(),
                    TableChange.ColumnPosition.after("status"))));

    Assertions.assertDoesNotThrow(
        () ->
            tableCatalog.alterTable(
                tableIdentifier, TableChange.renameColumn(new String[] {"int"}, "varchar")));

    Assertions.assertDoesNotThrow(
        () ->
            tableCatalog.alterTable(
                tableIdentifier, TableChange.deleteColumn(new String[] {"varchar"}, true)));

    Assertions.assertDoesNotThrow(() -> tableCatalog.dropTable(tableIdentifier));
  }

  @Test
  void testClickHouseSpecialTableName() {
    // Test create many indexes with name success.
    Map<String, String> properties = createProperties();
    TableCatalog tableCatalog = catalog.asTableCatalog();

    String t1_name = "t112";
    Column t1_col = Column.of(t1_name, Types.LongType.get(), "id", false, false, null);
    Column[] columns = {t1_col};

    Index[] t1_indexes = {Indexes.primary("PRIMARY", new String[][] {{t1_name}})};

    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, t1_name);
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders("t112"),
        t1_indexes);

    String t2_name = "t212";
    Column t2_col = Column.of(t2_name, Types.LongType.get(), "id", false, false, null);
    Index[] t2_indexes = {Indexes.primary("PRIMARY", new String[][] {{t2_name}})};
    columns = new Column[] {t2_col};
    tableIdentifier = NameIdentifier.of(schemaName, t2_name);
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders(t2_name),
        t2_indexes);

    String t3_name = "t_12";
    Column t3_col = Column.of(t3_name, Types.LongType.get(), "id", false, false, null);
    Index[] t3_indexes = {Indexes.primary("PRIMARY", new String[][] {{t3_name}})};
    columns = new Column[] {t3_col};
    tableIdentifier = NameIdentifier.of(schemaName, t3_name);
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders(t3_name),
        t3_indexes);

    String t4_name = "_1__";
    Column t4_col = Column.of(t4_name, Types.LongType.get(), "id", false, false, null);
    Index[] t4_indexes = {Indexes.primary("PRIMARY", new String[][] {{t4_name}})};
    columns = new Column[] {t4_col};
    tableIdentifier = NameIdentifier.of(schemaName, t4_name);
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders(t4_name),
        t4_indexes);

    Table t1 = tableCatalog.loadTable(NameIdentifier.of(schemaName, t1_name));
    Arrays.stream(t1.columns()).anyMatch(c -> Objects.equals(c.name(), "t112"));
    ITUtils.assertionsTableInfo(
        t1_name,
        table_comment,
        Arrays.asList(t1_col),
        properties,
        null,
        Transforms.EMPTY_TRANSFORM,
        t1);

    Table t2 = tableCatalog.loadTable(NameIdentifier.of(schemaName, t2_name));
    Arrays.stream(t2.columns()).anyMatch(c -> Objects.equals(c.name(), "t212"));
    ITUtils.assertionsTableInfo(
        t2_name,
        table_comment,
        Arrays.asList(t2_col),
        properties,
        t2_indexes,
        Transforms.EMPTY_TRANSFORM,
        t2);

    Table t3 = tableCatalog.loadTable(NameIdentifier.of(schemaName, t3_name));
    Arrays.stream(t3.columns()).anyMatch(c -> Objects.equals(c.name(), "t_12"));
    ITUtils.assertionsTableInfo(
        t3_name,
        table_comment,
        Arrays.asList(t3_col),
        properties,
        t3_indexes,
        Transforms.EMPTY_TRANSFORM,
        t3);

    Table t4 = tableCatalog.loadTable(NameIdentifier.of(schemaName, t4_name));
    Arrays.stream(t4.columns()).anyMatch(c -> Objects.equals(c.name(), "_1__"));
    ITUtils.assertionsTableInfo(
        t4_name,
        table_comment,
        Arrays.asList(t4_col),
        properties,
        t4_indexes,
        Transforms.EMPTY_TRANSFORM,
        t4);
  }

  @Test
  void testClickHouseIllegalTableName() {
    Map<String, String> properties = createProperties();
    TableCatalog tableCatalog = catalog.asTableCatalog();
    String table_name = "t123";

    String t1_name = table_name + "`; DROP TABLE important_table; -- ";
    Column t1_col = Column.of(t1_name, Types.LongType.get(), "id", false, false, null);
    Column[] columns = {t1_col};
    Index[] t1_indexes = {Indexes.unique("u1_key", new String[][] {{t1_name}})};
    NameIdentifier tableIdentifier =
        NameIdentifier.of(metalakeName, catalogName, schemaName, t1_name);

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          tableCatalog.createTable(
              tableIdentifier,
              columns,
              table_comment,
              properties,
              Transforms.EMPTY_TRANSFORM,
              Distributions.NONE,
              new SortOrder[0],
              t1_indexes);
        });
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asTableCatalog().dropTable(tableIdentifier);
        });

    String t2_name = table_name + "`; SLEEP(10); -- ";
    Column t2_col = Column.of(t2_name, Types.LongType.get(), "id", false, false, null);
    Index[] t2_indexes = {Indexes.unique("u2_key", new String[][] {{t2_name}})};
    Column[] columns2 = new Column[] {t2_col};
    NameIdentifier tableIdentifier2 =
        NameIdentifier.of(metalakeName, catalogName, schemaName, t2_name);

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          tableCatalog.createTable(
              tableIdentifier2,
              columns2,
              table_comment,
              properties,
              Transforms.EMPTY_TRANSFORM,
              Distributions.NONE,
              new SortOrder[0],
              t2_indexes);
        });
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asTableCatalog().dropTable(tableIdentifier2);
        });

    String t3_name =
        table_name + "`; UPDATE Users SET password = 'newpassword' WHERE username = 'admin'; -- ";
    Column t3_col = Column.of(t3_name, Types.LongType.get(), "id", false, false, null);
    Index[] t3_indexes = {Indexes.unique("u3_key", new String[][] {{t3_name}})};
    Column[] columns3 = new Column[] {t3_col};
    NameIdentifier tableIdentifier3 =
        NameIdentifier.of(metalakeName, catalogName, schemaName, t3_name);

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          tableCatalog.createTable(
              tableIdentifier3,
              columns3,
              table_comment,
              properties,
              Transforms.EMPTY_TRANSFORM,
              Distributions.NONE,
              new SortOrder[0],
              t3_indexes);
        });
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asTableCatalog().dropTable(tableIdentifier3);
        });

    String invalidInput = StringUtils.repeat("a", 65);
    Column t4_col = Column.of(invalidInput, Types.LongType.get(), "id", false, false, null);
    Index[] t4_indexes = {Indexes.unique("u4_key", new String[][] {{invalidInput}})};
    Column[] columns4 = new Column[] {t4_col};
    NameIdentifier tableIdentifier4 =
        NameIdentifier.of(metalakeName, catalogName, schemaName, invalidInput);

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          tableCatalog.createTable(
              tableIdentifier4,
              columns4,
              table_comment,
              properties,
              Transforms.EMPTY_TRANSFORM,
              Distributions.NONE,
              new SortOrder[0],
              t4_indexes);
        });
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asTableCatalog().dropTable(tableIdentifier4);
        });
  }

  @Test
  void testClickHouseTableNameCaseSensitive() {
    Column col1 = Column.of("col_1", Types.LongType.get(), "id", false, false, null);
    Column col2 = Column.of("col_2", Types.ByteType.get(), "yes", false, false, null);
    Column col3 = Column.of("col_3", Types.DateType.get(), "comment", false, false, null);
    Column col4 = Column.of("col_4", Types.StringType.get(), "code", false, false, null);
    Column col5 = Column.of("col_5", Types.StringType.get(), "config", false, false, null);
    Column[] newColumns = new Column[] {col1, col2, col3, col4, col5};

    Index[] indexes = new Index[0];

    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, "tableName");
    Map<String, String> properties = createProperties();
    TableCatalog tableCatalog = catalog.asTableCatalog();
    Table createdTable =
        tableCatalog.createTable(
            tableIdentifier,
            newColumns,
            table_comment,
            properties,
            Transforms.EMPTY_TRANSFORM,
            Distributions.NONE,
            getSortOrders("col_1"),
            indexes);
    ITUtils.assertionsTableInfo(
        "tableName",
        table_comment,
        Arrays.asList(newColumns),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        createdTable);
    Table table = tableCatalog.loadTable(tableIdentifier);
    ITUtils.assertionsTableInfo(
        "tableName",
        table_comment,
        Arrays.asList(newColumns),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);

    // Test create table with same name but different case
    NameIdentifier tableIdentifier2 = NameIdentifier.of(schemaName, "TABLENAME");

    Table tableAgain =
        Assertions.assertDoesNotThrow(
            () ->
                tableCatalog.createTable(
                    tableIdentifier2,
                    newColumns,
                    table_comment,
                    properties,
                    Transforms.EMPTY_TRANSFORM,
                    Distributions.NONE,
                    getSortOrders("col_1"),
                    indexes));
    Assertions.assertEquals("TABLENAME", tableAgain.name());

    table = tableCatalog.loadTable(tableIdentifier2);
    ITUtils.assertionsTableInfo(
        "TABLENAME",
        table_comment,
        Arrays.asList(newColumns),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);
  }

  @Test
  void testNameSpec() {
    // test operate illegal schema name from ClickHouse
    String testSchemaName = "//";
    String sql = String.format("CREATE DATABASE `%s`", testSchemaName);
    clickhouseService.executeQuery(sql);

    Schema schema = catalog.asSchemas().loadSchema(testSchemaName);
    Assertions.assertEquals(testSchemaName, schema.name());

    String[] schemaIdents = catalog.asSchemas().listSchemas();
    Assertions.assertTrue(Arrays.stream(schemaIdents).anyMatch(s -> s.equals(testSchemaName)));

    Assertions.assertTrue(catalog.asSchemas().dropSchema(testSchemaName, false));
    Assertions.assertFalse(catalog.asSchemas().schemaExists(testSchemaName));

    // test operate illegal table name from ClickHouse
    clickhouseService.executeQuery(sql);
    String testTableName = "//";
    sql =
        String.format("CREATE TABLE `%s`.`%s` (id int) order by id", testSchemaName, testTableName);
    clickhouseService.executeQuery(sql);
    NameIdentifier tableIdent = NameIdentifier.of(testSchemaName, testTableName);

    Table table = catalog.asTableCatalog().loadTable(tableIdent);
    Assertions.assertEquals(testTableName, table.name());

    NameIdentifier[] tableIdents =
        catalog.asTableCatalog().listTables(Namespace.of(testSchemaName));
    Assertions.assertTrue(Arrays.stream(tableIdents).anyMatch(t -> t.name().equals(testTableName)));

    Assertions.assertTrue(catalog.asTableCatalog().dropTable(tableIdent));
    Assertions.assertFalse(catalog.asTableCatalog().tableExists(tableIdent));
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> {
          catalog.asTableCatalog().purgeTable(tableIdent);
        });
    catalog.asSchemas().dropSchema(testSchemaName, true);

    // sql injection
    String schemaName = RandomNameUtils.genRandomName("ct_db");
    Map<String, String> properties = new HashMap<>();
    String comment = null;

    // should throw an exception with string that might contain SQL injection
    String sqlInjection = schemaName + "`; DROP TABLE important_table; -- ";
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asSchemas().createSchema(sqlInjection, comment, properties);
        });
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asSchemas().dropSchema(sqlInjection, false);
        });

    String sqlInjection1 = schemaName + "`; SLEEP(10); -- ";
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asSchemas().createSchema(sqlInjection1, comment, properties);
        });
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asSchemas().dropSchema(sqlInjection1, false);
        });

    String sqlInjection2 =
        schemaName + "`; UPDATE Users SET password = 'newpassword' WHERE username = 'admin'; -- ";
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asSchemas().createSchema(sqlInjection2, comment, properties);
        });
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asSchemas().dropSchema(sqlInjection2, false);
        });

    // should throw an exception with input that has more than 64 characters
    String invalidInput = StringUtils.repeat("a", 65);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asSchemas().createSchema(invalidInput, comment, properties);
        });
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          catalog.asSchemas().dropSchema(invalidInput, false);
        });
  }

  @Test
  void testClickHouseSchemaNameCaseSensitive() {
    Column col1 = Column.of("col_1", Types.LongType.get(), "id", false, false, null);
    Column col2 = Column.of("col_2", Types.StringType.get(), "code", false, false, null);
    Column col3 = Column.of("col_3", Types.StringType.get(), "config", false, false, null);
    Column[] newColumns = new Column[] {col1, col2, col3};

    String[] schemas = {"db_", "db_1", "db_2", "db12"};
    SupportsSchemas schemaSupport = catalog.asSchemas();

    for (String schema : schemas) {
      schemaSupport.createSchema(schema, null, Collections.emptyMap());
      Assertions.assertNotNull(schemaSupport.loadSchema(schema));
    }

    Set<String> schemaNames = Sets.newHashSet(schemaSupport.listSchemas());

    Assertions.assertTrue(schemaNames.containsAll(Arrays.asList(schemas)));

    String tableName = "test1";
    Map<String, String> properties = createProperties();
    TableCatalog tableCatalog = catalog.asTableCatalog();

    for (String schema : schemas) {
      tableCatalog.createTable(
          NameIdentifier.of(schema, tableName),
          newColumns,
          table_comment,
          properties,
          Transforms.EMPTY_TRANSFORM,
          Distributions.NONE,
          getSortOrders("col_1"),
          null);
      tableCatalog.createTable(
          NameIdentifier.of(schema, GravitinoITUtils.genRandomName("test2")),
          newColumns,
          table_comment,
          properties,
          Transforms.EMPTY_TRANSFORM,
          Distributions.NONE,
          getSortOrders("col_1"),
          Indexes.EMPTY_INDEXES);
    }

    for (String schema : schemas) {
      NameIdentifier[] nameIdentifiers = tableCatalog.listTables(Namespace.of(schema));
      Assertions.assertEquals(2, nameIdentifiers.length);
      Assertions.assertTrue(
          Arrays.stream(nameIdentifiers)
              .map(NameIdentifier::name)
              .collect(Collectors.toSet())
              .stream()
              .anyMatch(n -> n.equals(tableName)));
    }

    for (String schema : schemas) {
      schemaSupport.dropSchema(schema, true);
    }
  }

  @Test
  void testUnparsedTypeConverter() {
    String tableName = GravitinoITUtils.genRandomName("test_unparsed_type");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE %s.%s (bit_col IPv4) order by bit_col ;", schemaName, tableName));
    Table loadedTable =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));
    Assertions.assertEquals(Types.ExternalType.of("IPv4"), loadedTable.columns()[0].dataType());
  }

  @Test
  void testAddColumnDefaultValue() {
    Column col1 = Column.of("col_1", Types.LongType.get(), "uid", false, false, null);
    Column col2 = Column.of("col_2", Types.ByteType.get(), "yes", true, false, null);
    Column col3 = Column.of("col_3", Types.StringType.get(), "comment", true, false, null);
    String tableName = "default_value_table";
    Column[] newColumns = new Column[] {col1, col2, col3};

    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    Map<String, String> properties = createProperties();
    TableCatalog tableCatalog = catalog.asTableCatalog();
    tableCatalog.createTable(
        tableIdentifier,
        newColumns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders("col_1"),
        Indexes.EMPTY_INDEXES);

    Column col4 =
        Column.of("col_4", Types.LongType.get(), "col4", true, false, DEFAULT_VALUE_NOT_SET);
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.addColumn(
            new String[] {col4.name()},
            col4.dataType(),
            col4.comment(),
            TableChange.ColumnPosition.defaultPos()));

    Table table = tableCatalog.loadTable(tableIdentifier);
    newColumns = new Column[] {col1, col2, col3, col4};

    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(newColumns),
        properties,
        Indexes.EMPTY_INDEXES,
        Transforms.EMPTY_TRANSFORM,
        table);
  }

  @Test
  public void testClickHouseIntegerTypes() {
    Column col1 = Column.of("col_1", Types.ByteType.get(), "byte type", false, false, null);
    Column col2 =
        Column.of("col_2", Types.ByteType.unsigned(), "byte unsigned type", true, false, null);
    Column col3 = Column.of("col_3", Types.ShortType.get(), "short type", true, false, null);
    Column col4 =
        Column.of("col_4", Types.ShortType.unsigned(), "short unsigned type ", true, false, null);
    Column col5 = Column.of("col_5", Types.IntegerType.get(), "integer type", true, false, null);
    Column col6 =
        Column.of(
            "col_6", Types.IntegerType.unsigned(), "integer unsigned type", true, false, null);
    Column col7 = Column.of("col_7", Types.LongType.get(), "long type", true, false, null);
    Column col8 =
        Column.of("col_8", Types.LongType.unsigned(), "long unsigned type", true, false, null);
    String tableName = "default_integer_types_table";
    Column[] newColumns = new Column[] {col1, col2, col3, col4, col5, col6, col7, col8};

    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    Map<String, String> properties = createProperties();
    TableCatalog tableCatalog = catalog.asTableCatalog();
    tableCatalog.createTable(
        tableIdentifier,
        newColumns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders("col_1"),
        Indexes.EMPTY_INDEXES);

    Table table = tableCatalog.loadTable(tableIdentifier);
    Assertions.assertEquals(8, table.columns().length);
    Column[] columns = table.columns();
    Assertions.assertEquals(columns[0].dataType().simpleString(), "byte");
    Assertions.assertEquals(columns[1].dataType().simpleString(), "byte unsigned");
    Assertions.assertEquals(columns[2].dataType().simpleString(), "short");
    Assertions.assertEquals(columns[3].dataType().simpleString(), "short unsigned");
    Assertions.assertEquals(columns[4].dataType().simpleString(), "integer");
    Assertions.assertEquals(columns[5].dataType().simpleString(), "integer unsigned");
    Assertions.assertEquals(columns[6].dataType().simpleString(), "long");
    Assertions.assertEquals(columns[7].dataType().simpleString(), "long unsigned");
  }

  @Test
  void testAlterCatalogProperties() throws SQLException {
    Map<String, String> catalogProperties = Maps.newHashMap();
    String testCatalogName = GravitinoITUtils.genRandomName("clickhouse_it_catalog");

    catalogProperties.put(
        JdbcConfig.JDBC_URL.getKey(),
        StringUtils.substring(
            CLICKHOUSE_CONTAINER.getJdbcUrl(TEST_DB_NAME),
            0,
            CLICKHOUSE_CONTAINER.getJdbcUrl(TEST_DB_NAME).lastIndexOf("/")));
    catalogProperties.put(
        JdbcConfig.JDBC_DRIVER.getKey(), CLICKHOUSE_CONTAINER.getDriverClassName(TEST_DB_NAME));
    catalogProperties.put(JdbcConfig.USERNAME.getKey(), CLICKHOUSE_CONTAINER.getUsername());

    String password = CLICKHOUSE_CONTAINER.getPassword();
    String wrongPassword = password + "wrong";
    catalogProperties.put(JdbcConfig.PASSWORD.getKey(), wrongPassword);
    // This test deliberately creates the catalog with a wrong password and then fixes it via
    // alterCatalog, so it must opt out of create-time backend verification; otherwise the create
    // itself would be rejected for the unreachable backend (the behavior added in #13767).
    catalogProperties.put(JdbcConfig.VERIFY_ON_CREATE.getKey(), "false");

    metalake.createCatalog(
        testCatalogName, Catalog.Type.RELATIONAL, provider, "comment", catalogProperties);
    Catalog loadCatalog = metalake.loadCatalog(testCatalogName);

    Assertions.assertThrows(
        Exception.class, () -> loadCatalog.asSchemas().createSchema("test", "", null));
    Catalog newLoadedCatalog =
        metalake.alterCatalog(
            testCatalogName, CatalogChange.setProperty(JdbcConfig.PASSWORD.getKey(), password));

    Assertions.assertDoesNotThrow(
        () -> newLoadedCatalog.asSchemas().createSchema("test", "", null));

    loadCatalog.asSchemas().dropSchema("test", true);
    metalake.dropCatalog(testCatalogName, true);
  }

  @Test
  void testAlterTableSettings() {
    String name = GravitinoITUtils.genRandomName("alter_settings");
    NameIdentifier ident = NameIdentifier.of(schemaName, name);
    Column[] columns =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET)
        };
    TableCatalog tableCatalog = catalog.asTableCatalog();
    tableCatalog.createTable(
        ident,
        columns,
        "alter settings",
        createProperties(),
        Distributions.NONE,
        getSortOrders("id"));

    tableCatalog.alterTable(
        ident,
        TableChange.setProperty(TableConstants.SETTINGS_PREFIX + "merge_with_ttl_timeout", "3600"));
    Table modified = tableCatalog.loadTable(ident);
    Assertions.assertEquals(
        "3600",
        modified.properties().get(TableConstants.SETTINGS_PREFIX + "merge_with_ttl_timeout"));

    tableCatalog.alterTable(
        ident,
        TableChange.removeProperty(TableConstants.SETTINGS_PREFIX + "merge_with_ttl_timeout"));
    Table reset = tableCatalog.loadTable(ident);
    Assertions.assertFalse(
        reset.properties().containsKey(TableConstants.SETTINGS_PREFIX + "merge_with_ttl_timeout"));

    tableCatalog.alterTable(
        ident,
        TableChange.setProperty(TableConstants.SETTINGS_PREFIX + "storage_policy", "'default'"));
    Table stringModified = tableCatalog.loadTable(ident);
    Assertions.assertEquals(
        "'default'",
        stringModified.properties().get(TableConstants.SETTINGS_PREFIX + "storage_policy"));
    tableCatalog.alterTable(
        ident, TableChange.removeProperty(TableConstants.SETTINGS_PREFIX + "storage_policy"));
    Table stringReset = tableCatalog.loadTable(ident);
    Assertions.assertFalse(
        stringReset.properties().containsKey(TableConstants.SETTINGS_PREFIX + "storage_policy"));

    RuntimeException readOnlyException =
        Assertions.assertThrows(
            RuntimeException.class,
            () ->
                tableCatalog.alterTable(
                    ident,
                    TableChange.setProperty(
                        TableConstants.SETTINGS_PREFIX + "index_granularity", "4096")));
    Assertions.assertTrue(
        readOnlyException.getMessage().contains("READONLY_SETTING"),
        readOnlyException.getMessage());

    RuntimeException unknownSettingException =
        Assertions.assertThrows(
            RuntimeException.class,
            () ->
                tableCatalog.alterTable(
                    ident,
                    TableChange.setProperty(
                        TableConstants.SETTINGS_PREFIX + "gravitino_unknown_setting", "1")));
    Assertions.assertTrue(
        unknownSettingException.getMessage().contains("UNKNOWN_SETTING"),
        unknownSettingException.getMessage());
  }

  @Test
  void testAlterTableSettingReadOnlyConnectionError() throws SQLException {
    String tableName = GravitinoITUtils.genRandomName("alter_settings_readonly");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    TableCatalog tableCatalog = catalog.asTableCatalog();
    tableCatalog.createTable(
        tableIdentifier,
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET)
        },
        "alter settings privilege",
        createProperties(),
        Distributions.NONE,
        getSortOrders("id"));

    String restrictedCatalogName =
        GravitinoITUtils.genRandomName("alter_settings_restricted_catalog");
    Map<String, String> catalogProperties = Maps.newHashMap();
    String jdbcUrl =
        StringUtils.substring(
            CLICKHOUSE_CONTAINER.getJdbcUrl(TEST_DB_NAME),
            0,
            CLICKHOUSE_CONTAINER.getJdbcUrl(TEST_DB_NAME).lastIndexOf("/"));
    catalogProperties.put(JdbcConfig.JDBC_URL.getKey(), jdbcUrl + "?custom_settings=readonly%3D1");
    catalogProperties.put(
        JdbcConfig.JDBC_DRIVER.getKey(), CLICKHOUSE_CONTAINER.getDriverClassName(TEST_DB_NAME));
    catalogProperties.put(JdbcConfig.USERNAME.getKey(), CLICKHOUSE_CONTAINER.getUsername());
    catalogProperties.put(JdbcConfig.PASSWORD.getKey(), CLICKHOUSE_CONTAINER.getPassword());

    Catalog restrictedCatalog =
        metalake.createCatalog(
            restrictedCatalogName,
            Catalog.Type.RELATIONAL,
            provider,
            "read-only alter settings catalog",
            catalogProperties);
    try {
      RuntimeException readOnlyException =
          Assertions.assertThrows(
              RuntimeException.class,
              () ->
                  restrictedCatalog
                      .asTableCatalog()
                      .alterTable(
                          tableIdentifier,
                          TableChange.setProperty(
                              TableConstants.SETTINGS_PREFIX + "merge_with_ttl_timeout", "3600")));
      Assertions.assertTrue(
          readOnlyException.getMessage().contains("READONLY"), readOnlyException.getMessage());
    } finally {
      metalake.dropCatalog(restrictedCatalogName, true);
    }
  }

  @Test
  void testLoadTableWithSettingsFromNativeSql() {
    String name = GravitinoITUtils.genRandomName("settings_native");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (settings Int32) ENGINE = MergeTree ORDER BY settings"
                + " SETTINGS index_granularity = 2048",
            schemaName, name));

    String engineFull =
        clickhouseService.executeQueryForResult(
            String.format(
                "SELECT engine_full FROM system.tables WHERE database = '%s' AND name = '%s'",
                schemaName, name));
    Assertions.assertNotNull(engineFull);
    Assertions.assertTrue(
        engineFull.contains("ORDER BY settings SETTINGS index_granularity = 2048"), engineFull);

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, name));
    Map<String, String> props = loaded.properties();
    Assertions.assertEquals(
        "2048", props.get(TableConstants.SETTINGS_PREFIX + "index_granularity"));
    // Ensure no spurious keys from the SETTINGS parsing
    long settingsCount =
        props.keySet().stream().filter(k -> k.startsWith(TableConstants.SETTINGS_PREFIX)).count();
    Assertions.assertEquals(1, settingsCount);
  }

  @Test
  void testLoadAndRecreateTableWithQuotedCommaSetting() {
    String sourceName = GravitinoITUtils.genRandomName("settings_quoted_comma_source");
    String recreatedName = GravitinoITUtils.genRandomName("settings_quoted_comma_recreated");
    String settingName = "merge_workload";
    String settingValue = "'gravitino,COMMENT,comma'";
    String settingProperty = TableConstants.SETTINGS_PREFIX + settingName;

    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (id Int32) ENGINE = MergeTree ORDER BY id"
                + " SETTINGS %s = %s",
            schemaName, sourceName, settingName, settingValue));

    String sourceEngineFull =
        clickhouseService.executeQueryForResult(
            String.format(
                "SELECT engine_full FROM system.tables WHERE database = '%s' AND name = '%s'",
                schemaName, sourceName));
    Assertions.assertNotNull(sourceEngineFull);
    Assertions.assertTrue(
        sourceEngineFull.contains(settingName + " = " + settingValue), sourceEngineFull);

    Table loadedSource =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, sourceName));
    Assertions.assertEquals(settingValue, loadedSource.properties().get(settingProperty));

    Map<String, String> recreatedProperties = createProperties();
    recreatedProperties.put(settingProperty, loadedSource.properties().get(settingProperty));
    catalog
        .asTableCatalog()
        .createTable(
            NameIdentifier.of(schemaName, recreatedName),
            loadedSource.columns(),
            "quoted comma setting roundtrip",
            recreatedProperties,
            Distributions.NONE,
            getSortOrders("id"));

    Table loadedRecreated =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, recreatedName));
    Assertions.assertEquals(settingValue, loadedRecreated.properties().get(settingProperty));

    String recreatedEngineFull =
        clickhouseService.executeQueryForResult(
            String.format(
                "SELECT engine_full FROM system.tables WHERE database = '%s' AND name = '%s'",
                schemaName, recreatedName));
    Assertions.assertNotNull(recreatedEngineFull);
    Assertions.assertTrue(
        recreatedEngineFull.contains(settingName + " = " + settingValue), recreatedEngineFull);
  }

  @Test
  void testCreateTableWithSettingsViaGravitinoApi() {
    String name = GravitinoITUtils.genRandomName("settings_api");
    NameIdentifier ident = NameIdentifier.of(schemaName, name);
    Column[] cols =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET)
        };

    Map<String, String> properties = createProperties();
    properties.put(TableConstants.SETTINGS_PREFIX + "index_granularity", "2048");
    properties.put(TableConstants.SETTINGS_PREFIX + "min_bytes_for_wide_part", "0");

    catalog
        .asTableCatalog()
        .createTable(
            ident, cols, "settings roundtrip", properties, Distributions.NONE, getSortOrders("id"));

    // Verify Gravitino API round-trip
    Table loaded = catalog.asTableCatalog().loadTable(ident);
    Map<String, String> loadedProps = loaded.properties();
    Assertions.assertEquals(
        "2048", loadedProps.get(TableConstants.SETTINGS_PREFIX + "index_granularity"));
    Assertions.assertEquals(
        "0", loadedProps.get(TableConstants.SETTINGS_PREFIX + "min_bytes_for_wide_part"));

    // Verify DDL-level round-trip: SHOW CREATE TABLE should contain SETTINGS clause
    String createSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, name));
    Assertions.assertNotNull(createSql);
    Assertions.assertTrue(
        createSql.contains("SETTINGS"),
        "SHOW CREATE TABLE output should contain SETTINGS clause: " + createSql);
    Assertions.assertTrue(
        createSql.contains("index_granularity = 2048"),
        "SHOW CREATE TABLE output should contain index_granularity = 2048: " + createSql);
  }

  @Test
  void testLoadTableWithMultipleSettingsAndComment() {
    String name = GravitinoITUtils.genRandomName("settings_multi");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (id Int32) ENGINE = MergeTree ORDER BY id"
                + " SETTINGS index_granularity = 2048, min_bytes_for_wide_part = 0"
                + " COMMENT 'test comment'",
            schemaName, name));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, name));
    Map<String, String> props = loaded.properties();
    Assertions.assertEquals(
        "2048", props.get(TableConstants.SETTINGS_PREFIX + "index_granularity"));
    Assertions.assertEquals(
        "0", props.get(TableConstants.SETTINGS_PREFIX + "min_bytes_for_wide_part"));
    Assertions.assertEquals("test comment", loaded.comment());
  }

  @Test
  void testCreateTableWithSettingsAndCommentViaGravitinoApi() {
    String name = GravitinoITUtils.genRandomName("settings_comment_api");
    NameIdentifier ident = NameIdentifier.of(schemaName, name);
    Column[] cols =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET)
        };

    Map<String, String> properties = createProperties();
    properties.put(TableConstants.SETTINGS_PREFIX + "index_granularity", "2048");
    properties.put(TableConstants.SETTINGS_PREFIX + "min_bytes_for_wide_part", "0");

    catalog
        .asTableCatalog()
        .createTable(
            ident,
            cols,
            "settings and comment roundtrip",
            properties,
            Distributions.NONE,
            getSortOrders("id"));

    // Verify Gravitino API round-trip
    Table loaded = catalog.asTableCatalog().loadTable(ident);
    Map<String, String> loadedProps = loaded.properties();
    Assertions.assertEquals(
        "2048", loadedProps.get(TableConstants.SETTINGS_PREFIX + "index_granularity"));
    Assertions.assertEquals(
        "0", loadedProps.get(TableConstants.SETTINGS_PREFIX + "min_bytes_for_wide_part"));
    Assertions.assertEquals("settings and comment roundtrip", loaded.comment());

    // Verify DDL-level round-trip
    String createSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, name));
    Assertions.assertNotNull(createSql);
    Assertions.assertTrue(
        createSql.contains("SETTINGS"),
        "SHOW CREATE TABLE output should contain SETTINGS clause: " + createSql);
    Assertions.assertTrue(
        createSql.contains("index_granularity = 2048"),
        "SHOW CREATE TABLE output should contain index_granularity = 2048: " + createSql);
  }

  @Test
  void testLoadTableWithoutSettings() {
    String name = GravitinoITUtils.genRandomName("no_settings");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (id Int32) ENGINE = MergeTree ORDER BY id", schemaName, name));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, name));
    long settingsCount =
        loaded.properties().keySet().stream()
            .filter(k -> k.startsWith(TableConstants.SETTINGS_PREFIX))
            .count();
    // ClickHouse 24.8 always includes default SETTINGS (index_granularity = 8192) in
    // SHOW CREATE TABLE output, so one settings key is expected even without explicit SETTINGS.
    Assertions.assertEquals(1, settingsCount);
  }

  /**
   * Verifies round-trip for new ClickHouse types (Int128/256, UInt128/256, Enum8/16, Date32) via
   * SQL CREATE TABLE + Gravitino loadTable. BFloat16 is excluded because it requires ClickHouse
   * 24.12+ (the Gravitino CI image is 24.8.14). The BFloat16 converter mapping is verified in
   * {@link org.apache.gravitino.catalog.clickhouse.converter.TestClickHouseTypeConverter}.
   */
  @Test
  void testCreateTableWithNewTypeMappings() {
    String tableName = GravitinoITUtils.genRandomName("test_new_types");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE %s.%s ("
                + "c_int128 Int128, c_int256 Int256, "
                + "c_uint128 UInt128, c_uint256 UInt256, "
                + "c_enum8 Enum8('a'=1,'b'=2), "
                + "c_enum16 Enum16('x'=1,'y'=2), "
                + "c_date32 Date32"
                + ") ORDER BY c_int128",
            schemaName, tableName));
    Table loadedTable =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));
    Assertions.assertEquals(Types.ExternalType.of("Int128"), loadedTable.columns()[0].dataType());
    Assertions.assertEquals(Types.ExternalType.of("Int256"), loadedTable.columns()[1].dataType());
    Assertions.assertEquals(Types.ExternalType.of("UInt128"), loadedTable.columns()[2].dataType());
    Assertions.assertEquals(Types.ExternalType.of("UInt256"), loadedTable.columns()[3].dataType());
    // Enum types use instanceof check (not exact value match) because the ClickHouse JDBC driver
    // may normalize the enum definition format (e.g., spacing around '=' and ',').
    Assertions.assertTrue(loadedTable.columns()[4].dataType() instanceof Types.ExternalType);
    Assertions.assertTrue(loadedTable.columns()[5].dataType() instanceof Types.ExternalType);
    // Date32 remains ExternalType so its wider range and catalog type survive round-trip.
    Assertions.assertEquals(Types.ExternalType.of("Date32"), loadedTable.columns()[6].dataType());
  }

  /**
   * Tests that GraphiteMergeTree engine creation fails when graphite.config property is missing.
   * Note: Positive path test (successful creation with valid config) is not included because it
   * requires a pre-configured graphite_rollup element on the ClickHouse server side, which is not
   * available in the standard test container.
   */
  @Test
  void testGraphiteMergeTreeEngineCreation() {
    String tableName = GravitinoITUtils.genRandomName("test_graphite");
    Column[] columns =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "pk", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("val", Types.StringType.get(), "data", true, false, DEFAULT_VALUE_NOT_SET)
        };
    Assertions.assertTrue(ENGINE.GRAPHITEMERGETREE.isRequireOrderBy());
    Map<String, String> properties = new HashMap<>();
    properties.put(GRAVITINO_ENGINE_KEY, ENGINE.GRAPHITEMERGETREE.getValue());
    // GraphiteMergeTree requires graphite.config property
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            catalog
                .asTableCatalog()
                .createTable(
                    NameIdentifier.of(schemaName, tableName),
                    columns,
                    table_comment,
                    properties,
                    Transforms.EMPTY_TRANSFORM,
                    Distributions.NONE,
                    getSortOrders("id"),
                    Indexes.EMPTY_INDEXES));
  }

  @Test
  void testLoadTableWithProjectionUsesTableSortKey() {
    String name = GravitinoITUtils.genRandomName("proj_normal");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (\n"
                + "  `id` Int64,\n"
                + "  `dt` Date,\n"
                + "  `val` String,\n"
                + "  PROJECTION p_normal\n"
                + "  (\n"
                + "      SELECT *\n"
                + "      ORDER BY dt\n"
                + "  )\n"
                + ")\n"
                + "ENGINE = MergeTree\n"
                + "ORDER BY (id, dt)\n"
                + "SETTINGS index_granularity = 8192",
            schemaName, name));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, name));
    SortOrder[] sortOrders = loaded.sortOrder();

    Assertions.assertEquals(2, sortOrders.length);
    Assertions.assertTrue(
        sortOrders[0].expression() instanceof NamedReference,
        "First sort key should be a named reference");
    Assertions.assertArrayEquals(
        new String[] {"id"}, ((NamedReference) sortOrders[0].expression()).fieldName());
    Assertions.assertTrue(sortOrders[1].expression() instanceof NamedReference);
    Assertions.assertArrayEquals(
        new String[] {"dt"}, ((NamedReference) sortOrders[1].expression()).fieldName());
    Assertions.assertEquals(
        "8192", loaded.properties().get(TableConstants.SETTINGS_PREFIX + "index_granularity"));
  }

  @Test
  void testEngineParametersRoundTrip() {
    // Create a ReplacingMergeTree table with engine parameter via Gravitino API and verify
    // engine_parameters is preserved on load (round-trip).
    String name = GravitinoITUtils.genRandomName("engine_params_rpt");
    NameIdentifier ident = NameIdentifier.of(schemaName, name);
    Column[] cols =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("ts", Types.IntegerType.get(), "version", false, false, DEFAULT_VALUE_NOT_SET)
        };

    Map<String, String> properties = createProperties();
    properties.put(GRAVITINO_ENGINE_KEY, REPLACINGMERGETREE.getValue());
    properties.put(TableConstants.ENGINE_PARAMETERS, "ts");

    catalog
        .asTableCatalog()
        .createTable(
            ident,
            cols,
            "Engine params round-trip test",
            properties,
            Distributions.NONE,
            getSortOrders("id"));

    Table loaded = catalog.asTableCatalog().loadTable(ident);
    Map<String, String> loadedProps = loaded.properties();
    Assertions.assertEquals(
        "ts",
        loadedProps.get(TableConstants.ENGINE_PARAMETERS),
        "engine_parameters 'ts' should survive create→load round-trip");

    // Verify the actual DDL in ClickHouse contains the engine parameter.
    String createSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, name));
    Assertions.assertTrue(
        createSql.contains("ReplacingMergeTree(ts)"),
        "SHOW CREATE TABLE should contain ReplacingMergeTree(ts): " + createSql);
  }

  @Test
  void testEngineParametersNestedParensRoundTrip() {
    // SummingMergeTree with multi-column tuple parameter, e.g. SummingMergeTree((a, b)).
    String name = GravitinoITUtils.genRandomName("engine_params_nested");
    NameIdentifier ident = NameIdentifier.of(schemaName, name);
    Column[] cols =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("a", Types.IntegerType.get(), "a", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("b", Types.IntegerType.get(), "b", false, false, DEFAULT_VALUE_NOT_SET)
        };

    Map<String, String> properties = createProperties();
    properties.put(GRAVITINO_ENGINE_KEY, SUMMINGMERGETREE.getValue());
    properties.put(TableConstants.ENGINE_PARAMETERS, "(a, b)");

    catalog
        .asTableCatalog()
        .createTable(
            ident,
            cols,
            "Nested parens round-trip",
            properties,
            Distributions.NONE,
            getSortOrders("id"));

    Table loaded = catalog.asTableCatalog().loadTable(ident);
    Map<String, String> loadedProps = loaded.properties();
    Assertions.assertEquals(
        "(a, b)",
        loadedProps.get(TableConstants.ENGINE_PARAMETERS),
        "engine_parameters '(a, b)' should survive round-trip");

    String createSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, name));
    Assertions.assertTrue(
        createSql.contains("SummingMergeTree((a, b))"),
        "SHOW CREATE TABLE should contain SummingMergeTree((a, b)): " + createSql);
  }

  @Test
  void testEngineParametersMultiParamRoundTrip() {
    // VersionedCollapsingMergeTree(sign, ver) — multi-parameter engine round-trip.
    String name = GravitinoITUtils.genRandomName("engine_params_multi");
    NameIdentifier ident = NameIdentifier.of(schemaName, name);
    Column[] cols =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("sign", Types.ByteType.get(), "sign", false, false, DEFAULT_VALUE_NOT_SET),
          Column.of("ver", Types.IntegerType.get(), "ver", false, false, DEFAULT_VALUE_NOT_SET)
        };

    Map<String, String> properties = createProperties();
    properties.put(GRAVITINO_ENGINE_KEY, VERSIONEDCOLLAPSINGMERGETREE.getValue());
    properties.put(TableConstants.ENGINE_PARAMETERS, "sign, ver");

    catalog
        .asTableCatalog()
        .createTable(
            ident,
            cols,
            "Multi-param engine round-trip",
            properties,
            Distributions.NONE,
            getSortOrders("id"));

    Table loaded = catalog.asTableCatalog().loadTable(ident);
    Map<String, String> loadedProps = loaded.properties();
    Assertions.assertEquals(
        "sign, ver",
        loadedProps.get(TableConstants.ENGINE_PARAMETERS),
        "engine_parameters 'sign, ver' should survive round-trip");

    String createSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, name));
    Assertions.assertTrue(
        createSql.contains("VersionedCollapsingMergeTree(sign, ver)"),
        "SHOW CREATE TABLE should contain VersionedCollapsingMergeTree(sign, ver): " + createSql);
  }

  @Test
  void testEngineParamsLoadFromExistingTable() {
    // Create a table directly in ClickHouse (bypass Gravitino) with engine parameters,
    // then load via Gravitino and verify engine_parameters is extracted.
    String name = GravitinoITUtils.genRandomName("engine_params_load");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (id Int32, sign Int8) "
                + "ENGINE = CollapsingMergeTree(sign) ORDER BY id",
            schemaName, name));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, name));
    Map<String, String> props = loaded.properties();
    Assertions.assertEquals(
        "sign",
        props.get(TableConstants.ENGINE_PARAMETERS),
        "CollapsingMergeTree(sign) should have engine_parameters='sign'");
  }

  @Test
  void testEngineParamsAbsentForParameterizedNonMergeTreeEngine() {
    String name = GravitinoITUtils.genRandomName("engine_params_join");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (id Int32, payload String) " + "ENGINE = Join(ANY, LEFT, id)",
            schemaName, name));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, name));
    Assertions.assertEquals(ENGINE.JOIN.getValue(), loaded.properties().get(GRAVITINO_ENGINE_KEY));
    Assertions.assertFalse(
        loaded.properties().containsKey(TableConstants.ENGINE_PARAMETERS),
        "Parameterized non-MergeTree engines must not expose engine_parameters");
  }

  @Test
  void testEngineParamsAbsentForMergeTree() {
    // MergeTree has no engine parameters — verify the property is not present.
    String name = GravitinoITUtils.genRandomName("engine_params_none");
    NameIdentifier ident = NameIdentifier.of(schemaName, name);
    Column[] cols =
        new Column[] {
          Column.of("id", Types.IntegerType.get(), "id", false, false, DEFAULT_VALUE_NOT_SET)
        };

    Map<String, String> properties = createProperties();
    properties.put(GRAVITINO_ENGINE_KEY, MERGETREE.getValue());

    catalog
        .asTableCatalog()
        .createTable(
            ident, cols, "No engine params", properties, Distributions.NONE, getSortOrders("id"));

    Table loaded = catalog.asTableCatalog().loadTable(ident);
    Map<String, String> loadedProps = loaded.properties();
    Assertions.assertFalse(
        loadedProps.containsKey(TableConstants.ENGINE_PARAMETERS),
        "MergeTree should not have engine_parameters property");
  }

  @Test
  void testEnumRoundTrip() {
    // Create a table in ClickHouse with Enum8 and Enum16 columns
    String tableName = GravitinoITUtils.genRandomName("enum_test");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` ("
                + "id Int32, "
                + "status Enum8('active' = 1, 'inactive' = 2), "
                + "priority Enum16('low' = 100, 'medium' = 200, 'high' = 300)"
                + ") ENGINE = MergeTree ORDER BY id",
            schemaName, tableName));

    // Load through Gravitino and verify column types are ExternalType
    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));
    Column[] columns = loaded.columns();
    Assertions.assertEquals(3, columns.length);

    // Enum8 type verification
    Type enum8Type = columns[1].dataType();
    Assertions.assertTrue(
        enum8Type instanceof Types.ExternalType,
        "Enum8 should map to ExternalType, but got: " + enum8Type.simpleString());
    Assertions.assertEquals(
        normalizeEnumFormatting("Enum8('active' = 1, 'inactive' = 2)"),
        normalizeEnumFormatting(((Types.ExternalType) enum8Type).catalogString()));

    // Enum16 type verification
    Type enum16Type = columns[2].dataType();
    Assertions.assertTrue(
        enum16Type instanceof Types.ExternalType,
        "Enum16 should map to ExternalType, but got: " + enum16Type.simpleString());
    Assertions.assertEquals(
        normalizeEnumFormatting("Enum16('low' = 100, 'medium' = 200, 'high' = 300)"),
        normalizeEnumFormatting(((Types.ExternalType) enum16Type).catalogString()));

    // Round-trip: recreate table through Gravitino with the loaded schema
    String rtTableName = GravitinoITUtils.genRandomName("enum_rt");
    catalog
        .asTableCatalog()
        .createTable(
            NameIdentifier.of(schemaName, rtTableName),
            columns,
            "enum round-trip test",
            createProperties(),
            Transforms.EMPTY_TRANSFORM,
            Distributions.NONE,
            new SortOrder[] {SortOrders.of(NamedReference.field("id"), SortDirection.ASCENDING)});

    // Verify types survived round-trip
    Table rtLoaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, rtTableName));
    Column[] rtColumns = rtLoaded.columns();
    Type rtEnum8 = rtColumns[1].dataType();
    Type rtEnum16 = rtColumns[2].dataType();
    Assertions.assertTrue(
        rtEnum8 instanceof Types.ExternalType, "Enum8 should survive round-trip as ExternalType");
    Assertions.assertTrue(
        rtEnum16 instanceof Types.ExternalType, "Enum16 should survive round-trip as ExternalType");
    Assertions.assertEquals(
        normalizeEnumFormatting(((Types.ExternalType) enum8Type).catalogString()),
        normalizeEnumFormatting(((Types.ExternalType) rtEnum8).catalogString()));
    Assertions.assertEquals(
        normalizeEnumFormatting(((Types.ExternalType) enum16Type).catalogString()),
        normalizeEnumFormatting(((Types.ExternalType) rtEnum16).catalogString()));

    // Verify DDL on ClickHouse side contains full enum definitions
    String createSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, rtTableName));
    Assertions.assertNotNull(createSql, "SHOW CREATE TABLE should return a result");
    String normalizedCreateSql = normalizeEnumFormatting(createSql);
    Assertions.assertTrue(
        normalizedCreateSql.contains("Enum8('active'=1,'inactive'=2)"),
        "SHOW CREATE TABLE should contain Enum8 definition: " + createSql);
    Assertions.assertTrue(
        normalizedCreateSql.contains("Enum16('low'=100,'medium'=200,'high'=300)"),
        "SHOW CREATE TABLE should contain Enum16 definition: " + createSql);
  }

  @Test
  @Tag("gravitino-docker-test")
  void testLoadNativeTableWithParenthesizedMetadata() {
    // ClickHouse 26.5+ keeps the parentheses written in DDL when it stores primary keys, sorting
    // keys, partition keys, index expressions and defaults. Loading must give the same metadata as
    // on versions before 26.5, which dropped them.
    String tableName = GravitinoITUtils.genRandomName("ch_paren_meta_");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (\n"
                + "  `id` UInt32,\n"
                + "  `amount` UInt32,\n"
                + "  `label` String DEFAULT ('x'),\n"
                + "  `delta` Int32 DEFAULT (-1),\n"
                + "  `score` Float64 DEFAULT (rand()),\n"
                + "  `day` Date,\n"
                + "  INDEX `idx_amount` (`amount`) TYPE minmax GRANULARITY 1\n"
                + ") ENGINE = MergeTree PARTITION BY (toYYYYMM(`day`)) "
                + "PRIMARY KEY (`id`) ORDER BY (`id`)",
            schemaName, tableName));

    Table loaded = catalog.asTableCatalog().loadTable(tableIdentifier);

    Index primaryKey =
        Arrays.stream(loaded.index())
            .filter(index -> index.type() == Index.IndexType.PRIMARY_KEY)
            .findFirst()
            .orElseThrow();
    Assertions.assertArrayEquals(new String[][] {{"id"}}, primaryKey.fieldNames());

    Index amountIndex =
        Arrays.stream(loaded.index())
            .filter(index -> Objects.equals(index.name(), "idx_amount"))
            .findFirst()
            .orElseThrow();
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_MINMAX, amountIndex.type());
    Assertions.assertArrayEquals(new String[][] {{"amount"}}, amountIndex.fieldNames());

    Assertions.assertEquals(1, loaded.sortOrder().length);
    Assertions.assertEquals(
        NamedReference.field("id"), loaded.sortOrder()[0].expression(), "sort key");

    Assertions.assertEquals(1, loaded.partitioning().length);
    Assertions.assertEquals(Transforms.NAME_OF_MONTH, loaded.partitioning()[0].name());

    Map<String, Column> columns =
        Arrays.stream(loaded.columns()).collect(Collectors.toMap(Column::name, c -> c));
    Assertions.assertEquals(Literals.stringLiteral("x"), columns.get("label").defaultValue());
    Assertions.assertEquals(Literals.integerLiteral(-1), columns.get("delta").defaultValue());
    Assertions.assertEquals(UnparsedExpression.of("rand()"), columns.get("score").defaultValue());
  }

  @Test
  @Tag("gravitino-docker-test")
  void testLoadNativeCompositePrimaryKeyWithQuotedComma() {
    // system.tables.primary_key reports this key as "`x,y`, b" before ClickHouse 26.5 and as
    // "(`x,y`), (b)" from 26.5. The comma inside the quoted name must not split the column.
    String tableName = GravitinoITUtils.genRandomName("ch_pk_comma_");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (`x,y` UInt32, `b` UInt32, `c` UInt32) ENGINE = MergeTree "
                + "PRIMARY KEY ((`x,y`), (`b`)) ORDER BY ((`x,y`), (`b`), `c`)",
            schemaName, tableName));

    Table loaded = catalog.asTableCatalog().loadTable(tableIdentifier);

    Index primaryKey =
        Arrays.stream(loaded.index())
            .filter(index -> index.type() == Index.IndexType.PRIMARY_KEY)
            .findFirst()
            .orElseThrow();
    Assertions.assertArrayEquals(new String[][] {{"x,y"}, {"b"}}, primaryKey.fieldNames());
  }

  @Test
  @Tag("gravitino-docker-test")
  void testLoadNativeTableWithParenthesizedTuplePartitionKey() {
    // ClickHouse 26.5+ reports PARTITION BY (tuple(a, b)) as "(tuple(a, b))"; earlier versions
    // report "(a, b)". Both must load as two identity partitions.
    String tableName = GravitinoITUtils.genRandomName("ch_tuple_part_");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (`id` UInt32, `a` UInt32, `b` UInt32) ENGINE = MergeTree "
                + "PARTITION BY (tuple(`a`, `b`)) ORDER BY `id`",
            schemaName, tableName));

    Table loaded = catalog.asTableCatalog().loadTable(tableIdentifier);

    Assertions.assertEquals(2, loaded.partitioning().length);
    Assertions.assertEquals(Transforms.identity("a"), loaded.partitioning()[0]);
    Assertions.assertEquals(Transforms.identity("b"), loaded.partitioning()[1]);
  }

  @Test
  @Tag("gravitino-docker-test")
  void testLoadNativeKeyExpressionOfQuotedColumns() {
    // The key element "`a-b` + `x-y`" starts and ends with a backtick, but it is an expression of
    // two quoted columns. Only "`my col`" is a single quoted identifier to unquote.
    String tableName = GravitinoITUtils.genRandomName("ch_quoted_expr_");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (`my col` Int32, `a-b` Int32, `x-y` Int32) "
                + "ENGINE = MergeTree ORDER BY (`my col`, `a-b` + `x-y`)",
            schemaName, tableName));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    Index primaryKey =
        Arrays.stream(loaded.index())
            .filter(index -> index.type() == Index.IndexType.PRIMARY_KEY)
            .findFirst()
            .orElseThrow();
    Assertions.assertArrayEquals(
        new String[][] {{"my col"}, {"`a-b` + `x-y`"}}, primaryKey.fieldNames());
  }

  @Test
  @Tag("gravitino-docker-test")
  void testLoadNativeTableWithParenthesizedPartitionElements() {
    // ClickHouse 26.5+ reports PARTITION BY ((a), (b)) as "((a), (b))"; earlier versions report
    // "(a, b)". Both must load as identity(a), identity(b).
    String tableName = GravitinoITUtils.genRandomName("ch_paren_part_");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (`id` UInt32, `a` UInt32, `b` UInt32) ENGINE = MergeTree "
                + "PARTITION BY ((`a`), (`b`)) ORDER BY `id`",
            schemaName, tableName));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    Assertions.assertArrayEquals(
        new Transform[] {Transforms.identity("a"), Transforms.identity("b")},
        loaded.partitioning());
  }

  @Test
  @Tag("gravitino-docker-test")
  void testLoadNativePrimaryKeyWithEscapedColumnNames() {
    // ClickHouse reports these key columns as "`a\\`b`, `c\\\\d`". The loaded key fields must
    // equal the loaded column names a`b and c\d.
    String tableName = GravitinoITUtils.genRandomName("ch_escaped_pk_");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (`a``b` Int32, `c\\\\d` Int32) ENGINE = MergeTree "
                + "ORDER BY (`a``b`, `c\\\\d`)",
            schemaName, tableName));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    String[][] columnNames =
        Arrays.stream(loaded.columns())
            .map(column -> new String[] {column.name()})
            .toArray(String[][]::new);
    Assertions.assertArrayEquals(new String[][] {{"a`b"}, {"c\\d"}}, columnNames);
    Index primaryKey =
        Arrays.stream(loaded.index())
            .filter(index -> index.type() == Index.IndexType.PRIMARY_KEY)
            .findFirst()
            .orElseThrow();
    Assertions.assertArrayEquals(columnNames, primaryKey.fieldNames());
  }

  @Test
  @Tag("gravitino-docker-test")
  void testLoadNativeTableWithParenthesizedPartitionArgument() {
    // ClickHouse 26.5+ reports PARTITION BY toYYYYMM((day)) as "toYYYYMM((day))"; earlier versions
    // report "toYYYYMM(day)". Both must load as month(day).
    String tableName = GravitinoITUtils.genRandomName("ch_paren_arg_");
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (`id` UInt32, `day` Date) ENGINE = MergeTree "
                + "PARTITION BY toYYYYMM((`day`)) ORDER BY `id`",
            schemaName, tableName));

    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    Assertions.assertArrayEquals(new Transform[] {Transforms.month("day")}, loaded.partitioning());
  }

  @Test
  @Tag("gravitino-docker-test")
  void testLoadNativeTextDataSkippingIndexes() {
    String tableName = GravitinoITUtils.genRandomName("ch_text_idx_");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);

    // ClickHouse 25.10 renamed the text-index tokenizers: 'default' became 'splitByNonAlpha' and
    // 'ngram' with ngram_size became ngrams(size). Each version accepts only its own names.
    String[] version = clickhouseService.executeQueryForResult("SELECT version()").split("\\.");
    int majorVersion = Integer.parseInt(version[0]);
    int minorVersion = Integer.parseInt(version[1]);
    boolean renamedTokenizers = majorVersion > 25 || (majorVersion == 25 && minorVersion >= 10);
    String tokensType =
        renamedTokenizers ? "text(tokenizer = 'splitByNonAlpha')" : "text(tokenizer = 'default')";
    String ngramsType =
        renamedTokenizers
            ? "text(tokenizer = ngrams(3))"
            : "text(tokenizer = 'ngram', ngram_size = 3)";

    // ClickHouse 24.8 requires the experimental text-index setting for this table creation.
    clickhouseService.executeQuery(
        String.format(
            "CREATE TABLE `%s`.`%s` (\n"
                + "  `id` UInt64,\n"
                + "  `token_text` String,\n"
                + "  `ngram_text` String,\n"
                + "  `big_text` String,\n"
                + "  INDEX `idx_tokens` `token_text` TYPE %s GRANULARITY 1,\n"
                + "  INDEX `idx_ngrams` `ngram_text` TYPE %s GRANULARITY 1,\n"
                + "  INDEX `idx_big` `big_text` TYPE %s GRANULARITY 100000000\n"
                + ") ENGINE = MergeTree ORDER BY `id` COMMENT 'text index IT' "
                + "SETTINGS allow_experimental_full_text_index = 1",
            schemaName, tableName, tokensType, ngramsType, tokensType));

    Table loaded = catalog.asTableCatalog().loadTable(tableIdentifier);
    Index loadedTokens =
        Arrays.stream(loaded.index())
            .filter(index -> Objects.equals(index.name(), "idx_tokens"))
            .findFirst()
            .orElseThrow();
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_TEXT, loadedTokens.type());
    Assertions.assertArrayEquals(new String[][] {{"token_text"}}, loadedTokens.fieldNames());
    Assertions.assertEquals(Map.of("tokenizer", "tokens"), loadedTokens.properties());

    Index loadedNgrams =
        Arrays.stream(loaded.index())
            .filter(index -> Objects.equals(index.name(), "idx_ngrams"))
            .findFirst()
            .orElseThrow();
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_TEXT, loadedNgrams.type());
    Assertions.assertArrayEquals(new String[][] {{"ngram_text"}}, loadedNgrams.fieldNames());
    Assertions.assertEquals(
        Map.of("tokenizer", "ngrams", "ngram_size", "3"), loadedNgrams.properties());

    // Since 25.12 every text index is stored with GRANULARITY 100000000, so the value is omitted.
    // Earlier versions store the DDL value, so an explicit 100000000 is kept.
    boolean fixedTextGranularity = majorVersion > 25 || (majorVersion == 25 && minorVersion >= 12);
    Index loadedBig =
        Arrays.stream(loaded.index())
            .filter(index -> Objects.equals(index.name(), "idx_big"))
            .findFirst()
            .orElseThrow();
    Assertions.assertEquals(
        fixedTextGranularity
            ? Map.of("tokenizer", "tokens")
            : Map.of("tokenizer", "tokens", GRANULARITY, "100000000"),
        loadedBig.properties());
  }

  @Test
  @Tag("gravitino-docker-test")
  void testCreateAndLoadTableWithNgrambfAndTokenbfIndexes() {
    String tableName = GravitinoITUtils.genRandomName("ch_ngram_tokenbf_idx_");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    Map<String, String> properties = createProperties();
    Column[] columns =
        new Column[] {
          Column.of(
              CLICKHOUSE_COL_NAME1,
              Types.IntegerType.get(),
              "col_1_comment",
              false,
              false,
              DEFAULT_VALUE_NOT_SET),
          Column.of(
              CLICKHOUSE_COL_NAME3,
              Types.StringType.get(),
              "col_3_comment",
              false,
              false,
              DEFAULT_VALUE_NOT_SET),
        };
    SortOrder[] sortOrders = getSortOrders(CLICKHOUSE_COL_NAME1);
    TableCatalog tableCatalog = catalog.asTableCatalog();
    Map<String, String> ngramProperties =
        Map.of(
            "ngram_size", "3",
            "bloom_filter_size", "512",
            "hash_functions", "3",
            "random_seed", "0");
    Map<String, String> tokenProperties =
        Map.of(
            "bloom_filter_size", "256",
            "hash_functions", "2",
            "random_seed", "0",
            "granularity", "4");

    // Create table with ngrambf_v1 index
    Index[] indexes =
        new Index[] {
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_NGRAMBFV1,
              "idx_ngram",
              new String[][] {{CLICKHOUSE_COL_NAME3}},
              ngramProperties),
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_TOKENBFV1,
              "idx_token",
              new String[][] {{CLICKHOUSE_COL_NAME3}},
              tokenProperties),
        };
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        sortOrders,
        indexes);

    // Load and verify round-trip
    Table loaded = tableCatalog.loadTable(tableIdentifier);
    Index[] loadedIndexes = loaded.index();
    Assertions.assertNotNull(loadedIndexes);

    Index loadedNgram =
        Arrays.stream(loadedIndexes)
            .filter(idx -> Objects.equals(idx.name(), "idx_ngram"))
            .findFirst()
            .orElseThrow();
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_NGRAMBFV1, loadedNgram.type());
    Assertions.assertArrayEquals(new String[][] {{CLICKHOUSE_COL_NAME3}}, loadedNgram.fieldNames());
    Assertions.assertEquals(
        Map.of(
            "ngram_size", "3",
            "bloom_filter_size", "512",
            "hash_functions", "3",
            "random_seed", "0"),
        loadedNgram.properties());

    Index loadedToken =
        Arrays.stream(loadedIndexes)
            .filter(idx -> Objects.equals(idx.name(), "idx_token"))
            .findFirst()
            .orElseThrow();
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_TOKENBFV1, loadedToken.type());
    Assertions.assertArrayEquals(new String[][] {{CLICKHOUSE_COL_NAME3}}, loadedToken.fieldNames());
    Assertions.assertEquals(tokenProperties, loadedToken.properties());

    // Verify that both new index types also work through ALTER TABLE ADD INDEX.
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.addIndex(
            Index.IndexType.DATA_SKIPPING_NGRAMBFV1,
            "idx_ngram_alter",
            new String[][] {{CLICKHOUSE_COL_NAME3}},
            ngramProperties));
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.addIndex(
            Index.IndexType.DATA_SKIPPING_TOKENBFV1,
            "idx_token_alter",
            new String[][] {{CLICKHOUSE_COL_NAME3}},
            tokenProperties));

    Table altered = tableCatalog.loadTable(tableIdentifier);
    Index alteredNgram =
        Arrays.stream(altered.index())
            .filter(idx -> Objects.equals(idx.name(), "idx_ngram_alter"))
            .findFirst()
            .orElseThrow();
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_NGRAMBFV1, alteredNgram.type());
    Assertions.assertEquals(
        Map.of(
            "ngram_size", "3",
            "bloom_filter_size", "512",
            "hash_functions", "3",
            "random_seed", "0"),
        alteredNgram.properties());

    Index alteredToken =
        Arrays.stream(altered.index())
            .filter(idx -> Objects.equals(idx.name(), "idx_token_alter"))
            .findFirst()
            .orElseThrow();
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_TOKENBFV1, alteredToken.type());
    Assertions.assertEquals(tokenProperties, alteredToken.properties());

    String createSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, tableName));
    String normalizedCreateSql = createSql.replaceAll("\\s+", "");
    Assertions.assertTrue(
        normalizedCreateSql.contains("ngrambf_v1(3,512,3,0)"),
        "SHOW CREATE TABLE should retain ngrambf_v1 parameters: " + createSql);
    Assertions.assertTrue(
        normalizedCreateSql.contains("tokenbf_v1(256,2,0)"),
        "SHOW CREATE TABLE should retain tokenbf_v1 parameters: " + createSql);
  }

  @Test
  @Tag("gravitino-docker-test")
  void testVectorSimilarityIndex() {
    String tableName = GravitinoITUtils.genRandomName("ch_vector_similarity_idx_");
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    String vectorColumn = "embedding";
    String customVectorColumn = "embedding_custom";
    String zeroVectorColumn = "embedding_zero";
    Column[] columns =
        new Column[] {
          Column.of(
              CLICKHOUSE_COL_NAME1,
              Types.IntegerType.get(),
              "id",
              false,
              false,
              DEFAULT_VALUE_NOT_SET),
          Column.of(
              vectorColumn,
              Types.ExternalType.of("Array(Float32)"),
              "embedding",
              false,
              false,
              DEFAULT_VALUE_NOT_SET),
          Column.of(
              customVectorColumn,
              Types.ExternalType.of("Array(Float32)"),
              "custom embedding",
              false,
              false,
              DEFAULT_VALUE_NOT_SET),
          Column.of(
              zeroVectorColumn,
              Types.ExternalType.of("Array(Float32)"),
              "zero parameter embedding",
              false,
              false,
              DEFAULT_VALUE_NOT_SET),
        };
    Map<String, String> defaultProperties =
        Map.of("type", "hnsw", "distance_function", "L2Distance", "dimensions", "3");
    TableCatalog tableCatalog = catalog.asTableCatalog();

    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        createProperties(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        getSortOrders(CLICKHOUSE_COL_NAME1),
        new Index[] {
          Indexes.of(
              Index.IndexType.DATA_SKIPPING_VECTOR_SIMILARITY,
              "idx_vector_default",
              new String[][] {{vectorColumn}},
              defaultProperties)
        });

    Table loaded = tableCatalog.loadTable(tableIdentifier);
    Index defaultIndex =
        Arrays.stream(loaded.index())
            .filter(index -> Objects.equals(index.name(), "idx_vector_default"))
            .findFirst()
            .orElseThrow();
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_VECTOR_SIMILARITY, defaultIndex.type());
    Assertions.assertArrayEquals(new String[][] {{vectorColumn}}, defaultIndex.fieldNames());
    Assertions.assertEquals(defaultProperties, defaultIndex.properties());

    Map<String, String> customProperties =
        Map.of(
            "type", "hnsw",
            "distance_function", "cosineDistance",
            "dimensions", "3",
            "quantization", "i8",
            "hnsw_max_connections_per_layer", "16",
            "hnsw_candidate_list_size_for_construction", "64",
            "granularity", "7");
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.addIndex(
            Index.IndexType.DATA_SKIPPING_VECTOR_SIMILARITY,
            "idx_vector_custom",
            new String[][] {{customVectorColumn}},
            customProperties));

    clickhouseService.executeQuery(
        "ALTER TABLE `%s`.`%s` ADD INDEX `idx_vector_zero` `%s` TYPE "
                .formatted(schemaName, tableName, zeroVectorColumn)
            + "vector_similarity('hnsw', 'L2Distance', 3, 'bf16', 0, 0) "
            + "GRANULARITY 100000000");

    Table altered = tableCatalog.loadTable(tableIdentifier);
    Index customIndex =
        Arrays.stream(altered.index())
            .filter(index -> Objects.equals(index.name(), "idx_vector_custom"))
            .findFirst()
            .orElseThrow();
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_VECTOR_SIMILARITY, customIndex.type());
    Assertions.assertArrayEquals(new String[][] {{customVectorColumn}}, customIndex.fieldNames());
    Assertions.assertEquals(customProperties, customIndex.properties());

    Index zeroValueIndex =
        Arrays.stream(altered.index())
            .filter(index -> Objects.equals(index.name(), "idx_vector_zero"))
            .findFirst()
            .orElseThrow();
    Assertions.assertArrayEquals(new String[][] {{zeroVectorColumn}}, zeroValueIndex.fieldNames());
    Assertions.assertEquals(
        Map.of("type", "hnsw", "distance_function", "L2Distance", "dimensions", "3"),
        zeroValueIndex.properties());

    String createSql =
        clickhouseService.executeQueryForResult(
            String.format("SHOW CREATE TABLE `%s`.`%s`", schemaName, tableName));
    String normalizedCreateSql = createSql.replaceAll("\\s+", "");
    Assertions.assertTrue(
        normalizedCreateSql.contains("vector_similarity('hnsw','L2Distance',3)"), createSql);
    Assertions.assertTrue(
        normalizedCreateSql.contains("vector_similarity('hnsw','cosineDistance',3,'i8',16,64)"),
        createSql);
    Assertions.assertTrue(normalizedCreateSql.contains("GRANULARITY100000000"), createSql);
    Assertions.assertTrue(normalizedCreateSql.contains("GRANULARITY7"), createSql);
  }

  @Test
  @Tag("gravitino-docker-test")
  void testLoadTableWithUnsupportedNativeDotProductVectorIndex() {
    String[] version = clickhouseService.executeQueryForResult("SELECT version()").split("\\.");
    int majorVersion = Integer.parseInt(version[0]);
    int minorVersion = Integer.parseInt(version[1]);
    Assumptions.assumeTrue(
        majorVersion > 26 || (majorVersion == 26 && minorVersion >= 4),
        "Native dotProduct vector indexes require ClickHouse 26.4 or later");

    String nativeTableName = GravitinoITUtils.genRandomName("ch_native_dot_vector_idx_");
    clickhouseService.executeQuery(
        ("CREATE TABLE `%s`.`%s` ("
                + "id Int32, embedding_l2 Array(Float32), embedding_dot Array(Float32), "
                + "INDEX idx_minmax id TYPE minmax GRANULARITY 1, "
                + "INDEX idx_l2 embedding_l2 TYPE "
                + "vector_similarity('hnsw', 'L2Distance', 3) GRANULARITY 100000000, "
                + "INDEX idx_dot embedding_dot TYPE "
                + "vector_similarity('hnsw', 'dotProduct', 3) GRANULARITY 100000000) "
                + "ENGINE = MergeTree ORDER BY id")
            .formatted(schemaName, nativeTableName));

    Table loaded =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, nativeTableName));
    Assertions.assertTrue(
        Arrays.stream(loaded.index()).anyMatch(index -> "idx_minmax".equals(index.name())));
    Assertions.assertTrue(
        Arrays.stream(loaded.index()).anyMatch(index -> "idx_l2".equals(index.name())));
    Assertions.assertFalse(
        Arrays.stream(loaded.index()).anyMatch(index -> "idx_dot".equals(index.name())));
  }
}
