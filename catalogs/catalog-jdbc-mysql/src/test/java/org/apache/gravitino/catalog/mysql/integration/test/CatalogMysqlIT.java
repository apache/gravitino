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
package org.apache.gravitino.catalog.mysql.integration.test;

import static org.apache.gravitino.catalog.mysql.MysqlTablePropertiesMetadata.GRAVITINO_ENGINE_KEY;
import static org.apache.gravitino.rel.Column.DEFAULT_VALUE_OF_CURRENT_TIMESTAMP;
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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.CatalogChange;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.SupportsSchemas;
import org.apache.gravitino.auth.AuthConstants;
import org.apache.gravitino.catalog.jdbc.config.JdbcConfig;
import org.apache.gravitino.catalog.mysql.integration.test.service.MysqlService;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NonEmptyCatalogException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.apache.gravitino.integration.test.container.MySQLContainer;
import org.apache.gravitino.integration.test.util.BaseIT;
import org.apache.gravitino.integration.test.util.GravitinoITUtils;
import org.apache.gravitino.integration.test.util.ITUtils;
import org.apache.gravitino.integration.test.util.TestDatabaseName;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Column.ColumnImpl;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.FunctionExpression;
import org.apache.gravitino.rel.expressions.UnparsedExpression;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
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
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Tag("gravitino-docker-test")
@TestInstance(Lifecycle.PER_CLASS)
public class CatalogMysqlIT extends BaseIT {
  private static final ContainerSuite containerSuite = ContainerSuite.getInstance();
  private static final String provider = "jdbc-mysql";

  public String metalakeName = GravitinoITUtils.genRandomName("mysql_it_metalake");
  public String catalogName = GravitinoITUtils.genRandomName("mysql_it_catalog");
  public String schemaName = GravitinoITUtils.genRandomName("mysql_it_schema");
  public String tableName = GravitinoITUtils.genRandomName("mysql_it_table");
  public String alertTableName = "alert_table_name";
  public String table_comment = "table_comment";

  // MySQL doesn't support schema comment
  public String schema_comment = null;
  public String MYSQL_COL_NAME1 = "mysql_col_name1";
  public String MYSQL_COL_NAME2 = "mysql_col_name2";
  public String MYSQL_COL_NAME3 = "mysql_col_name3";
  public String MYSQL_COL_NAME4 = "mysql_col_name4";
  public String MYSQL_COL_NAME5 = "mysql_col_name5";

  private GravitinoMetalake metalake;

  protected Catalog catalog;

  private MysqlService mysqlService;

  private MySQLContainer MYSQL_CONTAINER;

  private TestDatabaseName TEST_DB_NAME;

  public static final String defaultMysqlImageName = "mysql:8.0";

  protected String mysqlImageName = defaultMysqlImageName;

  boolean SupportColumnDefaultValueExpression() {
    return true;
  }

  @BeforeAll
  public void startup() throws IOException, SQLException {
    TEST_DB_NAME = TestDatabaseName.MYSQL_CATALOG_MYSQL_IT;

    if (mysqlImageName.equals("mysql:5.7")) {
      containerSuite.startMySQLVersion5Container(TestDatabaseName.MYSQL_CATALOG_MYSQL_IT);
      MYSQL_CONTAINER = containerSuite.getMySQLVersion5Container();
    } else {
      containerSuite.startMySQLContainer(TEST_DB_NAME);
      MYSQL_CONTAINER = containerSuite.getMySQLContainer();
    }

    mysqlService = new MysqlService(MYSQL_CONTAINER, TEST_DB_NAME);
    createMetalake();
    catalog = createCatalog(catalogName);
    createSchema(catalog, schemaName);
  }

  @AfterAll
  public void stop() {
    clearTableAndSchema();
    metalake.disableCatalog(catalogName);
    metalake.dropCatalog(catalogName);
    client.disableMetalake(metalakeName);
    client.dropMetalake(metalakeName);
    mysqlService.close();
  }

  @AfterEach
  public void resetSchema() {
    clearTableAndSchema();
    createSchema(catalog, schemaName);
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

  private Catalog createCatalog(String catalogName) throws SQLException {
    return createCatalog(catalogName, "");
  }

  private Catalog createCatalog(String catalogName, String jdbcOptions) throws SQLException {
    Map<String, String> catalogProperties = Maps.newHashMap();

    catalogProperties.put(
        JdbcConfig.JDBC_URL.getKey(),
        StringUtils.substring(
                MYSQL_CONTAINER.getJdbcUrl(TEST_DB_NAME),
                0,
                MYSQL_CONTAINER.getJdbcUrl(TEST_DB_NAME).lastIndexOf("/"))
            + "?useSSL=false&allowPublicKeyRetrieval=true"
            + jdbcOptions);
    catalogProperties.put(
        JdbcConfig.JDBC_DRIVER.getKey(), MYSQL_CONTAINER.getDriverClassName(TEST_DB_NAME));
    catalogProperties.put(JdbcConfig.USERNAME.getKey(), MYSQL_CONTAINER.getUsername());
    catalogProperties.put(JdbcConfig.PASSWORD.getKey(), MYSQL_CONTAINER.getPassword());

    Catalog createdCatalog =
        metalake.createCatalog(
            catalogName, Catalog.Type.RELATIONAL, provider, "comment", catalogProperties);
    Catalog loadCatalog = metalake.loadCatalog(catalogName);
    Assertions.assertEquals(createdCatalog, loadCatalog);

    return loadCatalog;
  }

  @Test
  void testExistingCatalogConnection() {
    Assertions.assertDoesNotThrow(() -> metalake.testConnection(catalogName));
  }

  @Test
  void testExistingCatalogConnectionWithUnreachableEndpoint() throws SQLException {
    String unreachableCatalogName = GravitinoITUtils.genRandomName("mysql_unreachable_catalog");
    Map<String, String> catalogProperties = Maps.newHashMap();
    catalogProperties.put(
        JdbcConfig.JDBC_URL.getKey(), "jdbc:mysql://127.0.0.1:1/?useSSL=false&connectTimeout=1000");
    catalogProperties.put(
        JdbcConfig.JDBC_DRIVER.getKey(), MYSQL_CONTAINER.getDriverClassName(TEST_DB_NAME));
    catalogProperties.put(JdbcConfig.USERNAME.getKey(), MYSQL_CONTAINER.getUsername());
    catalogProperties.put(JdbcConfig.PASSWORD.getKey(), MYSQL_CONTAINER.getPassword());
    // This test registers a catalog pointing at an unreachable endpoint on purpose, so it can then
    // assert testConnection fails on the EXISTING catalog. It must opt out of create-time
    // verification; the rejection by the default create-time verification is covered separately.
    catalogProperties.put(JdbcConfig.VERIFY_ON_CREATE.getKey(), "false");

    metalake.createCatalog(
        unreachableCatalogName,
        Catalog.Type.RELATIONAL,
        provider,
        "unreachable MySQL catalog",
        catalogProperties);
    try {
      assertThrows(
          ConnectionFailedException.class, () -> metalake.testConnection(unreachableCatalogName));
    } finally {
      metalake.dropCatalog(unreachableCatalogName, true);
    }
  }

  private void createSchema(Catalog catalog, String schemaName) {
    Map<String, String> prop = Maps.newHashMap();

    Schema createdSchema = catalog.asSchemas().createSchema(schemaName, schema_comment, prop);
    Schema loadSchema = catalog.asSchemas().loadSchema(schemaName);
    Assertions.assertEquals(createdSchema.name(), loadSchema.name());
    prop.forEach((key, value) -> Assertions.assertEquals(loadSchema.properties().get(key), value));
  }

  private Column[] createColumns() {
    Column col1 = Column.of(MYSQL_COL_NAME1, Types.IntegerType.get(), "col_1_comment");
    Column col2 = Column.of(MYSQL_COL_NAME2, Types.DateType.get(), "col_2_comment");
    Column col3 = Column.of(MYSQL_COL_NAME3, Types.StringType.get(), "col_3_comment");

    return new Column[] {col1, col2, col3};
  }

  private Column[] createColumnsWithDefaultValue() {
    return new Column[] {
      Column.of(
          MYSQL_COL_NAME1,
          Types.FloatType.get(),
          "col_1_comment",
          false,
          false,
          Literals.of("1.23", Types.FloatType.get())),
      Column.of(
          MYSQL_COL_NAME2,
          Types.TimestampType.withoutTimeZone(),
          "col_2_comment",
          false,
          false,
          FunctionExpression.of("current_timestamp")),
      Column.of(
          MYSQL_COL_NAME3, Types.VarCharType.of(255), "col_3_comment", true, false, Literals.NULL),
      Column.of(
          MYSQL_COL_NAME4,
          Types.IntegerType.get(),
          "col_4_comment",
          false,
          false,
          Literals.of("1000", Types.IntegerType.get())),
      Column.of(
          MYSQL_COL_NAME5,
          Types.DecimalType.of(3, 2),
          "col_5_comment",
          true,
          false,
          Literals.of("1.23", Types.DecimalType.of(3, 2)))
    };
  }

  private Map<String, String> createProperties() {
    Map<String, String> properties = Maps.newHashMap();
    properties.put(GRAVITINO_ENGINE_KEY, "InnoDB");
    return properties;
  }

  @Test
  void testDropCatalog() throws SQLException {
    // test drop catalog with legacy entity
    String catalogName = GravitinoITUtils.genRandomName("drop_catalog_it");
    Catalog catalog = createCatalog(catalogName);
    String schemaName = GravitinoITUtils.genRandomName("drop_catalog_it");
    createSchema(catalog, schemaName);

    metalake.disableCatalog(catalogName);
    Assertions.assertThrows(
        NonEmptyCatalogException.class, () -> metalake.dropCatalog(catalogName));

    // drop database externally
    String sql = String.format("DROP DATABASE %s", schemaName);
    mysqlService.executeQuery(sql);

    Assertions.assertTrue(metalake.dropCatalog(catalogName));
  }

  @Test
  void testTestConnection() throws SQLException {
    Map<String, String> catalogProperties = Maps.newHashMap();

    catalogProperties.put(
        JdbcConfig.JDBC_URL.getKey(),
        StringUtils.substring(
                MYSQL_CONTAINER.getJdbcUrl(TEST_DB_NAME),
                0,
                MYSQL_CONTAINER.getJdbcUrl(TEST_DB_NAME).lastIndexOf("/"))
            + "?useSSL=false&allowPublicKeyRetrieval=true");
    catalogProperties.put(
        JdbcConfig.JDBC_DRIVER.getKey(), MYSQL_CONTAINER.getDriverClassName(TEST_DB_NAME));
    catalogProperties.put(JdbcConfig.USERNAME.getKey(), MYSQL_CONTAINER.getUsername());
    catalogProperties.put(JdbcConfig.PASSWORD.getKey(), "wrong_password");

    Exception exception =
        assertThrows(
            ConnectionFailedException.class,
            () ->
                metalake.testConnection(
                    GravitinoITUtils.genRandomName("mysql_it_catalog"),
                    Catalog.Type.RELATIONAL,
                    provider,
                    "comment",
                    catalogProperties));
    Assertions.assertTrue(exception.getMessage().contains("Access denied for user"));
  }

  @Test
  void testOperationMysqlSchema() {
    SupportsSchemas schemas = catalog.asSchemas();
    Namespace namespace = Namespace.of(metalakeName, catalogName);
    // list schema check.
    String[] nameIdentifiers = schemas.listSchemas();
    Set<String> schemaNames = Sets.newHashSet(nameIdentifiers);
    Assertions.assertTrue(schemaNames.contains(schemaName));

    NameIdentifier[] mysqlNamespaces = mysqlService.listSchemas(namespace);
    schemaNames =
        Arrays.stream(mysqlNamespaces).map(NameIdentifier::name).collect(Collectors.toSet());
    Assertions.assertTrue(schemaNames.contains(schemaName));

    // create schema check.
    String testSchemaName = GravitinoITUtils.genRandomName("test_schema_1");
    NameIdentifier schemaIdent = NameIdentifier.of(metalakeName, catalogName, testSchemaName);
    schemas.createSchema(testSchemaName, schema_comment, Collections.emptyMap());
    nameIdentifiers = schemas.listSchemas();
    schemaNames = Sets.newHashSet(nameIdentifiers);
    Assertions.assertTrue(schemaNames.contains(testSchemaName));

    mysqlNamespaces = mysqlService.listSchemas(namespace);
    schemaNames =
        Arrays.stream(mysqlNamespaces).map(NameIdentifier::name).collect(Collectors.toSet());
    Assertions.assertTrue(schemaNames.contains(testSchemaName));

    Map<String, String> emptyMap = Collections.emptyMap();
    Assertions.assertThrows(
        SchemaAlreadyExistsException.class,
        () -> {
          schemas.createSchema(testSchemaName, schema_comment, emptyMap);
        });

    // drop schema check.
    schemas.dropSchema(testSchemaName, false);
    Assertions.assertThrows(NoSuchSchemaException.class, () -> schemas.loadSchema(testSchemaName));
    Assertions.assertThrows(
        NoSuchSchemaException.class, () -> mysqlService.loadSchema(schemaIdent));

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
                null));
    // drop schema failed check.
    Assertions.assertFalse(schemas.dropSchema(schemaIdent.name(), true));
    Assertions.assertFalse(schemas.dropSchema(schemaIdent.name(), false));
    Assertions.assertFalse(tableCatalog.dropTable(table));
    mysqlNamespaces = mysqlService.listSchemas(Namespace.empty());
    schemaNames =
        Arrays.stream(mysqlNamespaces).map(NameIdentifier::name).collect(Collectors.toSet());
    Assertions.assertTrue(schemaNames.contains(schemaName));
  }

  @Test
  void testCreateAndLoadMysqlTable() {
    // Create table from Gravitino API
    Column[] columns = createColumns();

    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);
    Distribution distribution = Distributions.NONE;

    final SortOrder[] sortOrders = new SortOrder[0];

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
        sortOrders);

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
  void testColumnNameWithKeyWords() {
    // Create table from Gravitino API
    Column[] columns = {
      Column.of("integer", Types.IntegerType.get(), "integer"),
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

    final SortOrder[] sortOrders = new SortOrder[0];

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
            sortOrders);
    Assertions.assertEquals(createdTable.name(), name);
  }

  @Test
  // MySQL support column default value expression after 8.0.13
  // see https://dev.mysql.com/doc/refman/8.0/en/data-type-defaults.html
  @EnabledIf("SupportColumnDefaultValueExpression")
  void testColumnDefaultValue() {
    Column col1 =
        Column.of(
            MYSQL_COL_NAME1,
            Types.IntegerType.get(),
            "col_1_comment",
            false,
            false,
            FunctionExpression.of("rand"));
    Column col2 =
        Column.of(
            MYSQL_COL_NAME2,
            Types.TimestampType.withoutTimeZone(),
            "col_2_comment",
            false,
            false,
            FunctionExpression.of("current_timestamp"));
    Column col3 =
        Column.of(
            MYSQL_COL_NAME3,
            Types.VarCharType.of(255),
            "col_3_comment",
            true,
            false,
            Literals.NULL);
    Column col4 =
        Column.of(MYSQL_COL_NAME4, Types.StringType.get(), "col_4_comment", false, false, null);
    Column col5 =
        Column.of(
            MYSQL_COL_NAME5,
            Types.VarCharType.of(255),
            "col_5_comment",
            true,
            false,
            Literals.stringLiteral("current_timestamp"));

    Column[] newColumns = new Column[] {col1, col2, col3, col4, col5};

    NameIdentifier tableIdent =
        NameIdentifier.of(schemaName, GravitinoITUtils.genRandomName("mysql_it_table"));
    catalog.asTableCatalog().createTable(tableIdent, newColumns, null, ImmutableMap.of());
    Table createdTable = catalog.asTableCatalog().loadTable(tableIdent);
    Assertions.assertEquals(
        UnparsedExpression.of("rand()"), createdTable.columns()[0].defaultValue());
    Assertions.assertEquals(
        DEFAULT_VALUE_OF_CURRENT_TIMESTAMP, createdTable.columns()[1].defaultValue());
    Assertions.assertEquals(Literals.NULL, createdTable.columns()[2].defaultValue());
    Assertions.assertEquals(Column.DEFAULT_VALUE_NOT_SET, createdTable.columns()[3].defaultValue());
    Assertions.assertEquals(
        Literals.varcharLiteral(255, "current_timestamp"),
        createdTable.columns()[4].defaultValue());
  }

  @Test
  void testBooleanDefaultValues() throws SQLException {
    NameIdentifier ident =
        NameIdentifier.of(schemaName, GravitinoITUtils.genRandomName("bool_defaults"));
    catalog
        .asTableCatalog()
        .createTable(
            ident,
            new Column[] {
              Column.of(
                  "enabled",
                  Types.BooleanType.get(),
                  null,
                  false,
                  false,
                  Literals.of("true", Types.BooleanType.get())),
              Column.of(
                  "disabled",
                  Types.BooleanType.get(),
                  null,
                  false,
                  false,
                  Literals.of("false", Types.BooleanType.get()))
            },
            null,
            ImmutableMap.of());
    Table created = catalog.asTableCatalog().loadTable(ident);
    Assertions.assertEquals(Literals.booleanLiteral(true), created.columns()[0].defaultValue());
    Assertions.assertEquals(Literals.booleanLiteral(false), created.columns()[1].defaultValue());

    catalog
        .asTableCatalog()
        .alterTable(
            ident,
            TableChange.updateColumnDefaultValue(
                new String[] {"enabled"}, Literals.of("0", Types.BooleanType.get())),
            TableChange.updateColumnDefaultValue(
                new String[] {"disabled"}, Literals.of("1", Types.BooleanType.get())));
    Table altered = catalog.asTableCatalog().loadTable(ident);
    Assertions.assertEquals(Literals.booleanLiteral(false), altered.columns()[0].defaultValue());
    Assertions.assertEquals(Literals.booleanLiteral(true), altered.columns()[1].defaultValue());
    assertBooleanDefaultInsert(ident, false, true);

    // MODIFY COLUMN re-renders the loaded BIT(1) default. Before Boolean reloading, the loaded
    // b'0' value was an unparsed expression and this comment change failed.
    catalog
        .asTableCatalog()
        .alterTable(ident, TableChange.updateColumnComment(new String[] {"enabled"}, "flag"));
    Table commented = catalog.asTableCatalog().loadTable(ident);
    Assertions.assertEquals("flag", commented.columns()[0].comment());
    Assertions.assertEquals(Literals.booleanLiteral(false), commented.columns()[0].defaultValue());
    assertBooleanDefaultInsert(ident, false, true);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testZeroDateDefaultsSurviveLoadAndAlter(boolean useInformationSchema) throws SQLException {
    String legacyCatalogName = GravitinoITUtils.genRandomName("mysql_zero_date_catalog");
    Catalog legacyCatalog =
        createCatalog(
            legacyCatalogName,
            "&useInformationSchema=" + useInformationSchema + "&sessionVariables=sql_mode=%27%27");
    TableCatalog tables = legacyCatalog.asTableCatalog();
    NameIdentifier ident = NameIdentifier.of(schemaName, tableName);
    try {
      try (Connection connection =
              DriverManager.getConnection(
                  MYSQL_CONTAINER.getJdbcUrl(TEST_DB_NAME),
                  MYSQL_CONTAINER.getUsername(),
                  MYSQL_CONTAINER.getPassword());
          Statement statement = connection.createStatement()) {
        statement.execute("SET SESSION sql_mode = ''");
        statement.execute(
            "CREATE TABLE "
                + schemaName
                + "."
                + tableName
                + " (d DATE DEFAULT '0000-00-00', "
                + "dt DATETIME(6) DEFAULT '0000-00-00 12:34:56.123456', "
                + "ts TIMESTAMP NULL DEFAULT '0000-00-00 00:00:00')");
      }

      Table loaded = tables.loadTable(ident);
      Assertions.assertEquals(
          UnparsedExpression.of("'0000-00-00'"), loaded.columns()[0].defaultValue());
      Assertions.assertEquals(
          UnparsedExpression.of("'0000-00-00 12:34:56.123456'"),
          loaded.columns()[1].defaultValue());
      Assertions.assertEquals(
          UnparsedExpression.of("'0000-00-00 00:00:00'"), loaded.columns()[2].defaultValue());

      tables.alterTable(ident, TableChange.updateColumnComment(new String[] {"d"}, "legacy"));
      Table altered = tables.loadTable(ident);
      Assertions.assertEquals("legacy", altered.columns()[0].comment());
      Assertions.assertEquals(
          loaded.columns()[0].defaultValue(), altered.columns()[0].defaultValue());
    } finally {
      metalake.disableCatalog(legacyCatalogName);
      metalake.dropCatalog(legacyCatalogName, true);
    }
  }

  @Test
  void testColumnDefaultValueWithDatetimePrecision() {
    // MySQL rejects `DATETIME(6) DEFAULT CURRENT_TIMESTAMP`: once a column declares a fractional
    // seconds precision, CURRENT_TIMESTAMP has to carry the same one.
    Column col1 =
        Column.of(
            "col_1",
            Types.TimestampType.withoutTimeZone(6),
            "col_1_comment",
            false,
            false,
            DEFAULT_VALUE_OF_CURRENT_TIMESTAMP);
    Column col2 =
        Column.of(
            "col_2",
            Types.TimestampType.withTimeZone(3),
            "col_2_comment",
            false,
            false,
            DEFAULT_VALUE_OF_CURRENT_TIMESTAMP);
    Column col3 =
        Column.of(
            "col_3",
            Types.TimestampType.withoutTimeZone(),
            "col_3_comment",
            false,
            false,
            DEFAULT_VALUE_OF_CURRENT_TIMESTAMP);

    NameIdentifier tableIdent =
        NameIdentifier.of(schemaName, GravitinoITUtils.genRandomName("mysql_it_table"));
    TableCatalog tableCatalog = catalog.asTableCatalog();
    tableCatalog.createTable(tableIdent, new Column[] {col1, col2, col3}, null, ImmutableMap.of());

    // An added column is rendered the same way as the ones above.
    Column col4 =
        Column.of(
            "col_4",
            Types.TimestampType.withoutTimeZone(6),
            "col_4_comment",
            false,
            false,
            DEFAULT_VALUE_OF_CURRENT_TIMESTAMP);
    tableCatalog.alterTable(
        tableIdent,
        TableChange.addColumn(
            new String[] {col4.name()},
            col4.dataType(),
            col4.comment(),
            TableChange.ColumnPosition.defaultPos(),
            col4.nullable(),
            col4.autoIncrement(),
            col4.defaultValue()));

    Table createdTable = tableCatalog.loadTable(tableIdent);
    Assertions.assertEquals(
        Types.TimestampType.withoutTimeZone(6), createdTable.columns()[0].dataType());
    Assertions.assertEquals(
        Types.TimestampType.withTimeZone(3), createdTable.columns()[1].dataType());
    Assertions.assertEquals(
        Types.TimestampType.withoutTimeZone(0), createdTable.columns()[2].dataType());
    Assertions.assertEquals(
        Types.TimestampType.withoutTimeZone(6), createdTable.columns()[3].dataType());
    for (Column column : createdTable.columns()) {
      Assertions.assertEquals(
          DEFAULT_VALUE_OF_CURRENT_TIMESTAMP, column.defaultValue(), column.name());
    }
  }

  @Test
  // MySQL support column default value expression after 8.0.13
  // see https://dev.mysql.com/doc/refman/8.0/en/data-type-defaults.html
  @EnabledIf("SupportColumnDefaultValueExpression")
  void testColumnDefaultValueConverter() {
    // test convert from MySQL to Gravitino
    String tableName = GravitinoITUtils.genRandomName("test_default_value");
    String fullTableName = schemaName + "." + tableName;
    String sql =
        "CREATE TABLE "
            + fullTableName
            + " (\n"
            + "  int_col_1 int default 0x01AF,\n"
            + "  int_col_2 int default (rand()),\n"
            + "  int_col_3 int default '3.321',\n"
            + "  unsigned_int_col_1 INT UNSIGNED default 1,\n"
            + "  unsigned_bigint_col_1 BIGINT(20) UNSIGNED UNSIGNED default 0,\n"
            + "  double_col_1 double default 123.45,\n"
            + "  varchar20_col_1 varchar(20) default (10),\n"
            + "  varchar100_col_1 varchar(100) default 'CURRENT_TIMESTAMP',\n"
            + "  varchar200_col_1 varchar(200) default 'curdate()',\n"
            + "  varchar200_col_2 varchar(200) default (curdate()),\n"
            + "  varchar200_col_3 varchar(200) default (CURRENT_TIMESTAMP),\n"
            + "  time_col_1 time default '00:00:00',\n"
            + "  time_col_2 time default (now()),\n"
            + "  datetime_col_1 datetime default CURRENT_TIMESTAMP,\n"
            + "  datetime_col_2 datetime default current_timestamp,\n"
            + "  datetime_col_3 datetime default null,\n"
            + "  datetime_col_4 datetime default 19830905,\n"
            + "  date_col_1 date default (CURRENT_DATE),\n"
            + "  date_col_2 date,\n"
            + "  date_col_3 date DEFAULT (CURRENT_DATE + INTERVAL 1 YEAR),\n"
            + "  date_col_4 date DEFAULT (CURRENT_DATE),\n"
            + "  date_col_5 date DEFAULT '2024-04-01',\n"
            + "  timestamp_col_1 timestamp default '2012-12-31 11:30:45',\n"
            + "  timestamp_col_2 timestamp default 19830905,\n"
            + "  timestamp_col_3 timestamp(6) default CURRENT_TIMESTAMP(6),\n"
            + "  decimal_6_2_col_1 decimal(6, 2) default 1.2,\n"
            + "  bit_col_1 bit default b'1'\n"
            + ");\n";

    mysqlService.executeQuery(sql);
    Table loadedTable =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    for (Column column : loadedTable.columns()) {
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
          Assertions.assertEquals(UnparsedExpression.of("10"), column.defaultValue());
          break;
        case "varchar100_col_1":
          Assertions.assertEquals(
              Literals.varcharLiteral(100, "CURRENT_TIMESTAMP"), column.defaultValue());
          break;
        case "varchar200_col_1":
          Assertions.assertEquals(Literals.varcharLiteral(200, "curdate()"), column.defaultValue());
          break;
        case "varchar200_col_2":
          Assertions.assertEquals(UnparsedExpression.of("curdate()"), column.defaultValue());
          break;
        case "varchar200_col_3":
          Assertions.assertEquals(UnparsedExpression.of("now()"), column.defaultValue());
          break;
        case "time_col_1":
          Assertions.assertEquals(Literals.timeLiteral("00:00:00"), column.defaultValue());
          break;
        case "time_col_2":
          Assertions.assertEquals(UnparsedExpression.of("now()"), column.defaultValue());
          break;
        case "datetime_col_1":
        case "datetime_col_2":
          Assertions.assertEquals(DEFAULT_VALUE_OF_CURRENT_TIMESTAMP, column.defaultValue());
          break;
        case "datetime_col_3":
          Assertions.assertEquals(Literals.NULL, column.defaultValue());
          break;
        case "datetime_col_4":
          Assertions.assertEquals(
              Literals.timestampLiteral("1983-09-05T00:00"), column.defaultValue());
          break;
        case "date_col_1":
          Assertions.assertEquals(UnparsedExpression.of("curdate()"), column.defaultValue());
          break;
        case "date_col_2":
          Assertions.assertEquals(Literals.NULL, column.defaultValue());
          break;
        case "date_col_3":
          Assertions.assertEquals(
              UnparsedExpression.of("(curdate() + interval 1 year)"), column.defaultValue());
          break;
        case "date_col_4":
          Assertions.assertEquals(UnparsedExpression.of("curdate()"), column.defaultValue());
          break;
        case "date_col_5":
          Assertions.assertEquals(
              Literals.of("2024-04-01", Types.DateType.get()), column.defaultValue());
          break;
        case "timestamp_col_1":
          Assertions.assertEquals(
              Literals.timestampLiteral("2012-12-31T11:30:45"), column.defaultValue());
          break;
        case "timestamp_col_2":
          Assertions.assertEquals(
              Literals.timestampLiteral("1983-09-05T00:00:00"), column.defaultValue());
          break;
        case "timestamp_col_3":
          Assertions.assertEquals(DEFAULT_VALUE_OF_CURRENT_TIMESTAMP, column.defaultValue());
          break;
        case "decimal_6_2_col_1":
          Assertions.assertEquals(
              Literals.decimalLiteral(Decimal.of("1.2", 6, 2)), column.defaultValue());
          break;
        case "bit_col_1":
          Assertions.assertEquals(Literals.booleanLiteral(true), column.defaultValue());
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
  void testLoadHighPrecisionDecimalTable() {
    mysqlService.executeQuery(
        String.format(
            "CREATE TABLE %s.%s ("
                + "decimal_38 DECIMAL(38,30), "
                + "decimal_39 DECIMAL(39,30), "
                + "decimal_65 DECIMAL(65,30), "
                + "decimal_65_unsigned DECIMAL(65,30) UNSIGNED, "
                + "decimal_10_unsigned DECIMAL(10,2) UNSIGNED, "
                + "decimal_38_unsigned DECIMAL(38,30) UNSIGNED, "
                + "decimal_39_unsigned DECIMAL(39,30) UNSIGNED)",
            schemaName, tableName));

    Table loadedTable =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));
    Column[] columns = loadedTable.columns();
    Assertions.assertEquals(7, columns.length);
    Assertions.assertEquals(Types.DecimalType.of(38, 30), columns[0].dataType());
    Assertions.assertEquals(Types.ExternalType.of("decimal(39,30)"), columns[1].dataType());
    Assertions.assertEquals(Types.ExternalType.of("decimal(65,30)"), columns[2].dataType());
    Assertions.assertEquals(
        Types.ExternalType.of("decimal(65,30) unsigned"), columns[3].dataType());
    Assertions.assertEquals(Types.DecimalType.of(10, 2), columns[4].dataType());
    Assertions.assertEquals(Types.DecimalType.of(38, 30), columns[5].dataType());
    Assertions.assertEquals(
        Types.ExternalType.of("decimal(39,30) unsigned"), columns[6].dataType());
  }

  @Test
  void testCharacterMetadataRoundTrip() {
    mysqlService.executeQuery(
        String.format(
            "CREATE TABLE %s.%s ("
                + "utf8_col VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, "
                + "latin1_col CHAR(20) CHARACTER SET latin1 COLLATE latin1_bin, "
                + "text_col TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci, "
                + "inherited VARCHAR(40), "
                + "matching CHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci) "
                + "DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci",
            schemaName, tableName));

    TableCatalog tables = catalog.asTableCatalog();
    NameIdentifier tableIdent = NameIdentifier.of(schemaName, tableName);
    Table loadedTable = tables.loadTable(tableIdent);
    assertCharacterMetadata(loadedTable);

    tables.alterTable(
        tableIdent, TableChange.updateColumnComment(new String[] {"utf8_col"}, "updated"));
    assertCharacterMetadata(tables.loadTable(tableIdent));

    tables.alterTable(
        tableIdent, TableChange.renameColumn(new String[] {"latin1_col"}, "latin1_renamed"));
    assertCharacterMetadata(tables.loadTable(tableIdent));

    tables.alterTable(
        tableIdent, TableChange.updateColumnNullability(new String[] {"text_col"}, false));
    assertCharacterMetadata(tables.loadTable(tableIdent));

    tables.alterTable(
        tableIdent,
        TableChange.updateColumnType(new String[] {"utf8_col"}, Types.VarCharType.of(200)));
    loadedTable = tables.loadTable(tableIdent);
    Type varcharType = Types.VarCharType.of(200, "utf8mb4", "utf8mb4_bin");
    Assertions.assertEquals(varcharType, loadedTable.columns()[0].dataType());
    tables.alterTable(
        tableIdent,
        TableChange.updateColumnDefaultValue(
            new String[] {"utf8_col"}, Literals.of("default value", varcharType)));
    loadedTable = tables.loadTable(tableIdent);
    Assertions.assertEquals(varcharType, loadedTable.columns()[0].dataType());
    Assertions.assertEquals(
        Literals.of("default value", varcharType), loadedTable.columns()[0].defaultValue());
    tables.alterTable(
        tableIdent,
        TableChange.updateColumnType(
            new String[] {"utf8_col"}, Types.VarCharType.of(200, null, "utf8mb4_unicode_ci")));
    loadedTable = tables.loadTable(tableIdent);
    Assertions.assertEquals(
        Types.VarCharType.of(200, "utf8mb4", "utf8mb4_unicode_ci"),
        loadedTable.columns()[0].dataType());

    String copiedTableName = GravitinoITUtils.genRandomName("character_metadata_copy");
    NameIdentifier copiedTableIdent = NameIdentifier.of(schemaName, copiedTableName);
    tables.createTable(
        copiedTableIdent,
        loadedTable.columns(),
        null,
        ImmutableMap.of(
            "default-charset", loadedTable.properties().get("default-charset"),
            "default-collation", loadedTable.properties().get("default-collation")));
    Table copiedTable = tables.loadTable(copiedTableIdent);

    Assertions.assertEquals("utf8mb4", copiedTable.properties().get("default-charset"));
    Assertions.assertEquals(
        "utf8mb4_general_ci", copiedTable.properties().get("default-collation"));
    Assertions.assertArrayEquals(
        Arrays.stream(loadedTable.columns()).map(Column::dataType).toArray(Type[]::new),
        Arrays.stream(copiedTable.columns()).map(Column::dataType).toArray(Type[]::new));
  }

  private static void assertCharacterMetadata(Table table) {
    Assertions.assertEquals("utf8mb4", table.properties().get("default-charset"));
    Assertions.assertEquals("utf8mb4_general_ci", table.properties().get("default-collation"));
    Assertions.assertEquals(Types.VarCharType.of(40), table.columns()[3].dataType());
    Assertions.assertEquals(Types.FixedCharType.of(10), table.columns()[4].dataType());
    Assertions.assertEquals(
        Types.VarCharType.of(100, "utf8mb4", "utf8mb4_bin"), table.columns()[0].dataType());
    Assertions.assertEquals(
        Types.FixedCharType.of(20, "latin1", "latin1_bin"), table.columns()[1].dataType());
    Assertions.assertEquals(
        Types.StringType.of("utf8mb4", "utf8mb4_unicode_ci"), table.columns()[2].dataType());
  }

  @Test
  void testColumnTypeConverter() {
    // test convert from MySQL to Gravitino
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
            + "  time_col_0 time(0),\n"
            + "  time_col_1 time(1),\n"
            + "  time_col_3 time(3),\n"
            + "  time_col_6 time(6),\n"
            + "  timestamp_col timestamp,\n"
            + "  timestamp_col_0 timestamp(0) default current_timestamp,\n"
            + "  timestamp_col_1 timestamp(1) default current_timestamp(1),\n"
            + "  timestamp_col_3 timestamp(3) default '2012-12-31 11:30:45.123',\n"
            + "  timestamp_col_6 timestamp(6) default '2012-12-31 11:30:45.123456',\n"
            + "  datetime_col datetime,\n"
            + "  datetime_col_0 datetime(0),\n"
            + "  datetime_col_1 datetime(1),\n"
            + "  datetime_col_3 datetime(3),\n"
            + "  datetime_col_6 datetime(6),\n"
            + "  decimal_6_2_col decimal(6, 2),\n"
            + "  varchar20_col varchar(20),\n"
            + "  text_col text,\n"
            + "  binary_col binary,\n"
            + "  binary_col_16 binary(16),\n"
            + "  varbinary_col varbinary(100),\n"
            + "  enum_col enum('a','b','c'),\n"
            + "  set_col set('x','y','z'),\n"
            + "  blob_col blob,\n"
            + "  bit_col_8 bit(8),\n"
            + "  bit_col bit\n"
            + ");\n";

    mysqlService.executeQuery(sql);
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
        case "time_col_0":
          Assertions.assertEquals(Types.TimeType.of(0), column.dataType());
          break;
        case "time_col_1":
          Assertions.assertEquals(Types.TimeType.of(1), column.dataType());
          break;
        case "time_col_3":
          Assertions.assertEquals(Types.TimeType.of(3), column.dataType());
          break;
        case "time_col_6":
          Assertions.assertEquals(Types.TimeType.of(6), column.dataType());
          break;
        case "timestamp_col":
        case "timestamp_col_0":
          Assertions.assertEquals(Types.TimestampType.withTimeZone(0), column.dataType());
          break;
        case "timestamp_col_1":
          Assertions.assertEquals(Types.TimestampType.withTimeZone(1), column.dataType());
          break;
        case "timestamp_col_3":
          Assertions.assertEquals(Types.TimestampType.withTimeZone(3), column.dataType());
          break;
        case "timestamp_col_6":
          Assertions.assertEquals(Types.TimestampType.withTimeZone(6), column.dataType());
          break;
        case "datetime_col":
        case "datetime_col_0":
          Assertions.assertEquals(Types.TimestampType.withoutTimeZone(0), column.dataType());
          break;
        case "datetime_col_1":
          Assertions.assertEquals(Types.TimestampType.withoutTimeZone(1), column.dataType());
          break;
        case "datetime_col_3":
          Assertions.assertEquals(Types.TimestampType.withoutTimeZone(3), column.dataType());
          break;
        case "datetime_col_6":
          Assertions.assertEquals(Types.TimestampType.withoutTimeZone(6), column.dataType());
          break;
        case "decimal_6_2_col":
          Assertions.assertEquals(Types.DecimalType.of(6, 2), column.dataType());
          break;
        case "varchar20_col":
          Assertions.assertEquals(Types.VarCharType.of(20), column.dataType());
          break;
        case "text_col":
          Assertions.assertEquals(Types.StringType.get(), column.dataType());
          break;
        case "binary_col":
          Assertions.assertEquals(Types.ExternalType.of("binary(1)"), column.dataType());
          break;
        case "binary_col_16":
          Assertions.assertEquals(Types.ExternalType.of("binary(16)"), column.dataType());
          break;
        case "varbinary_col":
          Assertions.assertEquals(Types.ExternalType.of("varbinary(100)"), column.dataType());
          break;
        case "enum_col":
          Assertions.assertEquals(Types.ExternalType.of("enum('a','b','c')"), column.dataType());
          break;
        case "set_col":
          Assertions.assertEquals(Types.ExternalType.of("set('x','y','z')"), column.dataType());
          break;
        case "bit_col_8":
          Assertions.assertEquals(Types.ExternalType.of("bit(8)"), column.dataType());
          break;
        case "bit_col":
          Assertions.assertEquals(Types.BooleanType.get(), column.dataType());
          break;
        case "blob_col":
          Assertions.assertEquals(Types.ExternalType.of("BLOB"), column.dataType());
          break;
        default:
          Assertions.fail("Unexpected column name: " + column.name());
      }
    }
  }

  @Test
  void testAlterAndDropMysqlTable() {
    Column[] columns = createColumns();
    catalog
        .asTableCatalog()
        .createTable(
            NameIdentifier.of(schemaName, tableName), columns, table_comment, createProperties());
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

    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, alertTableName),
            TableChange.updateComment(table_comment + "_new"),
            TableChange.addColumn(new String[] {"col_4"}, Types.StringType.get()),
            TableChange.renameColumn(new String[] {MYSQL_COL_NAME2}, "col_2_new"),
            TableChange.updateColumnType(new String[] {MYSQL_COL_NAME1}, Types.IntegerType.get()));

    Table table = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, alertTableName));
    Assertions.assertEquals(alertTableName, table.name());

    Assertions.assertEquals(MYSQL_COL_NAME1, table.columns()[0].name());
    Assertions.assertEquals(Types.IntegerType.get(), table.columns()[0].dataType());

    Assertions.assertEquals("col_2_new", table.columns()[1].name());
    Assertions.assertEquals(Types.DateType.get(), table.columns()[1].dataType());
    Assertions.assertEquals("col_2_comment", table.columns()[1].comment());

    Assertions.assertEquals(MYSQL_COL_NAME3, table.columns()[2].name());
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

    Column col1 = Column.of("name", Types.StringType.get(), "comment");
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
            new SortOrder[0]);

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
  void testClearColumnComments() {
    Column col1 = Column.of("col_with_comment1", Types.IntegerType.get(), "original comment 1");
    Column col2 = Column.of("col_with_comment2", Types.StringType.get(), "original comment 2");
    Column col3 = Column.of("col_with_comment3", Types.DateType.get(), "original comment 3");
    Column[] columns = new Column[] {col1, col2, col3};
    NameIdentifier tableIdentifier =
        NameIdentifier.of(schemaName, GravitinoITUtils.genRandomName("test_clear_comments"));
    catalog.asTableCatalog().createTable(tableIdentifier, columns, "test table", ImmutableMap.of());
    Table table = catalog.asTableCatalog().loadTable(tableIdentifier);
    Assertions.assertEquals("original comment 1", table.columns()[0].comment());
    Assertions.assertEquals("original comment 2", table.columns()[1].comment());
    Assertions.assertEquals("original comment 3", table.columns()[2].comment());
    catalog
        .asTableCatalog()
        .alterTable(
            tableIdentifier,
            TableChange.updateColumnComment(new String[] {"col_with_comment1"}, null));
    catalog
        .asTableCatalog()
        .alterTable(
            tableIdentifier,
            TableChange.updateColumnComment(new String[] {"col_with_comment2"}, ""));
    table = catalog.asTableCatalog().loadTable(tableIdentifier);
    Assertions.assertTrue(
        table.columns()[0].comment() == null || table.columns()[0].comment().isEmpty(),
        "Comment should be null or empty after clearing with null");
    Assertions.assertTrue(
        table.columns()[1].comment() == null || table.columns()[1].comment().isEmpty(),
        "Comment should be null or empty after clearing with empty string");
    Assertions.assertEquals(
        "original comment 3", table.columns()[2].comment(), "Unchanged comment should remain");
    catalog.asTableCatalog().dropTable(tableIdentifier);
  }

  @Test
  void testClearColumnComment() {
    Column[] columns = createColumns();
    TableCatalog tableCatalog = catalog.asTableCatalog();
    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);

    tableCatalog.createTable(tableIdentifier, columns, table_comment, createProperties());
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.updateColumnComment(new String[] {MYSQL_COL_NAME1}, "updated_comment"));

    Table table = tableCatalog.loadTable(tableIdentifier);
    Assertions.assertEquals("updated_comment", table.columns()[0].comment());

    tableCatalog.alterTable(
        tableIdentifier, TableChange.updateColumnComment(new String[] {MYSQL_COL_NAME1}, ""));
    table = tableCatalog.loadTable(tableIdentifier);
    Assertions.assertTrue(StringUtils.isBlank(table.columns()[0].comment()));
  }

  @Test
  void testUpdateColumnDefaultValue() {
    Column[] columns = createColumnsWithDefaultValue();
    Table table =
        catalog
            .asTableCatalog()
            .createTable(
                NameIdentifier.of(schemaName, tableName), columns, null, ImmutableMap.of());

    Assertions.assertEquals(AuthConstants.ANONYMOUS_USER, table.auditInfo().creator());
    Assertions.assertNull(table.auditInfo().lastModifier());
    catalog
        .asTableCatalog()
        .alterTable(
            NameIdentifier.of(schemaName, tableName),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[0].name()}, Literals.of("1.2345", Types.FloatType.get())),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[1].name()}, DEFAULT_VALUE_OF_CURRENT_TIMESTAMP),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[2].name()}, Literals.of("hello", Types.VarCharType.of(255))),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[3].name()}, Literals.of("2000", Types.IntegerType.get())),
            TableChange.updateColumnDefaultValue(
                new String[] {columns[4].name()}, Literals.of("2.34", Types.DecimalType.of(3, 2))));

    table = catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    Assertions.assertEquals(
        Literals.of("1.2345", Types.FloatType.get()), table.columns()[0].defaultValue());
    Assertions.assertEquals(
        FunctionExpression.of("current_timestamp"), table.columns()[1].defaultValue());
    Assertions.assertEquals(
        Literals.of("hello", Types.VarCharType.of(255)), table.columns()[2].defaultValue());
    Assertions.assertEquals(
        Literals.of("2000", Types.IntegerType.get()), table.columns()[3].defaultValue());
    Assertions.assertEquals(
        Literals.of("2.34", Types.DecimalType.of(3, 2)), table.columns()[4].defaultValue());
  }

  @Test
  void testDropMySQLDatabase() {
    String schemaName = GravitinoITUtils.genRandomName("mysql_schema").toLowerCase();
    String tableName = GravitinoITUtils.genRandomName("mysql_table").toLowerCase();

    catalog
        .asSchemas()
        .createSchema(schemaName, null, ImmutableMap.<String, String>builder().build());

    catalog
        .asTableCatalog()
        .createTable(
            NameIdentifier.of(schemaName, tableName),
            createColumns(),
            "Created by Gravitino client",
            ImmutableMap.<String, String>builder().build());

    // Try to drop a database, and cascade equals to false, it should not be
    // allowed.
    Throwable excep =
        Assertions.assertThrows(
            RuntimeException.class, () -> catalog.asSchemas().dropSchema(schemaName, false));
    Assertions.assertTrue(excep.getMessage().contains("the value of cascade should be true."));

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

    // test drop inconsistent database
    catalog
        .asSchemas()
        .createSchema(schemaName, null, ImmutableMap.<String, String>builder().build());
    catalog
        .asTableCatalog()
        .createTable(
            NameIdentifier.of(schemaName, tableName),
            createColumns(),
            "Created by Gravitino client",
            ImmutableMap.<String, String>builder().build());
    // drop the table externally
    mysqlService.executeQuery("DROP TABLE " + schemaName + "." + tableName);

    // drop the schema without cascade
    Assertions.assertTrue(catalog.asSchemas().dropSchema(schemaName, false));
  }

  @Test
  void testCreateTableIndex() {
    Column col1 = Column.of("col_1", Types.LongType.get(), "id", false, false, null);
    Column col2 = Column.of("col_2", Types.ByteType.get(), "yes", false, false, null);
    Column col3 = Column.of("col_3", Types.DateType.get(), "comment", false, false, null);
    Column col4 = Column.of("col_4", Types.VarCharType.of(255), "code", false, false, null);
    Column col5 = Column.of("col_5", Types.VarCharType.of(255), "config", false, false, null);
    Column[] newColumns = new Column[] {col1, col2, col3, col4, col5};

    Index[] indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_1"}, {"col_2"}}),
          Indexes.unique("u1_key", new String[][] {{"col_2"}, {"col_3"}}),
          Indexes.unique("u2_key", new String[][] {{"col_3"}, {"col_4"}}),
          Indexes.unique("u3_key", new String[][] {{"col_5"}, {"col_4"}}),
          Indexes.unique("u4_key", new String[][] {{"col_2"}, {"col_3"}, {"col_4"}}),
          Indexes.unique("u5_key", new String[][] {{"col_3"}, {"col_2"}, {"col_4"}}),
          Indexes.unique(
              "u6_key", new String[][] {{"col_3"}, {"col_4"}, {"col_1"}, {"col_2"}}, Map.of()),
        };

    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);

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
            new SortOrder[0],
            indexes);
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(newColumns),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        createdTable);
    Table table = tableCatalog.loadTable(tableIdentifier);
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(newColumns),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);

    NameIdentifier id = NameIdentifier.of(schemaName, "test_failed");
    Index[] indexes2 =
        new Index[] {Indexes.createMysqlPrimaryKey(new String[][] {{"col_1", "col_2"}})};
    SortOrder[] sortOrder = new SortOrder[0];
    IllegalArgumentException illegalArgumentException =
        assertThrows(
            IllegalArgumentException.class,
            () -> {
              tableCatalog.createTable(
                  id,
                  newColumns,
                  table_comment,
                  properties,
                  Transforms.EMPTY_TRANSFORM,
                  Distributions.NONE,
                  sortOrder,
                  indexes2);
            });
    Assertions.assertTrue(
        StringUtils.contains(
            illegalArgumentException.getMessage(),
            "Index does not support complex fields in this Catalog"));

    Index[] indexes3 = new Index[] {Indexes.unique("u1_key", new String[][] {{"col_2", "col_3"}})};
    illegalArgumentException =
        assertThrows(
            IllegalArgumentException.class,
            () -> {
              tableCatalog.createTable(
                  id,
                  newColumns,
                  table_comment,
                  properties,
                  Transforms.EMPTY_TRANSFORM,
                  Distributions.NONE,
                  sortOrder,
                  indexes3);
            });
    Assertions.assertTrue(
        StringUtils.contains(
            illegalArgumentException.getMessage(),
            "Index does not support complex fields in this Catalog"));

    NameIdentifier tableIdent = NameIdentifier.of(schemaName, "test_null_key");
    tableCatalog.createTable(
        tableIdent,
        newColumns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        new SortOrder[0],
        new Index[] {
          Indexes.of(
              Index.IndexType.UNIQUE_KEY, null, new String[][] {{"col_1"}, {"col_3"}, {"col_4"}}),
          Indexes.of(Index.IndexType.UNIQUE_KEY, null, new String[][] {{"col_4"}}),
        });
    table = tableCatalog.loadTable(tableIdent);

    Assertions.assertEquals(2, table.index().length);
    Assertions.assertNotNull(table.index()[0].name());
    Assertions.assertNotNull(table.index()[1].name());

    NameIdentifier nullableTableIdent = NameIdentifier.of(schemaName, "test_nullable");
    Column nullWithAutoIncrementCol =
        Column.of("col_6", Types.LongType.get(), "id", true, true, null);

    Exception uniqueKeyNotExistException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                tableCatalog.createTable(
                    nullableTableIdent,
                    new Column[] {nullWithAutoIncrementCol},
                    table_comment,
                    properties,
                    Transforms.EMPTY_TRANSFORM,
                    Distributions.NONE,
                    new SortOrder[0],
                    new Index[] {
                      Indexes.of(
                          Index.IndexType.UNIQUE_KEY,
                          "u_key",
                          new String[][] {{"col_7"}, {"col_6"}}),
                    }));
    Assertions.assertTrue(
        uniqueKeyNotExistException
            .getMessage()
            .contains("Column col_7 in the unique index u_key does not exist in the table"));

    Exception uniqueKeyNotNullException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                tableCatalog.createTable(
                    nullableTableIdent,
                    new Column[] {nullWithAutoIncrementCol},
                    table_comment,
                    properties,
                    Transforms.EMPTY_TRANSFORM,
                    Distributions.NONE,
                    new SortOrder[0],
                    new Index[] {
                      Indexes.of(Index.IndexType.UNIQUE_KEY, "u_key", new String[][] {{"col_6"}}),
                    }));
    Assertions.assertTrue(
        uniqueKeyNotNullException
            .getMessage()
            .contains(
                "Auto increment column col_6 in the unique index u_key must be a not null column"));

    Column nullWithoutAutoIncrementCol =
        Column.of("col_7", Types.LongType.get(), "id", true, false, null);
    tableCatalog.createTable(
        nullableTableIdent,
        new Column[] {nullWithoutAutoIncrementCol},
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        new SortOrder[0],
        new Index[] {
          Indexes.of(Index.IndexType.UNIQUE_KEY, "u_key", new String[][] {{"col_7"}}),
        });
    table = tableCatalog.loadTable(nullableTableIdent);

    Assertions.assertEquals(1, table.index().length);
    Assertions.assertNotNull(table.index()[0].name());

    Exception primaryKeyNotExistexception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                tableCatalog.createTable(
                    nullableTableIdent,
                    new Column[] {nullWithoutAutoIncrementCol},
                    table_comment,
                    properties,
                    Transforms.EMPTY_TRANSFORM,
                    Distributions.NONE,
                    new SortOrder[0],
                    new Index[] {
                      Indexes.createMysqlPrimaryKey(new String[][] {{"col_8"}}),
                    }));
    Assertions.assertTrue(
        primaryKeyNotExistexception
            .getMessage()
            .contains("Column col_8 in the primary key does not exist in the table"));

    Exception primaryKeyNotNullException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                tableCatalog.createTable(
                    nullableTableIdent,
                    new Column[] {nullWithoutAutoIncrementCol},
                    table_comment,
                    properties,
                    Transforms.EMPTY_TRANSFORM,
                    Distributions.NONE,
                    new SortOrder[0],
                    new Index[] {
                      Indexes.createMysqlPrimaryKey(new String[][] {{"col_7"}}),
                    }));
    Assertions.assertTrue(
        primaryKeyNotNullException
            .getMessage()
            .contains("Column col_7 in the primary key must be a not null column"));
  }

  @Test
  public void testAutoIncrement() {
    Column col1 = Column.of("col_1", Types.LongType.get(), "id", false, true, null);
    Column col2 = Column.of("col_2", Types.ByteType.get(), "yes", false, false, null);
    Column col3 = Column.of("col_3", Types.DateType.get(), "comment", false, false, null);
    Column col4 = Column.of("col_4", Types.VarCharType.of(255), "code", false, false, null);
    Column col5 = Column.of("col_5", Types.VarCharType.of(255), "config", false, false, null);
    Column[] newColumns = new Column[] {col1, col2, col3, col4, col5};

    Index[] indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_1"}, {"col_2"}}),
          Indexes.unique("u1_key", new String[][] {{"col_2"}, {"col_3"}})
        };

    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, tableName);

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
            new SortOrder[0],
            indexes);
    // Test create auto increment key success.
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(newColumns),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        createdTable);
    Table table = tableCatalog.loadTable(tableIdentifier);
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(newColumns),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);

    // Test alter table. auto increment exist.
    // UpdateColumnType
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.updateColumnType(new String[] {"col_1"}, Types.IntegerType.get()));
    table = tableCatalog.loadTable(tableIdentifier);
    Column[] alterColumns =
        new Column[] {
          Column.of("col_1", Types.IntegerType.get(), "id", false, true, null),
          col2,
          col3,
          col4,
          col5
        };
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(alterColumns),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);

    // UpdateColumnComment
    tableCatalog.alterTable(
        tableIdentifier, TableChange.updateColumnComment(new String[] {"col_1"}, "new_id_comment"));
    table = tableCatalog.loadTable(tableIdentifier);
    alterColumns =
        new Column[] {
          Column.of("col_1", Types.IntegerType.get(), "new_id_comment", false, true, null),
          col2,
          col3,
          col4,
          col5
        };
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(alterColumns),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);

    // RenameColumn
    tableCatalog.alterTable(
        tableIdentifier, TableChange.renameColumn(new String[] {"col_1"}, "col_1_1"));
    table = tableCatalog.loadTable(tableIdentifier);
    alterColumns =
        new Column[] {
          Column.of("col_1_1", Types.IntegerType.get(), "new_id_comment", false, true, null),
          col2,
          col3,
          col4,
          col5
        };
    indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_1_1"}, {"col_2"}}),
          Indexes.unique("u1_key", new String[][] {{"col_2"}, {"col_3"}})
        };
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(alterColumns),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);

    tableCatalog.dropTable(tableIdentifier);

    // Test create auto increment fail(No index)
    RuntimeException runtimeException =
        assertThrows(
            RuntimeException.class,
            () ->
                tableCatalog.createTable(
                    tableIdentifier,
                    newColumns,
                    table_comment,
                    properties,
                    Transforms.EMPTY_TRANSFORM,
                    Distributions.NONE,
                    new SortOrder[0],
                    Indexes.EMPTY_INDEXES));
    Assertions.assertTrue(
        StringUtils.contains(
            runtimeException.getMessage(),
            "Incorrect table definition; there can be only one auto column and it must be defined as a key"));

    // Test create auto increment fail(Many index col)
    ColumnImpl column = Column.of("col_6", Types.LongType.get(), "id2", false, true, null);
    SortOrder[] sortOrder = new SortOrder[0];
    Index[] index2 =
        new Index[] {Indexes.createMysqlPrimaryKey(new String[][] {{"col_1"}, {"col_6"}})};

    runtimeException =
        assertThrows(
            RuntimeException.class,
            () ->
                tableCatalog.createTable(
                    tableIdentifier,
                    new Column[] {col1, col2, col3, col4, col5, column},
                    table_comment,
                    properties,
                    Transforms.EMPTY_TRANSFORM,
                    Distributions.NONE,
                    sortOrder,
                    index2));
    Assertions.assertTrue(
        StringUtils.contains(
            runtimeException.getMessage(),
            "Only one column can be auto-incremented. There are multiple auto-increment columns in your table: [col_1,col_6]"));
  }

  @Test
  public void testSchemaComment() {
    final String testSchemaName = "test";
    RuntimeException exception =
        Assertions.assertThrowsExactly(
            UnsupportedOperationException.class,
            () -> catalog.asSchemas().createSchema(testSchemaName, "comment", null));
    Assertions.assertTrue(
        exception
            .getMessage()
            .contains("Schema " + testSchemaName + ": catalog does not support schema comments"));

    // test null comment
    String testSchemaName2 = "test2";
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
    Column col4 = Column.of("status", Types.VarCharType.of(255), "code", false, false, null);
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
                new SortOrder[0],
                Indexes.EMPTY_INDEXES));

    Assertions.assertDoesNotThrow(() -> tableCatalog.loadTable(tableIdentifier));

    Assertions.assertDoesNotThrow(
        () ->
            tableCatalog.alterTable(
                tableIdentifier,
                new TableChange[] {
                  TableChange.addColumn(
                      new String[] {"int"},
                      Types.StringType.get(),
                      TableChange.ColumnPosition.after("status")),
                  TableChange.deleteColumn(new String[] {"create"}, true),
                  TableChange.renameColumn(new String[] {"delete"}, "varchar")
                }));

    Assertions.assertDoesNotThrow(() -> tableCatalog.dropTable(tableIdentifier));
  }

  @Test
  void testMySQLSpecialTableName() {
    // Test create many indexes with name success.
    Map<String, String> properties = createProperties();
    TableCatalog tableCatalog = catalog.asTableCatalog();

    String t1_name = "t112";
    Column t1_col = Column.of(t1_name, Types.LongType.get(), "id", false, false, null);
    Column[] columns = {t1_col};

    Index[] t1_indexes = {Indexes.unique("u1_key", new String[][] {{t1_name}})};

    NameIdentifier tableIdentifier = NameIdentifier.of(schemaName, t1_name);
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        new SortOrder[0],
        t1_indexes);

    String t2_name = "t212";
    Column t2_col = Column.of(t2_name, Types.LongType.get(), "id", false, false, null);
    Index[] t2_indexes = {Indexes.unique("u2_key", new String[][] {{t2_name}})};
    columns = new Column[] {t2_col};
    tableIdentifier = NameIdentifier.of(schemaName, t2_name);
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        new SortOrder[0],
        t2_indexes);

    String t3_name = "t_12";
    Column t3_col = Column.of(t3_name, Types.LongType.get(), "id", false, false, null);
    Index[] t3_indexes = {Indexes.unique("u3_key", new String[][] {{t3_name}})};
    columns = new Column[] {t3_col};
    tableIdentifier = NameIdentifier.of(schemaName, t3_name);
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        new SortOrder[0],
        t3_indexes);

    String t4_name = "_1__";
    Column t4_col = Column.of(t4_name, Types.LongType.get(), "id", false, false, null);
    Index[] t4_indexes = {Indexes.unique("u4_key", new String[][] {{t4_name}})};
    columns = new Column[] {t4_col};
    tableIdentifier = NameIdentifier.of(schemaName, t4_name);
    tableCatalog.createTable(
        tableIdentifier,
        columns,
        table_comment,
        properties,
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        new SortOrder[0],
        t4_indexes);

    Table t1 = tableCatalog.loadTable(NameIdentifier.of(schemaName, t1_name));
    Arrays.stream(t1.columns()).anyMatch(c -> Objects.equals(c.name(), "t112"));
    ITUtils.assertionsTableInfo(
        t1_name,
        table_comment,
        Arrays.asList(t1_col),
        properties,
        t1_indexes,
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
  void testMySqlIllegalTableName() {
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
  void testMySQLTableNameCaseSensitive() {
    Column col1 = Column.of("col_1", Types.LongType.get(), "id", false, false, null);
    Column col2 = Column.of("col_2", Types.ByteType.get(), "yes", false, false, null);
    Column col3 = Column.of("col_3", Types.DateType.get(), "comment", false, false, null);
    Column col4 = Column.of("col_4", Types.VarCharType.of(255), "code", false, false, null);
    Column col5 = Column.of("col_5", Types.VarCharType.of(255), "config", false, false, null);
    Column[] newColumns = new Column[] {col1, col2, col3, col4, col5};

    Index[] indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_1"}, {"col_2"}}),
          Indexes.unique("u1_key", new String[][] {{"col_2"}, {"col_3"}})
        };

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
            new SortOrder[0],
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
                    new SortOrder[0],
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
    // test operate illegal schema name from MySQL
    String testSchemaName = "//";
    String sql = String.format("CREATE DATABASE `%s`", testSchemaName);
    mysqlService.executeQuery(sql);

    try {
      Schema schema = catalog.asSchemas().loadSchema(testSchemaName);
      Assertions.assertEquals(testSchemaName, schema.name());

      String[] schemaIdents = catalog.asSchemas().listSchemas();
      Assertions.assertTrue(Arrays.asList(schemaIdents).contains(testSchemaName));

      SchemaAlreadyExistsException exception =
          Assertions.assertThrows(
              SchemaAlreadyExistsException.class,
              () -> catalog.asSchemas().createSchema(testSchemaName, null, Collections.emptyMap()));
      // The registration preflight may reject this before MySQL executes CREATE DATABASE.
      Assertions.assertTrue(
          exception.getMessage().contains(testSchemaName), exception.getMessage());

      Assertions.assertTrue(catalog.asSchemas().dropSchema(testSchemaName, false));
      Assertions.assertFalse(catalog.asSchemas().schemaExists(testSchemaName));

      // test operate illegal table name from MySQL
      mysqlService.executeQuery(sql);
      String testTableName = "//";
      sql = String.format("CREATE TABLE `%s`.`%s` (id int)", testSchemaName, testTableName);
      mysqlService.executeQuery(sql);
      NameIdentifier tableIdent = NameIdentifier.of(testSchemaName, testTableName);

      Table table = catalog.asTableCatalog().loadTable(tableIdent);
      Assertions.assertEquals(testTableName, table.name());

      NameIdentifier[] tableIdents =
          catalog.asTableCatalog().listTables(Namespace.of(testSchemaName));
      Assertions.assertTrue(
          Arrays.stream(tableIdents).anyMatch(t -> t.name().equals(testTableName)));

      Assertions.assertTrue(catalog.asTableCatalog().dropTable(tableIdent));
      Assertions.assertFalse(catalog.asTableCatalog().tableExists(tableIdent));
      Assertions.assertThrows(
          UnsupportedOperationException.class,
          () -> {
            catalog.asTableCatalog().purgeTable(tableIdent);
          });
    } finally {
      // This name is shared by the inherited MySQL suites. Clean both source and registration
      // even when an assertion fails, so later suites do not inherit a non-empty catalog.
      catalog.asSchemas().dropSchema(testSchemaName, true);
    }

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
  void testListSchemaWithDotInMysqlUnderlyingDatabaseName() {
    String schemaWithDot = GravitinoITUtils.genRandomName("db") + ".nested";
    String sql = String.format("CREATE DATABASE `%s`", schemaWithDot);
    mysqlService.executeQuery(sql);

    String[] schemas = catalog.asSchemas().listSchemas();
    Assertions.assertTrue(
        Arrays.asList(schemas).contains(schemaWithDot),
        "Schema with dot in MySQL should be listed as logical schema name");
  }

  @Test
  void testMySQLSchemaNameCaseSensitive() {
    Column col1 = Column.of("col_1", Types.LongType.get(), "id", false, false, null);
    Column col2 = Column.of("col_2", Types.VarCharType.of(255), "code", false, false, null);
    Column col3 = Column.of("col_3", Types.VarCharType.of(255), "config", false, false, null);
    Column[] newColumns = new Column[] {col1, col2, col3};

    Index[] indexes = new Index[] {Indexes.unique("u1_key", new String[][] {{"col_2"}, {"col_3"}})};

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
          new SortOrder[0],
          indexes);
      tableCatalog.createTable(
          NameIdentifier.of(schema, GravitinoITUtils.genRandomName("test2")),
          newColumns,
          table_comment,
          properties,
          Transforms.EMPTY_TRANSFORM,
          Distributions.NONE,
          new SortOrder[0],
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
  void testParsedBitTypeConverter() {
    String tableName = GravitinoITUtils.genRandomName("test_unparsed_type");
    mysqlService.executeQuery(
        String.format("CREATE TABLE %s.%s (bit_col bit);", schemaName, tableName));
    Table loadedTable =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));
    Assertions.assertEquals(Types.BooleanType.get(), loadedTable.columns()[0].dataType());
  }

  @Test
  void testOperationTableIndex() {
    String tableName = GravitinoITUtils.genRandomName("test_add_index");
    Column col1 = Column.of("col_1", Types.LongType.get(), "id", false, false, null);
    Column col2 = Column.of("col_2", Types.VarCharType.of(255), "code", false, false, null);
    Column col3 = Column.of("col_3", Types.VarCharType.of(255), "config", false, false, null);
    Column[] newColumns = new Column[] {col1, col2, col3};
    TableCatalog tableCatalog = catalog.asTableCatalog();
    tableCatalog.createTable(
        NameIdentifier.of(schemaName, tableName),
        newColumns,
        table_comment,
        createProperties(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        new SortOrder[0],
        Indexes.EMPTY_INDEXES);

    // add index test.
    tableCatalog.alterTable(
        NameIdentifier.of(schemaName, tableName),
        TableChange.addIndex(
            Index.IndexType.UNIQUE_KEY, "u1_key", new String[][] {{"col_2"}, {"col_3"}}),
        TableChange.addIndex(
            Index.IndexType.PRIMARY_KEY,
            Indexes.DEFAULT_PRIMARY_KEY_NAME,
            new String[][] {{"col_1"}}));

    Table table = tableCatalog.loadTable(NameIdentifier.of(schemaName, tableName));
    Index[] indexes =
        new Index[] {
          Indexes.unique("u1_key", new String[][] {{"col_2"}, {"col_3"}}),
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_1"}})
        };
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(newColumns),
        createProperties(),
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);

    // delete index and add new column and index.
    tableCatalog.alterTable(
        NameIdentifier.of(schemaName, tableName),
        TableChange.deleteIndex("u1_key", false),
        TableChange.addColumn(
            new String[] {"col_4"},
            Types.VarCharType.of(255),
            TableChange.ColumnPosition.defaultPos()),
        TableChange.addIndex(Index.IndexType.UNIQUE_KEY, "u2_key", new String[][] {{"col_4"}}));

    indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_1"}}),
          Indexes.unique("u2_key", new String[][] {{"col_4"}})
        };
    table = tableCatalog.loadTable(NameIdentifier.of(schemaName, tableName));
    Column col4 = Column.of("col_4", Types.VarCharType.of(255), null, true, false, null);
    newColumns = new Column[] {col1, col2, col3, col4};
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(newColumns),
        createProperties(),
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);

    // Add a previously existing index
    tableCatalog.alterTable(
        NameIdentifier.of(schemaName, tableName),
        TableChange.addIndex(
            Index.IndexType.UNIQUE_KEY, "u1_key", new String[][] {{"col_2"}, {"col_3"}}),
        TableChange.addIndex(
            Index.IndexType.UNIQUE_KEY, "u3_key", new String[][] {{"col_1"}, {"col_4"}}));

    indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_1"}}),
          Indexes.unique("u2_key", new String[][] {{"col_4"}}),
          Indexes.unique("u1_key", new String[][] {{"col_2"}, {"col_3"}}),
          Indexes.unique("u3_key", new String[][] {{"col_1"}, {"col_4"}})
        };
    table = tableCatalog.loadTable(NameIdentifier.of(schemaName, tableName));
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(newColumns),
        createProperties(),
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);
  }

  @Test
  void testAddColumnAutoIncrement() {
    Column col1 = Column.of("col_1", Types.LongType.get(), "uid", false, false, null);
    Column col2 = Column.of("col_2", Types.ByteType.get(), "yes", false, false, null);
    Column col3 = Column.of("col_3", Types.DateType.get(), "comment", false, false, null);
    Column col4 = Column.of("col_4", Types.VarCharType.of(255), "code", false, false, null);
    Column col5 = Column.of("col_5", Types.VarCharType.of(255), "config", false, false, null);
    String tableName = "auto_increment_table";
    Column[] newColumns = new Column[] {col1, col2, col3, col4, col5};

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
        new SortOrder[0],
        Indexes.EMPTY_INDEXES);

    // Test add auto increment ,but not insert index. will fail.
    RuntimeException runtimeException =
        assertThrows(
            RuntimeException.class,
            () ->
                tableCatalog.alterTable(
                    tableIdentifier,
                    TableChange.addColumn(
                        new String[] {"col_6"},
                        Types.LongType.get(),
                        "id",
                        TableChange.ColumnPosition.defaultPos(),
                        false,
                        true)));
    Assertions.assertTrue(
        StringUtils.contains(
            runtimeException.getMessage(),
            "Incorrect table definition; there can be only one auto column and it must be defined as a key"));

    // Test add auto increment success.
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.addColumn(
            new String[] {"col_6"},
            Types.LongType.get(),
            "id",
            TableChange.ColumnPosition.defaultPos(),
            false,
            true),
        TableChange.addIndex(
            Index.IndexType.PRIMARY_KEY,
            Indexes.DEFAULT_PRIMARY_KEY_NAME,
            new String[][] {{"col_6"}}));

    Table table = tableCatalog.loadTable(tableIdentifier);

    Column col6 = Column.of("col_6", Types.LongType.get(), "id", false, true, null);
    Index[] indices = new Index[] {Indexes.createMysqlPrimaryKey(new String[][] {{"col_6"}})};
    newColumns = new Column[] {col1, col2, col3, col4, col5, col6};
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(newColumns),
        properties,
        indices,
        Transforms.EMPTY_TRANSFORM,
        table);

    // Test the auto-increment property of modified fields
    tableCatalog.alterTable(
        tableIdentifier, TableChange.updateColumnAutoIncrement(new String[] {"col_6"}, false));
    table = tableCatalog.loadTable(tableIdentifier);
    col6 = Column.of("col_6", Types.LongType.get(), "id", false, false, null);
    indices = new Index[] {Indexes.createMysqlPrimaryKey(new String[][] {{"col_6"}})};
    newColumns = new Column[] {col1, col2, col3, col4, col5, col6};
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(newColumns),
        properties,
        indices,
        Transforms.EMPTY_TRANSFORM,
        table);

    // Add the auto-increment attribute to the field
    tableCatalog.alterTable(
        tableIdentifier, TableChange.updateColumnAutoIncrement(new String[] {"col_6"}, true));
    table = tableCatalog.loadTable(tableIdentifier);
    col6 = Column.of("col_6", Types.LongType.get(), "id", false, true, null);
    indices = new Index[] {Indexes.createMysqlPrimaryKey(new String[][] {{"col_6"}})};
    newColumns = new Column[] {col1, col2, col3, col4, col5, col6};
    ITUtils.assertionsTableInfo(
        tableName,
        table_comment,
        Arrays.asList(newColumns),
        properties,
        indices,
        Transforms.EMPTY_TRANSFORM,
        table);
  }

  @Test
  void testAddColumnDefaultValue() {
    Column col1 = Column.of("col_1", Types.LongType.get(), "uid", true, false, null);
    Column col2 = Column.of("col_2", Types.ByteType.get(), "yes", true, false, null);
    Column col3 = Column.of("col_3", Types.VarCharType.of(255), "comment", true, false, null);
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
        new SortOrder[0],
        Indexes.EMPTY_INDEXES);

    Column col4 =
        Column.of("col_4", Types.LongType.get(), "col4", false, false, Literals.longLiteral(1000L));
    tableCatalog.alterTable(
        tableIdentifier,
        TableChange.addColumn(
            new String[] {col4.name()},
            col4.dataType(),
            col4.comment(),
            TableChange.ColumnPosition.defaultPos(),
            col4.nullable(),
            col4.autoIncrement(),
            col4.defaultValue()));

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
  public void testMySqlIntegerTypes() {
    Column col1 = Column.of("col_1", Types.ByteType.get(), "byte type", true, false, null);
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
        new SortOrder[0],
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
    String testCatalogName = GravitinoITUtils.genRandomName("mysql_it_catalog");

    catalogProperties.put(
        JdbcConfig.JDBC_URL.getKey(),
        StringUtils.substring(
                MYSQL_CONTAINER.getJdbcUrl(TEST_DB_NAME),
                0,
                MYSQL_CONTAINER.getJdbcUrl(TEST_DB_NAME).lastIndexOf("/"))
            + "?useSSL=false&allowPublicKeyRetrieval=true");
    catalogProperties.put(
        JdbcConfig.JDBC_DRIVER.getKey(), MYSQL_CONTAINER.getDriverClassName(TEST_DB_NAME));
    catalogProperties.put(JdbcConfig.USERNAME.getKey(), MYSQL_CONTAINER.getUsername());

    String password = MYSQL_CONTAINER.getPassword();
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
    metalake.alterCatalog(
        testCatalogName, CatalogChange.setProperty(JdbcConfig.PASSWORD.getKey(), password));

    Assertions.assertDoesNotThrow(() -> loadCatalog.asSchemas().createSchema("test", "", null));

    loadCatalog.asSchemas().dropSchema("test", true);
    metalake.dropCatalog(testCatalogName, true);
  }

  @Test
  void testTimeTypePrecision() {
    // Test different time type precisions
    String tableName = GravitinoITUtils.genRandomName("test_time_precision");
    String fullTableName = schemaName + "." + tableName;
    String sql =
        "CREATE TABLE "
            + fullTableName
            + " (\n"
            + "  time_no_precision time,\n"
            + "  time_precision_0 time(0),\n"
            + "  time_precision_1 time(1),\n"
            + "  time_precision_3 time(3),\n"
            + "  time_precision_6 time(6),\n"
            + "  datetime_no_precision datetime,\n"
            + "  datetime_precision_0 datetime(0),\n"
            + "  datetime_precision_1 datetime(1),\n"
            + "  datetime_precision_3 datetime(3),\n"
            + "  datetime_precision_6 datetime(6),\n"
            + "  timestamp_no_precision timestamp,\n"
            + "  timestamp_precision_0 timestamp(0) default current_timestamp,\n"
            + "  timestamp_precision_1 timestamp(1) default current_timestamp(1),\n"
            + "  timestamp_precision_3 timestamp(3) default '2012-12-31 11:30:45.123',\n"
            + "  timestamp_precision_6 timestamp(6) default '2012-12-31 11:30:45.123456'\n"
            + ");\n";

    mysqlService.executeQuery(sql);
    Table loadedTable =
        catalog.asTableCatalog().loadTable(NameIdentifier.of(schemaName, tableName));

    // Verify time type precisions
    for (Column column : loadedTable.columns()) {
      switch (column.name()) {
        case "time_no_precision":
        case "time_precision_0":
          Assertions.assertEquals(Types.TimeType.of(0), column.dataType());
          break;
        case "time_precision_1":
          Assertions.assertEquals(Types.TimeType.of(1), column.dataType());
          break;
        case "time_precision_3":
          Assertions.assertEquals(Types.TimeType.of(3), column.dataType());
          break;
        case "time_precision_6":
          Assertions.assertEquals(Types.TimeType.of(6), column.dataType());
          break;
        case "datetime_no_precision":
        case "datetime_precision_0":
          Assertions.assertEquals(Types.TimestampType.withoutTimeZone(0), column.dataType());
          break;
        case "datetime_precision_1":
          Assertions.assertEquals(Types.TimestampType.withoutTimeZone(1), column.dataType());
          break;
        case "datetime_precision_3":
          Assertions.assertEquals(Types.TimestampType.withoutTimeZone(3), column.dataType());
          break;
        case "datetime_precision_6":
          Assertions.assertEquals(Types.TimestampType.withoutTimeZone(6), column.dataType());
          break;
        case "timestamp_no_precision":
        case "timestamp_precision_0":
          Assertions.assertEquals(Types.TimestampType.withTimeZone(0), column.dataType());
          break;
        case "timestamp_precision_1":
          Assertions.assertEquals(Types.TimestampType.withTimeZone(1), column.dataType());
          break;
        case "timestamp_precision_3":
          Assertions.assertEquals(Types.TimestampType.withTimeZone(3), column.dataType());
          break;
        case "timestamp_precision_6":
          Assertions.assertEquals(Types.TimestampType.withTimeZone(6), column.dataType());
          break;
        default:
          Assertions.fail("Unexpected column name: " + column.name());
      }
    }
  }

  @Test
  void testObjectNamesWithDots() {
    // Create a MySQL database with a dot in its name directly (bypassing Gravitino)
    String dottedSchemaName = GravitinoITUtils.genRandomName("db") + ".nested";
    mysqlService.executeQuery("CREATE DATABASE `" + dottedSchemaName + "`");
    try {
      // listSchemas should include the schema with dot in name
      String[] listedSchemas = catalog.asSchemas().listSchemas();
      Set<String> schemaNames = Sets.newHashSet(listedSchemas);
      Assertions.assertTrue(
          schemaNames.contains(dottedSchemaName),
          "listSchemas should return schema with dot in name: " + dottedSchemaName);

      // loadSchema must succeed for a name that appeared in listSchemas
      Schema loadedSchema = catalog.asSchemas().loadSchema(dottedSchemaName);
      Assertions.assertEquals(
          dottedSchemaName,
          loadedSchema.name(),
          "loadSchema must succeed for schema that appeared in listSchemas");

      // Create a table directly in MySQL (bypassing Gravitino, since dotted schema names are not
      // allowed at creation time, but may exist externally)
      String testTableName = GravitinoITUtils.genRandomName("test_table");
      mysqlService.executeQuery(
          "CREATE TABLE `" + dottedSchemaName + "`.`" + testTableName + "` (id INT)");

      // listTables under the dotted schema should include the created table
      NameIdentifier[] listedTables =
          catalog.asTableCatalog().listTables(Namespace.of(dottedSchemaName));
      Set<String> tableNames =
          Arrays.stream(listedTables).map(NameIdentifier::name).collect(Collectors.toSet());
      Assertions.assertTrue(
          tableNames.contains(testTableName), "listTables should return table under dotted schema");

      // loadTable must succeed for a table that appeared in listTables
      Table loadedTable =
          catalog.asTableCatalog().loadTable(NameIdentifier.of(dottedSchemaName, testTableName));
      Assertions.assertEquals(
          testTableName,
          loadedTable.name(),
          "loadTable must succeed for table that appeared in listTables");
    } finally {
      mysqlService.executeQuery("DROP DATABASE IF EXISTS `" + dottedSchemaName + "`");
    }
  }

  private void assertBooleanDefaultInsert(NameIdentifier ident, boolean enabled, boolean disabled)
      throws SQLException {
    String qualified = "`" + schemaName + "`.`" + ident.name() + "`";
    try (Connection connection =
            DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(TEST_DB_NAME),
                MYSQL_CONTAINER.getUsername(),
                MYSQL_CONTAINER.getPassword());
        Statement statement = connection.createStatement()) {
      statement.executeUpdate("DELETE FROM " + qualified);
      statement.executeUpdate("INSERT INTO " + qualified + " () VALUES ()");
      try (ResultSet rows = statement.executeQuery("SELECT enabled, disabled FROM " + qualified)) {
        Assertions.assertTrue(rows.next());
        Assertions.assertEquals(enabled, rows.getBoolean("enabled"));
        Assertions.assertEquals(disabled, rows.getBoolean("disabled"));
        Assertions.assertFalse(rows.next());
      }
    }
  }
}
