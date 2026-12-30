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

package org.apache.gravitino.flink.connector.integration.test.jdbc;

import static org.apache.gravitino.integration.test.util.TestDatabaseName.MYSQL_CATALOG_MYSQL_IT;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Map;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.credential.CredentialConstants;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.flink.connector.integration.test.FlinkCommonIT;
import org.apache.gravitino.flink.connector.jdbc.JdbcPropertiesConstants;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("gravitino-docker-test")
public abstract class FlinkJdbcMysqlCatalogIT extends FlinkCommonIT {

  protected String mysqlUrl;
  protected String mysqlUsername;
  protected String mysqlPassword;
  protected String mysqlDriver;
  protected String mysqlDefaultDatabase = MYSQL_CATALOG_MYSQL_IT.name();

  protected Catalog catalog;

  protected static final String CATALOG_NAME = "test_flink_jdbc_catalog";

  private static final String FLINK_BYPASS_DEFAULT_DATABASE = "flink.bypass.default-database";

  @Override
  protected boolean supportTablePropertiesOperation() {
    return false;
  }

  @Override
  protected boolean supportsCustomTableProperties() {
    return false;
  }

  @Override
  protected String defaultDatabaseName() {
    return MYSQL_CATALOG_MYSQL_IT.name();
  }

  @Override
  protected boolean supportSchemaOperationWithCommentAndOptions() {
    return false;
  }

  @Override
  protected Catalog currentCatalog() {
    return catalog;
  }

  @Override
  protected String getProvider() {
    return "jdbc-mysql";
  }

  @BeforeAll
  void jdbcStartup() {
    init();
  }

  @AfterAll
  void jdbcStop() {
    Preconditions.checkArgument(metalake != null, "metalake is null");
    metalake.dropCatalog(CATALOG_NAME, true);
  }

  @Override
  protected boolean supportDropCascade() {
    return true;
  }

  @Override
  protected boolean defaultValueWithNullLiterals() {
    return true;
  }

  private void init() {
    Preconditions.checkArgument(metalake != null, "metalake is null");
    catalog =
        metalake.createCatalog(
            CATALOG_NAME,
            org.apache.gravitino.Catalog.Type.RELATIONAL,
            getProvider(),
            null,
            ImmutableMap.<String, String>builder()
                .put(JdbcPropertiesConstants.GRAVITINO_JDBC_USER, mysqlUsername)
                .put(JdbcPropertiesConstants.GRAVITINO_JDBC_PASSWORD, mysqlPassword)
                .put(JdbcPropertiesConstants.GRAVITINO_JDBC_URL, mysqlUrl)
                .put(JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER, mysqlDriver)
                .put(FLINK_BYPASS_DEFAULT_DATABASE, mysqlDefaultDatabase)
                .put(CredentialConstants.CREDENTIAL_PROVIDERS, JdbcCredential.JDBC_CREDENTIAL_TYPE)
                .build());
  }

  @Override
  protected void initCatalogEnv() throws Exception {
    ContainerSuite containerSuite = ContainerSuite.getInstance();
    containerSuite.startMySQLContainer(MYSQL_CATALOG_MYSQL_IT);
    mysqlUrl = containerSuite.getMySQLContainer().getJdbcUrl();
    mysqlUsername = containerSuite.getMySQLContainer().getUsername();
    mysqlPassword = containerSuite.getMySQLContainer().getPassword();
    mysqlDriver = containerSuite.getMySQLContainer().getDriverClassName(MYSQL_CATALOG_MYSQL_IT);
  }

  @Test
  public void testCreateGravitinoJdbcCatalogUsingSQL() {
    tableEnv.useCatalog(DEFAULT_CATALOG);
    int numCatalogs = tableEnv.listCatalogs().length;
    String catalogName = "gravitino_mysql_jdbc_catalog";
    tableEnv.executeSql(
        String.format(
            "create catalog %s with ("
                + "'type'='gravitino-jdbc-mysql', "
                + "'base-url'='%s',"
                + "'username'='%s',"
                + "'password'='%s',"
                + "'default-database'='%s'"
                + ")",
            catalogName, mysqlUrl, mysqlUsername, mysqlPassword, mysqlDefaultDatabase));
    String[] catalogs = tableEnv.listCatalogs();
    Assertions.assertEquals(numCatalogs + 1, catalogs.length, "Should create a new catalog");
    Assertions.assertTrue(metalake.catalogExists(catalogName));
    org.apache.gravitino.Catalog gravitinoCatalog = metalake.loadCatalog(catalogName);
    Map<String, String> properties = gravitinoCatalog.properties();
    Assertions.assertEquals(mysqlUrl, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_URL));
    // jdbc-user is visible; jdbc-password is hidden and returned as a masked placeholder.
    Assertions.assertEquals(
        mysqlUsername, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_USER));
    Assertions.assertEquals(
        org.apache.gravitino.connector.HiddenPropertyMaskUtils.MASKED_VALUE,
        properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_PASSWORD));
    Assertions.assertEquals(mysqlDefaultDatabase, properties.get(FLINK_BYPASS_DEFAULT_DATABASE));
    Assertions.assertEquals(
        "com.mysql.jdbc.Driver", properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER));
  }

  @Test
  public void testCreateGravitinoJdbcCatalogUsingSQLWithDriver() {
    tableEnv.useCatalog(DEFAULT_CATALOG);
    int numCatalogs = tableEnv.listCatalogs().length;
    String catalogName = "gravitino_mysql_jdbc_catalog_with_driver";
    String driver = "com.mysql.cj.jdbc.Driver";
    tableEnv.executeSql(
        String.format(
            "create catalog %s with ("
                + "'type'='gravitino-jdbc-mysql', "
                + "'base-url'='%s',"
                + "'username'='%s',"
                + "'password'='%s',"
                + "'driver'='%s',"
                + "'default-database'='%s'"
                + ")",
            catalogName, mysqlUrl, mysqlUsername, mysqlPassword, driver, mysqlDefaultDatabase));
    String[] catalogs = tableEnv.listCatalogs();
    Assertions.assertEquals(numCatalogs + 1, catalogs.length, "Should create a new catalog");
    Assertions.assertTrue(metalake.catalogExists(catalogName));
    org.apache.gravitino.Catalog gravitinoCatalog = metalake.loadCatalog(catalogName);
    Map<String, String> properties = gravitinoCatalog.properties();
    Assertions.assertEquals(driver, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER));
  }

  @Test
  void testReadUnsignedIntegerLimits() throws Exception {
    String schema = "test_unsigned_integers";
    String table = schema + ".unsigned_limits";
    catalog.asSchemas().createSchema(schema, null, ImmutableMap.of());
    try {
      try (Connection connection =
              DriverManager.getConnection(mysqlUrl, mysqlUsername, mysqlPassword);
          Statement statement = connection.createStatement()) {
        statement.execute(
            "CREATE TABLE "
                + table
                + " (u8 TINYINT UNSIGNED, u16 SMALLINT UNSIGNED, u24 MEDIUMINT UNSIGNED,"
                + " u32 INT UNSIGNED, u64 BIGINT UNSIGNED)");
        statement.executeUpdate(
            "INSERT INTO "
                + table
                + " VALUES (255, 65535, 16777215, 4294967295, 18446744073709551615),"
                + " (0, 0, 0, 0, 0), (NULL, NULL, NULL, NULL, NULL)");
      }

      try (CloseableIterator<Row> rows =
          tableEnv.executeSql("SELECT * FROM " + CATALOG_NAME + "." + table).collect()) {
        Assertions.assertEquals(
            ImmutableSet.of(
                Row.of(
                    (short) 255,
                    65535,
                    16777215,
                    4294967295L,
                    new BigDecimal("18446744073709551615")),
                Row.of((short) 0, 0, 0, 0L, BigDecimal.ZERO),
                Row.of(null, null, null, null, null)),
            ImmutableSet.of(rows.next(), rows.next(), rows.next()));
        Assertions.assertFalse(rows.hasNext());
      }
    } finally {
      catalog.asSchemas().dropSchema(schema, true);
    }
  }

  @Test
  public void testSelectFullyQualifiedTableWithoutDefaultDatabase() throws Exception {
    String catalogName = "gravitino_mysql_jdbc_catalog_without_default_database";
    String schemaName = "test_no_default_database";
    String tableName = "test_fully_qualified_table";
    Catalog catalogWithoutDefaultDatabase = null;
    try {
      catalog.asSchemas().createSchema(schemaName, null, ImmutableMap.of());
      tableEnv.useCatalog(CATALOG_NAME);
      // Prepare an external table without registering its ID under a different Gravitino catalog.
      try (Connection connection =
              DriverManager.getConnection(mysqlUrl, mysqlUsername, mysqlPassword);
          Statement statement = connection.createStatement()) {
        String mysqlTableName = schemaName + "." + tableName;
        statement.execute("CREATE TABLE " + mysqlTableName + " (id INT)");
        statement.executeUpdate("INSERT INTO " + mysqlTableName + " VALUES (1)");
      }

      catalogWithoutDefaultDatabase =
          metalake.createCatalog(
              catalogName,
              org.apache.gravitino.Catalog.Type.RELATIONAL,
              getProvider(),
              null,
              ImmutableMap.of(
                  JdbcPropertiesConstants.GRAVITINO_JDBC_USER,
                  mysqlUsername,
                  JdbcPropertiesConstants.GRAVITINO_JDBC_PASSWORD,
                  mysqlPassword,
                  JdbcPropertiesConstants.GRAVITINO_JDBC_URL,
                  mysqlUrl,
                  JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER,
                  mysqlDriver));

      try (CloseableIterator<Row> rows =
          tableEnv
              .executeSql("SELECT * FROM " + catalogName + "." + schemaName + "." + tableName)
              .collect()) {
        Assertions.assertEquals(Row.of(1), rows.next());
        Assertions.assertFalse(rows.hasNext());
      }
    } finally {
      if (catalogWithoutDefaultDatabase != null) {
        metalake.dropCatalog(catalogName, true);
      }
      catalog.asSchemas().dropSchema(schemaName, true);
    }
  }

  @Test
  public void testCreateGravitinoJdbcCatalogUsingSQLMissingOptions() {
    tableEnv.useCatalog(DEFAULT_CATALOG);
    String catalogName = "gravitino_mysql_jdbc_catalog_missing_options";
    Assertions.assertThrows(
        ValidationException.class,
        () ->
            tableEnv.executeSql(
                String.format(
                    "create catalog %s with ("
                        + "'type'='gravitino-jdbc-mysql', "
                        + "'base-url'='%s',"
                        + "'username'='%s',"
                        + "'default-database'='%s'"
                        + ")",
                    catalogName, mysqlUrl, mysqlUsername, mysqlDefaultDatabase)),
        "Missing required options are:\n" + "\n" + "password");
  }

  @Test
  public void testCreateTableLikeDoesNotForwardConnectorOptions() {
    String databaseName = "test_create_table_like_db";
    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          sql("CREATE TABLE source_table (id INT COMMENT 'id', name STRING COMMENT 'name')");
          // LIKE copies the options that getTable() exposes for the source table, which include the
          // JDBC connection options the connector injects for scans.
          sql("CREATE TABLE like_table LIKE source_table");

          Map<String, String> properties =
              catalog
                  .asTableCatalog()
                  .loadTable(NameIdentifier.of(databaseName, "like_table"))
                  .properties();
          Assertions.assertFalse(
              properties.containsKey(JdbcPropertiesConstants.FLINK_JDBC_PASSWORD));
          Assertions.assertFalse(
              properties.containsKey(JdbcPropertiesConstants.FLINK_JDBC_TABLE_DATABASE_URL));
        },
        true,
        supportDropCascade());
  }
}
