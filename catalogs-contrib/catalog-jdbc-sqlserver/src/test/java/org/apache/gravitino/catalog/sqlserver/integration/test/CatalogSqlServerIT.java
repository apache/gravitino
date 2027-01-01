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
package org.apache.gravitino.catalog.sqlserver.integration.test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.integration.test.util.BaseIT;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

@Tag("gravitino-docker-test")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CatalogSqlServerIT extends BaseIT {
  private static final String PROVIDER = "jdbc-sqlserver";
  private static final String DEFAULT_COLLATION = "SQL_Latin1_General_CP1_CI_AS";
  private static final String SC_COLLATION = "Latin1_General_100_CI_AS_SC";
  private static final String UTF8_COLLATION = "Latin1_General_100_BIN2_UTF8";

  private final String suffix = UUID.randomUUID().toString().replace("-", "");
  private final String database = "gravitino_" + suffix;
  private final String copyDatabase = "gravitino_utf8_" + suffix;
  private static final String SCHEMA = "catalog_schema";
  private String endpoint;
  private String password;
  private GenericContainer<?> container;
  private GravitinoMetalake metalake;
  private Catalog catalog;
  private Catalog copyCatalog;
  private boolean databaseCreated;
  private boolean copyDatabaseCreated;

  @BeforeAll
  void connectSqlServer() throws SQLException {
    endpoint = System.getenv("GRAVITINO_SQLSERVER_TEST_ENDPOINT");
    password = System.getenv("GRAVITINO_SQLSERVER_TEST_PASSWORD");
    if (endpoint == null) {
      Assumptions.assumeTrue(
          "Y".equals(System.getenv("GRAVITINO_SQLSERVER_ACCEPT_EULA")),
          "Set GRAVITINO_SQLSERVER_ACCEPT_EULA=Y to start the Developer container");
      password = "Aa1!" + UUID.randomUUID();
      container =
          new GenericContainer<>("mcr.microsoft.com/mssql/server:2022-latest")
              .withEnv("ACCEPT_EULA", "Y")
              .withEnv("MSSQL_PID", "Developer")
              .withEnv("MSSQL_SA_PASSWORD", password)
              .withExposedPorts(1433)
              .waitingFor(
                  Wait.forLogMessage("(?s).*SQL Server is now ready for client connections.*", 1))
              .withStartupTimeout(Duration.ofMinutes(3));
      container.start();
      endpoint = container.getHost() + ":" + container.getMappedPort(1433);
    }
    Assertions.assertNotNull(password, "Set GRAVITINO_SQLSERVER_TEST_PASSWORD");
    execute("master", "CREATE DATABASE [" + database + "] COLLATE " + DEFAULT_COLLATION);
    databaseCreated = true;
    execute("master", "CREATE DATABASE [" + copyDatabase + "] COLLATE " + UTF8_COLLATION);
    copyDatabaseCreated = true;

    String metalakeName = "sqlserver_" + suffix;
    client.createMetalake(metalakeName, "SQL Server integration", Map.of());
    metalake = client.loadMetalake(metalakeName);
    catalog = createCatalog("source", database);
    copyCatalog = createCatalog("destination", copyDatabase);
    catalog.asSchemas().createSchema(SCHEMA, "test schema", Map.of());
    copyCatalog.asSchemas().createSchema(SCHEMA, "copy schema", Map.of());
  }

  @AfterAll
  void closeSqlServer() throws SQLException {
    try {
      if (metalake != null) {
        if (catalog != null) {
          metalake.disableCatalog(catalog.name());
          metalake.dropCatalog(catalog.name(), true);
        }
        if (copyCatalog != null) {
          metalake.disableCatalog(copyCatalog.name());
          metalake.dropCatalog(copyCatalog.name(), true);
        }
        client.disableMetalake(metalake.name());
        client.dropMetalake(metalake.name());
      }
    } finally {
      try {
        if (databaseCreated) {
          dropDatabase(database);
        }
        if (copyDatabaseCreated) {
          dropDatabase(copyDatabase);
        }
      } finally {
        if (container != null) {
          container.stop();
        }
      }
    }
  }

  @Test
  void testCreateAndCopyWithDifferentDatabaseDefault() throws SQLException {
    Type ansi = Types.VarCharType.of(10, "windows-1252", SC_COLLATION);
    Type national = Types.VarCharType.of(10, "UTF-16", SC_COLLATION);
    Type nationalMax = Types.StringType.of("UTF-16", SC_COLLATION);
    Type utf8 = Types.VarCharType.of(4, "UTF-8", UTF8_COLLATION);
    Column[] columns = {
      Column.of("id", Types.IntegerType.get(), null, false, true, Column.DEFAULT_VALUE_NOT_SET),
      Column.of("ansi_name", ansi),
      Column.of("national_name", national, "Unicode name", Literals.of("漢'O", national)),
      Column.of("national_text", nationalMax),
      Column.of("utf8_value", utf8),
      Column.of("implicit", Types.VarCharType.of(5))
    };
    NameIdentifier id = NameIdentifier.of(SCHEMA, "round_trip");
    TableCatalog tables = catalog.asTableCatalog();
    tables.createTable(
        id,
        columns,
        "source table",
        Map.of(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        new SortOrder[0],
        new Index[] {Indexes.primary("pk_round_trip", new String[][] {{"id"}}, Map.of())});
    Table loaded = tables.loadTable(id);
    Assertions.assertEquals("source table", loaded.comment());
    Assertions.assertEquals("test schema", catalog.asSchemas().loadSchema(SCHEMA).comment());
    Assertions.assertTrue(loaded.columns()[0].autoIncrement());
    Assertions.assertEquals("pk_round_trip", loaded.index()[0].name());
    assertTypes(
        loaded,
        Types.IntegerType.get(),
        ansi,
        national,
        nationalMax,
        utf8,
        Types.VarCharType.of(5, "windows-1252", DEFAULT_COLLATION));
    Assertions.assertEquals("Unicode name", loaded.columns()[2].comment());
    Assertions.assertEquals(Literals.of("漢'O", national), loaded.columns()[2].defaultValue());
    Assertions.assertArrayEquals(
        new int[] {10, 20, -1, 4},
        lengths(
            database, "round_trip", "'ansi_name','national_name','national_text','utf8_value'"));

    NameIdentifier copy = NameIdentifier.of(SCHEMA, "copied_table");
    TableCatalog destination = copyCatalog.asTableCatalog();
    destination.createTable(copy, loaded.columns(), null, Map.of());
    assertTypes(
        destination.loadTable(copy),
        Types.IntegerType.get(),
        ansi,
        national,
        nationalMax,
        utf8,
        Types.VarCharType.of(5, "windows-1252", DEFAULT_COLLATION));

    execute(database, "INSERT INTO [" + SCHEMA + "].[round_trip] ([utf8_value]) VALUES (N'😀')");
    try (Connection c = connect(database);
        Statement statement = c.createStatement();
        ResultSet rows =
            statement.executeQuery(
                "SELECT DATALENGTH(utf8_value), national_name FROM ["
                    + SCHEMA
                    + "].[round_trip]")) {
      Assertions.assertTrue(rows.next());
      Assertions.assertEquals(4, rows.getInt(1));
      Assertions.assertEquals("漢'O", rows.getNString(2));
    }
  }

  @Test
  void testLoadNativeCharacterFamiliesAndAlias() throws SQLException {
    execute(database, "CREATE TYPE [" + SCHEMA + "].[label_alias] FROM nvarchar(12)");
    execute(
        database,
        "CREATE TABLE ["
            + SCHEMA
            + "].[native_columns] ("
            + "a char(8), b nchar(8) COLLATE "
            + SC_COLLATION
            + ", c varchar(max), d nvarchar(max), e ["
            + SCHEMA
            + "].[label_alias])");
    Table loaded = catalog.asTableCatalog().loadTable(NameIdentifier.of(SCHEMA, "native_columns"));
    assertTypes(
        loaded,
        Types.FixedCharType.of(8, "windows-1252", DEFAULT_COLLATION),
        Types.FixedCharType.of(8, "UTF-16", SC_COLLATION),
        Types.StringType.of("windows-1252", DEFAULT_COLLATION),
        Types.StringType.of("UCS-2", DEFAULT_COLLATION),
        Types.ExternalType.of("[" + SCHEMA + "].[label_alias]"));
  }

  @Test
  void testAlterPreservesFamilyAndAppliesChangesAtomically() throws SQLException {
    execute(
        database,
        "CREATE TABLE ["
            + SCHEMA
            + "].[to_alter] ("
            + "[value] nvarchar(10) COLLATE "
            + SC_COLLATION
            + " NOT NULL DEFAULT N'hello')");
    TableCatalog tables = catalog.asTableCatalog();
    NameIdentifier id = NameIdentifier.of(SCHEMA, "to_alter");
    tables.alterTable(
        id,
        TableChange.updateColumnType(new String[] {"value"}, Types.VarCharType.of(20)),
        TableChange.renameColumn(new String[] {"value"}, "label"),
        TableChange.addColumn(
            new String[] {"narrow"}, Types.VarCharType.of(4, "UTF-8", UTF8_COLLATION)),
        TableChange.updateColumnComment(new String[] {"label"}, "retained family"));
    Type national = Types.VarCharType.of(20, "UTF-16", SC_COLLATION);
    Table loaded = tables.loadTable(id);
    assertTypes(loaded, national, Types.VarCharType.of(4, "UTF-8", UTF8_COLLATION));
    Assertions.assertFalse(loaded.columns()[0].nullable());
    Assertions.assertEquals("retained family", loaded.columns()[0].comment());
    Assertions.assertEquals(Literals.of("hello", national), loaded.columns()[0].defaultValue());
    Assertions.assertArrayEquals(new int[] {40}, lengths(database, "to_alter", "'label'"));

    Type literalType = Types.VarCharType.of(20, null, UTF8_COLLATION);
    tables.alterTable(
        id,
        TableChange.updateColumnType(new String[] {"label"}, literalType),
        TableChange.updateColumnNullability(new String[] {"label"}, true));
    Assertions.assertEquals(
        Types.VarCharType.of(20, "UTF-16", UTF8_COLLATION),
        tables.loadTable(id).columns()[0].dataType());
    Assertions.assertTrue(tables.loadTable(id).columns()[0].nullable());

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            tables.alterTable(
                id,
                TableChange.addColumn(new String[] {"rollback_column"}, Types.StringType.get()),
                TableChange.updateColumnType(
                    new String[] {"narrow"},
                    Types.VarCharType.of(15, "UTF-8", DEFAULT_COLLATION))));
    Assertions.assertEquals(2, tables.loadTable(id).columns().length);
  }

  @Test
  void testRenameAndDropTableWithEscapedIdentifiersAndNamedDefault() {
    TableCatalog tables = catalog.asTableCatalog();
    NameIdentifier source = NameIdentifier.of(SCHEMA, "test]quoted");
    NameIdentifier target = NameIdentifier.of(SCHEMA, "renamed]table");
    Type ansi = Types.VarCharType.of(12, "windows-1252", DEFAULT_COLLATION);
    tables.createTable(
        source,
        new Column[] {
          Column.of("a]b", ansi, null, Literals.of("original", ansi)),
          Column.of("keep", Types.IntegerType.get())
        },
        "before",
        Map.of());
    tables.alterTable(
        source,
        TableChange.updateColumnDefaultValue(new String[] {"a]b"}, Literals.of("changed", ansi)),
        TableChange.updateComment("after"));
    Table updated = tables.loadTable(source);
    Assertions.assertEquals("after", updated.comment());
    Assertions.assertEquals(Literals.of("changed", ansi), updated.columns()[0].defaultValue());

    tables.alterTable(source, TableChange.rename(target.name()));
    Assertions.assertTrue(Arrays.asList(tables.listTables(Namespace.of(SCHEMA))).contains(target));
    tables.alterTable(target, TableChange.deleteColumn(new String[] {"a]b"}, false));
    assertTypes(tables.loadTable(target), Types.IntegerType.get());
    Assertions.assertTrue(tables.dropTable(target));
    Assertions.assertFalse(Arrays.asList(tables.listTables(Namespace.of(SCHEMA))).contains(target));
  }

  private Catalog createCatalog(String name, String databaseName) {
    metalake.createCatalog(
        name,
        Catalog.Type.RELATIONAL,
        PROVIDER,
        "SQL Server",
        Map.of("jdbc-url", url(databaseName), "jdbc-user", "sa", "jdbc-password", password));
    return metalake.loadCatalog(name);
  }

  private String url(String databaseName) {
    return "jdbc:sqlserver://"
        + endpoint
        + ";databaseName="
        + databaseName
        + ";encrypt=true;trustServerCertificate=true";
  }

  private Connection connect(String databaseName) throws SQLException {
    return DriverManager.getConnection(url(databaseName), "sa", password);
  }

  private void execute(String databaseName, String sql) throws SQLException {
    try (Connection connection = connect(databaseName);
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  private void dropDatabase(String databaseName) throws SQLException {
    execute(
        "master",
        "ALTER DATABASE ["
            + databaseName
            + "] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;"
            + " DROP DATABASE ["
            + databaseName
            + "]");
  }

  private int[] lengths(String databaseName, String table, String fields) throws SQLException {
    try (Connection connection = connect(databaseName);
        Statement statement = connection.createStatement();
        ResultSet rows =
            statement.executeQuery(
                "SELECT max_length FROM sys.columns WHERE object_id=OBJECT_ID(N'["
                    + SCHEMA
                    + "].["
                    + table
                    + "]') AND name IN ("
                    + fields
                    + ") ORDER BY column_id")) {
      IntStream.Builder lengths = IntStream.builder();
      while (rows.next()) {
        lengths.add(rows.getInt(1));
      }
      return lengths.build().toArray();
    }
  }

  private static void assertTypes(Table table, Type... expected) {
    Assertions.assertArrayEquals(
        expected, Arrays.stream(table.columns()).map(Column::dataType).toArray(Type[]::new));
  }
}
