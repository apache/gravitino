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

package org.apache.gravitino.flink.connector.integration.test;

import static org.apache.gravitino.flink.connector.integration.test.utils.TestUtils.toFlinkPhysicalColumn;
import static org.apache.gravitino.rel.expressions.transforms.Transforms.EMPTY_TRANSFORM;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ResultKind;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.exceptions.DatabaseNotExistException;
import org.apache.flink.table.catalog.exceptions.TableAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.types.Row;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.catalog.hive.HiveConstants;
import org.apache.gravitino.flink.connector.catalog.BaseCatalog;
import org.apache.gravitino.flink.connector.integration.test.utils.TestUtils;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.ViewCatalog;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;

public abstract class FlinkCommonIT extends FlinkEnvIT {

  protected abstract Catalog currentCatalog();

  protected boolean supportTableOperation() {
    return true;
  }

  protected boolean supportColumnOperation() {
    return true;
  }

  protected boolean supportSchemaOperationWithCommentAndOptions() {
    return true;
  }

  protected boolean supportGetSchemaWithoutCommentAndOption() {
    return true;
  }

  protected abstract boolean supportDropCascade();

  /**
   * Returns {@code true} if the catalog supports schema CREATE/DROP via the Gravitino API. Controls
   * only the pure schema-lifecycle tests ({@code testCreateSchema}).
   */
  protected boolean supportsSchemaLifecycle() {
    return true;
  }

  /**
   * Returns {@code true} if get-schema tests can run. The base-class test creates the schema via
   * the Gravitino API, so this still depends on {@link #supportsSchemaLifecycle()}. Subclasses that
   * override {@code testGetSchemaWithoutCommentAndOption} directly should ignore this flag.
   */
  protected boolean supportsSchemaLifecycleAndGetSchema() {
    return supportsSchemaLifecycle() && supportGetSchemaWithoutCommentAndOption();
  }

  protected boolean supportsPrimaryKey() {
    return true;
  }

  protected boolean supportTablePropertiesOperation() {
    return true;
  }

  /**
   * Whether the catalog accepts arbitrary table properties, such as {@code 'test key' = 'test
   * value'}, at creation time. Catalogs that validate table properties against a fixed set reject
   * them.
   */
  protected boolean supportsCustomTableProperties() {
    return true;
  }

  protected boolean defaultValueWithNullLiterals() {
    return false;
  }

  protected boolean supportViewOperation() {
    return false;
  }

  /**
   * Returns the WITH clause to append to a base-table DDL inside view tests. Hive requires {@code
   * WITH ('connector'='hive')}; Iceberg/Paimon use their catalog-native tables so return {@code
   * ""}.
   */
  protected String baseTableConnectorClause() {
    return "";
  }

  protected String defaultDatabaseName() {
    return "default";
  }

  @Test
  @EnabledIf("supportsSchemaLifecycle")
  public void testCreateSchema() {
    doWithCatalog(
        currentCatalog(),
        catalog -> {
          String schema = "test_create_schema";
          try {
            TableResult tableResult = sql("CREATE DATABASE IF NOT EXISTS %s", schema);
            TestUtils.assertTableResult(tableResult, ResultKind.SUCCESS);
            catalog.asSchemas().schemaExists(schema);
          } finally {
            catalog.asSchemas().dropSchema(schema, supportDropCascade());
            Assertions.assertFalse(catalog.asSchemas().schemaExists(schema));
          }
        });
  }

  @Test
  @EnabledIf("supportsSchemaLifecycleAndGetSchema")
  public void testGetSchemaWithoutCommentAndOption() {
    doWithCatalog(
        currentCatalog(),
        catalog -> {
          String schema = "test_get_schema";
          try {
            TestUtils.assertTableResult(
                sql("CREATE DATABASE IF NOT EXISTS %s", schema), ResultKind.SUCCESS);
            TestUtils.assertTableResult(tableEnv.executeSql("USE " + schema), ResultKind.SUCCESS);

            catalog.asSchemas().schemaExists(schema);
            Schema loadedSchema = catalog.asSchemas().loadSchema(schema);
            Assertions.assertEquals(schema, loadedSchema.name());
          } finally {
            catalog.asSchemas().dropSchema(schema, true);
            Assertions.assertFalse(catalog.asSchemas().schemaExists(schema));
          }
        });
  }

  @Test
  @EnabledIf("supportSchemaOperationWithCommentAndOptions")
  public void testGetSchemaWithCommentAndOptions() {
    doWithCatalog(
        currentCatalog(),
        catalog -> {
          String schema = "test_get_schema";
          String comment = "test comment";
          String propertyKey = "key1";
          String propertyValue = "value1";
          String location = warehouse + "/" + schema;

          try {
            TestUtils.assertTableResult(
                sql(
                    "CREATE DATABASE IF NOT EXISTS %s COMMENT '%s' WITH ('%s'='%s', '%s'='%s')",
                    schema, comment, propertyKey, propertyValue, "location", location),
                ResultKind.SUCCESS);
            TestUtils.assertTableResult(tableEnv.executeSql("USE " + schema), ResultKind.SUCCESS);

            catalog.asSchemas().schemaExists(schema);
            Schema loadedSchema = catalog.asSchemas().loadSchema(schema);
            Assertions.assertEquals(schema, loadedSchema.name());
            Assertions.assertEquals(comment, loadedSchema.comment());
            Assertions.assertEquals(propertyValue, loadedSchema.properties().get(propertyKey));
            Assertions.assertEquals(
                location, loadedSchema.properties().get(HiveConstants.LOCATION));
          } finally {
            catalog.asSchemas().dropSchema(schema, supportDropCascade());
            Assertions.assertFalse(catalog.asSchemas().schemaExists(schema));
          }
        });
  }

  @Test
  @EnabledIf("supportsSchemaLifecycle")
  public void testListSchema() {
    doWithCatalog(
        currentCatalog(),
        catalog -> {
          String schema = "test_list_schema";
          String schema2 = "test_list_schema2";
          String schema3 = "test_list_schema3";
          String[] initialSchemas = catalog.asSchemas().listSchemas();
          Arrays.sort(initialSchemas);
          Set<String> expectedSchemas = new HashSet<>(Arrays.asList(initialSchemas));
          expectedSchemas.add(schema);
          expectedSchemas.add(schema2);
          expectedSchemas.add(schema3);

          try {
            TestUtils.assertTableResult(
                sql("CREATE DATABASE IF NOT EXISTS %s", schema), ResultKind.SUCCESS);
            TestUtils.assertTableResult(
                sql("CREATE DATABASE IF NOT EXISTS %s", schema2), ResultKind.SUCCESS);
            TestUtils.assertTableResult(
                sql("CREATE DATABASE IF NOT EXISTS %s", schema3), ResultKind.SUCCESS);
            TableResult showDatabasesResult = sql("SHOW DATABASES");
            Assertions.assertEquals(
                ResultKind.SUCCESS_WITH_CONTENT, showDatabasesResult.getResultKind());
            List<String> shownSchemas =
                Lists.newArrayList(showDatabasesResult.collect()).stream()
                    .map(row -> row.getField(0).toString())
                    .collect(Collectors.toList());
            Assertions.assertEquals(expectedSchemas.size(), shownSchemas.size());
            Assertions.assertTrue(
                shownSchemas.containsAll(expectedSchemas),
                String.format(
                    "Expected shown schemas %s but got %s", expectedSchemas, shownSchemas));

            String[] schemas = catalog.asSchemas().listSchemas();
            Arrays.sort(schemas);
            Assertions.assertEquals(expectedSchemas.size(), schemas.length);
            Assertions.assertTrue(
                Arrays.asList(schemas).containsAll(expectedSchemas),
                String.format(
                    "Expected schemas %s but got %s", expectedSchemas, Arrays.asList(schemas)));
          } finally {
            catalog.asSchemas().dropSchema(schema, supportDropCascade());
            catalog.asSchemas().dropSchema(schema2, supportDropCascade());
            catalog.asSchemas().dropSchema(schema3, supportDropCascade());
            String[] remainingSchemas = catalog.asSchemas().listSchemas();
            Arrays.sort(remainingSchemas);
            Assertions.assertArrayEquals(initialSchemas, remainingSchemas);
          }
        });
  }

  @Test
  @EnabledIf("supportSchemaOperationWithCommentAndOptions")
  public void testAlterSchemaWithCommentAndOptions() {
    doWithCatalog(
        currentCatalog(),
        catalog -> {
          String schema = "test_alter_schema";
          try {
            TestUtils.assertTableResult(
                sql(
                    "CREATE DATABASE IF NOT EXISTS %s "
                        + "COMMENT 'test comment'"
                        + "WITH ('key1' = 'value1', 'key2'='value2')",
                    schema),
                ResultKind.SUCCESS);

            Schema loadedSchema = catalog.asSchemas().loadSchema(schema);
            Assertions.assertEquals(schema, loadedSchema.name());
            Assertions.assertEquals("test comment", loadedSchema.comment());
            Assertions.assertEquals("value1", loadedSchema.properties().get("key1"));
            Assertions.assertEquals("value2", loadedSchema.properties().get("key2"));

            TestUtils.assertTableResult(
                sql("ALTER DATABASE %s SET ('key1'='new-value', 'key3'='value3')", schema),
                ResultKind.SUCCESS);
            Schema reloadedSchema = catalog.asSchemas().loadSchema(schema);
            Assertions.assertEquals(schema, reloadedSchema.name());
            Assertions.assertEquals("test comment", reloadedSchema.comment());
            Assertions.assertEquals("new-value", reloadedSchema.properties().get("key1"));
            Assertions.assertEquals("value3", reloadedSchema.properties().get("key3"));
          } finally {
            catalog.asSchemas().dropSchema(schema, supportDropCascade());
          }
        });
  }

  @Test
  @EnabledIf("supportTableOperation")
  public void testCreateSimpleTable() {
    String databaseName = "test_create_no_partition_table_db";
    String tableName = "test_create_no_partition_table";
    String comment = "test comment";
    String key = "test key";
    String value = "test value";

    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          TableResult result =
              sql(
                  "CREATE TABLE %s "
                      + "(string_type STRING COMMENT 'string_type', "
                      + " double_type DOUBLE COMMENT 'double_type')"
                      + " COMMENT '%s'%s",
                  tableName, comment, customTablePropertiesClause(key, value));
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);

          Table table =
              catalog.asTableCatalog().loadTable(NameIdentifier.of(databaseName, tableName));
          Assertions.assertNotNull(table);
          Assertions.assertEquals(comment, table.comment());
          if (supportTablePropertiesOperation() && supportsCustomTableProperties()) {
            Assertions.assertEquals(value, table.properties().get(key));
          }
          Column[] columns =
              new Column[] {
                Column.of("string_type", Types.StringType.get(), "string_type", true, false, null),
                Column.of("double_type", Types.DoubleType.get(), "double_type")
              };
          assertColumns(columns, table.columns());
          Assertions.assertArrayEquals(EMPTY_TRANSFORM, table.partitioning());

          TestUtils.assertTableResult(
              sql("INSERT INTO %s VALUES ('A', 1.0), ('B', 2.0)", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(-1L));
          TestUtils.assertTableResult(
              sql("SELECT * FROM %s", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of("A", 1.0),
              Row.of("B", 2.0));
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportsPrimaryKey")
  public void testCreateTableWithPrimaryKey() {
    String databaseName = "test_create_table_with_primary_key_db";
    String tableName = "test_create_primary_key_table";
    String comment = "test comment";
    String key = "test key";
    String value = "test value";

    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          sql(
              "CREATE TABLE %s "
                  + "(aa int, "
                  + " bb int,"
                  + " cc int,"
                  + "  PRIMARY KEY (aa,bb) NOT ENFORCED"
                  + ")"
                  + " COMMENT '%s'%s",
              tableName, comment, customTablePropertiesClause(key, value));
          Table table =
              catalog.asTableCatalog().loadTable(NameIdentifier.of(databaseName, tableName));
          Assertions.assertEquals(1, table.index().length);
          Index index = table.index()[0];
          Assertions.assertEquals("aa", index.fieldNames()[0][0]);
          Assertions.assertEquals("bb", index.fieldNames()[1][0]);

          TestUtils.assertTableResult(
              sql("INSERT INTO %s VALUES(1,2,3)", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(-1));
          TestUtils.assertTableResult(
              sql("SELECT count(*) num FROM %s", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(1));
          TestUtils.assertTableResult(
              sql("SELECT * FROM %s", tableName), ResultKind.SUCCESS_WITH_CONTENT, Row.of(1, 2, 3));

          TestUtils.assertTableResult(
              sql("INSERT INTO %s VALUES(1,2,4)", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(-1));
          TestUtils.assertTableResult(
              sql("SELECT count(*) num FROM %s", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(1));
          TestUtils.assertTableResult(
              sql("SELECT * FROM %s", tableName), ResultKind.SUCCESS_WITH_CONTENT, Row.of(1, 2, 4));

          TestUtils.assertTableResult(
              sql("INSERT INTO %s VALUES(1,3,4)", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(-1));
          TestUtils.assertTableResult(
              sql("SELECT count(*) num FROM %s", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(2));
          TestUtils.assertTableResult(
              sql("SELECT * FROM %s", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(1, 2, 4),
              Row.of(1, 3, 4));

          TestUtils.assertTableResult(
              sql("INSERT INTO %s VALUES(2,2,4)", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(-1));
          TestUtils.assertTableResult(
              sql("SELECT count(*) num FROM %s", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(3));
          TestUtils.assertTableResult(
              sql("SELECT * FROM %s", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(1, 2, 4),
              Row.of(1, 3, 4),
              Row.of(2, 2, 4));
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportTableOperation")
  public void testListTables() {
    String newSchema = "test_list_table_catalog";
    Column[] columns = new Column[] {Column.of("user_id", Types.IntegerType.get(), "USER_ID")};
    doWithSchema(
        currentCatalog(),
        newSchema,
        catalog -> {
          catalog
              .asTableCatalog()
              .createTable(
                  NameIdentifier.of(newSchema, "test_table1"),
                  columns,
                  "comment1",
                  ImmutableMap.of());
          catalog
              .asTableCatalog()
              .createTable(
                  NameIdentifier.of(newSchema, "test_table2"),
                  columns,
                  "comment2",
                  ImmutableMap.of());
          TableResult result = sql("SHOW TABLES");
          TestUtils.assertTableResult(
              result,
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of("test_table1"),
              Row.of("test_table2"));
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportTableOperation")
  public void testDropTable() {
    String databaseName = "test_drop_table_db";
    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          String tableName = "test_drop_table";
          Column[] columns =
              new Column[] {Column.of("user_id", Types.IntegerType.get(), "USER_ID")};
          NameIdentifier identifier = NameIdentifier.of(databaseName, tableName);
          catalog.asTableCatalog().createTable(identifier, columns, "comment1", ImmutableMap.of());
          Assertions.assertTrue(catalog.asTableCatalog().tableExists(identifier));
          sql("DROP TABLE IF EXISTS %s", tableName);
          Assertions.assertFalse(catalog.asTableCatalog().tableExists(identifier));
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportTableOperation")
  public void testDropTableIfExistsWithNonExistentSchema() {
    String missingTable = "not_exists_schema_for_drop_table.not_exists_table";
    Assertions.assertDoesNotThrow(() -> sql("DROP TABLE IF EXISTS %s", missingTable));
    Assertions.assertThrows(Exception.class, () -> sql("DROP TABLE %s", missingTable));
  }

  @Test
  @EnabledIf("supportTableOperation")
  public void testGetSimpleTable() {
    String databaseName = "test_get_simple_table";
    Column[] columns =
        new Column[] {
          Column.of("string_type", Types.StringType.get(), "string_type", true, false, null),
          Column.of("double_type", Types.DoubleType.get(), "double_type")
        };

    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          String tableName = "test_desc_table";
          String comment = "comment1";
          catalog
              .asTableCatalog()
              .createTable(
                  NameIdentifier.of(databaseName, "test_desc_table"),
                  columns,
                  comment,
                  supportsCustomTableProperties()
                      ? ImmutableMap.of("k1", "v1")
                      : ImmutableMap.of());

          Optional<org.apache.flink.table.catalog.Catalog> flinkCatalog =
              tableEnv.getCatalog(catalog.name());
          Assertions.assertTrue(flinkCatalog.isPresent());
          try {
            CatalogBaseTable table =
                flinkCatalog.get().getTable(new ObjectPath(databaseName, tableName));
            Assertions.assertNotNull(table);
            Assertions.assertEquals(CatalogBaseTable.TableKind.TABLE, table.getTableKind());
            Assertions.assertEquals(comment, table.getComment());

            org.apache.flink.table.catalog.Column[] expected =
                new org.apache.flink.table.catalog.Column[] {
                  org.apache.flink.table.catalog.Column.physical("string_type", DataTypes.STRING())
                      .withComment("string_type"),
                  org.apache.flink.table.catalog.Column.physical("double_type", DataTypes.DOUBLE())
                      .withComment("double_type")
                };
            org.apache.flink.table.catalog.Column[] actual =
                toFlinkPhysicalColumn(table.getUnresolvedSchema().getColumns());
            Assertions.assertArrayEquals(expected, actual);

            CatalogTable catalogTable = (CatalogTable) table;
            Assertions.assertFalse(catalogTable.isPartitioned());
          } catch (TableNotExistException e) {
            fail(e);
          }
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportColumnOperation")
  public void testRenameColumn() {
    String databaseName = "test_rename_column_db";
    String tableName = "test_rename_column";
    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          TableResult result =
              sql(
                  "CREATE TABLE %s "
                      + "(user_id INT COMMENT 'USER_ID', "
                      + " order_amount DOUBLE COMMENT 'ORDER_AMOUNT')"
                      + " COMMENT 'test comment'",
                  tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);

          result = sql("ALTER TABLE %s RENAME user_id TO user_id_new", tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);

          Column[] actual =
              catalog
                  .asTableCatalog()
                  .loadTable(NameIdentifier.of(databaseName, tableName))
                  .columns();
          Column[] expected =
              new Column[] {
                Column.of("user_id_new", Types.IntegerType.get(), "USER_ID"),
                Column.of("order_amount", Types.DoubleType.get(), "ORDER_AMOUNT")
              };
          assertColumns(expected, actual);
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportColumnOperation")
  @SuppressWarnings("deprecation")
  public void testAlterTableComment() {
    String databaseName = "test_alter_table_comment_database";
    String tableName = "test_alter_table_comment";
    String newComment = "new_table_comment";
    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          Optional<org.apache.flink.table.catalog.Catalog> flinkCatalog =
              tableEnv.getCatalog(currentCatalog().name());
          if (flinkCatalog.isPresent()) {
            org.apache.flink.table.catalog.Catalog currentFlinkCatalog = flinkCatalog.get();
            ObjectPath currentTablePath = new ObjectPath(databaseName, tableName);
            try {
              // use java api to create a new table
              org.apache.flink.table.api.Schema schema =
                  org.apache.flink.table.api.Schema.newBuilder()
                      .column("test", DataTypes.INT())
                      .build();
              CatalogTable newTable =
                  ((BaseCatalog) currentFlinkCatalog)
                      .newCatalogTable(
                          schema, "test comment", ImmutableList.of(), ImmutableMap.of());
              List<org.apache.flink.table.catalog.Column> columns = Lists.newArrayList();
              columns.add(org.apache.flink.table.catalog.Column.physical("test", DataTypes.INT()));
              ResolvedSchema resolvedSchema = new ResolvedSchema(columns, new ArrayList<>(), null);
              currentFlinkCatalog.createTable(
                  currentTablePath, new ResolvedCatalogTable(newTable, resolvedSchema), false);
              CatalogTable table = (CatalogTable) currentFlinkCatalog.getTable(currentTablePath);

              // alter table comment
              currentFlinkCatalog.alterTable(
                  currentTablePath,
                  ((BaseCatalog) currentFlinkCatalog)
                      .newCatalogTable(
                          table.getUnresolvedSchema(),
                          newComment,
                          table.getPartitionKeys(),
                          table.getOptions()),
                  false);

              CatalogTable loadedTable =
                  (CatalogTable) currentFlinkCatalog.getTable(currentTablePath);
              Assertions.assertEquals(newComment, loadedTable.getComment());
              Table gravitinoTable =
                  currentCatalog()
                      .asTableCatalog()
                      .loadTable(NameIdentifier.of(databaseName, tableName));
              Assertions.assertEquals(newComment, gravitinoTable.comment());

            } catch (DatabaseNotExistException
                | TableAlreadyExistException
                | TableNotExistException e) {
              fail(e);
            }
          } else {
            fail("Catalog doesn't exist");
          }
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportColumnOperation")
  public void testAlterTableAddColumn() {
    String databaseName = "test_alter_table_add_column_db";
    String tableName = "test_alter_table_add_column";
    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          TableResult result =
              sql(
                  "CREATE TABLE %s "
                      + "(user_id INT COMMENT 'USER_ID', "
                      + " order_amount INT COMMENT 'ORDER_AMOUNT')"
                      + " COMMENT 'test comment'",
                  tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          result = sql("ALTER TABLE %s ADD new_column_2 INT AFTER order_amount", tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);

          Column[] actual =
              catalog
                  .asTableCatalog()
                  .loadTable(NameIdentifier.of(databaseName, tableName))
                  .columns();
          Column[] expected =
              new Column[] {
                Column.of("user_id", Types.IntegerType.get(), "USER_ID"),
                Column.of("order_amount", Types.IntegerType.get(), "ORDER_AMOUNT"),
                Column.of("new_column_2", Types.IntegerType.get(), null),
              };
          assertColumns(expected, actual);
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportColumnOperation")
  public void testAlterTableDropColumn() {
    String databaseName = "test_alter_table_drop_column_db";
    String tableName = "test_alter_table_drop_column";
    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          TableResult result =
              sql(
                  "CREATE TABLE %s "
                      + "(user_id INT COMMENT 'USER_ID', "
                      + " order_amount INT COMMENT 'ORDER_AMOUNT')"
                      + " COMMENT 'test comment'",
                  tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          result = sql("ALTER TABLE %s DROP user_id", tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          Column[] actual =
              catalog
                  .asTableCatalog()
                  .loadTable(NameIdentifier.of(databaseName, tableName))
                  .columns();
          Column[] expected =
              new Column[] {Column.of("order_amount", Types.IntegerType.get(), "ORDER_AMOUNT")};
          assertColumns(expected, actual);
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportColumnOperation")
  public void testAlterColumnTypeAndChangeOrder() {
    String databaseName = "test_alter_table_alter_column_db";
    String tableName = "test_alter_table_rename_column";
    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          TableResult result =
              sql(
                  "CREATE TABLE %s "
                      + "(user_id BIGINT COMMENT 'USER_ID', "
                      + " order_amount INT COMMENT 'ORDER_AMOUNT')"
                      + " COMMENT 'test comment'%s",
                  tableName, customTablePropertiesClause("test key", "test value"));
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          result = sql("ALTER TABLE %s MODIFY order_amount INT COMMENT 'new comment2'", tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          result =
              sql("ALTER TABLE %s MODIFY order_amount BIGINT COMMENT 'new comment2'", tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          result = sql("ALTER TABLE %s MODIFY user_id BIGINT COMMENT 'new comment'", tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          result = sql("ALTER TABLE %s MODIFY user_id BIGINT AFTER order_amount", tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          Column[] actual =
              catalog
                  .asTableCatalog()
                  .loadTable(NameIdentifier.of(databaseName, tableName))
                  .columns();
          Column[] expected =
              new Column[] {
                Column.of("order_amount", Types.LongType.get(), "new comment2"),
                Column.of("user_id", Types.LongType.get(), "new comment")
              };
          assertColumns(expected, actual);
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportTableOperation")
  public void testRenameTable() {
    String databaseName = "test_rename_table_db";
    String tableName = "test_rename_table";
    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          TableResult result =
              sql(
                  "CREATE TABLE %s "
                      + "(user_id INT COMMENT 'USER_ID', "
                      + " order_amount INT COMMENT 'ORDER_AMOUNT')"
                      + " COMMENT 'test comment'",
                  tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          String newTableName = "new_rename_table_name";
          result = sql("ALTER TABLE %s RENAME TO %s", tableName, newTableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          Assertions.assertFalse(
              catalog.asTableCatalog().tableExists(NameIdentifier.of(databaseName, tableName)));
          Assertions.assertTrue(
              catalog.asTableCatalog().tableExists(NameIdentifier.of(databaseName, newTableName)));
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportTablePropertiesOperation")
  public void testAlterTableProperties() {
    String databaseName = "test_alter_table_properties_db";
    String tableName = "test_alter_table_properties";
    doWithSchema(
        currentCatalog(),
        databaseName,
        catalog -> {
          TableResult result =
              sql(
                  "CREATE TABLE %s "
                      + "(user_id INT COMMENT 'USER_ID', "
                      + " order_amount INT COMMENT 'ORDER_AMOUNT')"
                      + " COMMENT 'test comment'"
                      + " WITH ("
                      + "'%s' = '%s')",
                  tableName, "key", "value");
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          result = sql("ALTER TABLE %s SET ('key2' = 'value2', 'key' = 'value1')", tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);
          Map<String, String> properties =
              catalog
                  .asTableCatalog()
                  .loadTable(NameIdentifier.of(databaseName, tableName))
                  .properties();

          Assertions.assertEquals("value1", properties.get("key"));
          Assertions.assertEquals("value2", properties.get("key2"));
          result = sql("ALTER TABLE %s RESET ('key2')", tableName);
          TestUtils.assertTableResult(result, ResultKind.SUCCESS);

          properties =
              catalog
                  .asTableCatalog()
                  .loadTable(NameIdentifier.of(databaseName, tableName))
                  .properties();
          Assertions.assertEquals("value1", properties.get("key"));
          Assertions.assertNull(properties.get("key2"));
        },
        true,
        supportDropCascade());
  }

  public void assertColumns(Column[] expected, Column[] actual) {
    Assertions.assertEquals(expected.length, actual.length);
    for (int i = 0; i < expected.length; i++) {
      Assertions.assertEquals(expected[i].name(), actual[i].name());
      Assertions.assertEquals(expected[i].comment(), actual[i].comment());
      Assertions.assertEquals(
          expected[i].dataType().simpleString(), actual[i].dataType().simpleString());
      if (expected[i].defaultValue().equals(Column.DEFAULT_VALUE_NOT_SET)
          && expected[i].nullable()
          && defaultValueWithNullLiterals()) {
        Assertions.assertEquals(Literals.NULL, actual[i].defaultValue());
      } else {
        Assertions.assertEquals(expected[i].defaultValue(), actual[i].defaultValue());
      }
      Assertions.assertEquals(expected[i].autoIncrement(), actual[i].autoIncrement());
      Assertions.assertEquals(expected[i].nullable(), actual[i].nullable());
    }
  }

  @Test
  @EnabledIf("supportViewOperation")
  public void testCreateView() {
    String schemaName = "test_create_view_db";
    String viewName = "test_view_create";
    String tableName = "test_view_base_table";
    doWithSchema(
        currentCatalog(),
        schemaName,
        catalog -> {
          TestUtils.assertTableResult(
              sql("CREATE TABLE %s (id INT, name STRING)%s", tableName, baseTableConnectorClause()),
              ResultKind.SUCCESS);
          TestUtils.assertTableResult(
              sql(
                  "CREATE VIEW %s COMMENT 'view comment' AS SELECT id, name FROM %s",
                  viewName, tableName),
              ResultKind.SUCCESS);

          ViewCatalog viewCatalog = catalog.asViewCatalog();
          View view = viewCatalog.loadView(NameIdentifier.of(schemaName, viewName));
          Assertions.assertEquals(viewName, view.name());
          Assertions.assertEquals("view comment", view.comment());
          Assertions.assertTrue(view.representations().length >= 1);
          Assertions.assertInstanceOf(SQLRepresentation.class, view.representations()[0]);

          Assertions.assertTrue(tableEnv.getCatalog(catalog.name()).isPresent());
          try {
            CatalogBaseTable flinkTable =
                tableEnv
                    .getCatalog(catalog.name())
                    .get()
                    .getTable(new ObjectPath(schemaName, viewName));
            Assertions.assertEquals(CatalogBaseTable.TableKind.VIEW, flinkTable.getTableKind());
          } catch (TableNotExistException e) {
            Assertions.fail("view should exist in Flink catalog: " + e.getMessage());
          }
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportViewOperation")
  public void testListViews() {
    String schemaName = "test_list_views_db";
    String tableName = "test_list_view_base";
    String view1 = "test_list_view_1";
    String view2 = "test_list_view_2";
    doWithSchema(
        currentCatalog(),
        schemaName,
        catalog -> {
          TestUtils.assertTableResult(
              sql("CREATE TABLE %s (id INT)%s", tableName, baseTableConnectorClause()),
              ResultKind.SUCCESS);
          TestUtils.assertTableResult(
              sql("CREATE VIEW %s AS SELECT id FROM %s", view1, tableName), ResultKind.SUCCESS);
          TestUtils.assertTableResult(
              sql("CREATE VIEW %s AS SELECT id FROM %s", view2, tableName), ResultKind.SUCCESS);

          List<String> views = Arrays.asList(tableEnv.listViews());
          Assertions.assertTrue(views.contains(view1), "view1 not found in SHOW VIEWS");
          Assertions.assertTrue(views.contains(view2), "view2 not found in SHOW VIEWS");
          Assertions.assertFalse(views.contains(tableName), "table should not appear in listViews");

          ViewCatalog viewCatalog = catalog.asViewCatalog();
          NameIdentifier[] gravitinoViews = viewCatalog.listViews(Namespace.of(schemaName));
          List<String> gravitinoViewNames =
              Arrays.stream(gravitinoViews).map(NameIdentifier::name).collect(Collectors.toList());
          Assertions.assertTrue(gravitinoViewNames.contains(view1));
          Assertions.assertTrue(gravitinoViewNames.contains(view2));
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportViewOperation")
  public void testDropView() {
    String schemaName = "test_drop_view_db";
    String tableName = "test_drop_view_base";
    String viewName = "test_view_drop";
    doWithSchema(
        currentCatalog(),
        schemaName,
        catalog -> {
          TestUtils.assertTableResult(
              sql("CREATE TABLE %s (id INT)%s", tableName, baseTableConnectorClause()),
              ResultKind.SUCCESS);
          TestUtils.assertTableResult(
              sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName), ResultKind.SUCCESS);

          ViewCatalog viewCatalog = catalog.asViewCatalog();
          Assertions.assertTrue(
              viewCatalog.viewExists(NameIdentifier.of(schemaName, viewName)),
              "view should exist before drop");

          TestUtils.assertTableResult(sql("DROP VIEW %s", viewName), ResultKind.SUCCESS);

          Assertions.assertFalse(
              viewCatalog.viewExists(NameIdentifier.of(schemaName, viewName)),
              "view should not exist after drop");
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportViewOperation")
  public void testAlterViewRename() {
    String schemaName = "test_rename_view_db";
    String tableName = "test_rename_view_base";
    String viewName = "test_view_rename_src";
    String newViewName = "test_view_rename_dst";
    doWithSchema(
        currentCatalog(),
        schemaName,
        catalog -> {
          TestUtils.assertTableResult(
              sql("CREATE TABLE %s (id INT)%s", tableName, baseTableConnectorClause()),
              ResultKind.SUCCESS);
          TestUtils.assertTableResult(
              sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName), ResultKind.SUCCESS);

          TestUtils.assertTableResult(
              sql("ALTER VIEW %s RENAME TO %s", viewName, newViewName), ResultKind.SUCCESS);

          ViewCatalog viewCatalog = catalog.asViewCatalog();
          Assertions.assertFalse(
              viewCatalog.viewExists(NameIdentifier.of(schemaName, viewName)),
              "old view name should not exist");
          Assertions.assertTrue(
              viewCatalog.viewExists(NameIdentifier.of(schemaName, newViewName)),
              "new view name should exist");
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportViewOperation")
  public void testAlterViewReplaceBody() {
    String schemaName = "test_replace_view_db";
    String tableName = "test_replace_view_base";
    String viewName = "test_view_replace";
    doWithSchema(
        currentCatalog(),
        schemaName,
        catalog -> {
          TestUtils.assertTableResult(
              sql("CREATE TABLE %s (id INT, name STRING)%s", tableName, baseTableConnectorClause()),
              ResultKind.SUCCESS);
          TestUtils.assertTableResult(
              sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName), ResultKind.SUCCESS);

          TestUtils.assertTableResult(
              sql("ALTER VIEW %s AS SELECT id, name FROM %s", viewName, tableName),
              ResultKind.SUCCESS);

          ViewCatalog viewCatalog = catalog.asViewCatalog();
          View view = viewCatalog.loadView(NameIdentifier.of(schemaName, viewName));
          Assertions.assertTrue(view.representations().length >= 1);
          SQLRepresentation rep = (SQLRepresentation) view.representations()[0];
          Assertions.assertTrue(
              rep.sql().contains("name") && rep.sql().contains("id"),
              "updated view SQL should select both id and name columns");
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportViewOperation")
  public void testQueryView() {
    String schemaName = "test_query_view_db";
    String tableName = "test_query_view_base";
    String viewName = "test_view_query";
    doWithSchema(
        currentCatalog(),
        schemaName,
        catalog -> {
          TestUtils.assertTableResult(
              sql("CREATE TABLE %s (id INT, name STRING)%s", tableName, baseTableConnectorClause()),
              ResultKind.SUCCESS);
          TestUtils.assertTableResult(
              sql("CREATE VIEW %s AS SELECT id, name FROM %s WHERE id > 1", viewName, tableName),
              ResultKind.SUCCESS);
          TestUtils.assertTableResult(
              sql("INSERT INTO %s VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')", tableName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(-1L));

          TestUtils.assertTableResult(
              sql("SELECT * FROM %s ORDER BY id", viewName),
              ResultKind.SUCCESS_WITH_CONTENT,
              Row.of(2, "bob"),
              Row.of(3, "carol"));
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportViewOperation")
  public void testCreateViewIfNotExists() {
    String schemaName = "test_create_view_ifte_db";
    String tableName = "test_create_view_ifte_base";
    String viewName = "test_view_ifte";
    doWithSchema(
        currentCatalog(),
        schemaName,
        catalog -> {
          TestUtils.assertTableResult(
              sql("CREATE TABLE %s (id INT)%s", tableName, baseTableConnectorClause()),
              ResultKind.SUCCESS);
          TestUtils.assertTableResult(
              sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName), ResultKind.SUCCESS);

          TestUtils.assertTableResult(
              sql("CREATE VIEW IF NOT EXISTS %s AS SELECT id FROM %s", viewName, tableName),
              ResultKind.SUCCESS);

          ViewCatalog viewCatalog = catalog.asViewCatalog();
          Assertions.assertTrue(viewCatalog.viewExists(NameIdentifier.of(schemaName, viewName)));
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportViewOperation")
  public void testDropViewIfExists() {
    String schemaName = "test_drop_view_ifte_db";
    String tableName = "test_drop_view_ifte_base";
    String viewName = "test_view_drop_ifte";
    doWithSchema(
        currentCatalog(),
        schemaName,
        catalog -> {
          TestUtils.assertTableResult(
              sql("CREATE TABLE %s (id INT)%s", tableName, baseTableConnectorClause()),
              ResultKind.SUCCESS);
          TestUtils.assertTableResult(
              sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName), ResultKind.SUCCESS);

          TestUtils.assertTableResult(sql("DROP VIEW %s", viewName), ResultKind.SUCCESS);

          TestUtils.assertTableResult(sql("DROP VIEW IF EXISTS %s", viewName), ResultKind.SUCCESS);
        },
        true,
        supportDropCascade());
  }

  @Test
  @EnabledIf("supportViewOperation")
  public void testListTablesDoesNotIncludeViews() {
    String schemaName = "test_list_tables_no_views_db";
    String tableName = "test_list_no_view_base";
    String viewName = "test_list_no_view_view";
    doWithSchema(
        currentCatalog(),
        schemaName,
        catalog -> {
          TestUtils.assertTableResult(
              sql("CREATE TABLE %s (id INT)%s", tableName, baseTableConnectorClause()),
              ResultKind.SUCCESS);
          TestUtils.assertTableResult(
              sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName), ResultKind.SUCCESS);

          List<String> tables = Arrays.asList(tableEnv.listTables());
          Assertions.assertTrue(tables.contains(tableName), "table should appear in listTables");
          Assertions.assertFalse(tables.contains(viewName), "view should not appear in listTables");

          List<String> views = Arrays.asList(tableEnv.listViews());
          Assertions.assertTrue(views.contains(viewName), "view should appear in listViews");
          Assertions.assertFalse(views.contains(tableName), "table should not appear in listViews");
        },
        true,
        supportDropCascade());
  }

  private String customTablePropertiesClause(String key, String value) {
    return supportsCustomTableProperties() ? String.format(" WITH ('%s' = '%s')", key, value) : "";
  }
}
