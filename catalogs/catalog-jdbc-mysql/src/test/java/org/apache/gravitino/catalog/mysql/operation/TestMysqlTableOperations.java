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

import static org.apache.gravitino.catalog.mysql.MysqlTablePropertiesMetadata.MYSQL_AUTO_INCREMENT_OFFSET_KEY;
import static org.apache.gravitino.catalog.mysql.MysqlTablePropertiesMetadata.MYSQL_ENGINE_KEY;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.catalog.jdbc.JdbcColumn;
import org.apache.gravitino.catalog.jdbc.JdbcTable;
import org.apache.gravitino.catalog.jdbc.utils.DataSourceUtils;
import org.apache.gravitino.catalog.mysql.converter.MysqlColumnDefaultValueConverter;
import org.apache.gravitino.catalog.mysql.converter.MysqlTypeConverter;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.UnparsedExpression;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Decimal;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.utils.RandomNameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

@Tag("gravitino-docker-test")
public class TestMysqlTableOperations extends TestMysql {
  private static final String DEFAULT_CHARSET = "utf8mb4";
  private static final String DEFAULT_COLLATION = "utf8mb4_0900_ai_ci";
  private static final Type VARCHAR = varchar(255);
  private static final Type VARCHAR_LITERAL = Types.VarCharType.of(255);
  private static final Type INT = Types.IntegerType.get();

  @Test
  void testGeneratedColumnsAndExpressionDefaults() throws Exception {
    String schema = TEST_DB_NAME.toString();
    String name = "generated_and_defaults";
    try (BasicDataSource source =
            (BasicDataSource) DataSourceUtils.createDataSource(getMySQLCatalogProperties());
        Connection connection = source.getConnection();
        Statement statement = connection.createStatement()) {
      connection.setCatalog(schema);
      statement.executeUpdate(
          "CREATE TABLE "
              + name
              + " (a INT DEFAULT (RAND()), b INT GENERATED ALWAYS AS (a * 2) STORED, c INT AS (a + 1) VIRTUAL)");
      try {
        Column[] columns = TABLE_OPERATIONS.load(schema, name).columns();
        Assertions.assertFalse(columns[0].generated());
        Assertions.assertEquals(UnparsedExpression.of("rand()"), columns[0].defaultValue());
        for (int i = 1; i < columns.length; i++) {
          Assertions.assertTrue(columns[i].generated());
          Assertions.assertEquals(Column.DEFAULT_VALUE_NOT_SET, columns[i].defaultValue());
        }
      } finally {
        statement.executeUpdate("DROP TABLE " + name);
      }
    }
  }

  @Test
  void testVariableLengthBinary() throws Exception {
    String schema = TEST_DB_NAME.toString();
    String name = RandomNameUtils.genRandomName("binary_");
    Type binary = Types.BinaryType.get();
    JdbcColumn column = JdbcColumn.builder().withName("created").withType(binary).build();
    TABLE_OPERATIONS.create(
        schema,
        name,
        new JdbcColumn[] {column},
        null,
        Collections.emptyMap(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        Indexes.EMPTY_INDEXES);
    try {
      TABLE_OPERATIONS.alterTable(
          schema, name, TableChange.addColumn(new String[] {"added"}, binary));
      var loaded = TABLE_OPERATIONS.load(schema, name).columns();
      Assertions.assertEquals(binary, loaded[0].dataType());
      Assertions.assertEquals(binary, loaded[1].dataType());
      try (BasicDataSource source =
              (BasicDataSource) DataSourceUtils.createDataSource(getMySQLCatalogProperties());
          Connection connection = source.getConnection();
          Statement statement = connection.createStatement()) {
        connection.setCatalog(schema);
        statement.executeUpdate("INSERT INTO `" + name + "` VALUES (0x0102, 0x000102)");
        try (ResultSet row = statement.executeQuery("SELECT * FROM `" + name + "`")) {
          Assertions.assertTrue(row.next());
          Assertions.assertArrayEquals(new byte[] {1, 2}, row.getBytes(1));
          Assertions.assertArrayEquals(new byte[] {0, 1, 2}, row.getBytes(2));
        }
      }
    } finally {
      TABLE_OPERATIONS.drop(schema, name);
    }
  }

  @Test
  void testNativeQuotedTableAndColumnLifecycle() {
    String schema = TEST_DB_NAME.toString();
    String tableName = "native`table ; --";
    String columnName = "native`column\\name' ; --";
    String renamed = "native_renamed_table";
    JdbcColumn column =
        JdbcColumn.builder()
            .withName(columnName)
            .withType(Types.IntegerType.get())
            .withNullable(true)
            .build();
    try {
      TABLE_OPERATIONS.create(
          schema,
          tableName,
          new JdbcColumn[] {column},
          null,
          Collections.emptyMap(),
          Transforms.EMPTY_TRANSFORM,
          Distributions.NONE,
          Indexes.EMPTY_INDEXES);
      Assertions.assertEquals(
          columnName, TABLE_OPERATIONS.load(schema, tableName).columns()[0].name());
      TABLE_OPERATIONS.alterTable(
          schema, tableName, TableChange.updateColumnComment(new String[] {columnName}, "changed"));
      Assertions.assertEquals(
          "changed", TABLE_OPERATIONS.load(schema, tableName).columns()[0].comment());
      TABLE_OPERATIONS.alterTable(
          schema, tableName, TableChange.renameColumn(new String[] {columnName}, "renamed_column"));
      Assertions.assertEquals(
          "renamed_column", TABLE_OPERATIONS.load(schema, tableName).columns()[0].name());
      TABLE_OPERATIONS.rename(schema, tableName, renamed);
      Assertions.assertEquals(
          "renamed_column", TABLE_OPERATIONS.load(schema, renamed).columns()[0].name());
      Assertions.assertTrue(TABLE_OPERATIONS.drop(schema, renamed));
    } finally {
      TABLE_OPERATIONS.drop(schema, tableName);
      TABLE_OPERATIONS.drop(schema, renamed);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "+00:00, 12:34:56.123456", "+08:00, 12:34:56.123456", "-07:00, 12:34:56.123456",
    "+00:00, 12:34:00", "+08:00, 12:34:00", "-07:00, 12:34:00",
    "+00:00, 00:00:00", "+08:00, 00:00:00", "-07:00, 00:00:00"
  })
  void testZonedTimestampDefaultsPreserveInstantOnCreateAndAlter(String timeZone, String time)
      throws Exception {
    for (boolean zoned : new boolean[] {true, false}) {
      String table = RandomNameUtils.genRandomName("timestamp_defaults");
      OffsetDateTime value = OffsetDateTime.parse("2026-11-04T" + time + "Z");
      try (BasicDataSource dataSource =
          (BasicDataSource) DataSourceUtils.createDataSource(getMySQLCatalogProperties())) {
        dataSource.setConnectionInitSqls(List.of("SET time_zone = '" + timeZone + "'"));
        MysqlTableOperations operations = new MysqlTableOperations();
        operations.initialize(
            dataSource,
            JDBC_EXCEPTION_CONVERTER,
            new MysqlTypeConverter(),
            new MysqlColumnDefaultValueConverter(),
            Collections.emptyMap());
        operations.create(
            TEST_DB_NAME.toString(),
            table,
            new JdbcColumn[] {
              JdbcColumn.builder()
                  .withName("ts")
                  .withType(
                      zoned
                          ? Types.TimestampType.withTimeZone(6)
                          : Types.TimestampType.withoutTimeZone(6))
                  .withNullable(true)
                  .withDefaultValue(
                      zoned
                          ? Literals.of(value, Types.TimestampType.withTimeZone())
                          : Literals.timestampLiteral(value.toLocalDateTime()))
                  .build()
            },
            null,
            Collections.emptyMap(),
            null,
            Distributions.NONE,
            Indexes.EMPTY_INDEXES);
        try (Connection connection = dataSource.getConnection();
            Statement statement = connection.createStatement()) {
          String qualified = "`" + TEST_DB_NAME + "`.`" + table + "`";
          for (int iteration = 0; iteration < 2; iteration++) {
            if (iteration == 1) {
              statement.executeUpdate("DELETE FROM " + qualified);
              value = value.plusDays(1);
              operations.alterTable(
                  TEST_DB_NAME.toString(),
                  table,
                  TableChange.updateColumnDefaultValue(
                      new String[] {"ts"},
                      DTOConverters.toFunctionArg(
                          zoned
                              ? Literals.of(value, Types.TimestampType.withTimeZone())
                              : Literals.timestampLiteral(value.toLocalDateTime()))));
            }
            statement.executeUpdate("INSERT INTO " + qualified + " () VALUES ()");
            try (ResultSet result =
                statement.executeQuery(
                    "SELECT UNIX_TIMESTAMP(ts), @@session.time_zone, DATE_FORMAT(ts, '%Y-%m-%d %H:%i:%s.%f') FROM "
                        + qualified)) {
              Assertions.assertTrue(result.next());
              if (zoned) {
                Assertions.assertEquals(
                    0,
                    BigDecimal.valueOf(value.toEpochSecond())
                        .add(BigDecimal.valueOf(value.getNano(), 9))
                        .compareTo(result.getBigDecimal(1)));
              } else {
                Assertions.assertEquals(
                    value
                        .toLocalDateTime()
                        .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS")),
                    result.getString(3));
              }
              Assertions.assertEquals(timeZone, result.getString(2));
            }
          }
        } finally {
          operations.drop(TEST_DB_NAME.toString(), table);
        }
      }
    }
  }

  @Test
  public void testOperationTable() {
    String tableName = RandomStringUtils.randomAlphabetic(16) + "_op_table";
    String tableComment = "test_comment";
    List<JdbcColumn> columns = new ArrayList<>();
    columns.add(
        JdbcColumn.builder()
            .withName("col_1")
            .withType(VARCHAR)
            .withComment("test_comment")
            .withNullable(true)
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_2")
            .withType(INT)
            .withNullable(false)
            .withComment("set primary key")
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_3")
            .withType(INT)
            .withNullable(true)
            .withDefaultValue(Literals.NULL)
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_4")
            .withType(VARCHAR)
            .withDefaultValue(Literals.of("hello world", VARCHAR_LITERAL))
            .withNullable(false)
            .build());
    Map<String, String> properties = new HashMap<>();
    properties.put(MYSQL_AUTO_INCREMENT_OFFSET_KEY, "10");

    Index[] indexes = new Index[] {Indexes.unique("test", new String[][] {{"col_1"}, {"col_2"}})};
    // create table
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        columns.toArray(new JdbcColumn[0]),
        tableComment,
        properties,
        null,
        Distributions.NONE,
        indexes);

    // list table
    List<String> tables = TABLE_OPERATIONS.listTables(TEST_DB_NAME.toString());
    Assertions.assertTrue(tables.contains(tableName));

    // load table
    JdbcTable load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    assertionsTableInfo(
        tableName, tableComment, columns, properties, indexes, Transforms.EMPTY_TRANSFORM, load);

    // rename table
    String newName = "new_table";
    Assertions.assertDoesNotThrow(
        () -> TABLE_OPERATIONS.rename(TEST_DB_NAME.toString(), tableName, newName));
    Assertions.assertDoesNotThrow(() -> TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), newName));

    // alter table
    JdbcColumn newColumn =
        JdbcColumn.builder()
            .withName("col_5")
            .withType(VARCHAR)
            .withComment("new_add")
            .withNullable(true)
            .withDefaultValue(Literals.of("hello test", VARCHAR_LITERAL))
            .build();
    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        newName,
        TableChange.addColumn(
            new String[] {newColumn.name()},
            newColumn.dataType(),
            newColumn.comment(),
            TableChange.ColumnPosition.after("col_1"),
            newColumn.defaultValue()),
        TableChange.setProperty(MYSQL_ENGINE_KEY, "InnoDB"));
    properties.put(MYSQL_ENGINE_KEY, "InnoDB");
    load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), newName);
    List<JdbcColumn> alterColumns =
        new ArrayList<JdbcColumn>() {
          {
            add(columns.get(0));
            add(newColumn);
            add(columns.get(1));
            add(columns.get(2));
            add(columns.get(3));
          }
        };
    assertionsTableInfo(
        newName, tableComment, alterColumns, properties, indexes, Transforms.EMPTY_TRANSFORM, load);

    // Reject an unsupported engine before generating or executing DDL.
    TableChange setProperty = TableChange.setProperty(MYSQL_ENGINE_KEY, "ABC");
    IllegalArgumentException invalidEngine =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> TABLE_OPERATIONS.alterTable(TEST_DB_NAME.toString(), newName, setProperty));
    Assertions.assertTrue(invalidEngine.getMessage().contains("engine"));

    // delete column
    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        newName,
        TableChange.deleteColumn(new String[] {newColumn.name()}, true));
    load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), newName);
    assertionsTableInfo(
        newName, tableComment, columns, properties, indexes, Transforms.EMPTY_TRANSFORM, load);

    TableChange deleteColumn = TableChange.deleteColumn(new String[] {newColumn.name()}, false);
    IllegalArgumentException illegalArgumentException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> TABLE_OPERATIONS.alterTable(TEST_DB_NAME.toString(), newName, deleteColumn));
    Assertions.assertEquals(
        "Delete column does not exist: " + newColumn.name(), illegalArgumentException.getMessage());
    Assertions.assertDoesNotThrow(
        () ->
            TABLE_OPERATIONS.alterTable(
                TEST_DB_NAME.toString(),
                newName,
                TableChange.deleteColumn(new String[] {newColumn.name()}, true)));

    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        newName,
        TableChange.deleteColumn(new String[] {newColumn.name()}, true));
    Assertions.assertTrue(
        TABLE_OPERATIONS.drop(TEST_DB_NAME.toString(), newName), "table should be dropped");
    Assertions.assertFalse(
        TABLE_OPERATIONS.drop(TEST_DB_NAME.toString(), newName), "table should be non-existent");
  }

  @Test
  public void testAlterTableUpdateColumnTypeKeepsDefaultValue() {
    String tableName = RandomStringUtils.randomAlphabetic(16) + "_type_default_table";
    JdbcColumn col_1 =
        JdbcColumn.builder().withName("col_1").withType(INT).withNullable(false).build();
    JdbcColumn col_2 =
        JdbcColumn.builder()
            .withName("col_2")
            .withType(varchar(16))
            .withDefaultValue(Literals.of("new", Types.VarCharType.of(16)))
            .withNullable(false)
            .build();
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        new JdbcColumn[] {col_1, col_2},
        "test_comment",
        new HashMap<>(),
        null,
        Distributions.NONE,
        new Index[0]);

    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.updateColumnType(new String[] {col_2.name()}, varchar(32)));

    JdbcTable load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    Column updated = load.columns()[1];
    Assertions.assertEquals(varchar(32), updated.dataType());
    Assertions.assertEquals(Literals.of("new", Types.VarCharType.of(32)), updated.defaultValue());
  }

  @Test
  public void testUpdateColumnPositionWithSpecialReferenceColumn() {
    String tableName = RandomStringUtils.randomAlphabetic(16) + "_position_table";
    JdbcColumn[] columns =
        new JdbcColumn[] {
          JdbcColumn.builder().withName("id").withType(INT).withNullable(false).build(),
          JdbcColumn.builder().withName("status").withType(VARCHAR).build(),
          JdbcColumn.builder().withName("order-id").withType(VARCHAR).build(),
          JdbcColumn.builder().withName("key").withType(VARCHAR).build()
        };
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        columns,
        "test_comment",
        new HashMap<>(),
        null,
        Distributions.NONE,
        new Index[0]);

    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.updateColumnPosition(
            new String[] {"status"}, TableChange.ColumnPosition.after("order-id")));
    JdbcTable load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    Assertions.assertArrayEquals(
        new String[] {"id", "order-id", "status", "key"},
        Arrays.stream(load.columns()).map(Column::name).toArray(String[]::new));

    // A null position moves the column after the last column `key`, a reserved word.
    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.updateColumnPosition(new String[] {"id"}, null));
    load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    Assertions.assertArrayEquals(
        new String[] {"order-id", "status", "key", "id"},
        Arrays.stream(load.columns()).map(Column::name).toArray(String[]::new));
  }

  @Test
  public void testAlterTable() {
    String tableName = RandomStringUtils.randomAlphabetic(16) + "_al_table";
    String tableComment = "test_comment";
    List<JdbcColumn> columns = new ArrayList<>();
    JdbcColumn col_1 =
        JdbcColumn.builder()
            .withName("col_1")
            .withType(INT)
            .withComment("id")
            .withNullable(false)
            .build();
    columns.add(col_1);
    JdbcColumn col_2 =
        JdbcColumn.builder()
            .withName("col_2")
            .withType(VARCHAR)
            .withComment("name")
            .withDefaultValue(Literals.of("hello world", VARCHAR_LITERAL))
            .withNullable(false)
            .build();
    columns.add(col_2);
    JdbcColumn col_3 =
        JdbcColumn.builder()
            .withName("col_3")
            .withType(VARCHAR)
            .withComment("name")
            .withDefaultValue(Literals.NULL)
            .build();
    // `col_1` int NOT NULL COMMENT 'id' ,
    // `col_2` varchar(255) NOT NULL DEFAULT 'hello world' COMMENT 'name' ,
    // `col_3` varchar(255) NULL DEFAULT NULL COMMENT 'name' ,
    columns.add(col_3);
    Map<String, String> properties = new HashMap<>();

    Index[] indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_1"}, {"col_2"}}),
          Indexes.unique("uk_2", new String[][] {{"col_1"}, {"col_2"}})
        };
    // create table
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        columns.toArray(new JdbcColumn[0]),
        tableComment,
        properties,
        null,
        Distributions.NONE,
        indexes);
    JdbcTable load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    assertionsTableInfo(
        tableName, tableComment, columns, properties, indexes, Transforms.EMPTY_TRANSFORM, load);

    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.updateColumnType(new String[] {col_1.name()}, VARCHAR));

    load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);

    // After modifying the type, some attributes of the corresponding column are not
    // supported.
    columns.clear();
    col_1 =
        JdbcColumn.builder()
            .withName(col_1.name())
            .withType(VARCHAR)
            .withComment(col_1.comment())
            .withNullable(col_1.nullable())
            .withDefaultValue(col_1.defaultValue())
            .build();
    columns.add(col_1);
    columns.add(col_2);
    columns.add(col_3);
    assertionsTableInfo(
        tableName, tableComment, columns, properties, indexes, Transforms.EMPTY_TRANSFORM, load);

    String newComment = "new_comment";
    // update table comment and column comment
    // `col_1` int NOT NULL COMMENT 'id' ,
    // `col_2` varchar(255) NOT NULL DEFAULT 'hello world' COMMENT 'new_comment' ,
    // `col_3` varchar(255) NULL DEFAULT NULL COMMENT 'name' ,
    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.updateColumnType(new String[] {col_1.name()}, INT),
        TableChange.updateColumnComment(new String[] {col_2.name()}, newComment));
    load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);

    columns.clear();
    col_1 =
        JdbcColumn.builder()
            .withName(col_1.name())
            .withType(INT)
            .withComment(col_1.comment())
            .withAutoIncrement(col_1.autoIncrement())
            .withNullable(col_1.nullable())
            .withDefaultValue(col_1.defaultValue())
            .build();
    col_2 =
        JdbcColumn.builder()
            .withName(col_2.name())
            .withType(col_2.dataType())
            .withComment(newComment)
            .withAutoIncrement(col_2.autoIncrement())
            .withNullable(col_2.nullable())
            .withDefaultValue(col_2.defaultValue())
            .build();
    columns.add(col_1);
    columns.add(col_2);
    columns.add(col_3);
    assertionsTableInfo(
        tableName, tableComment, columns, properties, indexes, Transforms.EMPTY_TRANSFORM, load);

    String newColName_1 = "new_col_1";
    String newColName_2 = "new_col_2";
    // rename column
    // update table comment and column comment
    // `new_col_1` int NOT NULL COMMENT 'id' ,
    // `new_col_2` varchar(255) NOT NULL DEFAULT 'hello world' COMMENT 'new_comment'
    // ,
    // `col_3` varchar(255) NULL DEFAULT NULL COMMENT 'name' ,
    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.renameColumn(new String[] {col_1.name()}, newColName_1),
        TableChange.renameColumn(new String[] {col_2.name()}, newColName_2));

    load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);

    columns.clear();
    col_1 =
        JdbcColumn.builder()
            .withName(newColName_1)
            .withType(col_1.dataType())
            .withComment(col_1.comment())
            .withAutoIncrement(col_1.autoIncrement())
            .withNullable(col_1.nullable())
            .withDefaultValue(col_1.defaultValue())
            .build();
    col_2 =
        JdbcColumn.builder()
            .withName(newColName_2)
            .withType(col_2.dataType())
            .withComment(col_2.comment())
            .withAutoIncrement(col_2.autoIncrement())
            .withNullable(col_2.nullable())
            .withDefaultValue(col_2.defaultValue())
            .build();
    columns.add(col_1);
    columns.add(col_2);
    columns.add(col_3);
    assertionsTableInfo(
        tableName, tableComment, columns, properties, indexes, Transforms.EMPTY_TRANSFORM, load);

    newComment = "txt3";
    String newCol2Comment = "xxx";
    // update column position 、comment and add column、set table properties
    // `new_col_2` varchar(255) NOT NULL DEFAULT 'hello world' COMMENT 'xxx' ,
    // `new_col_1` int NOT NULL COMMENT 'id' ,
    // `col_3` varchar(255) NULL DEFAULT NULL COMMENT 'name' ,
    // `col_4` varchar(255) NOT NULL COMMENT 'txt4' ,
    // `col_5` varchar(255) COMMENT 'hello world' DEFAULT 'hello world' ,
    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.updateColumnPosition(
            new String[] {newColName_1}, TableChange.ColumnPosition.after(newColName_2)),
        TableChange.updateComment(newComment),
        TableChange.addColumn(new String[] {"col_4"}, VARCHAR, "txt4", false),
        TableChange.updateColumnComment(new String[] {newColName_2}, newCol2Comment),
        TableChange.addColumn(
            new String[] {"col_5"}, VARCHAR, "txt5", Literals.of("hello world", VARCHAR_LITERAL)));
    load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);

    columns.clear();

    columns.add(
        JdbcColumn.builder()
            .withName(col_2.name())
            .withType(col_2.dataType())
            .withComment(newCol2Comment)
            .withAutoIncrement(col_2.autoIncrement())
            .withDefaultValue(col_2.defaultValue())
            .withNullable(col_2.nullable())
            .build());
    columns.add(col_1);
    columns.add(col_3);
    columns.add(
        JdbcColumn.builder()
            .withName("col_4")
            .withType(VARCHAR)
            .withComment("txt4")
            .withDefaultValue(Column.DEFAULT_VALUE_NOT_SET)
            .withNullable(false)
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_5")
            .withType(VARCHAR)
            .withComment("txt5")
            .withDefaultValue(Literals.of("hello world", VARCHAR_LITERAL))
            .withNullable(true)
            .build());
    assertionsTableInfo(
        tableName, newComment, columns, properties, indexes, Transforms.EMPTY_TRANSFORM, load);

    // `new_col_2` varchar(255) NOT NULL DEFAULT 'hello world' COMMENT 'xxx' ,
    // `col_3` varchar(255) NULL DEFAULT NULL COMMENT 'name' ,
    // `col_4` varchar(255) NULL COMMENT 'txt4' ,
    // `col_5` varchar(255) COMMENT 'hello world' DEFAULT 'hello world' ,
    // `new_col_1` int NOT NULL COMMENT 'id' ,
    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.updateColumnPosition(new String[] {columns.get(1).name()}, null),
        TableChange.updateColumnNullability(
            new String[] {columns.get(3).name()}, !columns.get(3).nullable()));

    load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    col_1 = columns.remove(1);
    JdbcColumn col3 = columns.remove(1);
    JdbcColumn col_4 = columns.remove(1);
    JdbcColumn col_5 = columns.remove(1);
    columns.clear();

    columns.add(
        JdbcColumn.builder()
            .withName("new_col_2")
            .withType(VARCHAR)
            .withNullable(false)
            .withComment("xxx")
            .withDefaultValue(Literals.of("hello world", VARCHAR_LITERAL))
            .build());
    columns.add(col3);
    columns.add(
        JdbcColumn.builder()
            .withName(col_4.name())
            .withType(col_4.dataType())
            .withNullable(!col_4.nullable())
            .withComment(col_4.comment())
            .withDefaultValue(col_4.defaultValue())
            .build());
    columns.add(col_5);
    columns.add(col_1);

    assertionsTableInfo(
        tableName, newComment, columns, properties, indexes, Transforms.EMPTY_TRANSFORM, load);

    // A nullable column whose default is NULL can be changed to not null.
    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.updateColumnNullability(new String[] {col3.name()}, false));
    load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    JdbcColumn updatedCol3 =
        (JdbcColumn)
            Arrays.stream(load.columns())
                .filter(c -> c.name().equals(col3.name()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Column not found: " + col3.name()));
    Assertions.assertFalse(updatedCol3.nullable());
    Assertions.assertEquals(Column.DEFAULT_VALUE_NOT_SET, updatedCol3.defaultValue());
  }

  @Test
  public void testAlterTableUpdateColumnDefaultValue() {
    String tableName = RandomNameUtils.genRandomName("properties_table_");
    String tableComment = "test_comment";
    List<JdbcColumn> columns = new ArrayList<>();
    columns.add(
        JdbcColumn.builder()
            .withName("col_1")
            .withType(Types.DecimalType.of(10, 2))
            .withComment("test_decimal")
            .withNullable(false)
            .withDefaultValue(Literals.decimalLiteral(Decimal.of("0.00", 10, 2)))
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_2")
            .withType(Types.LongType.get())
            .withNullable(false)
            .withDefaultValue(Literals.longLiteral(0L))
            .withComment("long type")
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_3")
            .withType(Types.TimestampType.withoutTimeZone(0))
            // MySQL 5.7 doesn't support nullable timestamp
            .withNullable(false)
            .withComment("timestamp")
            .withDefaultValue(Literals.timestampLiteral(LocalDateTime.parse("2013-01-01T00:00:00")))
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_4")
            .withType(VARCHAR)
            .withNullable(false)
            .withComment("varchar")
            .withDefaultValue(Literals.of("hello", VARCHAR_LITERAL))
            .build());
    Map<String, String> properties = new HashMap<>();

    Index[] indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_2"}}),
          Indexes.unique("uk_col_4", new String[][] {{"col_4"}})
        };
    // create table
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        columns.toArray(new JdbcColumn[0]),
        tableComment,
        properties,
        null,
        Distributions.NONE,
        indexes);

    JdbcTable loaded = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    assertionsTableInfo(
        tableName, tableComment, columns, properties, indexes, Transforms.EMPTY_TRANSFORM, loaded);

    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.updateColumnDefaultValue(
            new String[] {columns.get(0).name()},
            Literals.decimalLiteral(Decimal.of("1.23", 10, 2))),
        TableChange.updateColumnDefaultValue(
            new String[] {columns.get(1).name()}, Literals.longLiteral(1L)),
        TableChange.updateColumnDefaultValue(
            new String[] {columns.get(2).name()},
            Literals.timestampLiteral(LocalDateTime.parse("2024-04-01T00:00:00"))),
        TableChange.updateColumnDefaultValue(
            new String[] {columns.get(3).name()}, Literals.of("world", VARCHAR_LITERAL)));

    loaded = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    Assertions.assertEquals(
        Literals.decimalLiteral(Decimal.of("1.234", 10, 2)), loaded.columns()[0].defaultValue());
    Assertions.assertEquals(Literals.longLiteral(1L), loaded.columns()[1].defaultValue());
    Assertions.assertEquals(
        Literals.timestampLiteral(LocalDateTime.parse("2024-04-01T00:00:00")),
        loaded.columns()[2].defaultValue());
    Assertions.assertEquals(
        Literals.of("world", VARCHAR_LITERAL), loaded.columns()[3].defaultValue());
  }

  @Test
  public void testUpdateColumnDefaultValueKeepsAutoIncrement() {
    String tableName = RandomNameUtils.genRandomName("auto_increment_table_");
    JdbcColumn[] columns = {
      JdbcColumn.builder()
          .withName("col_1")
          .withType(Types.LongType.get())
          .withAutoIncrement(true)
          .withNullable(false)
          .build(),
      JdbcColumn.builder().withName("col_2").withType(VARCHAR).withNullable(false).build()
    };
    Index[] indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_2"}}),
          Indexes.unique("uk_col_1", new String[][] {{"col_1"}})
        };
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        columns,
        "test_comment",
        new HashMap<>(),
        null,
        Distributions.NONE,
        indexes);

    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.updateColumnDefaultValue(new String[] {"col_1"}, Column.DEFAULT_VALUE_NOT_SET));

    JdbcTable loaded = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    Assertions.assertTrue(loaded.columns()[0].autoIncrement());
  }

  @Test
  public void testCreateAndLoadTable() {
    String tableName = RandomStringUtils.randomAlphabetic(16) + "_cl_table";
    String tableComment = "test_comment";
    List<JdbcColumn> columns = new ArrayList<>();
    columns.add(
        JdbcColumn.builder()
            .withName("col_1")
            .withType(Types.DecimalType.of(10, 2))
            .withComment("test_decimal")
            .withNullable(false)
            .withDefaultValue(Literals.decimalLiteral(Decimal.of("0.00", 10, 2)))
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_2")
            .withType(Types.LongType.get())
            .withNullable(false)
            .withDefaultValue(Literals.longLiteral(0L))
            .withComment("long type")
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_3")
            .withType(Types.TimestampType.withoutTimeZone(0))
            // MySQL 5.7 doesn't support nullable timestamp
            .withNullable(false)
            .withComment("timestamp")
            .withDefaultValue(Literals.timestampLiteral(LocalDateTime.parse("2013-01-01T00:00:00")))
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_4")
            .withType(Types.DateType.get())
            .withNullable(true)
            .withComment("date")
            .withDefaultValue(Column.DEFAULT_VALUE_NOT_SET)
            .build());
    Map<String, String> properties = new HashMap<>();

    Index[] indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_2"}}),
          Indexes.unique("uk_col_4", new String[][] {{"col_4"}})
        };
    // create table
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        columns.toArray(new JdbcColumn[0]),
        tableComment,
        properties,
        null,
        Distributions.NONE,
        indexes);

    JdbcTable loaded = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    assertionsTableInfo(
        tableName, tableComment, columns, properties, indexes, Transforms.EMPTY_TRANSFORM, loaded);
  }

  @Test
  public void testClearCommentsWithNull() {
    String tableName = RandomStringUtils.randomAlphabetic(16) + "_clear_comment";
    JdbcColumn column =
        JdbcColumn.builder().withName("col_1").withType(INT).withComment("col comment").build();
    try {
      TABLE_OPERATIONS.create(
          TEST_DB_NAME.toString(),
          tableName,
          new JdbcColumn[] {column},
          "table comment",
          new HashMap<>(),
          null,
          Distributions.NONE,
          Indexes.EMPTY_INDEXES);

      TABLE_OPERATIONS.alterTable(
          TEST_DB_NAME.toString(),
          tableName,
          TableChange.updateColumnComment(new String[] {"col_1"}, null),
          TableChange.updateComment(null));

      JdbcTable load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
      Assertions.assertTrue(StringUtils.isEmpty(load.comment()), load.comment());
      Assertions.assertTrue(
          StringUtils.isEmpty(load.columns()[0].comment()), load.columns()[0].comment());
    } finally {
      TABLE_OPERATIONS.drop(TEST_DB_NAME.toString(), tableName);
    }
  }

  @Test
  public void testCreateAllTypeTable() {
    String tableName = RandomNameUtils.genRandomName("type_table_");
    String tableComment = "test_comment";
    List<JdbcColumn> columns = new ArrayList<>();
    columns.add(
        JdbcColumn.builder()
            .withName("col_1")
            .withType(Types.ByteType.get())
            .withNullable(false)
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_2")
            .withType(Types.ShortType.get())
            .withNullable(true)
            .build());
    columns.add(JdbcColumn.builder().withName("col_3").withType(INT).withNullable(false).build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_4")
            .withType(Types.LongType.get())
            .withNullable(false)
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_5")
            .withType(Types.FloatType.get())
            .withNullable(false)
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_6")
            .withType(Types.DoubleType.get())
            .withNullable(false)
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_7")
            .withType(Types.DateType.get())
            .withNullable(false)
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_8")
            .withType(Types.TimeType.of(0))
            .withNullable(false)
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_9")
            .withType(Types.TimestampType.withoutTimeZone(0))
            .withNullable(false)
            .build());
    columns.add(
        JdbcColumn.builder().withName("col_10").withType(Types.DecimalType.of(10, 2)).build());
    columns.add(
        JdbcColumn.builder().withName("col_11").withType(VARCHAR).withNullable(false).build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_12")
            .withType(fixedChar(10))
            .withNullable(false)
            .build());
    columns.add(
        JdbcColumn.builder().withName("col_13").withType(stringType()).withNullable(false).build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_14")
            .withType(Types.BinaryType.get())
            .withNullable(false)
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_15")
            .withType(fixedChar(10))
            .withNullable(false)
            .build());

    // create table
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        columns.toArray(new JdbcColumn[0]),
        tableComment,
        Collections.emptyMap(),
        null,
        Distributions.NONE,
        Indexes.EMPTY_INDEXES);

    JdbcTable load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    assertionsTableInfo(
        tableName,
        tableComment,
        columns,
        Collections.emptyMap(),
        null,
        Transforms.EMPTY_TRANSFORM,
        load);
  }

  @Test
  public void testCreateNotSupportTypeTable() {
    String tableName = RandomNameUtils.genRandomName("type_table_");
    String tableComment = "test_comment";
    List<JdbcColumn> columns = new ArrayList<>();
    List<Type> notSupportType =
        Arrays.asList(
            Types.FixedType.of(10),
            Types.IntervalDayType.get(),
            Types.IntervalYearType.get(),
            Types.UUIDType.get(),
            Types.ListType.of(Types.DateType.get(), true),
            Types.MapType.of(Types.StringType.get(), Types.IntegerType.get(), true),
            Types.UnionType.of(Types.IntegerType.get()),
            Types.StructType.of(
                Types.StructType.Field.notNullField("col_1", Types.IntegerType.get())));

    for (Type type : notSupportType) {
      columns.clear();
      columns.add(
          JdbcColumn.builder().withName("col_1").withType(type).withNullable(false).build());

      JdbcColumn[] jdbcCols = columns.toArray(new JdbcColumn[0]);
      Map<String, String> emptyMap = Collections.emptyMap();
      IllegalArgumentException illegalArgumentException =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () -> {
                TABLE_OPERATIONS.create(
                    TEST_DB_NAME.toString(),
                    tableName,
                    jdbcCols,
                    tableComment,
                    emptyMap,
                    null,
                    Distributions.NONE,
                    Indexes.EMPTY_INDEXES);
              });
      Assertions.assertTrue(
          illegalArgumentException
              .getMessage()
              .contains(
                  String.format(
                      "Couldn't convert Gravitino type %s to MySQL type", type.simpleString())));
    }
  }

  @Test
  public void testCreateMultipleTables() {
    String test_table_1 = "test_table_1";
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        test_table_1,
        new JdbcColumn[] {
          JdbcColumn.builder()
              .withName("col_1")
              .withType(Types.DecimalType.of(10, 2))
              .withComment("test_decimal")
              .withNullable(false)
              .withDefaultValue(Literals.decimalLiteral(Decimal.of("0.00")))
              .build()
        },
        "test_comment",
        null,
        null,
        Distributions.NONE,
        Indexes.EMPTY_INDEXES);

    String testDb = "test_db_2";

    DATABASE_OPERATIONS.create(testDb, null, null);
    List<String> tables = TABLE_OPERATIONS.listTables(testDb);
    Assertions.assertFalse(tables.contains(test_table_1));

    String test_table_2 = "test_table_2";
    TABLE_OPERATIONS.create(
        testDb,
        test_table_2,
        new JdbcColumn[] {
          JdbcColumn.builder()
              .withName("col_1")
              .withType(Types.DecimalType.of(10, 2))
              .withComment("test_decimal")
              .withNullable(false)
              .withDefaultValue(Literals.decimalLiteral(Decimal.of("0.00")))
              .build()
        },
        "test_comment",
        null,
        null,
        Distributions.NONE,
        Indexes.EMPTY_INDEXES);

    tables = TABLE_OPERATIONS.listTables(TEST_DB_NAME.toString());
    Assertions.assertFalse(tables.contains(test_table_2));
  }

  @Test
  public void testLoadTableDefaultProperties() {
    String test_table_1 = RandomNameUtils.genRandomName("properties_table_");
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        test_table_1,
        new JdbcColumn[] {
          JdbcColumn.builder()
              .withName("col_1")
              .withType(Types.DecimalType.of(10, 2))
              .withComment("test_decimal")
              .withNullable(false)
              .build()
        },
        "test_comment",
        null,
        null,
        Distributions.NONE,
        Indexes.EMPTY_INDEXES);
    JdbcTable load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), test_table_1);
    Assertions.assertEquals("InnoDB", load.properties().get(MYSQL_ENGINE_KEY));
  }

  @Test
  public void testAutoIncrement() {
    String tableName = "test_increment_table_1";
    String comment = "test_comment";
    Map<String, String> properties =
        new HashMap<String, String>() {
          {
            put(MYSQL_AUTO_INCREMENT_OFFSET_KEY, "10");
          }
        };
    JdbcColumn[] columns = {
      JdbcColumn.builder()
          .withName("col_1")
          .withType(Types.LongType.get())
          .withComment("id")
          .withAutoIncrement(true)
          .withNullable(false)
          .build(),
      JdbcColumn.builder()
          .withName("col_2")
          .withType(VARCHAR)
          .withComment("city")
          .withNullable(false)
          .build(),
      JdbcColumn.builder()
          .withName("col_3")
          .withType(VARCHAR)
          .withComment("name")
          .withNullable(false)
          .build()
    };
    // Test create increment key for unique index.
    Index[] indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_2"}}),
          Indexes.unique("uk_1", new String[][] {{"col_1"}})
        };
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        columns,
        comment,
        properties,
        null,
        Distributions.NONE,
        indexes);

    JdbcTable table = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    assertionsTableInfo(
        tableName,
        comment,
        Arrays.stream(columns).collect(Collectors.toList()),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);
    TABLE_OPERATIONS.drop(TEST_DB_NAME.toString(), tableName);

    // Test create increment key for primary index.
    indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_1"}}),
          Indexes.unique("uk_2", new String[][] {{"col_2"}})
        };
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        columns,
        comment,
        properties,
        null,
        Distributions.NONE,
        indexes);

    table = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    assertionsTableInfo(
        tableName,
        comment,
        Arrays.stream(columns).collect(Collectors.toList()),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);
    TABLE_OPERATIONS.drop(TEST_DB_NAME.toString(), tableName);

    // Test create increment key for col_1 + col_3 uk.
    indexes = new Index[] {Indexes.unique("uk_2_3", new String[][] {{"col_1"}, {"col_3"}})};
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        columns,
        comment,
        properties,
        null,
        Distributions.NONE,
        indexes);

    table = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    assertionsTableInfo(
        tableName,
        comment,
        Arrays.stream(columns).collect(Collectors.toList()),
        properties,
        indexes,
        Transforms.EMPTY_TRANSFORM,
        table);
    TABLE_OPERATIONS.drop(TEST_DB_NAME.toString(), tableName);

    // Test create auto increment fail
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                TABLE_OPERATIONS.create(
                    TEST_DB_NAME.toString(),
                    tableName,
                    columns,
                    comment,
                    properties,
                    null,
                    Distributions.NONE,
                    Indexes.EMPTY_INDEXES));
    Assertions.assertTrue(
        StringUtils.contains(
            exception.getMessage(),
            "Incorrect table definition; there can be only one auto column and it must be defined as a key"));

    // Test create many auto increment col
    JdbcColumn[] newColumns = {
      columns[0],
      columns[1],
      columns[2],
      JdbcColumn.builder()
          .withName("col_4")
          .withType(Types.IntegerType.get())
          .withComment("test_id")
          .withAutoIncrement(true)
          .withNullable(false)
          .build()
    };

    final Index[] primaryIndex =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_1"}, {"col_4"}}, Map.of())
        };
    exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                TABLE_OPERATIONS.create(
                    TEST_DB_NAME.toString(),
                    tableName,
                    newColumns,
                    comment,
                    properties,
                    null,
                    Distributions.NONE,
                    primaryIndex));
    Assertions.assertTrue(
        StringUtils.contains(
            exception.getMessage(),
            "Only one column can be auto-incremented. There are multiple auto-increment columns in your table: [col_1,col_4]"));
  }

  @Test
  public void testAppendIndexesBuilder() {
    Index[] indexes =
        new Index[] {
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_2"}, {"col_1"}}),
          Indexes.unique("uk_col_4", new String[][] {{"col_4"}}),
          Indexes.unique("uk_col_5", new String[][] {{"col_4"}, {"col_5"}}),
          Indexes.unique("uk_col_6", new String[][] {{"col_4"}, {"col_5"}, {"col_6"}})
        };
    StringBuilder sql = new StringBuilder();
    MysqlTableOperations.appendIndexesSql(indexes, sql);
    String expectedStr =
        ",\n"
            + "CONSTRAINT PRIMARY KEY (`col_2`, `col_1`),\n"
            + "CONSTRAINT `uk_col_4` UNIQUE (`col_4`),\n"
            + "CONSTRAINT `uk_col_5` UNIQUE (`col_4`, `col_5`),\n"
            + "CONSTRAINT `uk_col_6` UNIQUE (`col_4`, `col_5`, `col_6`)";
    Assertions.assertEquals(expectedStr, sql.toString());

    indexes =
        new Index[] {
          Indexes.unique("uk_1", new String[][] {{"col_4"}}),
          Indexes.unique("uk_2", new String[][] {{"col_4"}, {"col_3"}}),
          Indexes.createMysqlPrimaryKey(new String[][] {{"col_2"}, {"col_1"}, {"col_3"}}),
          Indexes.unique("uk_3", new String[][] {{"col_4"}, {"col_5"}, {"col_6"}, {"col_7"}})
        };
    sql = new StringBuilder();
    MysqlTableOperations.appendIndexesSql(indexes, sql);
    expectedStr =
        ",\n"
            + "CONSTRAINT `uk_1` UNIQUE (`col_4`),\n"
            + "CONSTRAINT `uk_2` UNIQUE (`col_4`, `col_3`),\n"
            + "CONSTRAINT PRIMARY KEY (`col_2`, `col_1`, `col_3`),\n"
            + "CONSTRAINT `uk_3` UNIQUE (`col_4`, `col_5`, `col_6`, `col_7`)";
    Assertions.assertEquals(expectedStr, sql.toString());
  }

  @Test
  public void testOperationIndexDefinition() {
    TableChange.AddIndex failIndex =
        new TableChange.AddIndex(Index.IndexType.PRIMARY_KEY, "pk_1", new String[][] {{"col_1"}});
    IllegalArgumentException illegalArgumentException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> MysqlTableOperations.addIndexDefinition(failIndex));
    Assertions.assertTrue(
        illegalArgumentException
            .getMessage()
            .contains("Primary key name must be PRIMARY in MySQL"));

    TableChange.AddIndex successIndex =
        new TableChange.AddIndex(
            Index.IndexType.UNIQUE_KEY, "uk_1", new String[][] {{"col_1"}, {"col_2"}});
    String sql = MysqlTableOperations.addIndexDefinition(successIndex);
    Assertions.assertEquals("ADD UNIQUE INDEX `uk_1` (`col_1`, `col_2`)", sql);

    successIndex =
        new TableChange.AddIndex(
            Index.IndexType.PRIMARY_KEY,
            Indexes.DEFAULT_PRIMARY_KEY_NAME,
            new String[][] {{"col_1"}, {"col_2"}});
    sql = MysqlTableOperations.addIndexDefinition(successIndex);
    Assertions.assertEquals("ADD PRIMARY KEY  (`col_1`, `col_2`)", sql);

    String tableName = RandomStringUtils.randomAlphabetic(16) + "_op_table";
    String tableComment = "test_comment";
    List<JdbcColumn> columns = new ArrayList<>();
    columns.add(
        JdbcColumn.builder()
            .withName("col_1")
            .withType(INT)
            .withComment("id")
            .withNullable(false)
            .build());
    columns.add(
        JdbcColumn.builder()
            .withName("col_2")
            .withType(INT)
            .withNullable(true)
            .withDefaultValue(Literals.NULL)
            .build());
    Map<String, String> properties = new HashMap<>();
    properties.put(MYSQL_AUTO_INCREMENT_OFFSET_KEY, "10");

    Index[] indexes = new Index[] {Indexes.unique("uk_2", new String[][] {{"col_1"}}, Map.of())};
    // create table
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        columns.toArray(new JdbcColumn[0]),
        tableComment,
        properties,
        null,
        Distributions.NONE,
        indexes);

    // load table
    JdbcTable load = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);

    // If ifExists is set to true and the index doesn't exist, no SQL should be generated.
    TableChange.DeleteIndex deleteIndex = new TableChange.DeleteIndex("uk_1", true);
    sql = MysqlTableOperations.deleteIndexDefinition(load, deleteIndex);
    Assertions.assertEquals("", sql);
    Assertions.assertDoesNotThrow(
        () -> TABLE_OPERATIONS.alterTable(TEST_DB_NAME.toString(), tableName, deleteIndex));
    Assertions.assertDoesNotThrow(
        () ->
            TABLE_OPERATIONS.alterTable(
                TEST_DB_NAME.toString(),
                tableName,
                deleteIndex,
                TableChange.updateComment("updated comment")));
    JdbcTable altered = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    Assertions.assertEquals("updated comment", altered.comment());
    Assertions.assertEquals(1, altered.index().length);

    // The index existence check should only verify existence when ifExists is false, preventing
    // failures when dropping non-existent indexes.
    TableChange.DeleteIndex deleteIndex2 = new TableChange.DeleteIndex("uk_1", false);
    IllegalArgumentException thrown =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> MysqlTableOperations.deleteIndexDefinition(load, deleteIndex2));
    Assertions.assertEquals("Index does not exist", thrown.getMessage());

    TableChange.DeleteIndex deleteIndex3 = new TableChange.DeleteIndex("uk_2", false);
    sql = MysqlTableOperations.deleteIndexDefinition(load, deleteIndex3);
    Assertions.assertEquals("DROP INDEX `uk_2`", sql);

    // Index names are matched case-insensitively.
    TableChange.DeleteIndex deleteIndex4 = new TableChange.DeleteIndex("UK_2", true);
    sql = MysqlTableOperations.deleteIndexDefinition(load, deleteIndex4);
    Assertions.assertEquals("DROP INDEX `UK_2`", sql);
    TABLE_OPERATIONS.alterTable(TEST_DB_NAME.toString(), tableName, deleteIndex4);
    Assertions.assertEquals(
        0, TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName).index().length);
  }

  @Test
  public void testCalculateDatetimePrecision() {
    Assertions.assertNull(
        TABLE_OPERATIONS.calculateDatetimePrecision("DATE", 10, 0),
        "DATE type should return 0 precision");

    Assertions.assertEquals(
        1,
        TABLE_OPERATIONS.calculateDatetimePrecision("TIME", 10, 0),
        "TIME type should return 0 precision");

    Assertions.assertEquals(
        3,
        TABLE_OPERATIONS.calculateDatetimePrecision("TIMESTAMP", 23, 0),
        "TIMESTAMP type should return 0 precision");

    Assertions.assertEquals(
        6,
        TABLE_OPERATIONS.calculateDatetimePrecision("DATETIME", 26, 0),
        "TIMESTAMP type should return 0 precision");

    Assertions.assertEquals(
        0,
        TABLE_OPERATIONS.calculateDatetimePrecision("timestamp", 19, 0),
        "Lower case type name should work");

    Assertions.assertNull(
        TABLE_OPERATIONS.calculateDatetimePrecision("VARCHAR", 50, 0),
        "Non-datetime type should return 0 precision");
  }

  @Test
  public void testLoadDatetimePrecisionWithoutDriverSupport() throws Exception {
    // MySQL Connector/J before 8.0.16 reports a COLUMN_SIZE the fractional seconds precision
    // cannot be derived from, which calculateDatetimePrecision signals by returning null. The
    // precision must then be recovered from information_schema instead of being left unset.
    String tableName = RandomStringUtils.randomAlphabetic(16) + "_datetime_precision_table";
    DataSource dataSource = DataSourceUtils.createDataSource(getMySQLCatalogProperties());
    try {
      try (Connection connection = dataSource.getConnection()) {
        connection.setCatalog(TEST_DB_NAME.toString());
        try (Statement statement = connection.createStatement()) {
          statement.execute(
              String.format(
                  "CREATE TABLE `%s` ("
                      + "c_int INT, "
                      + "c_time TIME(3), "
                      + "c_time_no_precision TIME, "
                      + "c_datetime DATETIME(6), "
                      + "c_datetime_no_precision DATETIME, "
                      + "c_timestamp TIMESTAMP(3) NULL)",
                  tableName));
        }
      }

      MysqlTableOperations tableOperations =
          new MysqlTableOperations() {
            @Override
            public Integer calculateDatetimePrecision(String typeName, int columnSize, int scale) {
              return null;
            }
          };
      tableOperations.initialize(
          dataSource,
          JDBC_EXCEPTION_CONVERTER,
          new MysqlTypeConverter(),
          new MysqlColumnDefaultValueConverter(),
          Collections.emptyMap());

      JdbcTable table = tableOperations.load(TEST_DB_NAME.toString(), tableName);
      Map<String, Type> typeByColumn =
          Arrays.stream(table.columns()).collect(Collectors.toMap(Column::name, Column::dataType));

      // A column without a precision must be left untouched by the correction.
      Assertions.assertEquals(Types.IntegerType.get(), typeByColumn.get("c_int"));
      Assertions.assertEquals(Types.TimeType.of(3), typeByColumn.get("c_time"));
      Assertions.assertEquals(Types.TimeType.of(0), typeByColumn.get("c_time_no_precision"));
      Assertions.assertEquals(
          Types.TimestampType.withoutTimeZone(6), typeByColumn.get("c_datetime"));
      Assertions.assertEquals(
          Types.TimestampType.withoutTimeZone(0), typeByColumn.get("c_datetime_no_precision"));
      Assertions.assertEquals(Types.TimestampType.withTimeZone(3), typeByColumn.get("c_timestamp"));
    } finally {
      TABLE_OPERATIONS.drop(TEST_DB_NAME.toString(), tableName);
      DataSourceUtils.closeDataSource(dataSource);
    }
  }

  @Test
  public void testLoadColumnsWithLossyTypeDeclarations() throws Exception {
    // Check native widths alongside types that need information_schema to recover parameters.
    String tableName = RandomStringUtils.randomAlphabetic(16) + "_lossy_type_table";
    DataSource dataSource = DataSourceUtils.createDataSource(getMySQLCatalogProperties());
    try {
      try (Connection connection = dataSource.getConnection()) {
        connection.setCatalog(TEST_DB_NAME.toString());
        try (Statement statement = connection.createStatement()) {
          statement.execute(
              String.format(
                  "CREATE TABLE `%s` ("
                      + "c_int INT, "
                      + "c_varbinary VARBINARY(100), "
                      + "c_enum ENUM('a','b','c'), "
                      + "c_set SET('x','y','z'), "
                      + "c_bit BIT(8), "
                      + "c_bit1 BIT(1), "
                      + "c_binary1 BINARY(1), "
                      + "c_binary BINARY(16), "
                      + "c_binary0 BINARY(0), c_char0 CHAR(0), c_varchar0 VARCHAR(0))",
                  tableName));
        }
      }
    } finally {
      DataSourceUtils.closeDataSource(dataSource);
    }

    JdbcTable table = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
    Map<String, Type> typeByColumn =
        Arrays.stream(table.columns()).collect(Collectors.toMap(Column::name, Column::dataType));

    // A plain, non-candidate column must be left untouched by the correction.
    Assertions.assertEquals(Types.IntegerType.get(), typeByColumn.get("c_int"));
    Assertions.assertEquals(
        Types.ExternalType.of("varbinary(100)"), typeByColumn.get("c_varbinary"));
    Assertions.assertEquals(Types.ExternalType.of("enum('a','b','c')"), typeByColumn.get("c_enum"));
    Assertions.assertEquals(Types.ExternalType.of("set('x','y','z')"), typeByColumn.get("c_set"));
    Assertions.assertEquals(Types.ExternalType.of("bit(8)"), typeByColumn.get("c_bit"));
    Assertions.assertEquals(Types.ExternalType.of("binary(16)"), typeByColumn.get("c_binary"));
    Assertions.assertEquals(Types.BooleanType.get(), typeByColumn.get("c_bit1"));
    Assertions.assertEquals(Types.ExternalType.of("binary(1)"), typeByColumn.get("c_binary1"));
    Assertions.assertEquals(Types.ExternalType.of("binary(0)"), typeByColumn.get("c_binary0"));
    Assertions.assertEquals(Types.ExternalType.of("char(0)"), typeByColumn.get("c_char0"));
    Assertions.assertEquals(Types.ExternalType.of("varchar(0)"), typeByColumn.get("c_varchar0"));
    TABLE_OPERATIONS.alterTable(
        TEST_DB_NAME.toString(),
        tableName,
        TableChange.updateColumnComment(new String[] {"c_binary1"}, "fixed width"),
        TableChange.updateColumnComment(new String[] {"c_binary0"}, "zero width"),
        TableChange.updateColumnComment(new String[] {"c_char0"}, "zero width"),
        TableChange.updateColumnComment(new String[] {"c_varchar0"}, "zero width"));
    Map<String, Type> reloaded =
        Arrays.stream(TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName).columns())
            .collect(Collectors.toMap(Column::name, Column::dataType));
    Assertions.assertEquals(typeByColumn, reloaded);

    TABLE_OPERATIONS.drop(TEST_DB_NAME.toString(), tableName);
  }

  @Test
  public void testCalculateDatetimePrecisionWithUnsupportedDriverVersion() {
    MysqlTableOperations operationsWithOldDriver =
        new MysqlTableOperations() {
          @Override
          public String getMySQLDriverVersion() {
            return "mysql-connector-java-8.0.11 (Revision: a0ca826f5cdf51a98356fdfb1bf251eb042f80bf)";
          }

          @Override
          public boolean isMySQLDriverVersionSupported(String driverVersion) {
            return false; // Simulate old driver
          }
        };

    Assertions.assertNull(
        operationsWithOldDriver.calculateDatetimePrecision("TIMESTAMP", 26, 0),
        "TIMESTAMP type should return null for unsupported driver version");

    Assertions.assertNull(
        operationsWithOldDriver.calculateDatetimePrecision("DATETIME", 26, 0),
        "DATETIME type should return null for unsupported driver version");

    Assertions.assertNull(
        operationsWithOldDriver.calculateDatetimePrecision("TIME", 16, 0),
        "TIME type should return null for unsupported driver version");
  }

  @ParameterizedTest
  @ValueSource(strings = {"O'Brien", "quote\\' and \\new\\path; \"double\"", "ends with \\"})
  void testStringDefaultValueRoundTrips(String defaultValue) {
    String tableName = RandomNameUtils.genRandomName("mysql_default_round_trip");
    JdbcColumn column =
        JdbcColumn.builder()
            .withName("col1")
            .withType(VARCHAR)
            .withNullable(true)
            .withDefaultValue(Literals.varcharLiteral(255, defaultValue))
            .build();
    TABLE_OPERATIONS.create(
        TEST_DB_NAME.toString(),
        tableName,
        new JdbcColumn[] {column},
        null,
        Collections.emptyMap(),
        Transforms.EMPTY_TRANSFORM,
        Distributions.NONE,
        Indexes.EMPTY_INDEXES);
    try {
      JdbcTable table = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
      Assertions.assertEquals(
          Literals.varcharLiteral(255, defaultValue), table.columns()[0].defaultValue());

      TABLE_OPERATIONS.alterTable(
          TEST_DB_NAME.toString(),
          tableName,
          TableChange.addColumn(
              new String[] {"col2"},
              VARCHAR,
              null,
              TableChange.ColumnPosition.defaultPos(),
              true,
              false,
              Literals.varcharLiteral(255, defaultValue)));
      table = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
      Assertions.assertEquals(
          Literals.varcharLiteral(255, defaultValue), table.columns()[1].defaultValue());

      String updated = defaultValue + " updated";
      TABLE_OPERATIONS.alterTable(
          TEST_DB_NAME.toString(),
          tableName,
          TableChange.updateColumnDefaultValue(
              new String[] {"col1"}, Literals.varcharLiteral(255, updated)));
      table = TABLE_OPERATIONS.load(TEST_DB_NAME.toString(), tableName);
      Assertions.assertEquals(
          Literals.varcharLiteral(255, updated), table.columns()[0].defaultValue());
    } finally {
      TABLE_OPERATIONS.drop(TEST_DB_NAME.toString(), tableName);
    }
  }

  private static Types.VarCharType varchar(int length) {
    return Types.VarCharType.of(length, DEFAULT_CHARSET, DEFAULT_COLLATION);
  }

  private static Types.FixedCharType fixedChar(int length) {
    return Types.FixedCharType.of(length, DEFAULT_CHARSET, DEFAULT_COLLATION);
  }

  private static Types.StringType stringType() {
    return Types.StringType.of(DEFAULT_CHARSET, DEFAULT_COLLATION);
  }
}
