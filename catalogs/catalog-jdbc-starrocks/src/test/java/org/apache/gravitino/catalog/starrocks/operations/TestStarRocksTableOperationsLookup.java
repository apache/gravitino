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
package org.apache.gravitino.catalog.starrocks.operations;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.apache.gravitino.catalog.jdbc.JdbcColumn;
import org.apache.gravitino.catalog.jdbc.JdbcTable;
import org.apache.gravitino.catalog.starrocks.converter.StarRocksColumnDefaultValueConverter;
import org.apache.gravitino.catalog.starrocks.converter.StarRocksTypeConverter;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.UnparsedExpression;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

/** StarRocks table and view metadata lookup regression tests. */
public class TestStarRocksTableOperationsLookup {
  @ParameterizedTest
  @CsvSource(
      value = {"decimal(39,4) trailing|0", "decimal(39,4)|0 + 1", "json|0"},
      delimiter = '|')
  void testReorderRejectsUnrecognizedTypesAndNonNumericDefaults(String type, String value) {
    JdbcColumn amount =
        JdbcColumn.builder()
            .withName("amount")
            .withType(Types.ExternalType.of(type))
            .withDefaultValue(UnparsedExpression.of(value))
            .build();
    JdbcTable table =
        JdbcTable.builder().withName("orders").withColumns(new JdbcColumn[] {amount}).build();
    StarRocksTableOperations operations = Mockito.spy(new StarRocksTableOperations());
    operations.initialize(
        null,
        null,
        new StarRocksTypeConverter(),
        new StarRocksColumnDefaultValueConverter(),
        Map.of());
    Mockito.doReturn(table).when(operations).load("shop", "orders");
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            operations.generateAlterTableSql(
                "shop",
                "orders",
                TableChange.updateColumnPosition(
                    new String[] {"amount"}, TableChange.ColumnPosition.first())));
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(
      strings = {"0", "-123.4500", "0001.2300", "12345678901234567890123456789012345.6789"})
  void testLoadAndReorderWideDecimal(String value) throws SQLException {
    DataSource source = Mockito.mock(DataSource.class);
    Connection connection = Mockito.mock(Connection.class);
    DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
    ResultSet tables = Mockito.mock(ResultSet.class);
    ResultSet columns = Mockito.mock(ResultSet.class);
    Mockito.when(source.getConnection()).thenReturn(connection);
    Mockito.when(connection.getMetaData()).thenReturn(metadata);
    Mockito.when(connection.getCatalog()).thenReturn("shop");
    Mockito.when(metadata.getTables("shop", null, "orders", null)).thenReturn(tables);
    Mockito.when(tables.next()).thenReturn(true, false);
    Mockito.when(tables.getString("TABLE_NAME")).thenReturn("orders");
    Mockito.when(tables.getString("TABLE_TYPE")).thenReturn("TABLE");
    Mockito.when(metadata.getColumns("shop", null, "orders", null)).thenReturn(columns);
    Mockito.when(columns.next()).thenReturn(true, true, false);
    Mockito.when(columns.getString("TABLE_NAME")).thenReturn("orders");
    Mockito.when(columns.getString("COLUMN_NAME")).thenReturn("id", "amount");
    Mockito.when(columns.getString("TYPE_NAME")).thenReturn("INT", "DECIMAL");
    Mockito.when(columns.getInt("COLUMN_SIZE")).thenReturn(10, 39);
    Mockito.when(columns.getInt("DECIMAL_DIGITS")).thenReturn(0, 4);
    Mockito.when(columns.getString("COLUMN_DEF")).thenReturn(null, value);

    StarRocksTableOperations operations = Mockito.spy(new StarRocksTableOperations());
    operations.initialize(
        source,
        null,
        new StarRocksTypeConverter(),
        new StarRocksColumnDefaultValueConverter(),
        Map.of());
    Mockito.doReturn(List.of()).when(operations).getIndexes(connection, "shop", "orders");
    Mockito.doReturn(Transforms.EMPTY_TRANSFORM)
        .when(operations)
        .getTablePartitioning(connection, "shop", "orders");
    Mockito.doReturn(Distributions.NONE)
        .when(operations)
        .getDistributionInfo(connection, "shop", "orders");
    Mockito.doReturn(Map.of()).when(operations).getTableProperties(connection, "orders");
    Mockito.doNothing()
        .when(operations)
        .correctJdbcTableFields(
            Mockito.eq(connection), Mockito.eq("shop"), Mockito.eq("orders"), Mockito.any());

    JdbcTable table = operations.load("shop", "orders");
    Assertions.assertEquals(2, table.columns().length);
    Column amount = table.columns()[1];
    Assertions.assertEquals(Types.ExternalType.of("decimal(39,4)"), amount.dataType());
    Assertions.assertEquals(
        value == null ? Column.DEFAULT_VALUE_NOT_SET : UnparsedExpression.of(value),
        amount.defaultValue());

    Mockito.doReturn(table).when(operations).load("shop", "orders");
    Assertions.assertEquals(
        "ALTER TABLE `orders`\nMODIFY COLUMN `amount` decimal(39,4) NOT NULL"
            + (value == null ? "" : " DEFAULT '" + value + "'")
            + " FIRST;",
        operations.generateAlterTableSql(
            "shop",
            "orders",
            TableChange.updateColumnPosition(
                new String[] {"amount"}, TableChange.ColumnPosition.first())));
  }

  @ParameterizedTest
  @ValueSource(strings = {"TABLE", "BASE TABLE"})
  void testPhysicalTableIsNotFiltered(String tableType) throws SQLException {
    LookupOperations operations = new LookupOperations();
    Connection connection = Mockito.mock(Connection.class);
    DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
    ResultSet tables = Mockito.mock(ResultSet.class);
    Mockito.when(connection.getMetaData()).thenReturn(metadata);
    Mockito.when(connection.getCatalog()).thenReturn("shop");
    Mockito.when(metadata.getTables("shop", null, "orders", null)).thenReturn(tables);
    Mockito.when(tables.next()).thenReturn(true, false);
    Mockito.when(tables.getString("TABLE_NAME")).thenReturn("orders");
    Mockito.when(tables.getString("TABLE_TYPE")).thenReturn(tableType);
    Assertions.assertSame(tables, operations.lookup(connection, "orders"));
    JdbcTable loaded = operations.build(tables, "orders").build();
    Assertions.assertEquals("orders", loaded.name());
    Assertions.assertEquals("shop", loaded.databaseName());
    Mockito.verify(metadata).getTables("shop", null, "orders", null);
  }

  @ParameterizedTest
  @ValueSource(strings = {"VIEW", "view"})
  void testViewIsRejectedBeforeShowCreateTable(String tableType) throws Exception {
    DataSource source = Mockito.mock(DataSource.class);
    Connection connection = Mockito.mock(Connection.class);
    DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
    ResultSet tables = Mockito.mock(ResultSet.class);
    Mockito.when(source.getConnection()).thenReturn(connection);
    Mockito.when(connection.getMetaData()).thenReturn(metadata);
    Mockito.when(connection.getCatalog()).thenReturn("shop");
    Mockito.when(metadata.getTables("shop", null, "source_view", null)).thenReturn(tables);
    Mockito.when(tables.next()).thenReturn(true, false);
    Mockito.when(tables.getString("TABLE_NAME")).thenReturn("source_view");
    Mockito.when(tables.getString("TABLE_TYPE")).thenReturn(tableType);
    StarRocksTableOperations operations = new StarRocksTableOperations();
    operations.initialize(source, null, null, null, Map.of());
    Assertions.assertThrows(
        NoSuchTableException.class, () -> operations.load("shop", "source_view"));
    Mockito.verify(connection).setCatalog("shop");
    Mockito.verify(metadata).getTables("shop", null, "source_view", null);
    Mockito.verify(connection, Mockito.never()).createStatement();
    Mockito.verify(metadata, Mockito.never())
        .getColumns(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
    Mockito.verify(connection).close();
  }

  @ParameterizedTest
  @ValueSource(strings = {"TABLE", "VIEW"})
  void testWildcardMatchIsIgnoredBeforeExactNameMatch(String exactType) throws SQLException {
    ResultSet tables = Mockito.mock(ResultSet.class);
    List<Map<String, String>> rows =
        List.of(
            Map.of(
                "TABLE_NAME",
                "ordersX2026",
                "TABLE_TYPE",
                "TABLE".equals(exactType) ? "VIEW" : "TABLE"),
            Map.of("TABLE_NAME", "orders_2026", "TABLE_TYPE", exactType));
    AtomicInteger cursor = new AtomicInteger(-1);
    Mockito.when(tables.next()).thenAnswer(invocation -> cursor.incrementAndGet() < rows.size());
    Mockito.when(tables.getString(Mockito.anyString()))
        .thenAnswer(invocation -> rows.get(cursor.get()).get(invocation.getArgument(0)));
    LookupOperations operations = new LookupOperations();
    if ("TABLE".equals(exactType)) {
      Assertions.assertEquals(
          "orders_2026", operations.build(tables, "orders_2026").build().name());
    } else {
      Assertions.assertThrows(
          NoSuchTableException.class, () -> operations.build(tables, "orders_2026"));
    }
    Mockito.verify(tables, Mockito.times(1)).getString("TABLE_TYPE");
  }

  private static class LookupOperations extends StarRocksTableOperations {
    ResultSet lookup(Connection connection, String name) throws SQLException {
      return getTable(connection, "shop", name);
    }

    JdbcTable.Builder build(ResultSet tables, String name) throws SQLException {
      return getTableBuilder(tables, "shop", name);
    }
  }
}
