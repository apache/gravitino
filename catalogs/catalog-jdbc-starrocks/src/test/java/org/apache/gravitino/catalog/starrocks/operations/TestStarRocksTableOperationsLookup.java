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
import org.apache.gravitino.catalog.jdbc.JdbcTable;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

/** StarRocks table and view metadata lookup regression tests. */
public class TestStarRocksTableOperationsLookup {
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
