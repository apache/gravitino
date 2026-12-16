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
package org.apache.gravitino.catalog.jdbc.operation;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

/** Shared metadata lookup compatibility tests for JDBC connectors. */
public abstract class TestJdbcTableLookup {
  private final JdbcTableOperations operations;
  @Nullable private final String[] expectedTypes;

  /**
   * Creates the lookup contract for a concrete connector.
   *
   * @param operations the connector's actual table operations
   * @param expectedTypes the connector's supported metadata types, or null for all types
   */
  protected TestJdbcTableLookup(JdbcTableOperations operations, @Nullable String[] expectedTypes) {
    this.operations = operations;
    this.expectedTypes = expectedTypes;
    operations.initialize(null, null, null, null, Map.of("jdbc-database", "catalog"));
  }

  @Test
  void testLookupPreservesConnectorTableTypesAndNamespace() throws SQLException {
    Connection connection = Mockito.mock(Connection.class);
    DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
    ResultSet tables = Mockito.mock(ResultSet.class);
    Mockito.when(connection.getMetaData()).thenReturn(metadata);
    Mockito.when(connection.getCatalog()).thenReturn("catalog");
    Mockito.when(connection.getSchema()).thenReturn("schema");
    Mockito.when(metadata.getSearchStringEscape()).thenReturn("\\");
    Mockito.when(metadata.getTables(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any()))
        .thenReturn(tables);

    Assertions.assertSame(tables, operations.getTable(connection, "schema", "orders"));
    ArgumentCaptor<String[]> types = ArgumentCaptor.forClass(String[].class);
    Mockito.verify(metadata)
        .getTables(
            Mockito.eq("catalog"), Mockito.eq("schema"), Mockito.eq("orders"), types.capture());
    Assertions.assertArrayEquals(expectedTypes, types.getValue());
    Mockito.when(tables.next()).thenReturn(true, false);
    Mockito.when(tables.getString("TABLE_NAME")).thenReturn("orders");
    Mockito.when(tables.getString("TABLE_SCHEM")).thenReturn("schema");
    Assertions.assertEquals(
        "orders", operations.getTableBuilder(tables, "schema", "orders").build().name());
  }

  @Test
  void testAbsentTableAndWildcardMatchesAreRejected() throws SQLException {
    ResultSet absent = Mockito.mock(ResultSet.class);
    Assertions.assertThrows(
        NoSuchTableException.class, () -> operations.getTableBuilder(absent, "schema", "orders"));
    ResultSet other = Mockito.mock(ResultSet.class);
    Mockito.when(other.next()).thenReturn(true, false);
    Mockito.when(other.getString("TABLE_NAME")).thenReturn("ordersX2026");
    Mockito.when(other.getString("TABLE_SCHEM")).thenReturn("schema");
    Assertions.assertThrows(
        NoSuchTableException.class,
        () -> operations.getTableBuilder(other, "schema", "orders_2026"));
  }

  @Test
  void testMetadataAccessErrorsAreNotReportedAsMissingTables() throws SQLException {
    Connection connection = Mockito.mock(Connection.class);
    DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
    Mockito.when(connection.getMetaData()).thenReturn(metadata);
    Mockito.when(metadata.getSearchStringEscape()).thenReturn("\\");
    for (String state : new String[] {"08006", "42501"}) {
      SQLException failure = new SQLException("metadata unavailable", state);
      Mockito.doThrow(failure)
          .when(metadata)
          .getTables(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
      Assertions.assertSame(
          failure,
          Assertions.assertThrows(
              SQLException.class, () -> operations.getTable(connection, "schema", "orders")));
    }
  }
}
