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
package org.apache.gravitino.trino.connector;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.type.VarcharType;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadata;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadataAdapter;
import org.apache.gravitino.trino.connector.catalog.jdbc.mysql.MySQLMetadataAdapter;
import org.apache.gravitino.trino.connector.metadata.GravitinoTable;
import org.apache.gravitino.trino.connector.metadata.GravitinoView;
import org.junit.jupiter.api.Test;

class TestGravitinoMetadataRelationColumns {
  private final CatalogConnectorMetadata catalog = mock(CatalogConnectorMetadata.class);
  private final CatalogConnectorMetadataAdapter adapter =
      mock(CatalogConnectorMetadataAdapter.class);
  private final ConnectorSession session = mock(ConnectorSession.class);
  private final GravitinoMetadata metadata =
      new GravitinoMetadata(catalog, adapter, mock(ConnectorMetadata.class)) {};

  @Test
  void filtersTablesBeforeLoadingColumns() {
    SchemaTableName orders = new SchemaTableName("sales", "orders");
    SchemaTableName hidden = new SchemaTableName("sales", "hidden");
    GravitinoTable table = mock(GravitinoTable.class);
    List<ColumnMetadata> columns = List.of(new ColumnMetadata("id", BIGINT));
    when(catalog.listTables("sales")).thenReturn(List.of("orders", "hidden"));
    when(catalog.getTable("sales", "orders")).thenReturn(table);
    when(adapter.getColumnMetadataList(table)).thenReturn(columns);

    var results =
        metadata.streamRelationColumns(
            session,
            Optional.of("sales"),
            names -> {
              assertEquals(Set.of(orders, hidden), names);
              return Set.of(orders);
            });

    assertEquals(RelationColumnsMetadata.forTable(orders, columns), results.next());
    assertFalse(results.hasNext());
    verify(catalog, never()).getTable("sales", "hidden");
    verify(catalog, never()).listSchemaNames();
  }

  @Test
  void preservesViewsWhenATableDisappearsDuringCatalogScan() {
    when(catalog.listSchemaNames()).thenReturn(List.of("a", "b"));
    when(catalog.listTables("a")).thenReturn(List.of("gone"));
    when(catalog.getTable("a", "gone"))
        .thenThrow(new TrinoException(GravitinoErrorCode.GRAVITINO_TABLE_NOT_EXISTS, "gone"));
    when(catalog.listViews("b")).thenReturn(List.of("v"));
    GravitinoView view = mock(GravitinoView.class);
    when(catalog.getViewIfPresent("b", "v")).thenReturn(Optional.of(view));
    when(catalog.getCatalogName()).thenReturn("c");
    ConnectorViewDefinition definition = mock(ConnectorViewDefinition.class);
    when(adapter.getViewDefinition(view, "c", false)).thenReturn(definition);

    var results = metadata.streamRelationColumns(session, Optional.empty(), names -> names);

    assertEquals(
        RelationColumnsMetadata.forView(new SchemaTableName("b", "v"), definition.getColumns()),
        results.next());
    assertFalse(results.hasNext());
  }

  @Test
  void usesNativeJdbcTypeForExternalColumns() {
    SchemaTableName name = new SchemaTableName("sales", "orders");
    ConnectorMetadata reader = mock(ConnectorMetadata.class);
    ConnectorTableHandle handle = mock(ConnectorTableHandle.class);
    ColumnHandle column = mock(ColumnHandle.class);
    VarcharType type = VarcharType.createVarcharType(16_777_215);
    when(catalog.isJdbcCatalog()).thenReturn(true);
    when(catalog.listTables("sales")).thenReturn(List.of("orders"));
    when(catalog.tableExists("sales", "orders")).thenReturn(true);
    when(catalog.getTable("sales", "orders"))
        .thenReturn(
            new GravitinoTable(
                "sales",
                "orders",
                new Column[] {Column.of("notes", Types.ExternalType.of("mediumtext"))},
                "",
                Map.of()));
    when(reader.getTableHandle(session, name, Optional.empty(), Optional.empty()))
        .thenReturn(handle);
    when(reader.getColumnHandles(session, handle)).thenReturn(Map.of("notes", column));
    when(reader.getColumnMetadata(session, handle, column))
        .thenReturn(new ColumnMetadata("notes", type));
    GravitinoMetadata mysql =
        new GravitinoMetadata(
            catalog, new MySQLMetadataAdapter(List.of(), List.of(), List.of()), reader) {};

    var results = mysql.streamRelationColumns(session, Optional.of("sales"), names -> names);

    assertEquals(type, results.next().tableColumns().orElseThrow().get(0).getType());
    assertFalse(results.hasNext());
  }

  @Test
  void skipsJdbcTableWithNoReadableColumnsDuringDiscovery() {
    assertDiscoverySkipsUnreadableTable(false);
  }

  @Test
  void skipsJdbcTableMissingFromReaderDuringDiscovery() {
    assertDiscoverySkipsUnreadableTable(true);
  }

  private void assertDiscoverySkipsUnreadableTable(boolean readerThrows) {
    ConnectorMetadata reader = mock(ConnectorMetadata.class);
    GravitinoMetadata jdbc =
        new GravitinoMetadata(
            catalog, new MySQLMetadataAdapter(List.of(), List.of(), List.of()), reader) {};
    when(catalog.isJdbcCatalog()).thenReturn(true);
    when(catalog.listTables("sales")).thenReturn(List.of("unreadable", "orders"));
    SchemaTableName unreadable = new SchemaTableName("sales", "unreadable");
    ConnectorTableHandle unreadableHandle = mock(ConnectorTableHandle.class);
    when(catalog.tableExists("sales", "unreadable")).thenReturn(true);
    when(catalog.getTable("sales", "unreadable"))
        .thenReturn(
            new GravitinoTable(
                "sales",
                "unreadable",
                new Column[] {Column.of("data", Types.ExternalType.of("xml"))},
                "",
                Map.of()));
    when(reader.getTableHandle(session, unreadable, Optional.empty(), Optional.empty()))
        .thenReturn(unreadableHandle);
    if (readerThrows) {
      when(reader.getColumnHandles(session, unreadableHandle))
          .thenThrow(new TableNotFoundException(unreadable));
    } else {
      when(reader.getColumnHandles(session, unreadableHandle)).thenReturn(Map.of());
    }
    SchemaTableName orders = new SchemaTableName("sales", "orders");
    when(catalog.tableExists("sales", "orders")).thenReturn(true);
    when(catalog.getTable("sales", "orders"))
        .thenReturn(
            new GravitinoTable(
                "sales",
                "orders",
                new Column[] {Column.of("id", Types.LongType.get())},
                "",
                Map.of()));
    when(reader.getTableHandle(session, orders, Optional.empty(), Optional.empty()))
        .thenReturn(mock(ConnectorTableHandle.class));

    var results = jdbc.streamRelationColumns(session, Optional.of("sales"), names -> names);

    var result = results.next();
    assertEquals(orders, result.name());
    var columns = result.tableColumns().orElseThrow();
    assertEquals(List.of("id"), columns.stream().map(ColumnMetadata::getName).toList());
    assertEquals(BIGINT, columns.get(0).getType());
    assertFalse(results.hasNext());
  }

  @Test
  void propagatesUnrelatedJdbcDiscoveryErrors() {
    when(catalog.isJdbcCatalog()).thenReturn(true);
    when(catalog.listTables("sales")).thenReturn(List.of("orders"));
    when(catalog.tableExists("sales", "orders")).thenReturn(true);
    ConnectorMetadata reader = mock(ConnectorMetadata.class);
    SchemaTableName orders = new SchemaTableName("sales", "orders");
    TrinoException failure = new TrinoException(NOT_SUPPORTED, "Unsupported reader operation");
    when(reader.getTableHandle(session, orders, Optional.empty(), Optional.empty()))
        .thenThrow(failure);
    GravitinoMetadata jdbc = new GravitinoMetadata(catalog, adapter, reader) {};

    var results = jdbc.streamRelationColumns(session, Optional.of("sales"), names -> names);
    assertSame(failure, assertThrows(TrinoException.class, results::hasNext));
  }
}
