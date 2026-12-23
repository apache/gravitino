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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadata;
import org.apache.gravitino.trino.connector.catalog.glue.GlueMetadataAdapter;
import org.apache.gravitino.trino.connector.catalog.jdbc.mysql.MySQLMetadataAdapter;
import org.apache.gravitino.trino.connector.catalog.jdbc.postgresql.PostgreSQLMetadataAdapter;
import org.apache.gravitino.trino.connector.metadata.GravitinoTable;
import org.apache.gravitino.trino.connector.util.ColumnComments;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

public class TestGravitinoMetadataColumnCheck {

  private static final ColumnMetadata MICROS_COLUMN =
      ColumnMetadata.builder().setName("ts").setType(TimestampType.TIMESTAMP_MICROS).build();

  private final CatalogConnectorMetadata catalogMetadata = mock(CatalogConnectorMetadata.class);
  private final ConnectorSession session = mock(ConnectorSession.class);
  private final ConnectorTableHandle tableHandle =
      new GravitinoTableHandle("db", "tbl", mock(ConnectorTableHandle.class));
  private final GravitinoColumnHandle columnHandle =
      new GravitinoColumnHandle("ts", mock(ColumnHandle.class));
  private final GravitinoMetadata metadata =
      new StubGravitinoMetadata(
          catalogMetadata,
          new GlueMetadataAdapter(ImmutableList.of()),
          mock(ConnectorMetadata.class));

  @Test
  public void testAddedColumnIsCheckedAgainstTableFormat() {
    mockTableType("EXTERNAL_TABLE");
    assertThrows(TrinoException.class, () -> metadata.createColumn(tableHandle, MICROS_COLUMN));

    mockTableType("ICEBERG");
    metadata.createColumn(tableHandle, MICROS_COLUMN);
  }

  @Test
  public void testSetColumnTypeIsCheckedAgainstTableFormat() {
    mockTableType("EXTERNAL_TABLE");
    assertThrows(
        TrinoException.class,
        () ->
            metadata.setColumnType(
                session, tableHandle, columnHandle, TimestampType.TIMESTAMP_MICROS));
    verify(catalogMetadata, never()).setColumnType(any(), any(), any());

    mockTableType("ICEBERG");
    metadata.setColumnType(session, tableHandle, columnHandle, TimestampType.TIMESTAMP_MICROS);
    verify(catalogMetadata)
        .setColumnType(any(), eq("ts"), eq(Types.TimestampType.withoutTimeZone(6)));
  }

  @Test
  public void testTableIsLoadedOnlyForTypesThatDependOnTableFormat() {
    metadata.createColumn(
        tableHandle, ColumnMetadata.builder().setName("id").setType(BigintType.BIGINT).build());
    verify(catalogMetadata, never()).getTable(any(), any());
  }

  @Test
  void testMixedCaseJdbcExternalColumnsFollowReaderHandles() {
    ConnectorMetadata reader = mock(ConnectorMetadata.class);
    GravitinoMetadata jdbc =
        jdbcMetadata(
            reader,
            Column.of("id", Types.IntegerType.get()),
            Column.of("MissingXml", Types.ExternalType.of("xml")),
            Column.of("OrderAmount", Types.ExternalType.of("numeric")));
    ConnectorTableHandle internal = GravitinoHandle.unWrap(tableHandle);
    ColumnHandle id = mock(ColumnHandle.class);
    ColumnHandle amount = mock(ColumnHandle.class);
    ColumnMetadata nativeAmount =
        ColumnMetadata.builder().setName("OrderAmount").setType(BigintType.BIGINT).build();
    Map<String, ColumnHandle> handles = Map.of("id", id, nativeAmount.getName(), amount);
    when(reader.getColumnHandles(session, internal)).thenReturn(handles);
    when(reader.getColumnMetadata(session, internal, amount)).thenReturn(nativeAmount);

    List<ColumnMetadata> visible = jdbc.getTableMetadata(session, tableHandle).getColumns();
    assertEquals(
        List.of("id", "orderamount"), visible.stream().map(ColumnMetadata::getName).toList());
    assertEquals(BigintType.BIGINT, visible.get(1).getType());
    verify(reader).getColumnHandles(session, internal);
    verify(reader).getColumnMetadata(session, internal, amount);
    verifyNoMoreInteractions(reader);

    Map<String, ColumnHandle> resolved = jdbc.getColumnHandles(session, tableHandle);
    assertEquals(handles, GravitinoHandle.unWrap(resolved));
    assertEquals(
        nativeAmount, jdbc.getColumnMetadata(session, tableHandle, resolved.get("orderamount")));
  }

  @Test
  void testNoReadableJdbcColumns() {
    ConnectorMetadata reader = mock(ConnectorMetadata.class);
    GravitinoMetadata jdbc =
        jdbcMetadata(reader, Column.of("MissingXml", Types.ExternalType.of("xml")));
    ConnectorTableHandle internal = GravitinoHandle.unWrap(tableHandle);
    when(reader.getColumnHandles(session, internal)).thenReturn(Map.of());
    TrinoException error =
        assertThrows(TrinoException.class, () -> jdbc.getTableMetadata(session, tableHandle));
    assertEquals(NOT_SUPPORTED.toErrorCode(), error.getErrorCode());
    assertEquals(Map.of(), jdbc.getColumnHandles(session, tableHandle));

    // PostgreSQL can reject the table before returning any handles.
    TableNotFoundException failure =
        new TableNotFoundException(new SchemaTableName("db", "tbl"), "No supported columns");
    when(reader.getColumnHandles(session, internal)).thenThrow(failure);
    assertSame(
        failure,
        assertThrows(
            TableNotFoundException.class, () -> jdbc.getTableMetadata(session, tableHandle)));
    assertSame(
        failure,
        assertThrows(
            TableNotFoundException.class, () -> jdbc.getColumnHandles(session, tableHandle)));
  }

  @Test
  void testJdbcArrayWithExternalElementTypeFollowsReaderHandles() {
    ConnectorMetadata reader = mock(ConnectorMetadata.class);
    GravitinoMetadata jdbc =
        jdbcMetadata(
            reader,
            Column.of("id", Types.IntegerType.get()),
            Column.of(
                "skipped_arr", Types.ListType.nullable(Types.ExternalType.of("numeric(39,0)"))),
            Column.of(
                "native_arr",
                Types.ListType.nullable(Types.ListType.nullable(Types.ExternalType.of("money")))));
    ConnectorTableHandle internal = GravitinoHandle.unWrap(tableHandle);
    ColumnHandle id = mock(ColumnHandle.class);
    ColumnHandle nativeArr = mock(ColumnHandle.class);
    ArrayType nativeArrayType = new ArrayType(new ArrayType(BigintType.BIGINT));
    ColumnMetadata nativeArrMeta =
        ColumnMetadata.builder().setName("native_arr").setType(nativeArrayType).build();
    when(reader.getColumnHandles(session, internal))
        .thenReturn(Map.of("id", id, "native_arr", nativeArr));
    when(reader.getColumnMetadata(session, internal, nativeArr)).thenReturn(nativeArrMeta);

    List<ColumnMetadata> visible = jdbc.getTableMetadata(session, tableHandle).getColumns();
    assertEquals(
        List.of("id", "native_arr"), visible.stream().map(ColumnMetadata::getName).toList());
    assertEquals(nativeArrayType, visible.get(1).getType());
    verify(reader).getColumnHandles(session, internal);
    verify(reader).getColumnMetadata(session, internal, nativeArr);
    verifyNoMoreInteractions(reader);
    assertEquals(
        Map.of("id", id, "native_arr", nativeArr),
        GravitinoHandle.unWrap(jdbc.getColumnHandles(session, tableHandle)));
  }

  @Test
  void testJdbcCaseCollisionUsesOnlySurvivingReaderMetadata() {
    Column skipped = Column.of("Amount", Types.ExternalType.of("numeric(39,0)"), "skipped");
    Column readable = Column.of("amount", Types.IntegerType.get(), "integer");
    Column external = Column.of("amount", Types.ExternalType.of("money"), "money");
    assertCollision(skipped, readable, IntegerType.INTEGER, "integer");
    assertCollision(readable, skipped, IntegerType.INTEGER, "integer");
    assertCollision(skipped, external, BigintType.BIGINT, "money");
  }

  private void assertCollision(Column first, Column second, Type type, String comment) {
    ConnectorMetadata reader = mock(ConnectorMetadata.class);
    GravitinoMetadata jdbc =
        jdbcMetadata(reader, first, Column.of("id", Types.IntegerType.get()), second);
    ConnectorTableHandle internal = GravitinoHandle.unWrap(tableHandle);
    ColumnHandle handle = mock(ColumnHandle.class);
    ColumnMetadata survivor =
        ColumnMetadata.builder()
            .setName("amount")
            .setType(type)
            .setComment(Optional.of(comment))
            .setNullable(false)
            .build();
    ColumnHandle id = mock(ColumnHandle.class);
    boolean skippedFirst = first.name().equals("Amount");
    when(reader.getColumnHandles(session, internal))
        .thenReturn(
            skippedFirst
                ? ImmutableMap.of("id", id, "amount", handle)
                : ImmutableMap.of("amount", handle, "id", id));
    when(reader.getColumnMetadata(session, internal, handle)).thenReturn(survivor);

    List<ColumnMetadata> visible = jdbc.getTableMetadata(session, tableHandle).getColumns();
    assertEquals(
        skippedFirst ? List.of("id", "amount") : List.of("amount", "id"),
        visible.stream().map(ColumnMetadata::getName).toList());
    ColumnMetadata amount = visible.get(skippedFirst ? 1 : 0);
    assertEquals(survivor, amount);
    assertEquals(comment, ColumnComments.read(amount));
    verify(reader).getColumnMetadata(session, internal, handle);
  }

  @Test
  void testMysqlMediumTextCtasNegotiatesSupportedVarcharType() {
    ConnectorMetadata reader = mock(ConnectorMetadata.class);
    MySQLMetadataAdapter mysqlAdapter = new MySQLMetadataAdapter(List.of(), List.of(), List.of());
    when(catalogMetadata.isJdbcCatalog()).thenReturn(true);
    when(catalogMetadata.getTable("db", "tbl"))
        .thenReturn(
            new GravitinoTable(
                "db",
                "tbl",
                new Column[] {Column.of("mediumtext_col", Types.ExternalType.of("mediumtext"))},
                "comment",
                Map.of()));
    GravitinoMetadata mysql = new GravitinoMetadata(catalogMetadata, mysqlAdapter, reader) {};
    ConnectorTableHandle internal = GravitinoHandle.unWrap(tableHandle);
    ColumnHandle mediumTextHandle = mock(ColumnHandle.class);
    VarcharType nativeMediumText = VarcharType.createVarcharType(16_777_215);
    when(reader.getColumnHandles(session, internal))
        .thenReturn(Map.of("mediumtext_col", mediumTextHandle));
    when(reader.getColumnMetadata(session, internal, mediumTextHandle))
        .thenReturn(
            ColumnMetadata.builder().setName("mediumtext_col").setType(nativeMediumText).build());

    List<ColumnMetadata> sourceColumns = mysql.getTableMetadata(session, tableHandle).getColumns();
    assertEquals(nativeMediumText, sourceColumns.get(0).getType());

    Type targetType =
        mysql
            .getSupportedType(session, Map.of(), sourceColumns.get(0).getType())
            .orElse(sourceColumns.get(0).getType());
    SchemaTableName copy = new SchemaTableName("db", "copy");
    ConnectorTableHandle target = mock(ConnectorTableHandle.class);
    ColumnHandle dest = mock(ColumnHandle.class);
    when(reader.getTableHandle(session, copy, Optional.empty(), Optional.empty()))
        .thenReturn(target);
    when(reader.getColumnHandles(session, target)).thenReturn(Map.of("mediumtext_col", dest));
    when(reader.beginInsert(session, target, List.of(dest), RetryMode.NO_RETRIES))
        .thenReturn(mock(ConnectorInsertTableHandle.class));
    ConnectorTableMetadata output =
        new ConnectorTableMetadata(
            copy,
            List.of(
                ColumnMetadata.builder().setName("mediumtext_col").setType(targetType).build()));
    mysql.beginCreateTable(session, output, Optional.empty(), RetryMode.NO_RETRIES, false);
    ArgumentCaptor<GravitinoTable> created = ArgumentCaptor.forClass(GravitinoTable.class);
    verify(catalogMetadata).createTable(created.capture(), eq(false));
    assertEquals(
        Types.ExternalType.of("mediumtext"), created.getValue().getColumns().get(0).getType());
    verify(reader).beginInsert(session, target, List.of(dest), RetryMode.NO_RETRIES);
  }

  @Test
  void testJdbcDroppedUnsupportedColumnDoesNotMisalignExternalResolution() {
    ConnectorMetadata reader = mock(ConnectorMetadata.class);
    GravitinoMetadata jdbc =
        jdbcMetadata(
            reader,
            Column.of("dropped", Types.UnparsedType.of("unsupported_raw")),
            Column.of("amount", Types.ExternalType.of("numeric")),
            Column.of("id", Types.IntegerType.get()));
    ConnectorTableHandle internal = GravitinoHandle.unWrap(tableHandle);
    ColumnHandle amountHandle = mock(ColumnHandle.class);
    ColumnHandle idHandle = mock(ColumnHandle.class);
    ColumnMetadata nativeAmount =
        ColumnMetadata.builder().setName("amount").setType(BigintType.BIGINT).build();
    when(reader.getColumnHandles(session, internal))
        .thenReturn(Map.of("amount", amountHandle, "id", idHandle));
    when(reader.getColumnMetadata(session, internal, amountHandle)).thenReturn(nativeAmount);

    List<ColumnMetadata> visible = jdbc.getTableMetadata(session, tableHandle).getColumns();
    assertEquals(List.of("amount", "id"), visible.stream().map(ColumnMetadata::getName).toList());
    assertEquals(BigintType.BIGINT, visible.get(0).getType());
    assertEquals(IntegerType.INTEGER, visible.get(1).getType());
    verify(reader).getColumnHandles(session, internal);
    verify(reader).getColumnMetadata(session, internal, amountHandle);
    verifyNoMoreInteractions(reader);
  }

  private GravitinoMetadata jdbcMetadata(ConnectorMetadata reader, Column... columns) {
    when(catalogMetadata.isJdbcCatalog()).thenReturn(true);
    when(catalogMetadata.getTable("db", "tbl"))
        .thenReturn(new GravitinoTable("db", "tbl", columns, "comment", Map.of()));
    return new GravitinoMetadata(
        catalogMetadata, new PostgreSQLMetadataAdapter(List.of(), List.of(), List.of()), reader) {};
  }

  private void mockTableType(String tableType) {
    Table table = mock(Table.class);
    when(table.name()).thenReturn("tbl");
    when(table.columns()).thenReturn(new Column[0]);
    when(table.properties()).thenReturn(Map.of("table_type", tableType));
    when(table.partitioning()).thenReturn(new Transform[0]);
    when(table.sortOrder()).thenReturn(new SortOrder[0]);
    when(table.distribution()).thenReturn(Distributions.NONE);
    when(table.index()).thenReturn(Indexes.EMPTY_INDEXES);
    GravitinoTable gravitinoTable = new GravitinoTable("db", "tbl", table);
    when(catalogMetadata.getTable("db", "tbl")).thenReturn(gravitinoTable);
  }

  private static final class StubGravitinoMetadata extends GravitinoMetadata {
    private StubGravitinoMetadata(
        CatalogConnectorMetadata catalogConnectorMetadata,
        GlueMetadataAdapter metadataAdapter,
        ConnectorMetadata internalMetadata) {
      super(catalogConnectorMetadata, metadataAdapter, internalMetadata);
    }
  }
}
