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
package org.apache.gravitino.catalog.glue;

import static org.apache.gravitino.catalog.glue.GlueConstants.ICEBERG_TABLE_TYPE_VALUE;
import static org.apache.gravitino.catalog.glue.GlueConstants.METADATA_LOCATION;
import static org.apache.gravitino.catalog.glue.GlueConstants.PREVIOUS_METADATA_LOCATION;
import static org.apache.gravitino.catalog.glue.GlueConstants.TABLE_TYPE_PARAM;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.ServiceUnavailableException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortDirection;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PendingUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.types.Types.DoubleType;
import org.apache.iceberg.types.Types.LongType;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StringType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.ConcurrentModificationException;
import software.amazon.awssdk.services.glue.model.Database;
import software.amazon.awssdk.services.glue.model.DeleteTableRequest;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.GetDatabaseRequest;
import software.amazon.awssdk.services.glue.model.GetDatabaseResponse;
import software.amazon.awssdk.services.glue.model.GetPartitionsRequest;
import software.amazon.awssdk.services.glue.model.GetTableRequest;
import software.amazon.awssdk.services.glue.model.GetTableResponse;
import software.amazon.awssdk.services.glue.model.GlueException;
import software.amazon.awssdk.services.glue.model.Order;
import software.amazon.awssdk.services.glue.model.SerDeInfo;
import software.amazon.awssdk.services.glue.model.StorageDescriptor;
import software.amazon.awssdk.services.glue.model.ThrottlingException;
import software.amazon.awssdk.services.glue.model.UpdateTableRequest;
import software.amazon.awssdk.services.glue.model.UpdateTableResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

class TestGlueCatalogOperationsForIceberg {

  private static final String DB = "mydb";
  private static final String TABLE = "ice1";
  private static final String LOCATION = "s3://my-bucket/warehouse/ice1";
  /** The location of the committed Iceberg table, other than the Glue copy's. */
  private static final String ALTERED_LOCATION = "s3://my-bucket/warehouse/db/ice1";

  private static final String METADATA_LOCATION_PLACE = LOCATION + "/metadata/00001.metadata.json";

  // A region and static credentials are enough to build clients without a call to AWS. Without a
  // warehouse, building the Iceberg catalog is refused after the catalog's own Glue client has
  // been built.
  private static final Map<String, String> CONFIG_WITHOUT_WAREHOUSE =
      Map.of(
          GlueConstants.AWS_REGION,
          "us-east-1",
          GlueConstants.AWS_ACCESS_KEY_ID,
          "test-access-key",
          GlueConstants.AWS_SECRET_ACCESS_KEY,
          "test-secret-key");

  // The same configuration with a warehouse gets through initialize.
  private static final Map<String, String> CONFIG_WITH_WAREHOUSE =
      Map.of(
          GlueConstants.AWS_REGION,
          "us-east-1",
          GlueConstants.AWS_ACCESS_KEY_ID,
          "test-access-key",
          GlueConstants.AWS_SECRET_ACCESS_KEY,
          "test-secret-key",
          GlueConstants.WAREHOUSE,
          "s3://my-bucket/warehouse");

  private GlueClient mockClient;
  private GlueCatalogOperations ops;
  private GravitinoGlueCatalog mockIcebergCatalog;

  @BeforeEach
  void setup() {
    mockClient = mock(GlueClient.class);
    mockIcebergCatalog = mock(GravitinoGlueCatalog.class);
    ops = new GlueCatalogOperations();
    ops.glueClient = mockClient;
    ops.catalogId = null;
    ops.tableFormatFilter = null;
    ops.defaultTableFormat = GlueConstants.DEFAULT_TABLE_FORMAT_VALUE;
    ops.icebergGlueCatalog = mockIcebergCatalog;
  }

  // ---------------------------------------------------------------------------
  // isIcebergTable
  // ---------------------------------------------------------------------------

  @Test
  void testIsIcebergTable_withIcebergType() {
    software.amazon.awssdk.services.glue.model.Table t =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .parameters(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE))
            .build();
    assertTrue(GlueIcebergTableHelper.isIcebergTable(t));
  }

  @Test
  void testIsIcebergTable_caseInsensitive() {
    software.amazon.awssdk.services.glue.model.Table t =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .parameters(Map.of("table_type", "iceberg"))
            .build();
    assertTrue(GlueIcebergTableHelper.isIcebergTable(t));
  }

  @Test
  void testIsIcebergTable_hiveTable() {
    software.amazon.awssdk.services.glue.model.Table t =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .parameters(Map.of("table_type", "HIVE"))
            .build();
    assertFalse(GlueIcebergTableHelper.isIcebergTable(t));
  }

  @Test
  void testIsIcebergTable_noParameters() {
    software.amazon.awssdk.services.glue.model.Table t =
        software.amazon.awssdk.services.glue.model.Table.builder().build();
    assertFalse(GlueIcebergTableHelper.isIcebergTable(t));
  }

  // ---------------------------------------------------------------------------
  // createTable Iceberg routing
  // ---------------------------------------------------------------------------

  @Test
  void testCreateTable_icebergRoutesToIcebergSdk() {
    software.amazon.awssdk.services.glue.model.Table created =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(TABLE)
            .parameters(
                Map.of(
                    "table_type",
                    "ICEBERG",
                    "metadata_location",
                    LOCATION + "/metadata/00000.metadata.json"))
            .storageDescriptor(StorageDescriptor.builder().build())
            .build();

    Catalog.TableBuilder mockBuilder = mock(Catalog.TableBuilder.class, Mockito.RETURNS_SELF);
    when(mockIcebergCatalog.buildTable(any(TableIdentifier.class), any(Schema.class)))
        .thenReturn(mockBuilder);
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(created).build());
    stubIcebergTable();

    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);
    GlueColumn[] cols = {
      GlueColumn.builder().withName("id").withType(Types.LongType.get()).withNullable(false).build()
    };

    ops.createTable(
        ident,
        cols,
        "iceberg table",
        Map.of(GlueConstants.TABLE_FORMAT, "iceberg", GlueConstants.LOCATION, LOCATION),
        new Transform[0],
        Distributions.NONE,
        null,
        Indexes.EMPTY_INDEXES);

    verify(mockIcebergCatalog).buildTable(any(TableIdentifier.class), any(Schema.class));
    verify(mockBuilder).create();
  }

  // ---------------------------------------------------------------------------
  // alterTable Iceberg routing
  // ---------------------------------------------------------------------------

  @Test
  void testAlterTable_icebergRoutesToIcebergSdk() {
    software.amazon.awssdk.services.glue.model.Table rawTable =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(TABLE)
            .parameters(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE))
            .storageDescriptor(StorageDescriptor.builder().build())
            .build();

    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(rawTable).build());

    Table mockTable = stubIcebergTable();
    Transaction mockTransaction = mock(Transaction.class);
    org.apache.iceberg.UpdateSchema mockUpdateSchema = mock(org.apache.iceberg.UpdateSchema.class);
    when(mockTable.newTransaction()).thenReturn(mockTransaction);
    when(mockTransaction.updateSchema()).thenReturn(mockUpdateSchema);

    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);
    ops.alterTable(
        ident, TableChange.addColumn(new String[] {"score"}, Types.DoubleType.get(), true));

    verify(mockIcebergCatalog).loadTable(any(TableIdentifier.class));
    verify(mockIcebergCatalog).loadStaticTable(any(TableIdentifier.class), any());
    verify(mockUpdateSchema).addColumn("score", DoubleType.get(), (String) null);
    verify(mockUpdateSchema).commit();
    verify(mockTransaction).commitTransaction();
  }

  @Test
  void testAlterIcebergTableReturnsItWhenTheReadBackFails() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    String previousLocation = LOCATION + "/metadata/00000.metadata.json";
    // the key the SDK stores the superseded location under
    assertEquals("previous_metadata_location", PREVIOUS_METADATA_LOCATION);
    // Glue serves the table once, for the alter, and then throttles the read-back.
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(
                    withForeignDescriptor(
                        icebergGlueTable(
                            Map.of(
                                // as another tool writes it; the SDK writes it in upper case
                                TABLE_TYPE_PARAM,
                                "iceberg",
                                METADATA_LOCATION,
                                metadataLocation,
                                PREVIOUS_METADATA_LOCATION,
                                previousLocation,
                                "keep",
                                "yes"),
                            "id")))
                .build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    Schema schema =
        new Schema(
            NestedField.required(1, "id", LongType.get(), "the id"),
            NestedField.optional(2, "c", StringType.get()));
    Schema schemaBefore = new Schema(NestedField.required(1, "id", LongType.get(), "the id"));
    // The table as the alter loads it has the property with another value and no column c.
    stagedChange(
        icebergTable(
            schemaBefore,
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            Map.of("k", "v"),
            LOCATION),
        icebergTable(
            schema,
            PartitionSpec.builderFor(schema).identity("c").build(),
            SortOrder.builderFor(schema).asc("id").build(),
            Map.of(
                "k",
                "v2",
                "format-version",
                "2",
                "comment",
                "the new comment",
                PREVIOUS_METADATA_LOCATION,
                "s3://unverified/metadata.json"),
            ALTERED_LOCATION),
        mock(TableMetadata.class),
        mock(TableMetadata.class));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // The table comes from what the SDK committed, not from a read.
    GlueTable table =
        ops.alterTable(
            ident,
            TableChange.addColumn(new String[] {"c"}, Types.StringType.get()),
            TableChange.setProperty("k", "v2"),
            TableChange.removeProperty("keep"));

    assertEquals(TABLE, table.name());
    assertEquals(2, table.columns().length);
    assertEquals("id", table.columns()[0].name());
    assertEquals(Types.LongType.get(), table.columns()[0].dataType());
    assertEquals("the id", table.columns()[0].comment());
    assertEquals("c", table.columns()[1].name());
    assertEquals(Types.StringType.get(), table.columns()[1].dataType());
    assertEquals(Transforms.identity("c"), table.partitioning()[0]);
    assertEquals(NamedReference.field("id"), table.sortOrder()[0].expression());
    assertEquals(SortDirection.ASCENDING, table.sortOrder()[0].direction());
    // The table is the one the SDK writes to Glue: its comment property as the description, its
    // location, and none of what another tool had put into the storage descriptor, neither its
    // formats nor its SerDe nor its buckets.
    assertEquals("the new comment", table.comment());
    Map<String, String> props = table.properties();
    assertEquals(ALTERED_LOCATION, props.get(GlueConstants.LOCATION));
    assertEquals(Distributions.NONE, table.distribution());
    for (String key :
        List.of(
            GlueConstants.INPUT_FORMAT_CLASS,
            GlueConstants.OUTPUT_FORMAT,
            GlueConstants.SERDE_LIB,
            GlueConstants.SERDE_NAME,
            GlueConstants.SERDE_PARAMETER_PREFIX + "serialization.format")) {
      assertFalse(props.containsKey(key), key);
    }
    assertEquals("v2", props.get("k"));
    assertEquals("2", props.get("format-version"));
    assertFalse(props.containsKey("keep"));
    assertEquals(ICEBERG_TABLE_TYPE_VALUE, props.get(TABLE_TYPE_PARAM));
    assertFalse(props.containsKey(PREVIOUS_METADATA_LOCATION));
    assertFalse(props.containsKey(METADATA_LOCATION));
    assertNull(table.auditInfo().createTime());
    assertNull(table.auditInfo().lastModifiedTime());
    // The table carries the Glue context its operations need, as a loaded one does.
    assertNotNull(table.ops());
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
    verify(mockIcebergCatalog, times(1)).loadTable(any(TableIdentifier.class));
    verify(mockIcebergCatalog, never()).loadStaticTable(any(TableIdentifier.class), any());
  }

  @Test
  void testAlterIcebergTablePropertyChangeReturnsItWhenTheReadBackFails() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(
                    icebergGlueTable(alterParameters(), "id").toBuilder()
                        .description("the description Glue held")
                        .build())
                .build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    // The loaded table has the property with another value, so the change changes something.
    Transaction transaction =
        stagedChange(
            icebergTable(
                oneColumnSchema(),
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                Map.of("k", "v2", "comment", "the description Glue held"),
                LOCATION),
            icebergTable(
                oneColumnSchema(),
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                Map.of("k", "v3"),
                ALTERED_LOCATION),
            mock(TableMetadata.class),
            mock(TableMetadata.class));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    GlueTable table =
        ops.alterTable(
            ident, TableChange.setProperty("k", "v3"), TableChange.removeProperty("comment"));

    assertEquals("v3", table.properties().get("k"));
    assertNull(table.comment());
    verify(transaction, atLeastOnce()).table();
  }

  @Test
  void testAlterIcebergTableSettingAnEmptyCommentReturnsItWhenTheReadBackFails() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(
                    icebergGlueTable(alterParameters(), "id").toBuilder()
                        .description("the description Glue held")
                        .build())
                .build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    // The change sets the comment property to the empty text. The SDK takes that property as the
    // description whenever it is not null, so the entry Glue holds after the commit says "" where
    // it said the description before, and a load gives "" as the comment then.
    stagedTable(
        oneColumnSchema(),
        PartitionSpec.unpartitioned(),
        SortOrder.unsorted(),
        Map.of("comment", ""));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // The table is returned for the failed read-back, with the comment the SDK wrote.
    GlueTable table = ops.alterTable(ident, TableChange.setProperty("comment", ""));

    assertEquals("", table.comment());
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterIcebergTableReportsMissingReadBack() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(withForeignDescriptor(icebergGlueTable(alterParameters(), "id")))
                .build())
        .thenThrow(EntityNotFoundException.builder().message("Table not found").build());
    stagedTable(
        oneColumnSchema(), PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of("k", "v2"));

    assertThrows(
        NoSuchTableException.class,
        () ->
            ops.alterTable(
                NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.setProperty("k", "v2")));
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterIcebergTableThatChangesNothingIsReportedWhenTheReadBackFails() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(alterParameters(), "id")).build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    TableMetadata metadata = mock(TableMetadata.class);
    // The change sets a property to the value the table has. The metadata of the transaction's
    // table is the same object before and after the change, as the SDK leaves it for a change
    // that changes nothing.
    Transaction transaction =
        stagedChange(
            icebergTable(
                oneColumnSchema(),
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                Map.of("p", "q"),
                LOCATION),
            icebergTable(
                oneColumnSchema(),
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                Map.of("p", "q"),
                ALTERED_LOCATION),
            metadata,
            metadata);
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // Nothing is returned for the failed read-back: it is reported, as before the change.
    assertThrows(
        ServiceUnavailableException.class,
        () -> ops.alterTable(ident, TableChange.setProperty("p", "q")));
    verify(transaction).commitTransaction();
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterIcebergTableColumnChangeThatChangesNothingIsReportedWhenTheReadBackFails() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(alterParameters(), "id")).build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    TableMetadata metadata = mock(TableMetadata.class);
    // The change deletes a column the table does not have, with ifExists. The metadata of the
    // transaction's table is the same object before and after the change, as the SDK leaves it
    // for a change that changes nothing.
    Transaction transaction =
        stagedChange(
            icebergTable(
                oneColumnSchema(),
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                Map.of(),
                LOCATION),
            icebergTable(
                oneColumnSchema(),
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                Map.of(),
                ALTERED_LOCATION),
            metadata,
            metadata);
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // Nothing is returned for the failed read-back: it is reported, as before the change.
    assertThrows(
        ServiceUnavailableException.class,
        () -> ops.alterTable(ident, TableChange.deleteColumn(new String[] {"nope"}, true)));
    verify(transaction.updateSchema()).deleteColumn("nope");
    verify(transaction).commitTransaction();
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterIcebergTableReportsReadBackFailureWithoutTransactionMetadata() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(alterParameters(), "id")).build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    Table committed = mock(Table.class);
    when(committed.schema()).thenReturn(oneColumnSchema());
    when(committed.spec()).thenReturn(PartitionSpec.unpartitioned());
    when(committed.sortOrder()).thenReturn(SortOrder.unsorted());
    when(committed.properties()).thenReturn(Map.of("k", "v2"));
    when(committed.location()).thenReturn(ALTERED_LOCATION);
    Transaction transaction = mock(Transaction.class);
    when(transaction.updateProperties()).thenReturn(mock(UpdateProperties.class));
    when(transaction.table()).thenReturn(committed);
    Table loaded = mock(Table.class);
    when(loaded.newTransaction()).thenReturn(transaction);
    when(mockIcebergCatalog.loadTable(TableIdentifier.of(DB, TABLE))).thenReturn(loaded);
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    assertThrows(
        ServiceUnavailableException.class,
        () -> ops.alterTable(ident, TableChange.setProperty("k", "v2")));
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterIcebergTableColumnChangeReturnsItWhenTheReadBackFails() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(alterParameters(), "id")).build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    Schema schema =
        new Schema(
            NestedField.required(1, "id", LongType.get(), "the id"),
            NestedField.optional(2, "c", StringType.get()));
    stagedTable(schema, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of());
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // A column change alone hands out the committed table as well, with its columns.
    GlueTable table =
        ops.alterTable(ident, TableChange.addColumn(new String[] {"c"}, Types.StringType.get()));

    assertEquals(2, table.columns().length);
    assertEquals("id", table.columns()[0].name());
    assertEquals("the id", table.columns()[0].comment());
    assertEquals("c", table.columns()[1].name());
    assertEquals(Types.StringType.get(), table.columns()[1].dataType());
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterIcebergTableStillReportsAnUnsupportedOperationOfTheReadBack() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(alterParameters(), "id")).build());
    stagedTable(oneColumnSchema(), PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of());
    UnsupportedOperationException unsupported =
        new UnsupportedOperationException("the read-back cannot give the table");
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
        .thenThrow(unsupported);
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // An UnsupportedOperationException of the read-back is a refusal as well: it is reported, as
    // before the change, and no table is returned.
    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> ops.alterTable(ident, TableChange.setProperty("k", "v2")));

    assertSame(unsupported, e);
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterIcebergTableReportsAnUnavailableMetadataReadAfterGettingGlue() {
    // Glue serves the table both times; the read-back cannot read the metadata file.
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(alterParameters(), "id")).build());
    stagedTable(
        oneColumnSchema(), PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of("k", "v2"));
    Table observedMetadata = mockIcebergTable();
    when(observedMetadata.schema()).thenThrow(S3Exception.builder().statusCode(503).build());
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
        .thenReturn(observedMetadata);
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    GravitinoRuntimeException error =
        assertThrows(
            GravitinoRuntimeException.class,
            () -> ops.alterTable(ident, TableChange.setProperty("k", "v2")));
    assertEquals(GravitinoRuntimeException.class, error.getClass());
    assertTrue(error.getMessage().contains("reload the table"), error.getMessage());
    assertTrue(error.getCause() instanceof ServiceUnavailableException);
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterIcebergTableThatChangesTheMetadataReturnsItWhenTheReadBackFails() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(alterParameters(), "id")).build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    // The metadata of the transaction's table is another object once the change is committed, as
    // the SDK gives it for a change that is written.
    stagedChange(
        icebergTable(
            oneColumnSchema(),
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            Map.of("k", "v"),
            LOCATION),
        icebergTable(
            oneColumnSchema(),
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            Map.of("k", "v2"),
            ALTERED_LOCATION),
        mock(TableMetadata.class),
        mock(TableMetadata.class));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // The table is returned for the failed read-back, built from what was committed.
    GlueTable table = ops.alterTable(ident, TableChange.setProperty("k", "v2"));

    assertEquals("v2", table.properties().get("k"));
    assertEquals(ALTERED_LOCATION, table.properties().get(GlueConstants.LOCATION));
    assertFalse(table.properties().containsKey(PREVIOUS_METADATA_LOCATION));
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterIcebergTableWhoseChangesCancelOutReturnsItWhenTheReadBackFails() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(alterParameters(), "id")).build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    // Replacing a column creates a new field ID even if its name and type stay the same.
    Transaction transaction =
        stagedChange(
            icebergTable(
                oneColumnSchema(),
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                Map.of("p", "q"),
                LOCATION),
            icebergTable(
                new Schema(NestedField.optional(2, "id", LongType.get())),
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                Map.of("p", "q"),
                LOCATION),
            mock(TableMetadata.class),
            mock(TableMetadata.class));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // The table is returned for the failed read-back, as it was.
    GlueTable table =
        ops.alterTable(
            ident,
            TableChange.deleteColumn(new String[] {"id"}, false),
            TableChange.addColumn(new String[] {"id"}, Types.LongType.get()));

    assertEquals(1, table.columns().length);
    assertEquals("id", table.columns()[0].name());
    assertEquals("q", table.properties().get("p"));
    verify(transaction).commitTransaction();
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterIcebergTableReturnsWhatTheReadBackGivesWhenItWorks() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(
                    icebergGlueTable(
                        Map.of(
                            TABLE_TYPE_PARAM,
                            ICEBERG_TABLE_TYPE_VALUE,
                            METADATA_LOCATION,
                            metadataLocation),
                        "id"))
                .build());
    Schema schema = new Schema(NestedField.required(1, "id", LongType.get()));
    stagedTable(
        schema, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of("source", "committed"));
    Table loaded = mockIcebergTable();
    when(loaded.properties()).thenReturn(Map.of("source", "read-back"));
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(loaded);

    GlueTable table =
        ops.alterTable(
            NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.setProperty("p", "q"));

    assertEquals("read-back", table.properties().get("source"));
  }

  @Test
  void testAlterIcebergTableStillReportsARefusalOfTheReadBack() {
    // The Iceberg metadata read back contains two columns whose names differ only in case.
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(alterParameters(), "id")).build())
        .thenReturn(
            GetTableResponse.builder()
                .table(icebergGlueTable(alterParameters(), "ID", "id"))
                .build());
    stagedTable(oneColumnSchema(), PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of());
    Table loaded = mockIcebergTable();
    when(loaded.schema()).thenReturn(schemaWithConflictingColumns());
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
        .thenReturn(loaded);

    // A refusal is not a failed read: it is reported as before.
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.setProperty("p", "q")));

    assertTrue(e.getMessage().contains("more than one column named"), e.getMessage());
  }

  @Test
  void testAlterIcebergTableWhoseCommittedSchemaCannotBeRepresentedIsRefused() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(alterParameters(), "id")).build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    stagedTable(
        new Schema(
            NestedField.required(1, "id", LongType.get()),
            NestedField.required(2, "ID", LongType.get())),
        PartitionSpec.unpartitioned(),
        SortOrder.unsorted(),
        Map.of());

    // The SDK commits a column whose name differs from an existing one only in case, and the
    // check of the columns refuses the table then. Here the read-back fails, so the refusal comes
    // from the table built for it, with the failure of the read attached.
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    TableChange.addColumn(new String[] {"ID"}, Types.LongType.get())));

    assertTrue(e.getMessage().contains("more than one column named"), e.getMessage());
    // The refusal came from the table built for the failed read-back, which is attached to it.
    assertEquals(1, e.getSuppressed().length);
    assertTrue(e.getSuppressed()[0] instanceof ServiceUnavailableException);
  }

  @Test
  void testAlterIcebergTableIsReportedWhenTheSdkCommitFails() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(alterParameters(), "id")).build());
    Transaction transaction =
        stagedTable(
            oneColumnSchema(), PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of());
    doThrow(new IllegalArgumentException("the SDK refused the commit"))
        .when(transaction)
        .commitTransaction();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.setProperty("p", "q")));

    assertEquals("the SDK refused the commit", e.getMessage());
    // Nothing was committed, so there is no read-back.
    verify(mockClient, times(1)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterIcebergTableReportsAnUnknownCommitWithoutReadBack() {
    stubGlueTable(alterParameters());
    Transaction transaction =
        stagedTable(
            oneColumnSchema(), PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of());
    doThrow(new CommitStateUnknownException(new RuntimeException("Connection reset")))
        .when(transaction)
        .commitTransaction();

    RuntimeException error =
        assertThrows(
            RuntimeException.class,
            () ->
                ops.alterTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.setProperty("p", "q")));

    assertTrue(error.getMessage().contains("commit state is unknown"), error.getMessage());
    verify(mockClient, times(1)).getTable(any(GetTableRequest.class));
    verify(mockIcebergCatalog, never()).loadStaticTable(any(TableIdentifier.class), any());
  }

  @Test
  void testRenameIcebergTableWhoseReadBackFailsIsStillReported() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(icebergGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE), "id"))
                .build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // A rename changes nothing but the name, so its read-back is reported as it comes.
    assertThrows(
        ServiceUnavailableException.class,
        () -> ops.alterTable(ident, TableChange.rename("renamed")));
    verify(mockIcebergCatalog)
        .renameTable(TableIdentifier.of(DB, TABLE), TableIdentifier.of(DB, "renamed"));
  }

  @Test
  void testAlterRegisteredIcebergTableReturnsItWhenTheReadBackFails() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    // Glue serves the table once, for the alter, and then throttles the read-back.
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(
                    withForeignDescriptor(
                        icebergGlueTable(
                            Map.of(
                                TABLE_TYPE_PARAM,
                                ICEBERG_TABLE_TYPE_VALUE,
                                METADATA_LOCATION,
                                metadataLocation,
                                GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM,
                                "true",
                                "k",
                                "v"),
                            "id")))
                .build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    Table metadataTable = mock(Table.class);
    when(metadataTable.schema())
        .thenReturn(
            new Schema(
                NestedField.required(1, "id", LongType.get()),
                NestedField.optional(2, "data", StringType.get())));
    when(metadataTable.spec())
        .thenReturn(
            PartitionSpec.builderFor(
                    new Schema(
                        NestedField.required(1, "id", LongType.get()),
                        NestedField.optional(2, "data", StringType.get())))
                .identity("data")
                .build());
    when(metadataTable.sortOrder())
        .thenReturn(
            SortOrder.builderFor(
                    new Schema(
                        NestedField.required(1, "id", LongType.get()),
                        NestedField.optional(2, "data", StringType.get())))
                .desc("id")
                .build());
    when(metadataTable.properties()).thenReturn(Map.of("format-version", "2"));
    when(metadataTable.location()).thenReturn(ALTERED_LOCATION);
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
        .thenReturn(metadataTable);
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenReturn(UpdateTableResponse.builder().build());

    GlueTable table =
        ops.alterTable(
            NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.setProperty("rk", "rv"));

    // The table is the one Gravitino sent to Glue: as a load gives it, without the audit times.
    assertEquals(TABLE, table.name());
    assertEquals("the old comment", table.comment());
    assertEquals(2, table.columns().length);
    assertEquals("id", table.columns()[0].name());
    assertEquals("data", table.columns()[1].name());
    assertEquals(Transforms.identity("data"), table.partitioning()[0]);
    // The entry's sort column sorts ascending: the sort order is the metadata's, not the entry's.
    assertEquals(NamedReference.field("id"), table.sortOrder()[0].expression());
    assertEquals(SortDirection.DESCENDING, table.sortOrder()[0].direction());
    Map<String, String> props = table.properties();
    assertEquals("rv", props.get("rk"));
    assertEquals("v", props.get("k"));
    assertEquals(ALTERED_LOCATION, props.get(GlueConstants.LOCATION));
    assertEquals("org.example.Input", props.get(GlueConstants.INPUT_FORMAT_CLASS));
    assertEquals("org.example.Output", props.get(GlueConstants.OUTPUT_FORMAT));
    assertEquals("org.example.SerDe", props.get(GlueConstants.SERDE_LIB));
    assertEquals("the serde", props.get(GlueConstants.SERDE_NAME));
    assertEquals("1", props.get(GlueConstants.SERDE_PARAMETER_PREFIX + "serialization.format"));
    assertEquals(Distributions.hash(4, NamedReference.field("id")), table.distribution());
    assertEquals("2", props.get("format-version"));
    assertEquals("true", props.get(GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM));
    assertEquals(metadataLocation, props.get(METADATA_LOCATION));
    assertNull(table.auditInfo().createTime());
    assertNull(table.auditInfo().lastModifiedTime());
    assertNotNull(table.ops());
    InOrder writeThenRead = inOrder(mockClient);
    writeThenRead.verify(mockClient).getTable(any(GetTableRequest.class));
    ArgumentCaptor<UpdateTableRequest> update = ArgumentCaptor.forClass(UpdateTableRequest.class);
    writeThenRead.verify(mockClient).updateTable(update.capture());
    writeThenRead.verify(mockClient).getTable(any(GetTableRequest.class));
    assertEquals("1", update.getValue().versionId());
    assertEquals(
        metadataLocation, update.getValue().tableInput().parameters().get(METADATA_LOCATION));
    assertEquals("rv", update.getValue().tableInput().parameters().get("rk"));
    verify(mockIcebergCatalog).loadStaticTable(TableIdentifier.of(DB, TABLE), metadataLocation);
    verify(mockIcebergCatalog, never()).loadTable(any(TableIdentifier.class));
  }

  @Test
  void testAlterRegisteredIcebergTableStillReportsARefusalOfTheReadBack() {
    Map<String, String> parameters =
        Map.of(
            TABLE_TYPE_PARAM,
            ICEBERG_TABLE_TYPE_VALUE,
            METADATA_LOCATION,
            METADATA_LOCATION_PLACE,
            GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM,
            "true");
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(icebergGlueTable(parameters, "id")).build())
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(parameters, "ID", "id")).build());
    Table metadataTable = mockIcebergTable();
    Table readBack = mockIcebergTable();
    when(readBack.schema()).thenReturn(schemaWithConflictingColumns());
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
        .thenReturn(metadataTable, readBack);
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenReturn(UpdateTableResponse.builder().build());

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    TableChange.setProperty("rk", "rv")));

    assertTrue(e.getMessage().contains("more than one column named"), e.getMessage());
  }

  @Test
  void testAlterRegisteredIcebergTableReturnsWhatTheReadBackGivesWhenItWorks() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(
                    icebergGlueTable(
                        Map.of(
                            TABLE_TYPE_PARAM,
                            ICEBERG_TABLE_TYPE_VALUE,
                            METADATA_LOCATION,
                            METADATA_LOCATION_PLACE,
                            GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM,
                            "true"),
                        "id"))
                .build());
    Table metadataTable = mockIcebergTable();
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenReturn(UpdateTableResponse.builder().build());
    Table loaded = mockIcebergTable();
    when(loaded.properties()).thenReturn(Map.of("source", "read-back"));
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
        .thenReturn(metadataTable, loaded);
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // When the read-back works, the table comes from that read, with the audit times of the entry.
    GlueTable table = ops.alterTable(ident, TableChange.setProperty("rk", "rv"));

    assertEquals("read-back", table.properties().get("source"));
    assertEquals(Instant.ofEpochSecond(1), table.auditInfo().createTime());
  }

  @Test
  void testAlterRegisteredIcebergTableNoOpReturnsItWhenTheReadBackFails() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(
                    icebergGlueTable(
                        Map.of(
                            TABLE_TYPE_PARAM,
                            ICEBERG_TABLE_TYPE_VALUE,
                            METADATA_LOCATION,
                            METADATA_LOCATION_PLACE,
                            GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM,
                            "true",
                            "rk",
                            "rv"),
                        "id"))
                .build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    Table metadataTable = mockIcebergTable();
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
        .thenReturn(metadataTable);
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenReturn(UpdateTableResponse.builder().build());
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // Gravitino writes a registered table to Glue itself, also when its parameters already have
    // the property with that value: the alter is taken for one that changed, the table is read
    // back as after any other, and for the failed read-back its table is returned.
    GlueTable table = ops.alterTable(ident, TableChange.setProperty("rk", "rv"));

    assertEquals("rv", table.properties().get("rk"));
    verify(mockClient).updateTable(any(UpdateTableRequest.class));
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
  }

  @Test
  void testAlterRegisteredIcebergTableWhoseMetadataCannotBeRepresentedIsRefused() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(
                    icebergGlueTable(
                        Map.of(
                            TABLE_TYPE_PARAM,
                            ICEBERG_TABLE_TYPE_VALUE,
                            METADATA_LOCATION,
                            METADATA_LOCATION_PLACE,
                            GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM,
                            "true"),
                        "id"))
                .build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    // The metadata of the table has two columns whose names differ only in case.
    Table metadataTable = mockIcebergTable();
    when(metadataTable.schema())
        .thenReturn(
            new Schema(
                NestedField.required(1, "id", LongType.get()),
                NestedField.required(2, "ID", LongType.get())));
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
        .thenReturn(metadataTable);
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenReturn(UpdateTableResponse.builder().build());
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // The returned table is checked for columns that share a name on this path as well: the
    // refusal is reported, with the failure of the read attached.
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> ops.alterTable(ident, TableChange.setProperty("rk", "rv")));

    assertTrue(e.getMessage().contains("more than one column named"), e.getMessage());
    assertEquals(1, e.getSuppressed().length);
    assertTrue(e.getSuppressed()[0] instanceof ServiceUnavailableException);
  }

  @Test
  void testAlterRegisteredIcebergTableReportsMissingReadBack() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(
                    icebergGlueTable(
                        Map.of(
                            TABLE_TYPE_PARAM,
                            ICEBERG_TABLE_TYPE_VALUE,
                            METADATA_LOCATION,
                            METADATA_LOCATION_PLACE,
                            GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM,
                            "true",
                            "k",
                            "v"),
                        "id"))
                .build())
        .thenThrow(EntityNotFoundException.builder().message("Table not found").build());
    Table metadataTable = mockIcebergTable();
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
        .thenReturn(metadataTable);
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenReturn(UpdateTableResponse.builder().build());
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    assertThrows(
        NoSuchTableException.class,
        () -> ops.alterTable(ident, TableChange.setProperty("rk", "rv")));
    verify(mockClient).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterRegisteredIcebergTableStillReportsAnUnsupportedOperationOfTheReadBack() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(
                    icebergGlueTable(
                        Map.of(
                            TABLE_TYPE_PARAM,
                            ICEBERG_TABLE_TYPE_VALUE,
                            METADATA_LOCATION,
                            METADATA_LOCATION_PLACE,
                            GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM,
                            "true"),
                        "id"))
                .build());
    Table metadataTable = mockIcebergTable();
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenReturn(UpdateTableResponse.builder().build());
    UnsupportedOperationException unsupported =
        new UnsupportedOperationException("the read-back cannot give the table");
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
        .thenReturn(metadataTable)
        .thenThrow(unsupported);
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // An UnsupportedOperationException of the read-back is a refusal as well: it is reported, as
    // before the change, and no table is returned.
    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> ops.alterTable(ident, TableChange.setProperty("rk", "rv")));

    assertSame(unsupported, e);
    verify(mockClient).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterRegisteredIcebergTableReturnsCurrentGluePropertiesDuringAMetadataOutage() {
    GlueTable table = alterRegisteredWithMetadataReadFailure(METADATA_LOCATION_PLACE, 503, true);

    assertEquals("newer", table.properties().get("rk"));
    assertEquals("keep", table.properties().get("another"));
    assertEquals(METADATA_LOCATION_PLACE, table.properties().get(METADATA_LOCATION));
    assertEquals(ALTERED_LOCATION, table.properties().get(GlueConstants.LOCATION));
  }

  @Test
  void testAlterRegisteredIcebergTableDoesNotRecoverWhenReadBackShowsNewerMetadata() {
    assertRegisteredAlterRequiresReload(LOCATION + "/metadata/00002.metadata.json", true);
  }

  @Test
  void testAlterRegisteredIcebergTableDoesNotRecoverWhenTheMarkerWasRemoved() {
    assertRegisteredAlterRequiresReload(METADATA_LOCATION_PLACE, false);
  }

  @Test
  void testAlterRegisteredIcebergTablePreservesDeniedMetadataRead() {
    assertThrows(
        ForbiddenException.class,
        () -> alterRegisteredWithMetadataReadFailure(METADATA_LOCATION_PLACE, 403, true));
  }

  private void assertRegisteredAlterRequiresReload(
      String readBackLocation, boolean stillRegistered) {
    GravitinoRuntimeException error =
        assertThrows(
            GravitinoRuntimeException.class,
            () -> alterRegisteredWithMetadataReadFailure(readBackLocation, 503, stillRegistered));
    assertEquals(GravitinoRuntimeException.class, error.getClass());
    assertTrue(error.getMessage().contains("reload the table"), error.getMessage());
    assertTrue(error.getCause() instanceof ServiceUnavailableException);
  }

  private GlueTable alterRegisteredWithMetadataReadFailure(
      String readBackLocation, int statusCode, boolean stillRegistered) {
    Map<String, String> initialParams = registeredParams();
    Map<String, String> currentParams = new HashMap<>(initialParams);
    currentParams.put(METADATA_LOCATION, readBackLocation);
    currentParams.put("rk", "newer");
    currentParams.put("another", "keep");
    if (!stillRegistered) {
      currentParams.remove(GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM);
    }
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(icebergGlueTable(initialParams, "id")).build())
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(currentParams, "id")).build());
    Table before = mockIcebergTable();
    when(before.location()).thenReturn(ALTERED_LOCATION);
    Table failedReadBack = mockIcebergTable();
    when(failedReadBack.schema()).thenThrow(S3Exception.builder().statusCode(statusCode).build());
    if (METADATA_LOCATION_PLACE.equals(readBackLocation)) {
      when(mockIcebergCatalog.loadStaticTable(
              TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
          .thenReturn(before, failedReadBack);
    } else {
      when(mockIcebergCatalog.loadStaticTable(
              TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE))
          .thenReturn(before);
      when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), readBackLocation))
          .thenReturn(failedReadBack);
    }
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenReturn(UpdateTableResponse.builder().build());

    return ops.alterTable(
        NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.setProperty("rk", "rv"));
  }

  @Test
  void testAlterRegisteredIcebergTableReportsAnUpdateConflictWithoutReadBack() {
    stubGlueTable(registeredParams());
    stubIcebergTable();
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenThrow(ConcurrentModificationException.builder().message("Changed version").build());

    assertThrows(
        OptimisticLockException.class,
        () ->
            ops.alterTable(
                NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.setProperty("rk", "rv")));
    verify(mockClient, times(1)).getTable(any(GetTableRequest.class));
    verify(mockIcebergCatalog, times(1))
        .loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE);
  }

  /** The parameters of the Iceberg table the alter tests start from. */
  private static Map<String, String> alterParameters() {
    return Map.of(
        TABLE_TYPE_PARAM,
        ICEBERG_TABLE_TYPE_VALUE,
        METADATA_LOCATION,
        LOCATION + "/metadata/00001.metadata.json");
  }

  private static Schema oneColumnSchema() {
    return new Schema(NestedField.required(1, "id", LongType.get()));
  }

  private static Schema schemaWithConflictingColumns() {
    return new Schema(
        NestedField.required(1, "id", LongType.get()),
        NestedField.required(2, "ID", LongType.get()));
  }

  /**
   * Gives the Glue table a description, a partition key and a storage descriptor as another tool
   * writes them: input and output format, a SerDe, four buckets and a sort order on the column
   * {@code id}.
   */
  private static software.amazon.awssdk.services.glue.model.Table withForeignDescriptor(
      software.amazon.awssdk.services.glue.model.Table table) {
    return table.toBuilder()
        .description("the old comment")
        .partitionKeys(
            List.of(
                software.amazon.awssdk.services.glue.model.Column.builder()
                    .name("ds")
                    .type("string")
                    .build()))
        .storageDescriptor(
            table.storageDescriptor().toBuilder()
                .inputFormat("org.example.Input")
                .outputFormat("org.example.Output")
                .serdeInfo(
                    SerDeInfo.builder()
                        .name("the serde")
                        .serializationLibrary("org.example.SerDe")
                        .parameters(Map.of("serialization.format", "1"))
                        .build())
                .numberOfBuckets(4)
                .bucketColumns(List.of("id"))
                .sortColumns(Order.builder().column("id").sortOrder(1).build())
                .build())
        .build();
  }

  /** An Iceberg table as Glue holds it, with the given parameters and Glue columns. */
  private static software.amazon.awssdk.services.glue.model.Table icebergGlueTable(
      Map<String, String> parameters, String... columnNames) {
    List<software.amazon.awssdk.services.glue.model.Column> columns =
        Arrays.stream(columnNames)
            .map(
                name ->
                    software.amazon.awssdk.services.glue.model.Column.builder()
                        .name(name)
                        .type("bigint")
                        .build())
            .collect(Collectors.toList());
    return software.amazon.awssdk.services.glue.model.Table.builder()
        .name(TABLE)
        .versionId("1")
        // the Glue entry has audit times; a table returned without a read has none
        .createTime(Instant.ofEpochSecond(1))
        .updateTime(Instant.ofEpochSecond(2))
        .parameters(parameters)
        .storageDescriptor(StorageDescriptor.builder().location(LOCATION).columns(columns).build())
        .build();
  }

  /** A mocked Iceberg data table that, as the SDK's data tables do, gives its operations. */
  private static Table icebergTable(
      Schema schema,
      PartitionSpec spec,
      SortOrder sortOrder,
      Map<String, String> properties,
      String location) {
    Table table = mock(Table.class, withSettings().extraInterfaces(HasTableOperations.class));
    when(table.schema()).thenReturn(schema);
    when(table.spec()).thenReturn(spec);
    when(table.sortOrder()).thenReturn(sortOrder);
    when(table.properties()).thenReturn(properties);
    when(table.location()).thenReturn(location);
    return table;
  }

  /**
   * Makes the Iceberg catalog serve a table whose alter through the SDK is a mocked transaction
   * that computes nothing and reports a table with the given definition as the one committed. The
   * table the catalog loads has one column and no properties, as the table is before the change.
   *
   * @return the mocked transaction
   */
  private Transaction stagedTable(
      Schema schema, PartitionSpec spec, SortOrder sortOrder, Map<String, String> properties) {
    return stagedChange(
        icebergTable(
            oneColumnSchema(),
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            Map.of(),
            LOCATION),
        icebergTable(schema, spec, sortOrder, properties, ALTERED_LOCATION),
        mock(TableMetadata.class),
        mock(TableMetadata.class));
  }

  /**
   * Makes the Iceberg catalog serve a table whose alter through the SDK is a mocked transaction
   * that stages nothing. The catalog's {@code loadTable} gives {@code loaded}, the table before the
   * change, and the transaction's table, another one, is {@code committed}, the table after the
   * change; both give their operations, as the SDK's data tables do. The operations of the
   * transaction's table give {@code before} until an update is committed to the transaction and
   * {@code after} from then on, as the SDK's do: a staged change that changes something replaces
   * the metadata of the transaction's table, and a staged change that changes nothing leaves it.
   * After the commit the loaded table shows the change only once it is refreshed from Glue, as the
   * SDK's does; that read is the one the alter must not make, so from the commit on the loaded
   * table's metadata and accessors fail instead. Nothing is written to Glue by the transaction
   * itself.
   *
   * @return the mocked transaction
   */
  private Transaction stagedChange(
      Table loaded, Table committed, TableMetadata before, TableMetadata after) {
    Transaction transaction = mock(Transaction.class);
    when(loaded.newTransaction()).thenReturn(transaction);
    UpdateSchema updateSchema = mock(UpdateSchema.class);
    UpdateProperties updateProperties = mock(UpdateProperties.class);
    when(transaction.updateSchema()).thenReturn(updateSchema);
    when(transaction.updateProperties()).thenReturn(updateProperties);
    when(transaction.table()).thenReturn(committed);
    TableOperations loadedOperations = mock(TableOperations.class);
    when(((HasTableOperations) loaded).operations()).thenReturn(loadedOperations);
    TableOperations operations = mock(TableOperations.class);
    when(((HasTableOperations) committed).operations()).thenReturn(operations);
    AtomicBoolean staged = new AtomicBoolean();
    when(operations.current()).thenAnswer(inv -> staged.get() ? after : before);
    for (PendingUpdate update : List.of(updateSchema, updateProperties)) {
      doAnswer(
              inv -> {
                staged.set(true);
                return null;
              })
          .when(update)
          .commit();
    }
    AtomicBoolean committedToGlue = new AtomicBoolean();
    doAnswer(
            inv -> {
              committedToGlue.set(true);
              return null;
            })
        .when(transaction)
        .commitTransaction();
    when(loadedOperations.current())
        .thenAnswer(
            inv -> {
              if (committedToGlue.get()) {
                throw new IllegalStateException("a refresh of the loaded table reads Glue");
              }
              return before;
            });
    Schema loadedSchema = loaded.schema();
    PartitionSpec loadedSpec = loaded.spec();
    SortOrder loadedSortOrder = loaded.sortOrder();
    Map<String, String> loadedProperties = loaded.properties();
    String loadedLocation = loaded.location();
    when(loaded.schema()).thenAnswer(inv -> beforeTheCommit(committedToGlue, loadedSchema));
    when(loaded.spec()).thenAnswer(inv -> beforeTheCommit(committedToGlue, loadedSpec));
    when(loaded.sortOrder()).thenAnswer(inv -> beforeTheCommit(committedToGlue, loadedSortOrder));
    when(loaded.properties()).thenAnswer(inv -> beforeTheCommit(committedToGlue, loadedProperties));
    when(loaded.location()).thenAnswer(inv -> beforeTheCommit(committedToGlue, loadedLocation));
    when(mockIcebergCatalog.loadTable(TableIdentifier.of(DB, TABLE))).thenReturn(loaded);
    return transaction;
  }

  /**
   * Gives the value the loaded table had before the commit; from the commit on, the table shows the
   * change only after a refresh from Glue, which fails here.
   */
  private static <T> T beforeTheCommit(AtomicBoolean committedToGlue, T value) {
    if (committedToGlue.get()) {
      throw new IllegalStateException("a refresh of the loaded table reads Glue");
    }
    return value;
  }

  @Test
  void testCreateTable_icebergMissingLocationThrows() {
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);
    GlueColumn[] cols = {
      GlueColumn.builder().withName("id").withType(Types.LongType.get()).withNullable(false).build()
    };
    // The database declares no location either, so there is nothing to derive the location from.
    when(mockClient.getDatabase(any(GetDatabaseRequest.class)))
        .thenReturn(
            GetDatabaseResponse.builder().database(Database.builder().name(DB).build()).build());

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ops.createTable(
                ident,
                cols,
                "iceberg table",
                Map.of(GlueConstants.TABLE_FORMAT, "iceberg"), // missing location
                new Transform[0],
                Distributions.NONE,
                null,
                Indexes.EMPTY_INDEXES));
  }

  @Test
  void testLoadTableFailsWhenIcebergMetadataFileIsMissing() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    stubGlueTable(
        Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE, METADATA_LOCATION, metadataLocation));
    when(mockIcebergCatalog.loadStaticTable(any(TableIdentifier.class), any()))
        .thenThrow(
            new org.apache.iceberg.exceptions.NotFoundException(
                "Location does not exist: %s", metadataLocation));

    NotFoundException e =
        assertThrows(
            NotFoundException.class,
            () -> ops.loadTable(NameIdentifier.of("cat", "ns", DB, TABLE)));
    assertTrue(e.getMessage().contains(metadataLocation), e.getMessage());
  }

  @Test
  void testDropTableDoesNotNeedIcebergMetadata() {
    stubGlueTable(
        Map.of(
            TABLE_TYPE_PARAM,
            ICEBERG_TABLE_TYPE_VALUE,
            METADATA_LOCATION,
            LOCATION + "/metadata/00001.metadata.json"));
    when(mockIcebergCatalog.loadStaticTable(any(TableIdentifier.class), any()))
        .thenThrow(new org.apache.iceberg.exceptions.NotFoundException("Location does not exist"));

    assertTrue(ops.dropTable(NameIdentifier.of("cat", "ns", DB, TABLE)));

    verify(mockClient).deleteTable(any(DeleteTableRequest.class));
    verify(mockIcebergCatalog, never()).loadStaticTable(any(TableIdentifier.class), any());
  }

  @Test
  void testLoadTableFailsWhenS3DeniesIcebergMetadata() {
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    when(mockIcebergCatalog.loadStaticTable(any(TableIdentifier.class), any()))
        .thenThrow(
            S3Exception.builder()
                .statusCode(403)
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("AccessDenied")
                        .errorMessage("Access Denied")
                        .build())
                .build());

    ForbiddenException e =
        assertThrows(
            ForbiddenException.class,
            () -> ops.loadTable(NameIdentifier.of("cat", "ns", DB, TABLE)));
    assertTrue(e.getMessage().contains("S3 denied access"), e.getMessage());
    assertTrue(e.getMessage().contains("Iceberg metadata of table " + TABLE), e.getMessage());
    assertFalse(e.getMessage().contains("Glue error"), e.getMessage());
  }

  @Test
  void testLoadIcebergTableWhoseGlueColumnsShareAName() {
    // The SDK stores the columns of every schema of the metadata in Glue, so after a column was
    // renamed from ID to id the Glue table has both, while the table has only id.
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    Table icebergTable = mockIcebergTable();
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(icebergTable);
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(icebergGlueTable(metadataLocation, "id", "ID"))
                .build());

    GlueTable table = ops.loadTable(NameIdentifier.of("cat", "ns", DB, TABLE));

    assertEquals(1, table.columns().length);
    assertEquals("id", table.columns()[0].name());
    assertEquals(metadataLocation, table.properties().get(METADATA_LOCATION));
  }

  @Test
  void testLoadIcebergTableReportsAMissingMetadataLocationBeforeDuplicateNames() {
    // The error the Iceberg catalog gives for a table without metadata_location is reported, not
    // the duplicate names.
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), null))
        .thenCallRealMethod();
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(
                    icebergGlueTable(LOCATION + "/metadata/00001.metadata.json", "ID", "id")
                        .toBuilder()
                        .parameters(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE))
                        .build())
                .build());

    NoSuchTableException e =
        assertThrows(
            NoSuchTableException.class,
            () -> ops.loadTable(NameIdentifier.of("cat", "ns", DB, TABLE)));

    assertTrue(e.getMessage().contains("has no metadata location"), e.getMessage());
  }

  @Test
  void testLoadIcebergTableRefusesColumnNamesSharedInTheIcebergSchema() {
    // Two columns of the Iceberg schema that differ only in case cannot be represented. The
    // Glue table lists one of them only, as after the other was removed from it by hand.
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    Table icebergTable = caseTwinIcebergTable();
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(icebergTable);
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(icebergGlueTable(metadataLocation, "ID")).build());

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> ops.loadTable(NameIdentifier.of("cat", "ns", DB, TABLE)));

    assertTrue(e.getMessage().contains("more than one column named id"), e.getMessage());
    assertTrue(e.getMessage().contains("rename a column in the Iceberg schema"), e.getMessage());
  }

  @Test
  void testLoadIcebergTableRefusesACaseTwinSchemaTheGlueTableListsToo() {
    // The same table as the SDK writes it into Glue, with both names.
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    Table icebergTable = caseTwinIcebergTable();
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(icebergTable);
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(icebergGlueTable(metadataLocation, "ID", "id"))
                .build());

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> ops.loadTable(NameIdentifier.of("cat", "ns", DB, TABLE)));

    assertTrue(e.getMessage().contains("more than one column named id"), e.getMessage());
  }

  @Test
  void testLoadIcebergTableReportsUnreadableMetadataBeforeDuplicateNames() {
    // The names of an Iceberg table are checked on the columns of its metadata, so a metadata
    // file that cannot be read is reported first.
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenThrow(
            new org.apache.iceberg.exceptions.NotFoundException(
                "Location does not exist: %s", metadataLocation));
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(icebergGlueTable(metadataLocation, "ID", "id"))
                .build());

    NotFoundException e =
        assertThrows(
            NotFoundException.class,
            () -> ops.loadTable(NameIdentifier.of("cat", "ns", DB, TABLE)));

    assertTrue(e.getMessage().contains(metadataLocation), e.getMessage());
  }

  @Test
  void testRegisterIcebergTableWhoseGlueColumnsShareAName() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    Table registered = mockIcebergTable();
    when(mockIcebergCatalog.registerTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(registered);
    // Glue holds both names from the registration on; the table has only id.
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(icebergGlueTable(metadataLocation, "id", "ID"))
                .build());
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(registered);

    GlueTable table =
        ops.createTable(
            NameIdentifier.of("cat", "ns", DB, TABLE),
            new Column[0],
            "registered",
            Map.of(GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
            new Transform[0],
            Distributions.NONE,
            null,
            Indexes.EMPTY_INDEXES);

    assertEquals(1, table.columns().length);
    assertEquals("id", table.columns()[0].name());
    // The marker was written for it, and the registration was not undone.
    ArgumentCaptor<UpdateTableRequest> captor = ArgumentCaptor.forClass(UpdateTableRequest.class);
    verify(mockClient).updateTable(captor.capture());
    assertEquals(
        "true",
        captor
            .getValue()
            .tableInput()
            .parameters()
            .get(GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM));
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
  }

  /** An Iceberg table whose schema has the columns ID and id, which differ only in case. */
  private static Table caseTwinIcebergTable() {
    Table icebergTable = mockIcebergTable();
    when(icebergTable.schema())
        .thenReturn(
            new Schema(
                NestedField.required(1, "ID", LongType.get()),
                NestedField.required(2, "id", LongType.get())));
    return icebergTable;
  }

  /** An Iceberg table as the SDK registers it in Glue, with the given Glue columns. */
  private static software.amazon.awssdk.services.glue.model.Table icebergGlueTable(
      String metadataLocation, String... columnNames) {
    List<software.amazon.awssdk.services.glue.model.Column> columns =
        Arrays.stream(columnNames)
            .map(
                name ->
                    software.amazon.awssdk.services.glue.model.Column.builder()
                        .name(name)
                        .type("bigint")
                        .build())
            .collect(Collectors.toList());
    return software.amazon.awssdk.services.glue.model.Table.builder()
        .name(TABLE)
        .versionId("1")
        .parameters(
            Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE, METADATA_LOCATION, metadataLocation))
        .storageDescriptor(StorageDescriptor.builder().location(LOCATION).columns(columns).build())
        .build();
  }

  @Test
  void testPartitionOperationsRefusedForIcebergTable() {
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    stubIcebergTable();

    GlueTable table = ops.loadTable(NameIdentifier.of("cat", "ns", DB, TABLE));

    assertThrows(UnsupportedOperationException.class, table::supportPartitions);
    verify(mockClient, never()).getPartitions(any(GetPartitionsRequest.class));
  }

  @Test
  void testRegisterIcebergTableUsesMetadataFileAndMarksTable() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    Table registered = mockIcebergTable();
    when(mockIcebergCatalog.registerTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(registered);
    when(mockIcebergCatalog.loadTable(any(TableIdentifier.class))).thenReturn(registered);
    when(mockIcebergCatalog.loadStaticTable(any(TableIdentifier.class), any()))
        .thenReturn(registered);
    stubGlueTable(
        Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE, METADATA_LOCATION, metadataLocation));

    ops.createTable(
        NameIdentifier.of("cat", "ns", DB, TABLE),
        icebergColumns(),
        "registered",
        Map.of(
            GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation, "k", "v"),
        new Transform[0],
        Distributions.NONE,
        null,
        Indexes.EMPTY_INDEXES);

    ArgumentCaptor<UpdateTableRequest> captor = ArgumentCaptor.forClass(UpdateTableRequest.class);
    verify(mockClient).updateTable(captor.capture());
    Map<String, String> params = captor.getValue().tableInput().parameters();
    assertEquals("true", params.get(GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM));
    assertEquals("v", params.get("k"));
    assertEquals(metadataLocation, params.get(METADATA_LOCATION));
    assertEquals("registered", captor.getValue().tableInput().description());
    verify(mockIcebergCatalog, never()).buildTable(any(TableIdentifier.class), any(Schema.class));
  }

  @Test
  void testRegisterIcebergTableRefusesDifferentColumnsAndDropsGlueEntry() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    Table registered = mockIcebergTable();
    when(mockIcebergCatalog.registerTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(registered);
    GlueColumn[] cols = {
      GlueColumn.builder().withName("bogus").withType(Types.DateType.get()).build()
    };

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    cols,
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));
    assertTrue(e.getMessage().contains("bogus"), e.getMessage());
    verify(mockIcebergCatalog).dropTable(TableIdentifier.of(DB, TABLE), false);
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testRegisterIcebergTableRefusesLocation() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ops.createTable(
                NameIdentifier.of("cat", "ns", DB, TABLE),
                icebergColumns(),
                null,
                Map.of(
                    GlueConstants.TABLE_FORMAT,
                    "iceberg",
                    METADATA_LOCATION,
                    LOCATION + "/metadata/00001.metadata.json",
                    GlueConstants.LOCATION,
                    LOCATION),
                new Transform[0],
                Distributions.NONE,
                null,
                Indexes.EMPTY_INDEXES));
    verify(mockIcebergCatalog, never()).registerTable(any(TableIdentifier.class), any());
  }

  @Test
  void testAlterRegisteredIcebergTableChangesOnlyGlueParameters() {
    stubGlueTable(registeredParams());
    stubIcebergTable();

    ops.alterTable(NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.setProperty("k1", "v1"));

    ArgumentCaptor<UpdateTableRequest> captor = ArgumentCaptor.forClass(UpdateTableRequest.class);
    verify(mockClient).updateTable(captor.capture());
    assertEquals("v1", captor.getValue().tableInput().parameters().get("k1"));
    assertEquals("3", captor.getValue().versionId());
    verify(mockIcebergCatalog, never()).renameTable(any(), any());
    verify(mockIcebergCatalog, never()).loadTable(any(TableIdentifier.class));
    verify(mockIcebergCatalog, times(2))
        .loadStaticTable(TableIdentifier.of(DB, TABLE), METADATA_LOCATION_PLACE);
  }

  @Test
  void testAlterRegisteredIcebergTableRefusesMetadataProperties() {
    stubGlueTable(registeredParams());
    Table table = stubIcebergTable();
    when(table.properties()).thenReturn(Map.of("write.format.default", "parquet"));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    IllegalArgumentException set =
        assertThrows(
            IllegalArgumentException.class,
            () -> ops.alterTable(ident, TableChange.setProperty("write.format.default", "orc")));
    assertTrue(set.getMessage().contains("write.format.default"), set.getMessage());
    assertThrows(
        IllegalArgumentException.class,
        () -> ops.alterTable(ident, TableChange.removeProperty("write.format.default")));

    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
    verify(table, never()).newTransaction();
  }

  @Test
  void testRegisterIcebergTableRefusesPropertyThatDiffersFromMetadata() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    Table registered = mockIcebergTable();
    when(registered.properties()).thenReturn(Map.of("write.format.default", "parquet"));
    when(mockIcebergCatalog.registerTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(registered);

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    new Column[0],
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT,
                        "iceberg",
                        METADATA_LOCATION,
                        metadataLocation,
                        "write.format.default",
                        "orc"),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));
    assertTrue(e.getMessage().contains("write.format.default"), e.getMessage());
    verify(mockIcebergCatalog).dropTable(TableIdentifier.of(DB, TABLE), false);
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterRegisteredIcebergTableRefusesColumnAndReservedChanges() {
    stubGlueTable(registeredParams());
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ops.alterTable(
                ident, TableChange.addColumn(new String[] {"c"}, Types.IntegerType.get())));
    assertThrows(
        IllegalArgumentException.class,
        () -> ops.alterTable(ident, TableChange.setProperty(METADATA_LOCATION, "s3://b/x.json")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ops.alterTable(
                ident, TableChange.removeProperty(GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM)));
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testPurgeIcebergTableDeletesFiles() {
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    when(mockIcebergCatalog.dropTable(TableIdentifier.of(DB, TABLE), true)).thenReturn(true);

    assertTrue(ops.purgeTable(NameIdentifier.of("cat", "ns", DB, TABLE)));
    verify(mockIcebergCatalog).dropTable(TableIdentifier.of(DB, TABLE), true);
  }

  @Test
  void testPurgeRefusedForHiveAndRegisteredTables() {
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);
    stubGlueTable(Map.of("table_type", "HIVE"));
    assertThrows(UnsupportedOperationException.class, () -> ops.purgeTable(ident));

    stubGlueTable(registeredParams());
    assertThrows(UnsupportedOperationException.class, () -> ops.purgeTable(ident));
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), Mockito.anyBoolean());
  }

  @Test
  void testIcebergPropertiesCannotShadowGlueFormat() {
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    Table icebergTable = mockIcebergTable();
    when(icebergTable.properties())
        .thenReturn(Map.of(TABLE_TYPE_PARAM, "HIVE", GlueConstants.TABLE_FORMAT, "HIVE", "k", "v"));
    when(mockIcebergCatalog.loadStaticTable(any(TableIdentifier.class), any()))
        .thenReturn(icebergTable);

    GlueTable table = ops.loadTable(NameIdentifier.of("cat", "ns", DB, TABLE));

    assertEquals(ICEBERG_TABLE_TYPE_VALUE, table.properties().get(TABLE_TYPE_PARAM));
    assertEquals("ICEBERG", table.properties().get(GlueConstants.TABLE_FORMAT));
    assertEquals("v", table.properties().get("k"));
    assertThrows(UnsupportedOperationException.class, table::supportPartitions);
  }

  @Test
  void testIcebergAlterRefusesFormatProperties() {
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);
    for (TableChange change :
        new TableChange[] {
          TableChange.setProperty(TABLE_TYPE_PARAM, "HIVE"),
          TableChange.setProperty(GlueConstants.TABLE_FORMAT, "HIVE"),
          TableChange.removeProperty(METADATA_LOCATION)
        }) {
      assertThrows(IllegalArgumentException.class, () -> ops.alterTable(ident, change));
    }
    verify(mockIcebergCatalog, never()).loadTable(any(TableIdentifier.class));
  }

  private static Map<String, String> registeredParams() {
    return Map.of(
        TABLE_TYPE_PARAM,
        ICEBERG_TABLE_TYPE_VALUE,
        METADATA_LOCATION,
        LOCATION + "/metadata/00001.metadata.json",
        GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM,
        "true");
  }

  private void stubGlueTable(Map<String, String> params) {
    software.amazon.awssdk.services.glue.model.Table rawTable =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(TABLE)
            .versionId("3")
            .parameters(params)
            .storageDescriptor(StorageDescriptor.builder().build())
            .build();
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(rawTable).build());
  }

  /** Makes every Iceberg table load return a one-column, unpartitioned table. */
  private Table stubIcebergTable() {
    Table table = mockIcebergTable();
    when(mockIcebergCatalog.loadTable(any(TableIdentifier.class))).thenReturn(table);
    when(mockIcebergCatalog.loadStaticTable(any(TableIdentifier.class), any())).thenReturn(table);
    return table;
  }

  private static Table mockIcebergTable() {
    Schema schema = new Schema(NestedField.required(1, "id", LongType.get()));
    Table table = mock(Table.class);
    when(table.schema()).thenReturn(schema);
    when(table.spec()).thenReturn(PartitionSpec.unpartitioned());
    when(table.sortOrder()).thenReturn(SortOrder.unsorted());
    when(table.properties()).thenReturn(Map.of());
    return table;
  }

  @Test
  void testAlterIcebergTableRenameOntoExistingTableIsAlreadyExists() {
    software.amazon.awssdk.services.glue.model.Table rawTable =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(TABLE)
            .parameters(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE))
            .storageDescriptor(StorageDescriptor.builder().build())
            .build();
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(rawTable).build());
    Mockito.doThrow(
            new org.apache.iceberg.exceptions.AlreadyExistsException(
                "Table already exists: %s.%s.taken",
                GlueIcebergTableHelper.ICEBERG_CATALOG_NAME, DB))
        .when(mockIcebergCatalog)
        .renameTable(any(TableIdentifier.class), any(TableIdentifier.class));

    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);
    TableAlreadyExistsException e =
        assertThrows(
            TableAlreadyExistsException.class,
            () -> ops.alterTable(ident, TableChange.rename("taken")));
    assertFalse(
        e.getMessage().contains(GlueIcebergTableHelper.ICEBERG_CATALOG_NAME), e.getMessage());
  }

  @Test
  void testCreateIcebergTableWithRejectedCredentialsIsForbidden() {
    Catalog.TableBuilder mockBuilder = mock(Catalog.TableBuilder.class, Mockito.RETURNS_SELF);
    when(mockIcebergCatalog.buildTable(any(TableIdentifier.class), any(Schema.class)))
        .thenReturn(mockBuilder);
    when(mockBuilder.create())
        .thenThrow(
            new RuntimeException(
                GlueException.builder()
                    .message("The security token included in the request is invalid")
                    .awsErrorDetails(
                        AwsErrorDetails.builder()
                            .errorCode("UnrecognizedClientException")
                            .errorMessage("The security token included in the request is invalid")
                            .build())
                    .build()));

    assertThrows(
        ForbiddenException.class,
        () ->
            ops.createTable(
                NameIdentifier.of("cat", "ns", DB, TABLE),
                icebergColumns(),
                null,
                Map.of(GlueConstants.TABLE_FORMAT, "iceberg", GlueConstants.LOCATION, LOCATION),
                new Transform[0],
                Distributions.NONE,
                null,
                Indexes.EMPTY_INDEXES));
  }

  @Test
  void testCreateIcebergTableRequiresS3Location() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    icebergColumns(),
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT,
                        "iceberg",
                        GlueConstants.LOCATION,
                        "hdfs://nn:8020/warehouse/ice1"),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));
    assertTrue(e.getMessage().contains("hdfs://nn:8020/warehouse/ice1"), e.getMessage());
    verify(mockIcebergCatalog, never()).buildTable(any(TableIdentifier.class), any(Schema.class));
  }

  private static GlueColumn[] icebergColumns() {
    return new GlueColumn[] {
      GlueColumn.builder().withName("id").withType(Types.LongType.get()).withNullable(false).build()
    };
  }

  @Test
  void testAlterIcebergTableRename() {
    String newName = "ice1_renamed";
    software.amazon.awssdk.services.glue.model.Table rawTable =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(TABLE)
            .parameters(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE))
            .storageDescriptor(StorageDescriptor.builder().build())
            .build();
    software.amazon.awssdk.services.glue.model.Table renamedTable =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(newName)
            .parameters(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE))
            .storageDescriptor(StorageDescriptor.builder().build())
            .build();

    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(rawTable).build())
        .thenReturn(GetTableResponse.builder().table(renamedTable).build());
    stubIcebergTable();

    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);
    GlueTable result = ops.alterTable(ident, TableChange.rename(newName));

    ArgumentCaptor<TableIdentifier> fromCaptor = ArgumentCaptor.forClass(TableIdentifier.class);
    ArgumentCaptor<TableIdentifier> toCaptor = ArgumentCaptor.forClass(TableIdentifier.class);
    verify(mockIcebergCatalog).renameTable(fromCaptor.capture(), toCaptor.capture());
    assertEquals(TableIdentifier.of(DB, TABLE), fromCaptor.getValue());
    assertEquals(TableIdentifier.of(DB, newName), toCaptor.getValue());
    assertEquals(newName, result.name());
  }

  @Test
  void testCreateTable_defaultTableFormatIcebergRoutesToIcebergSdk() {
    software.amazon.awssdk.services.glue.model.Table created =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(TABLE)
            .parameters(
                Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE, "metadata_location", LOCATION))
            .storageDescriptor(StorageDescriptor.builder().build())
            .build();

    Catalog.TableBuilder mockBuilder = mock(Catalog.TableBuilder.class, Mockito.RETURNS_SELF);
    when(mockIcebergCatalog.buildTable(any(TableIdentifier.class), any(Schema.class)))
        .thenReturn(mockBuilder);
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(created).build());
    stubIcebergTable();

    ops.defaultTableFormat = "iceberg";
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);
    GlueColumn[] cols = {
      GlueColumn.builder().withName("id").withType(Types.LongType.get()).withNullable(false).build()
    };
    ops.createTable(
        ident,
        cols,
        "iceberg table",
        Map.of(GlueConstants.LOCATION, LOCATION), // no table-format; relies on defaultTableFormat
        new Transform[0],
        Distributions.NONE,
        null,
        Indexes.EMPTY_INDEXES);

    verify(mockIcebergCatalog).buildTable(any(TableIdentifier.class), any(Schema.class));
    verify(mockBuilder).create();
  }

  /**
   * Glue stores table_type as a free-form string and different writers use different casing, so the
   * register-mode check must not treat a lower-case "iceberg" as an externally registered table.
   */
  @Test
  void testAlterIcebergTableWithLowerCaseTableTypeRoutesToIcebergSdk() {
    String newName = "ice1_renamed";
    software.amazon.awssdk.services.glue.model.Table rawTable =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(TABLE)
            .parameters(Map.of(TABLE_TYPE_PARAM, "iceberg", "metadata_location", LOCATION))
            .storageDescriptor(StorageDescriptor.builder().build())
            .build();
    software.amazon.awssdk.services.glue.model.Table renamedTable =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(newName)
            .parameters(Map.of(TABLE_TYPE_PARAM, "iceberg"))
            .storageDescriptor(StorageDescriptor.builder().build())
            .build();

    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(rawTable).build())
        .thenReturn(GetTableResponse.builder().table(renamedTable).build());
    stubIcebergTable();

    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);
    GlueTable result = ops.alterTable(ident, TableChange.rename(newName));

    verify(mockIcebergCatalog)
        .renameTable(TableIdentifier.of(DB, TABLE), TableIdentifier.of(DB, newName));
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
    assertEquals(newName, result.name());
  }

  @Test
  void testMatchesFormatFilter_icebergFallbackViaTableType() {
    // Table has table_type=ICEBERG but no table-format property (e.g. created by external tooling)
    software.amazon.awssdk.services.glue.model.Table externalIceberg =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(TABLE)
            .parameters(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE))
            .build();

    ops.tableFormatFilter = Set.of("iceberg");
    assertTrue(
        GlueIcebergTableHelper.isIcebergTable(externalIceberg),
        "Table with table_type=ICEBERG should be recognized as Iceberg");

    // A hive table should not match iceberg filter
    software.amazon.awssdk.services.glue.model.Table hiveTable =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name("hive_t")
            .parameters(Map.of("table_type", "HIVE"))
            .build();
    assertFalse(GlueIcebergTableHelper.isIcebergTable(hiveTable));
  }

  // ---------------------------------------------------------------------------
  // close, and an initialize that fails after the Glue client was built
  // ---------------------------------------------------------------------------

  @Test
  void testCloseClosesBothClients() throws IOException {
    ops.close();

    verify(mockClient).close();
    verify(mockIcebergCatalog).close();
    assertNull(ops.glueClient);
    assertNull(ops.icebergGlueCatalog);
  }

  @Test
  void testCloseClosesTheIcebergCatalogWhenTheGlueClientFailsToClose() throws IOException {
    RuntimeException failure = new RuntimeException("glue client failed to close");
    doThrow(failure).when(mockClient).close();

    RuntimeException thrown = assertThrows(RuntimeException.class, ops::close);

    assertSame(failure, thrown);
    verify(mockIcebergCatalog).close();
    assertNull(ops.glueClient);
    assertNull(ops.icebergGlueCatalog);
  }

  @Test
  void testCloseClosesTheGlueClientWhenTheIcebergCatalogFailsToClose() throws IOException {
    IOException failure = new IOException("iceberg catalog failed to close");
    doThrow(failure).when(mockIcebergCatalog).close();

    IOException thrown = assertThrows(IOException.class, ops::close);

    assertSame(failure, thrown);
    verify(mockClient).close();
    assertNull(ops.glueClient);
    assertNull(ops.icebergGlueCatalog);
  }

  @Test
  void testCloseAttachesTheSecondFailureToTheFirstWhenBothClientsFailToClose() throws IOException {
    IOException icebergFailure = new IOException("iceberg catalog failed to close");
    RuntimeException glueFailure = new RuntimeException("glue client failed to close");
    doThrow(icebergFailure).when(mockIcebergCatalog).close();
    doThrow(glueFailure).when(mockClient).close();

    IOException thrown = assertThrows(IOException.class, ops::close);

    // The Iceberg catalog is closed first, so its failure is the one thrown.
    assertSame(icebergFailure, thrown);
    assertEquals(1, thrown.getSuppressed().length);
    assertSame(glueFailure, thrown.getSuppressed()[0]);
    assertNull(ops.glueClient);
    assertNull(ops.icebergGlueCatalog);
  }

  @Test
  void testCloseCanBeCalledTwice() throws IOException {
    ops.close();
    ops.close();

    verify(mockClient).close();
    verify(mockIcebergCatalog).close();
  }

  @Test
  void testSuccessfulInitializeKeepsBothClientsUntilClose() throws IOException {
    GlueCatalogOperations initialized = Mockito.spy(new GlueCatalogOperations());

    try {
      initialized.initialize(CONFIG_WITH_WAREHOUSE, null, null);

      // Only a failed initialize cleans up.
      verify(initialized, never()).close();
      assertNotNull(initialized.glueClient);
      assertNotNull(initialized.icebergGlueCatalog);
      // A spy of the real Iceberg catalog: its close() is still the real one, and the test can see
      // that close() reaches it.
      GravitinoGlueCatalog catalogSpy = Mockito.spy(initialized.icebergGlueCatalog);
      initialized.icebergGlueCatalog = catalogSpy;

      initialized.close();

      verify(catalogSpy).close();
      assertNull(initialized.glueClient);
      assertNull(initialized.icebergGlueCatalog);
    } finally {
      // Closes whatever a failed assertion left open.
      initialized.close();
    }
  }

  @Test
  void testFailedInitializeClosesTheGlueClientItBuilt() throws IOException {
    // The framework never closes an operations object whose initialize failed, so the object has
    // to clean up after itself.
    GlueCatalogOperations initializingOps = Mockito.spy(new GlueCatalogOperations());

    try {
      assertThrows(
          IllegalArgumentException.class,
          () -> initializingOps.initialize(CONFIG_WITHOUT_WAREHOUSE, null, null));

      verify(initializingOps).close();
      assertNull(initializingOps.glueClient);
    } finally {
      closeWhatIsLeft(initializingOps);
    }
  }

  @Test
  void testFailedInitializeRethrowsTheFailureOfTheIcebergCatalog() throws IOException {
    IllegalArgumentException failure =
        assertThrows(
            IllegalArgumentException.class,
            () -> GlueIcebergTableHelper.createGlueCatalog(CONFIG_WITHOUT_WAREHOUSE));
    GlueCatalogOperations initializingOps = new GlueCatalogOperations();

    try {
      IllegalArgumentException thrown =
          assertThrows(
              IllegalArgumentException.class,
              () -> initializingOps.initialize(CONFIG_WITHOUT_WAREHOUSE, null, null));

      // Not wrapped, not replaced by another failure, and nothing is attached to it.
      assertEquals(failure.getMessage(), thrown.getMessage());
      assertEquals(0, thrown.getSuppressed().length);
    } finally {
      closeWhatIsLeft(initializingOps);
    }
  }

  @Test
  void testFailedInitializeKeepsItsFailureWhenTheGlueClientCannotBeClosed() throws IOException {
    RuntimeException closeFailure = new RuntimeException("glue client failed to close");
    GlueCatalogOperations initializingOps = Mockito.spy(new GlueCatalogOperations());
    doThrow(closeFailure).when(initializingOps).close();

    try {
      IllegalArgumentException thrown =
          assertThrows(
              IllegalArgumentException.class,
              () -> initializingOps.initialize(CONFIG_WITHOUT_WAREHOUSE, null, null));

      // The failure of the close is attached to the failure of the initialize, which is the one
      // thrown.
      assertEquals(1, thrown.getSuppressed().length);
      assertSame(closeFailure, thrown.getSuppressed()[0]);
    } finally {
      // The stubbed close() left whatever client was built open, so the test closes it.
      closeWhatIsLeft(initializingOps);
    }
  }

  @Test
  void testFailedInitializeClosesTheGlueClientWhateverRuntimeExceptionItFailsWith()
      throws IOException {
    // Not an IllegalArgumentException this time: the configuration cannot be read after the Glue
    // client was built. The cleanup does not depend on the kind of the RuntimeException.
    IllegalStateException failure = new IllegalStateException("the configuration cannot be read");
    Map<String, String> config =
        new HashMap<>(CONFIG_WITH_WAREHOUSE) {
          @Override
          public String get(Object key) {
            if (GlueConstants.WAREHOUSE.equals(key)) {
              throw failure;
            }
            return super.get(key);
          }
        };
    GlueCatalogOperations initializingOps = Mockito.spy(new GlueCatalogOperations());

    try {
      IllegalStateException thrown =
          assertThrows(
              IllegalStateException.class, () -> initializingOps.initialize(config, null, null));

      // The very same exception is rethrown.
      assertSame(failure, thrown);
      verify(initializingOps).close();
      assertNull(initializingOps.glueClient);
    } finally {
      closeWhatIsLeft(initializingOps);
    }
  }

  // Closes whatever a failed assertion left open, without going through close(), which a test may
  // have stubbed.
  private static void closeWhatIsLeft(GlueCatalogOperations ops) throws IOException {
    if (ops.glueClient != null) {
      ops.glueClient.close();
    }
    if (ops.icebergGlueCatalog != null) {
      ops.icebergGlueCatalog.close();
    }
  }
}
