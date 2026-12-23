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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.JsonParseException;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchIcebergTableException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.Database;
import software.amazon.awssdk.services.glue.model.DeleteTableRequest;
import software.amazon.awssdk.services.glue.model.GetDatabaseRequest;
import software.amazon.awssdk.services.glue.model.GetDatabaseResponse;
import software.amazon.awssdk.services.glue.model.GetPartitionsRequest;
import software.amazon.awssdk.services.glue.model.GetTableRequest;
import software.amazon.awssdk.services.glue.model.GetTableResponse;
import software.amazon.awssdk.services.glue.model.GlueException;
import software.amazon.awssdk.services.glue.model.StorageDescriptor;
import software.amazon.awssdk.services.glue.model.UpdateTableRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

class TestGlueCatalogOperationsForIceberg {

  private static final String DB = "mydb";
  private static final String TABLE = "ice1";
  private static final String LOCATION = "s3://my-bucket/warehouse/ice1";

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
    verify(mockUpdateSchema)
        .addColumn("score", org.apache.iceberg.types.Types.DoubleType.get(), (String) null);
    verify(mockUpdateSchema).commit();
    verify(mockTransaction).commitTransaction();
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
    GravitinoGlueCatalog.Registration registration = stubRegistration(metadataLocation);
    TableMetadata metadata = metadataOf("id", Map.of());
    when(registration.readMetadata()).thenReturn(metadata);
    stubIcebergTable();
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
    assertEquals("registered", captor.getValue().tableInput().description());
    verify(mockIcebergCatalog, never()).buildTable(any(TableIdentifier.class), any(Schema.class));
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
    // The file is read once, before the entry is created, and the entry is created from exactly
    // that metadata; only then is the marker written.
    InOrder order = inOrder(registration, mockIcebergCatalog, mockClient);
    order.verify(registration).readMetadata();
    order.verify(mockIcebergCatalog).register(registration, metadata);
    order.verify(mockClient).updateTable(any(UpdateTableRequest.class));
    verify(registration, times(1)).readMetadata();
    verify(mockIcebergCatalog, never())
        .registerTable(any(TableIdentifier.class), any(String.class));
  }

  @Test
  void testRegisterIcebergTableRefusesDifferentColumnsBeforeCreatingTheEntry() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    stubRegistration(metadataLocation, "stored_only_col", Map.of());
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
    assertFalse(e.getMessage().contains("stored_only_col"), e.getMessage());
    // The request is checked against the metadata file before anything is created in Glue, so
    // no entry has to be dropped again.
    verify(mockIcebergCatalog, never()).register(any(), any());
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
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
    verify(mockIcebergCatalog, never()).openRegistration(any(TableIdentifier.class), any());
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
    verify(mockIcebergCatalog).loadTable(any(TableIdentifier.class));
    verify(mockIcebergCatalog).loadStaticTable(any(TableIdentifier.class), any());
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
    stubRegistration(metadataLocation, "id", Map.of("write.format.default", "parquet"));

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
    assertFalse(e.getMessage().contains("parquet"), e.getMessage());
    verify(mockIcebergCatalog, never()).register(any(), any());
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testRegisterIcebergTableReportsAFileTheParserRejects() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    GravitinoGlueCatalog.Registration registration = stubRegistration(metadataLocation);
    when(registration.readMetadata())
        .thenThrow(new IllegalArgumentException("Cannot parse: [not json]"));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    new Column[0],
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));
    assertTrue(e.getMessage().contains("reading the metadata of table " + TABLE), e.getMessage());
    assertTrue(e.getMessage().contains(metadataLocation), e.getMessage());
    assertFalse(e.getMessage().contains("not json"), e.getMessage());
    assertNull(e.getCause());
    verify(mockIcebergCatalog, never()).register(any(), any());
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testRegisterIcebergTableReportsMalformedJsonWithoutEchoingFileContent() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    GravitinoGlueCatalog.Registration registration = stubRegistration(metadataLocation);
    JsonParseException parseFailure =
        new JsonParseException(null, "Unrecognized token 'secret_payload'");
    when(registration.readMetadata())
        .thenThrow(
            new RuntimeIOException(parseFailure, "Failed to read file: %s", metadataLocation));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    new Column[0],
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));
    assertTrue(e.getMessage().contains("reading the metadata of table " + TABLE), e.getMessage());
    assertTrue(e.getMessage().contains(metadataLocation), e.getMessage());
    assertFalse(e.getMessage().contains("secret_payload"), e.getMessage());
    assertNull(e.getCause());
    verify(mockIcebergCatalog, never()).register(any(), any());
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testRegisterIcebergTableReportsMetadataThatFailsIcebergChecksWithoutEchoingIt() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    GravitinoGlueCatalog.Registration registration = stubRegistration(metadataLocation);
    when(registration.readMetadata())
        .thenThrow(
            new ValidationException(
                "Invalid schema: multiple fields for name %s: %s and %s", "secret_field", 1, 2));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    new Column[0],
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));
    assertTrue(e.getMessage().contains("not valid Iceberg metadata"), e.getMessage());
    assertFalse(e.getMessage().contains("secret_field"), e.getMessage());
    assertNull(e.getCause());
    verify(mockIcebergCatalog, never()).register(any(), any());
  }

  @Test
  void testRegisterIcebergTableDropsTheEntryWhenTheMarkerCannotBeWritten() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    stubRegistration(metadataLocation);
    stubGlueTable(
        Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE, METADATA_LOCATION, metadataLocation));
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenThrow(GlueException.builder().message("marker cannot be written").build());

    RuntimeException e =
        assertThrows(
            RuntimeException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    icebergColumns(),
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));

    // The failure is the one of the marker update, so the update was reached.
    assertTrue(e.getMessage().contains("marker cannot be written"), e.getMessage());
    verify(mockClient).updateTable(any(UpdateTableRequest.class));

    verify(mockIcebergCatalog).register(any(GravitinoGlueCatalog.Registration.class), any());
    // Without the marker the table would be altered as its own, so the entry is not left behind.
    // Dropping it keeps the metadata and data files.
    verify(mockIcebergCatalog).dropTable(TableIdentifier.of(DB, TABLE), false);
  }

  @Test
  void testRegisterIcebergTableRefusesUnreadableMetadataBeforeCreatingTheEntry() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    // The read of the metadata file is denied, and a Glue entry of the name exists as well: that
    // entry used to be reported first. The stub of register stands for the entry; the request must
    // not get as far as that call. A denied read reaches this code as a raw S3 error.
    GravitinoGlueCatalog.Registration registration = stubRegistration(metadataLocation);
    when(registration.readMetadata())
        .thenThrow(
            S3Exception.builder()
                .statusCode(403)
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("AccessDenied")
                        .errorMessage("denied")
                        .build())
                .build());
    doThrow(new AlreadyExistsException("Table already exists: %s", DB + "." + TABLE))
        .when(mockIcebergCatalog)
        .register(any(), any());

    ForbiddenException e =
        assertThrows(
            ForbiddenException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    icebergColumns(),
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));

    // Reported as a read of the metadata, not as a registration.
    assertTrue(e.getMessage().contains("reading the metadata of table " + TABLE), e.getMessage());
    assertTrue(e.getMessage().contains(metadataLocation), e.getMessage());
    verify(mockIcebergCatalog, never()).register(any(), any());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
  }

  @Test
  void testRegisterIcebergTableReportsAMismatchBeforeAnExistingEntry() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    stubRegistration(metadataLocation);
    // The stub of register stands for the existing Glue entry; the request must not get as far as
    // that call.
    doThrow(new AlreadyExistsException("Table already exists: %s", DB + "." + TABLE))
        .when(mockIcebergCatalog)
        .register(any(), any());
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

    // The fault of the request comes first now; it used to be TableAlreadyExistsException.
    assertTrue(e.getMessage().contains("bogus"), e.getMessage());
    verify(mockIcebergCatalog, never()).register(any(), any());
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testRegisterIcebergTableRefusesAMissingMetadataFileBeforeCreatingTheEntry() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    // The read fails with Iceberg's own NotFoundException this time, not with an S3 error: the
    // failure is reported as a read of the metadata whatever kind of failure it is.
    GravitinoGlueCatalog.Registration registration = stubRegistration(metadataLocation);
    when(registration.readMetadata())
        .thenThrow(
            new org.apache.iceberg.exceptions.NotFoundException(
                "Location does not exist: %s", metadataLocation));

    NotFoundException e =
        assertThrows(
            NotFoundException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    icebergColumns(),
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));

    assertTrue(e.getMessage().contains("reading the metadata of table " + TABLE), e.getMessage());
    assertTrue(e.getMessage().contains(metadataLocation), e.getMessage());
    verify(mockIcebergCatalog, never()).register(any(), any());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
  }

  @Test
  void testRegisterIcebergTableRefusesAFileThatIsNotNamedAsMetadata() {
    String metadataLocation = LOCATION + "/metadata/metadata.json";

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    new Column[0],
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));
    // The request is told what is wrong with the name, before any client is built or file read.
    assertTrue(e.getMessage().contains(".metadata.json"), e.getMessage());
    assertTrue(e.getMessage().contains(metadataLocation), e.getMessage());
    assertFalse(e.getMessage().contains("not valid Iceberg metadata"), e.getMessage());
    verify(mockIcebergCatalog, never()).openRegistration(any(TableIdentifier.class), any());
  }

  @Test
  void testRegisterIcebergTableAcceptsCompressedMetadataFileNames() {
    // Iceberg reads both gzip names as table metadata, so the name check must let them through.
    for (String name : new String[] {"00001.metadata.json.gz", "00001.gz.metadata.json"}) {
      String metadataLocation = LOCATION + "/metadata/" + name;
      IllegalArgumentException reached = new IllegalArgumentException("registration opened");
      when(mockIcebergCatalog.openRegistration(TableIdentifier.of(DB, TABLE), metadataLocation))
          .thenThrow(reached);

      assertSame(
          reached,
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
                          metadataLocation),
                      new Transform[0],
                      Distributions.NONE,
                      null,
                      Indexes.EMPTY_INDEXES)),
          name);
    }
  }

  @Test
  void testRegisterIcebergTableReportsACatalogConfigurationErrorAsItself() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    // Building the S3 client for the file fails on a bad endpoint before the file is read. That
    // is the catalog's configuration, not the file, and must not be reported as bad metadata.
    when(mockIcebergCatalog.openRegistration(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenThrow(new IllegalArgumentException("Illegal character in authority: http://bad host"));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    new Column[0],
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));
    assertTrue(e.getMessage().contains("Illegal character in authority"), e.getMessage());
    assertFalse(e.getMessage().contains("not valid Iceberg metadata"), e.getMessage());
    verify(mockIcebergCatalog, never()).register(any(), any());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testRegisterIcebergTableDropsNothingWhenTheIcebergCatalogRefusesTheRegistration() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    stubRegistration(metadataLocation);
    doThrow(new AlreadyExistsException("Table already exists: %s", DB + "." + TABLE))
        .when(mockIcebergCatalog)
        .register(any(), any());

    TableAlreadyExistsException e =
        assertThrows(
            TableAlreadyExistsException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    icebergColumns(),
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));

    assertTrue(e.getMessage().contains("registering table"), e.getMessage());
    // This request created nothing, so there is nothing of its own to undo: a table that exists
    // must stay.
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testRegisterIcebergTableRefusesAGlueTableOfAnotherFormatWithoutDroppingIt() {
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    stubRegistration(metadataLocation);
    // Iceberg does not count a Glue table of another format as existing: the registration fails
    // inside its commit instead. A matching request gets that failure, before and after the check
    // was moved, and the Glue table is not this request's to undo.
    doThrow(
            new NoSuchIcebergTableException(
                "Input Glue table is not an iceberg table: %s (type=%s)", DB + "." + TABLE, "HIVE"))
        .when(mockIcebergCatalog)
        .register(any(), any());

    NoSuchTableException e =
        assertThrows(
            NoSuchTableException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    icebergColumns(),
                    null,
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));

    assertTrue(e.getMessage().contains("registering table"), e.getMessage());
    assertTrue(e.getMessage().contains("not an iceberg table"), e.getMessage());
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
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

  /** Opens a registration whose metadata file holds one column, "id", and no properties. */
  private GravitinoGlueCatalog.Registration stubRegistration(String metadataLocation) {
    return stubRegistration(metadataLocation, "id", Map.of());
  }

  private GravitinoGlueCatalog.Registration stubRegistration(
      String metadataLocation, String column, Map<String, String> properties) {
    GravitinoGlueCatalog.Registration registration = mock(GravitinoGlueCatalog.Registration.class);
    when(registration.readMetadata()).thenReturn(metadataOf(column, properties));
    when(mockIcebergCatalog.openRegistration(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(registration);
    return registration;
  }

  private static TableMetadata metadataOf(String column, Map<String, String> properties) {
    return TableMetadata.newTableMetadata(
        new Schema(
            org.apache.iceberg.types.Types.NestedField.required(
                1, column, org.apache.iceberg.types.Types.LongType.get())),
        PartitionSpec.unpartitioned(),
        LOCATION,
        properties);
  }

  private static Table mockIcebergTable() {
    Schema schema =
        new Schema(
            org.apache.iceberg.types.Types.NestedField.required(
                1, "id", org.apache.iceberg.types.Types.LongType.get()));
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
