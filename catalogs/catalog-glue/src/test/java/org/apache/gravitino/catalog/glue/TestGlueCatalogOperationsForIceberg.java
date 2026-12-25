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
import static org.apache.gravitino.catalog.glue.GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM;
import static org.apache.gravitino.catalog.glue.GlueConstants.TABLE_TYPE_PARAM;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.AccessDeniedException;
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
import software.amazon.awssdk.services.glue.model.InternalServiceException;
import software.amazon.awssdk.services.glue.model.StorageDescriptor;
import software.amazon.awssdk.services.glue.model.ThrottlingException;
import software.amazon.awssdk.services.glue.model.UpdateTableRequest;
import software.amazon.awssdk.services.glue.model.UpdateTableResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

class TestGlueCatalogOperationsForIceberg {

  private static final String DB = "mydb";
  private static final String TABLE = "ice1";
  private static final String LOCATION = "s3://my-bucket/warehouse/ice1";
  /** The table property keys that map to storage-descriptor fields of a Hive-format table. */
  private static final String[] STORAGE_KEYS = {
    GlueConstants.LOCATION,
    GlueConstants.FORMAT,
    GlueConstants.INPUT_FORMAT_CLASS,
    GlueConstants.OUTPUT_FORMAT,
    GlueConstants.SERDE_LIB,
    GlueConstants.SERDE_NAME
  };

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

  /** The order of Glue calls and metadata reads during an alter. */
  private final List<String> events = new ArrayList<>();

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

  @Test
  void testCreateIcebergTableGivesTheCommentToIcebergAsAProperty() {
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    Catalog.TableBuilder mockBuilder = mock(Catalog.TableBuilder.class, Mockito.RETURNS_SELF);
    when(mockIcebergCatalog.buildTable(any(TableIdentifier.class), any(Schema.class)))
        .thenReturn(mockBuilder);
    stubIcebergTable();

    ops.createTable(
        NameIdentifier.of("cat", "ns", DB, TABLE),
        new Column[0],
        "the comment",
        Map.of(GlueConstants.TABLE_FORMAT, "iceberg", GlueConstants.LOCATION, LOCATION),
        new Transform[0],
        Distributions.NONE,
        null,
        Indexes.EMPTY_INDEXES);

    verify(mockBuilder)
        .withProperties(argThat(props -> "the comment".equals(props.get("comment"))));
  }

  // ---------------------------------------------------------------------------
  // alterTable Iceberg routing
  // ---------------------------------------------------------------------------
  // What Glue holds before the request, after the Iceberg commit (which moved the metadata file
  // and kept the old description), and after the comment was cleared.
  private static final Map<String, String> BEFORE =
      Map.of(
          TABLE_TYPE_PARAM,
          ICEBERG_TABLE_TYPE_VALUE,
          METADATA_LOCATION,
          LOCATION + "/metadata/00001.metadata.json");
  private static final Map<String, String> AFTER =
      Map.of(
          TABLE_TYPE_PARAM,
          ICEBERG_TABLE_TYPE_VALUE,
          METADATA_LOCATION,
          LOCATION + "/metadata/00002.metadata.json");

  /** What an Iceberg table has in its properties besides its comment. */
  private static final Map<String, String> OTHER_PROPERTIES = Map.of("format-version", "2");

  /** Answers consecutive Glue reads with the tables, the last one for every further read. */
  private void stubGlueTableSequence(software.amazon.awssdk.services.glue.model.Table... tables) {
    GetTableResponse[] responses =
        Arrays.stream(tables)
            .map(t -> GetTableResponse.builder().table(t).build())
            .toArray(GetTableResponse[]::new);
    int[] reads = {0};
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenAnswer(
            inv -> {
              events.add("glue.getTable");
              return responses[Math.min(reads[0]++, responses.length - 1)];
            });
  }

  /** A table as Glue holds it, with a definition beyond its name, parameters and comment. */
  private static software.amazon.awssdk.services.glue.model.Table glueTable(
      String versionId, Map<String, String> parameters, String description) {
    return software.amazon.awssdk.services.glue.model.Table.builder()
        .name(TABLE)
        .versionId(versionId)
        .parameters(parameters)
        .description(description)
        .owner("someone")
        .tableType("EXTERNAL_TABLE")
        .storageDescriptor(
            StorageDescriptor.builder()
                .location(LOCATION)
                .columns(
                    software.amazon.awssdk.services.glue.model.Column.builder()
                        .name("id")
                        .type("bigint")
                        .build())
                .build())
        .build();
  }

  /** Glue as the comment removal of a request finds it: read before, after and cleared. */
  private void stubCommentRemovalInGlue() {
    stubGlueTableSequence(
        glueTable("3", BEFORE, "old comment"),
        glueTable("4", AFTER, "old comment"),
        glueTable("5", AFTER, null));
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenAnswer(
            inv -> {
              events.add("glue.updateTable");
              return UpdateTableResponse.builder().build();
            });
  }

  private UpdateTableRequest singleGlueWrite() {
    ArgumentCaptor<UpdateTableRequest> captor = ArgumentCaptor.forClass(UpdateTableRequest.class);
    verify(mockClient).updateTable(captor.capture());
    return captor.getValue();
  }

  @Test
  void testAlterIcebergTableGivesTheCommentToIcebergAsAProperty() {
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE), "the comment");
    Transaction transaction = stubPropertyTransaction(stubIcebergTable());

    ops.alterTable(
        NameIdentifier.of("cat", "ns", DB, TABLE),
        TableChange.updateComment("new comment"),
        TableChange.setProperty("k", "v"));

    verify(transaction.updateProperties()).set("comment", "new comment");
    verify(transaction.updateProperties()).set("k", "v");
    verify(transaction.updateProperties()).commit();
    verify(transaction).commitTransaction();
    // The Iceberg SDK writes the property into Glue's description itself, so Glue's description
    // is not written here. Glue is read once before the alter and once to reload the table.
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterIcebergTableRemovesTheCommentProperty() {
    // Glue's description was never set, so there is no comment to clear.
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    Transaction transaction = stubPropertyTransaction(stubIcebergTable());

    ops.alterTable(NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.updateComment(null));

    verify(transaction.updateProperties()).remove("comment");
    verify(transaction.updateProperties()).commit();
    verify(transaction).commitTransaction();
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterIcebergTableReportsAFailedClearingAsAnAlterFailure() {
    // The failure the clear can hit after the alter committed: the table is gone when its
    // properties are read again. The failure keeps its type and says the alter was committed,
    // and nothing else is written.
    stubCommentRemovalInGlue();
    Table table = stubIcebergTable(OTHER_PROPERTIES);
    stubPropertyTransaction(table);
    when(mockIcebergCatalog.loadStaticTable(any(TableIdentifier.class), any()))
        .thenThrow(new org.apache.iceberg.exceptions.NoSuchTableException("gone"));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    NoSuchTableException e =
        assertThrows(
            NoSuchTableException.class,
            () -> ops.alterTable(ident, TableChange.updateComment(null)));

    assertTrue(e.getMessage().contains("altering table " + TABLE), e.getMessage());
    assertTrue(e.getMessage().contains("the alter was committed"), e.getMessage());
    // The clear failed, not the reload that would follow it.
    assertTrue(
        e.getMessage().contains("before the comment Glue kept could be cleared"), e.getMessage());
    // The alter was committed before the clear failed; nothing else is written.
    assertTrue(events.contains("iceberg.commit"), events.toString());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterIcebergTableReportsADeniedClearingAsForbidden() {
    stubCommentRemovalInGlue();
    stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
    when(mockIcebergCatalog.loadStaticTable(any(TableIdentifier.class), any()))
        .thenThrow(new org.apache.iceberg.exceptions.ForbiddenException("Access Denied"));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    ForbiddenException e =
        assertThrows(
            ForbiddenException.class, () -> ops.alterTable(ident, TableChange.updateComment(null)));

    assertTrue(e.getMessage().contains("the alter was committed"), e.getMessage());
    assertTrue(e.getMessage().contains("retry the comment removal only"), e.getMessage());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterIcebergTableClearsTheCommentTheSdkLeavesInGlue() {
    stubCommentRemovalInGlue();
    Transaction transaction = stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    GlueTable table = ops.alterTable(ident, TableChange.updateComment(null));

    verify(transaction.updateProperties()).remove("comment");
    // Cleared after the Iceberg commit, and from the table as Glue holds it by then: the SDK's
    // own write has moved the metadata file and advanced the version. The write carries the
    // version id of the read after the commit, so Glue refuses it if another write came between.
    // An InOrder check cannot tell apart the repeated loads and reads of one alter, so the
    // order is read off what the mocks recorded.
    int commit = events.indexOf("iceberg.commit");
    assertEquals(
        List.of("iceberg.commit", "glue.getTable", "glue.updateTable", "glue.getTable"),
        events.subList(commit, commit + 4));
    UpdateTableRequest clear = singleGlueWrite();
    assertNull(clear.tableInput().description());
    assertEquals(TABLE, clear.tableInput().name());
    assertEquals(DB, clear.databaseName());
    assertEquals("4", clear.versionId());
    assertTrue(clear.skipArchive());
    verify(mockIcebergCatalog, times(2))
        .loadStaticTable(TableIdentifier.of(DB, TABLE), AFTER.get(METADATA_LOCATION));
    assertEquals(AFTER, clear.tableInput().parameters());
    // Glue replaces the whole table definition, so the clearing write carries the rest of it.
    assertEquals("EXTERNAL_TABLE", clear.tableInput().tableType());
    assertEquals("someone", clear.tableInput().owner());
    assertEquals(
        glueTable("4", AFTER, "old comment").storageDescriptor(),
        clear.tableInput().storageDescriptor());
    assertNull(table.comment());
  }

  @Test
  void testAlterIcebergTableClearsTheCommentWhenThePropertyIsRemoved() {
    stubCommentRemovalInGlue();
    Transaction transaction = stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    GlueTable table = ops.alterTable(ident, TableChange.removeProperty("comment"));

    verify(transaction.updateProperties()).remove("comment");
    UpdateTableRequest clear = singleGlueWrite();
    assertNull(clear.tableInput().description());
    assertEquals("4", clear.versionId());
    assertNull(table.comment());
  }

  @Test
  void testAlterIcebergTableClearsACommentLeftInGlueByAnEarlierRemoval() {
    // The property is gone already, for example removed by another engine, while Glue's
    // description still has the old comment. Removing it again writes nothing, so the version
    // Glue holds does not move until the description is cleared.
    stubGlueTableSequence(
        glueTable("3", AFTER, "old comment"),
        glueTable("3", AFTER, "old comment"),
        glueTable("4", AFTER, null));
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenReturn(UpdateTableResponse.builder().build());
    Transaction transaction = stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    GlueTable table = ops.alterTable(ident, TableChange.updateComment(null));

    verify(transaction.updateProperties()).remove("comment");
    UpdateTableRequest clear = singleGlueWrite();
    assertNull(clear.tableInput().description());
    assertEquals("3", clear.versionId());
    assertNull(table.comment());
  }

  @Test
  void testAlterIcebergTableClearsTheCommentOfARequestWithOtherChanges() {
    stubCommentRemovalInGlue();
    Transaction transaction = stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    GlueTable table =
        ops.alterTable(ident, TableChange.updateComment(null), TableChange.setProperty("k", "v"));

    verify(transaction.updateProperties()).remove("comment");
    verify(transaction.updateProperties()).set("k", "v");
    UpdateTableRequest clear = singleGlueWrite();
    assertNull(clear.tableInput().description());
    assertEquals("4", clear.versionId());
    assertNull(table.comment());
  }

  @Test
  void testAlterIcebergTableRepairsAFailedClearingWhenTheRequestIsRepeated() {
    stubGlueTableSequence(
        glueTable("3", BEFORE, "old comment"), glueTable("4", AFTER, "old comment"));
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenThrow(ConcurrentModificationException.builder().message("changed").build())
        .thenReturn(UpdateTableResponse.builder().build());
    stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    // The first request removed the property, then its Glue write was refused.
    OptimisticLockException e =
        assertThrows(
            OptimisticLockException.class,
            () -> ops.alterTable(ident, TableChange.updateComment(null)));
    assertTrue(e.getMessage().contains("the alter was committed"), e.getMessage());
    assertTrue(e.getMessage().contains("retry the comment removal only"), e.getMessage());
    // Repeating the request clears the description.
    ops.alterTable(ident, TableChange.updateComment(null));

    ArgumentCaptor<UpdateTableRequest> captor = ArgumentCaptor.forClass(UpdateTableRequest.class);
    verify(mockClient, times(2)).updateTable(captor.capture());
    for (UpdateTableRequest clear : captor.getAllValues()) {
      assertNull(clear.tableInput().description());
      assertEquals("4", clear.versionId());
    }
  }

  @Test
  void testAlterIcebergTableLeavesACommentAnotherEngineSetAfterTheRequest() {
    // Another engine sets the comment back to the old text after the request: Glue's description
    // is the one observed before the alter, but the metadata has the comment again.
    stubGlueTableSequence(
        glueTable("3", BEFORE, "old comment"), glueTable("4", AFTER, "old comment"));
    Table table = stubIcebergTable();
    when(table.properties()).thenReturn(Map.of("comment", "old comment"));
    Transaction transaction = stubPropertyTransaction(table);
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    ops.alterTable(ident, TableChange.updateComment(null));

    verify(transaction.updateProperties()).remove("comment");
    // The description is that engine's comment again; it has to stay.
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterIcebergTableKeepsANewerGlueDescription() {
    stubGlueTableSequence(
        glueTable("3", BEFORE, "old comment"), glueTable("4", AFTER, "new Glue description"));
    stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    GlueTable result = ops.alterTable(ident, TableChange.updateComment(null));

    assertEquals("new Glue description", result.comment());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterIcebergTableKeepsTheCommentOfAReplacementTable() {
    var before =
        glueTable("3", BEFORE, "old comment").toBuilder().createTime(Instant.EPOCH).build();
    var registered =
        glueTable(
                "4",
                Map.of(
                    TABLE_TYPE_PARAM,
                    ICEBERG_TABLE_TYPE_VALUE,
                    METADATA_LOCATION,
                    AFTER.get(METADATA_LOCATION),
                    REGISTERED_ICEBERG_TABLE_PARAM,
                    "true"),
                "old comment")
            .toBuilder()
            .createTime(Instant.EPOCH)
            .build();
    var newTable =
        glueTable("4", AFTER, "old comment").toBuilder()
            .createTime(Instant.EPOCH.plusSeconds(1))
            .build();
    var hiveTable =
        glueTable("4", Map.of(), "old comment").toBuilder().createTime(Instant.EPOCH).build();
    stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    for (var replacement : List.of(registered, newTable, hiveTable)) {
      stubGlueTableSequence(before, replacement);
      GlueTable result = ops.alterTable(ident, TableChange.updateComment(null));
      assertEquals("old comment", result.comment());
    }

    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterIcebergTableReportsCommittedAlterWhenCleanupIsThrottled() {
    stubCommentRemovalInGlue();
    Transaction transaction = stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenThrow(ThrottlingException.builder().message("Slow down").build());
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    GravitinoRuntimeException error =
        assertThrows(
            GravitinoRuntimeException.class,
            () ->
                ops.alterTable(
                    ident,
                    TableChange.updateComment(null),
                    TableChange.setProperty("key", "value")));

    assertEquals(GravitinoRuntimeException.class, error.getClass());
    assertTrue(error.getMessage().contains("the alter was committed"), error.getMessage());
    assertTrue(error.getMessage().contains("retry the comment removal only"), error.getMessage());
    verify(transaction).commitTransaction();
  }

  @Test
  void testAlterIcebergTableReportsCommittedAlterWhenFinalLoadIsThrottled() {
    // Both ways of removing the comment clear it and then reload the table.
    for (TableChange removal :
        List.of(TableChange.updateComment(null), TableChange.removeProperty("comment"))) {
      reset(mockClient);
      when(mockClient.updateTable(any(UpdateTableRequest.class)))
          .thenReturn(UpdateTableResponse.builder().build());
      when(mockClient.getTable(any(GetTableRequest.class)))
          .thenReturn(
              GetTableResponse.builder().table(glueTable("3", BEFORE, "old comment")).build())
          .thenReturn(
              GetTableResponse.builder().table(glueTable("4", AFTER, "old comment")).build())
          .thenThrow(ThrottlingException.builder().message("Slow down").build());
      Transaction transaction = stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
      NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

      GravitinoRuntimeException error =
          assertThrows(
              GravitinoRuntimeException.class,
              () -> ops.alterTable(ident, removal, TableChange.setProperty("key", "value")));

      assertEquals(GravitinoRuntimeException.class, error.getClass());
      assertTrue(error.getMessage().contains("the alter was committed"), error.getMessage());
      assertTrue(error.getMessage().contains("reload the table"), error.getMessage());
      verify(transaction).commitTransaction();
      assertNull(singleGlueWrite().tableInput().description());
    }
  }

  @Test
  void testAlterIcebergTableReportsCommittedAlterWhenReloadAfterACommentUpdateFails() {
    // A comment update clears nothing, but its reload still follows the Iceberg commit.
    for (RuntimeException reloadFailure :
        List.<RuntimeException>of(
            ThrottlingException.builder().message("Slow down").build(),
            SdkClientException.create("Unable to execute HTTP request: Read timed out"),
            InternalServiceException.builder().message("Internal error").build())) {
      when(mockClient.getTable(any(GetTableRequest.class)))
          .thenReturn(
              GetTableResponse.builder().table(glueTable("3", BEFORE, "old comment")).build())
          .thenThrow(reloadFailure);
      Transaction transaction = stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
      NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

      GravitinoRuntimeException error =
          assertThrows(
              GravitinoRuntimeException.class,
              () ->
                  ops.alterTable(
                      ident,
                      TableChange.updateComment("new comment"),
                      TableChange.setProperty("key", "value")));

      assertEquals(GravitinoRuntimeException.class, error.getClass());
      assertTrue(error.getMessage().contains("the alter was committed"), error.getMessage());
      assertTrue(error.getMessage().contains("reload the table"), error.getMessage());
      verify(transaction).commitTransaction();
    }
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterIcebergTableKeepsTheTypeOfAReloadFailureAfterACommentUpdate() {
    // A table that is gone or denied on reload keeps that type, and still says the alter
    // was committed.
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);
    for (RuntimeException reloadFailure :
        List.<RuntimeException>of(
            EntityNotFoundException.builder().message("Table not found").build(),
            AccessDeniedException.builder().message("Not authorized").build())) {
      when(mockClient.getTable(any(GetTableRequest.class)))
          .thenReturn(
              GetTableResponse.builder().table(glueTable("3", BEFORE, "old comment")).build())
          .thenThrow(reloadFailure);
      stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));

      RuntimeException error =
          assertThrows(
              RuntimeException.class,
              () -> ops.alterTable(ident, TableChange.updateComment("new comment")));

      Class<?> expected =
          reloadFailure instanceof EntityNotFoundException
              ? NoSuchTableException.class
              : ForbiddenException.class;
      assertEquals(expected, error.getClass(), error.toString());
      assertTrue(error.getMessage().contains("the alter was committed"), error.getMessage());
    }
  }

  @Test
  void testAlterIcebergTableDoesNotClearCommentWithoutVersionId() {
    stubGlueTableSequence(
        glueTable("3", BEFORE, "old comment"), glueTable(null, AFTER, "old comment"));
    stubPropertyTransaction(stubIcebergTable(OTHER_PROPERTIES));
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    GravitinoRuntimeException error =
        assertThrows(
            GravitinoRuntimeException.class,
            () -> ops.alterTable(ident, TableChange.updateComment(null)));

    assertTrue(error.getCause().getMessage().contains("version ID"), error.toString());
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterIcebergTableKeepsTheCommentSetAgainByTheSameRequest() {
    stubGlueTableSequence(glueTable("3", BEFORE, "old comment"), glueTable("4", AFTER, "again"));
    Table table = stubIcebergTable();
    when(table.properties()).thenReturn(Map.of("comment", "again"));
    Transaction transaction = stubPropertyTransaction(table);

    // Iceberg refuses a request that removes and sets the same property. Were it ever to accept
    // one, the comment the request sets again would have to stay.
    ops.alterTable(
        NameIdentifier.of("cat", "ns", DB, TABLE),
        TableChange.removeProperty("comment"),
        TableChange.setProperty("comment", "again"));

    verify(transaction.updateProperties()).remove("comment");
    verify(transaction.updateProperties()).set("comment", "again");
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterIcebergTableLeavesTheDescriptionAloneWithoutACommentChange() {
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE), "keep");
    Transaction transaction = stubPropertyTransaction(stubIcebergTable());

    ops.alterTable(
        NameIdentifier.of("cat", "ns", DB, TABLE),
        TableChange.setProperty("k", "v"),
        TableChange.removeProperty("other"));

    verify(transaction.updateProperties()).set("k", "v");
    verify(transaction.updateProperties()).remove("other");
    // Glue is read once before the alter and once to reload the table.
    verify(mockClient, times(2)).getTable(any(GetTableRequest.class));
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterIcebergTableStillRefusesOtherChanges() {
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    TableChange other = new TableChange() {};

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> ops.alterTable(NameIdentifier.of("cat", "ns", DB, TABLE), other));

    assertTrue(
        e.getMessage().contains("Unsupported table change for Iceberg table"), e.getMessage());
    verify(mockIcebergCatalog, never()).loadTable(any(TableIdentifier.class));
  }

  @Test
  void testAlterRegisteredIcebergTableChangesItsCommentInGlueOnly() {
    // The comment of a registered table is kept in Glue; the metadata file is not touched.
    stubGlueTable(registeredParams(), "old comment");
    Table table = stubIcebergTable();
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    ops.alterTable(ident, TableChange.updateComment("new comment"));
    ops.alterTable(ident, TableChange.updateComment(null));

    ArgumentCaptor<UpdateTableRequest> captor = ArgumentCaptor.forClass(UpdateTableRequest.class);
    verify(mockClient, times(2)).updateTable(captor.capture());
    assertEquals("new comment", captor.getAllValues().get(0).tableInput().description());
    assertNull(captor.getAllValues().get(1).tableInput().description());
    for (UpdateTableRequest request : captor.getAllValues()) {
      assertEquals(registeredParams(), request.tableInput().parameters());
      assertEquals("3", request.versionId());
    }
    verify(table, never()).newTransaction();
  }

  @Test
  void testAlterRegisteredIcebergTableReportsCommittedCommentWhenReloadIsThrottled() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(glueTable("3", registeredParams(), "old comment"))
                .build())
        .thenThrow(ThrottlingException.builder().message("Slow down").build());
    stubIcebergTable();

    GravitinoRuntimeException error =
        assertThrows(
            GravitinoRuntimeException.class,
            () ->
                ops.alterTable(
                    NameIdentifier.of("cat", "ns", DB, TABLE),
                    TableChange.updateComment("new comment")));

    assertEquals(GravitinoRuntimeException.class, error.getClass());
    assertTrue(error.getMessage().contains("the alter was committed"), error.getMessage());
    assertEquals("new comment", singleGlueWrite().tableInput().description());
  }

  @Test
  void testAlterRegisteredIcebergTableKeepsItsCommentOnPropertyChanges() {
    // Only a comment change touches the comment of a registered table.
    stubGlueTable(registeredParams(), "old comment");
    Table table = stubIcebergTable();
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    ops.alterTable(ident, TableChange.setProperty("k", "v"));
    ops.alterTable(ident, TableChange.removeProperty("comment"));

    ArgumentCaptor<UpdateTableRequest> captor = ArgumentCaptor.forClass(UpdateTableRequest.class);
    verify(mockClient, times(2)).updateTable(captor.capture());
    for (UpdateTableRequest request : captor.getAllValues()) {
      assertEquals("old comment", request.tableInput().description());
    }
    assertEquals("v", captor.getAllValues().get(0).tableInput().parameters().get("k"));
    assertEquals(registeredParams(), captor.getAllValues().get(1).tableInput().parameters());
    verify(table, never()).newTransaction();
  }

  @Test
  void testRegisteredIcebergCommentPropertyRemovalKeepsExistingReadBackHandling() {
    Map<String, String> parameters =
        Map.of(
            TABLE_TYPE_PARAM,
            ICEBERG_TABLE_TYPE_VALUE,
            METADATA_LOCATION,
            AFTER.get(METADATA_LOCATION),
            REGISTERED_ICEBERG_TABLE_PARAM,
            "true",
            "comment",
            "ordinary Glue parameter");
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder().table(glueTable("4", parameters, "description")).build())
        .thenThrow(ThrottlingException.builder().message("Slow down").build());
    stubIcebergTable(OTHER_PROPERTIES);

    assertThrows(
        ServiceUnavailableException.class,
        () ->
            ops.alterTable(
                NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.removeProperty("comment")));

    assertEquals("description", singleGlueWrite().tableInput().description());
  }

  @Test
  void testAlterRegisteredIcebergTableChangesItsCommentTogetherWithAProperty() {
    stubGlueTable(registeredParams(), "old comment");
    Table table = stubIcebergTable();
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    ops.alterTable(
        ident, TableChange.updateComment("new comment"), TableChange.setProperty("k", "v"));

    UpdateTableRequest request = singleGlueWrite();
    assertEquals("new comment", request.tableInput().description());
    assertEquals("v", request.tableInput().parameters().get("k"));
    verify(table, never()).newTransaction();
  }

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
  void testAlterRegisteredIcebergTableRefusalNamesTheComment() {
    stubGlueTable(registeredParams());
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    IllegalArgumentException refused =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTable(
                    ident, TableChange.addColumn(new String[] {"c"}, Types.IntegerType.get())));

    assertTrue(
        refused.getMessage().contains("only its properties and its comment can be changed"),
        refused.getMessage());
    assertTrue(refused.getMessage().contains("AddColumn"), refused.getMessage());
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

  @Test
  void testAlterIcebergTableRefusesToSetItsLocationAndStorageKeys() {
    // An Iceberg table takes its location and its file format from its metadata file. Set as a
    // table property through the SDK, such a key would be written into the metadata, as a
    // property that says something else than where the table is or how its files are written.
    // The request is refused before the SDK is asked for the table.
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    Table table = stubIcebergTable();
    Transaction transaction = mock(Transaction.class);
    UpdateProperties update = mock(UpdateProperties.class);
    when(table.newTransaction()).thenReturn(transaction);
    when(transaction.updateProperties()).thenReturn(update);
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    for (String key : STORAGE_KEYS) {
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class,
              () -> ops.alterTable(ident, TableChange.setProperty(key, "x")));
      assertEquals(refusalMessage(key), e.getMessage());
    }
    // A request that sets another property as well is refused as a whole.
    IllegalArgumentException mixed =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTable(
                    ident,
                    TableChange.setProperty("k", "v"),
                    TableChange.setProperty(GlueConstants.LOCATION, "x")));
    assertEquals(refusalMessage(GlueConstants.LOCATION), mixed.getMessage());

    verify(mockIcebergCatalog, never()).loadTable(any(TableIdentifier.class));
    verify(table, never()).newTransaction();
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
  }

  @Test
  void testAlterRegisteredIcebergTableRefusesToSetItsLocationAndStorageKeys() {
    // For a registered table such a property would be stored in Glue without changing its data.
    stubGlueTable(registeredParams());
    Table table = stubIcebergTable();
    NameIdentifier ident = NameIdentifier.of("cat", "ns", DB, TABLE);

    for (String key : STORAGE_KEYS) {
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class,
              () -> ops.alterTable(ident, TableChange.setProperty(key, "x")));
      assertEquals(refusalMessage(key), e.getMessage());
    }
    // A request that sets another property as well is refused as a whole.
    IllegalArgumentException mixed =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTable(
                    ident,
                    TableChange.setProperty("k", "v"),
                    TableChange.setProperty(GlueConstants.LOCATION, "x")));
    assertEquals(refusalMessage(GlueConstants.LOCATION), mixed.getMessage());

    verify(mockIcebergCatalog, never()).loadTable(any(TableIdentifier.class));
    verify(mockClient, never()).updateTable(any(UpdateTableRequest.class));
    verify(table, never()).newTransaction();
  }

  @Test
  void testAlterIcebergTableStillSetsOtherProperties() {
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    Table table = stubIcebergTable();
    Transaction transaction = mock(Transaction.class);
    UpdateProperties update = mock(UpdateProperties.class);
    when(table.newTransaction()).thenReturn(transaction);
    when(transaction.updateProperties()).thenReturn(update);

    ops.alterTable(NameIdentifier.of("cat", "ns", DB, TABLE), TableChange.setProperty("k", "v"));

    verify(update).set("k", "v");
    verify(update).commit();
    verify(transaction).commitTransaction();
  }

  @Test
  void testAlterIcebergTableStillRemovesTheStorageKeys() {
    // The catalog still removes these keys, to clear a value that an earlier version stored: the
    // removals are the only changes the transaction is asked for.
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    Table table = stubIcebergTable();
    Transaction transaction = mock(Transaction.class);
    UpdateProperties update = mock(UpdateProperties.class);
    when(table.newTransaction()).thenReturn(transaction);
    when(transaction.updateProperties()).thenReturn(update);

    ops.alterTable(NameIdentifier.of("cat", "ns", DB, TABLE), removeStorageKeys());

    for (String key : STORAGE_KEYS) {
      verify(update).remove(key);
    }
    verify(update, never()).set(any(), any());
    verify(update).commit();
    verify(transaction).commitTransaction();
  }

  @Test
  void testAlterRegisteredIcebergTableStillRemovesTheStorageKeys() {
    // Values left in Glue by an earlier version are removed, and the other parameters are kept.
    Map<String, String> params = new HashMap<>(registeredParams());
    for (String key : STORAGE_KEYS) {
      params.put(key, "left by an earlier version");
    }
    stubGlueTable(params);
    stubIcebergTable();

    ops.alterTable(NameIdentifier.of("cat", "ns", DB, TABLE), removeStorageKeys());

    ArgumentCaptor<UpdateTableRequest> captor = ArgumentCaptor.forClass(UpdateTableRequest.class);
    verify(mockClient).updateTable(captor.capture());
    assertEquals(registeredParams(), captor.getValue().tableInput().parameters());
  }

  /** The error message of the refusal to set the given key on an Iceberg table. */
  private static String refusalMessage(String key) {
    return "Property "
        + key
        + " of an Iceberg table cannot be set: the table takes its location and file format"
        + " from its metadata file";
  }

  private static TableChange[] removeStorageKeys() {
    TableChange[] removals = new TableChange[STORAGE_KEYS.length];
    for (int i = 0; i < STORAGE_KEYS.length; i++) {
      removals[i] = TableChange.removeProperty(STORAGE_KEYS[i]);
    }
    return removals;
  }

  @Test
  void testLoadReportsTheIcebergTableLocationWhenTheGlueDescriptorIsStale() {
    String metadataLocation = "s3://metadata-bucket/ice1/00001.metadata.json";
    software.amazon.awssdk.services.glue.model.Table rawTable =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(TABLE)
            .parameters(
                Map.of(
                    TABLE_TYPE_PARAM,
                    ICEBERG_TABLE_TYPE_VALUE,
                    METADATA_LOCATION,
                    metadataLocation))
            .storageDescriptor(StorageDescriptor.builder().location("s3://stale-glue/ice1").build())
            .build();
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(rawTable).build());
    Table icebergTable = mockIcebergTable();
    when(icebergTable.location()).thenReturn(LOCATION);
    when(icebergTable.properties())
        .thenReturn(
            Map.of(
                GlueConstants.LOCATION,
                "s3://other-bucket/ice1",
                GlueConstants.FORMAT,
                "orc",
                GlueConstants.INPUT_FORMAT_CLASS,
                "org.apache.In",
                GlueConstants.OUTPUT_FORMAT,
                "org.apache.Out",
                GlueConstants.SERDE_LIB,
                "org.apache.SerDe",
                GlueConstants.SERDE_NAME,
                "aSerDe",
                "k",
                "v"));
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(icebergTable);

    GlueTable table = ops.loadTable(NameIdentifier.of("cat", "ns", DB, TABLE));

    assertEquals(LOCATION, table.properties().get(GlueConstants.LOCATION));
    assertEquals("orc", table.properties().get(GlueConstants.FORMAT));
    assertEquals("org.apache.In", table.properties().get(GlueConstants.INPUT_FORMAT_CLASS));
    assertEquals("org.apache.Out", table.properties().get(GlueConstants.OUTPUT_FORMAT));
    assertEquals("org.apache.SerDe", table.properties().get(GlueConstants.SERDE_LIB));
    assertEquals("aSerDe", table.properties().get(GlueConstants.SERDE_NAME));
    assertEquals("v", table.properties().get("k"));
  }

  @Test
  void testLoadReportsTheRegisteredIcebergLocationWithoutAGlueStorageDescriptor() {
    String metadataLocation = "s3://metadata-bucket/ice1/00001.metadata.json";
    var rawTable =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(TABLE)
            .parameters(
                Map.of(
                    TABLE_TYPE_PARAM,
                    ICEBERG_TABLE_TYPE_VALUE,
                    METADATA_LOCATION,
                    metadataLocation,
                    GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM,
                    "true",
                    GlueConstants.LOCATION,
                    "s3://legacy-parameter/ice1"))
            .build();
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(rawTable).build());
    Table icebergTable = mockIcebergTable();
    when(icebergTable.location()).thenReturn(LOCATION);
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(icebergTable);

    GlueTable table = ops.loadTable(NameIdentifier.of("cat", "ns", DB, TABLE));

    assertEquals(LOCATION, table.properties().get(GlueConstants.LOCATION));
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
    stubGlueTable(params, null);
  }

  private void stubGlueTable(Map<String, String> params, String description) {
    stubGlueTableSequence(glueTable("3", params, description));
  }

  /** Makes every transaction of the table return a mock for its property update. */
  private Transaction stubPropertyTransaction(Table table) {
    Transaction transaction = mock(Transaction.class);
    when(table.newTransaction()).thenReturn(transaction);
    when(transaction.updateProperties()).thenReturn(mock(UpdateProperties.class));
    doAnswer(
            inv -> {
              events.add("iceberg.commit");
              return null;
            })
        .when(transaction)
        .commitTransaction();
    return transaction;
  }

  /** Makes every Iceberg table load return a one-column, unpartitioned table. */
  private Table stubIcebergTable() {
    Table table = mockIcebergTable();
    when(mockIcebergCatalog.loadTable(any(TableIdentifier.class)))
        .thenAnswer(
            inv -> {
              events.add("iceberg.loadTable");
              return table;
            });
    when(mockIcebergCatalog.loadStaticTable(any(TableIdentifier.class), any())).thenReturn(table);
    return table;
  }

  /** The same, with the given properties; a table has some besides its comment. */
  private Table stubIcebergTable(Map<String, String> properties) {
    Table table = stubIcebergTable();
    when(table.properties()).thenReturn(properties);
    return table;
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
