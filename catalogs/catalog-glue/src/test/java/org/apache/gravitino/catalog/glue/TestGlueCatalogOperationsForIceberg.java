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
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.ServiceUnavailableException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.NullOrdering;
import org.apache.gravitino.rel.expressions.sorts.SortDirection;
import org.apache.gravitino.rel.expressions.sorts.SortOrders;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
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
import software.amazon.awssdk.services.glue.model.ThrottlingException;
import software.amazon.awssdk.services.glue.model.UpdateTableRequest;
import software.amazon.awssdk.services.glue.model.UpdateTableResponse;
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
  /** The Iceberg table that {@link #stubIcebergCreate()} lets the SDK's create return. */
  private Table createdTable;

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

  private static final NameIdentifier ICEBERG_TABLE = NameIdentifier.of("cat", "ns", DB, TABLE);

  /**
   * Lets the Iceberg SDK create succeed. Its create returns a mock of the Iceberg table, as the
   * real SDK returns the table it created: the production code must not read it, because the
   * accessors that carry the data of the real one read Glue and the metadata file again.
   */
  private Catalog.TableBuilder stubIcebergCreate() {
    Catalog.TableBuilder mockBuilder = mock(Catalog.TableBuilder.class, Mockito.RETURNS_SELF);
    createdTable = mock(Table.class);
    when(mockBuilder.create()).thenReturn(createdTable);
    when(mockIcebergCatalog.buildTable(any(TableIdentifier.class), any(Schema.class)))
        .thenReturn(mockBuilder);
    return mockBuilder;
  }

  private static Column[] idAndDateColumns() {
    return new Column[] {
      GlueColumn.builder()
          .withName("id")
          .withType(Types.LongType.get())
          .withComment("key")
          .withNullable(false)
          .build(),
      GlueColumn.builder().withName("dt").withType(Types.DateType.get()).withNullable(true).build()
    };
  }

  private static Transform[] partitionedByDate() {
    return new Transform[] {Transforms.identity(new String[] {"dt"})};
  }

  private static org.apache.gravitino.rel.expressions.sorts.SortOrder[] sortedByIdDesc() {
    return new org.apache.gravitino.rel.expressions.sorts.SortOrder[] {
      SortOrders.of(NamedReference.field("id"), SortDirection.DESCENDING, NullOrdering.NULLS_LAST)
    };
  }

  private static Map<String, String> icebergRequestProperties() {
    return Map.of(
        GlueConstants.TABLE_FORMAT,
        "iceberg",
        GlueConstants.LOCATION,
        LOCATION,
        "k",
        "v",
        GlueConstants.FORMAT,
        "PARQUET");
  }

  /** Makes every Glue read of the table fail with throttling; the SDK create is stubbed apart. */
  private void stubThrottledReadBack() {
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
  }

  @Test
  void testCreateIcebergTableReturnsTheDefinedTableWhenTheReadBackFails() {
    // By the time the table is read back, the Iceberg SDK has committed it. A failed read must not
    // report the create as failed: the table exists, and a retry would end in "already exists".
    // The table is returned as the create was told to write it, and nothing is read for that.
    Catalog.TableBuilder builder = stubIcebergCreate();
    stubThrottledReadBack();

    GlueTable table =
        ops.createTable(
            ICEBERG_TABLE,
            idAndDateColumns(),
            "iceberg table",
            icebergRequestProperties(),
            partitionedByDate(),
            Distributions.NONE,
            sortedByIdDesc(),
            Indexes.EMPTY_INDEXES);

    // What the create was told to write, and what Glue holds about the table.
    assertEquals(2, table.columns().length);
    assertEquals("id", table.columns()[0].name());
    assertEquals(Types.LongType.get(), table.columns()[0].dataType());
    assertEquals("key", table.columns()[0].comment());
    assertFalse(table.columns()[0].nullable());
    assertEquals("dt", table.columns()[1].name());
    assertEquals(Types.DateType.get(), table.columns()[1].dataType());
    assertTrue(table.columns()[1].nullable());
    assertEquals(1, table.partitioning().length);
    assertEquals(Transforms.identity(new String[] {"dt"}), table.partitioning()[0]);
    assertEquals(1, table.sortOrder().length);
    assertEquals(SortDirection.DESCENDING, table.sortOrder()[0].direction());
    assertEquals(NullOrdering.NULLS_LAST, table.sortOrder()[0].nullOrdering());
    assertEquals("id", ((NamedReference) table.sortOrder()[0].expression()).fieldName()[0]);
    assertEquals("iceberg table", table.comment());
    assertEquals(TABLE, table.name());
    assertEquals(
        Map.of(
            "k",
            "v",
            "comment",
            "iceberg table",
            "write.format.default",
            "parquet",
            GlueConstants.FORMAT,
            "PARQUET",
            TABLE_TYPE_PARAM,
            ICEBERG_TABLE_TYPE_VALUE,
            GlueConstants.TABLE_FORMAT,
            "ICEBERG",
            GlueConstants.LOCATION,
            LOCATION),
        table.properties());
    assertEquals(Distributions.NONE, table.distribution());

    // Only a read from Glue and the metadata gives these.
    assertFalse(table.properties().containsKey(METADATA_LOCATION));
    assertNull(table.auditInfo().createTime());
    assertNull(table.auditInfo().lastModifiedTime());

    // The SDK created the table, and one read was attempted and not retried. For the returned
    // table nothing was read: neither through Glue nor through the Iceberg catalog, nor from the
    // table that the SDK's create returned.
    verify(builder).create();
    verifyNoInteractions(createdTable);
    verify(mockIcebergCatalog).buildTable(any(TableIdentifier.class), any(Schema.class));
    verifyNoMoreInteractions(mockIcebergCatalog);
    verify(mockClient, times(1)).getTable(any(GetTableRequest.class));
    verifyNoMoreInteractions(mockClient);
  }

  @Test
  void testCreateIcebergTableReportsWhatGlueHoldsAboutTheTableWhenTheReadBackFails() {
    // The definition carries the table type the request asked for. What Glue holds about the table
    // is not reported from the definition, as it is not from the metadata on a load: the table type
    // is reported as Glue holds it, whatever the request said. The comment is the comment
    // property of the request, although the request has no comment argument: that is the value
    // the SDK stores as the description.
    stubIcebergCreate();
    stubThrottledReadBack();

    GlueTable table =
        ops.createTable(
            ICEBERG_TABLE,
            new Column[0],
            null,
            Map.of(
                GlueConstants.TABLE_FORMAT,
                "iceberg",
                GlueConstants.LOCATION,
                LOCATION,
                TABLE_TYPE_PARAM,
                "iceberg",
                "comment",
                "kept in Glue"),
            new Transform[0],
            Distributions.NONE,
            null,
            Indexes.EMPTY_INDEXES);

    assertEquals(
        Map.of(
            TABLE_TYPE_PARAM,
            ICEBERG_TABLE_TYPE_VALUE,
            GlueConstants.TABLE_FORMAT,
            "ICEBERG",
            GlueConstants.LOCATION,
            LOCATION,
            "comment",
            "kept in Glue"),
        table.properties());
    assertEquals(0, table.columns().length);
    assertEquals("kept in Glue", table.comment());
    assertEquals(0, table.partitioning().length);
    assertEquals(0, table.sortOrder().length);
    verifyNoInteractions(createdTable);
  }

  @Test
  void testCreateIcebergTableReturnsTheDefinedTableWhenItsMetadataCannotBeReadBack() {
    // The read-back has a second step, the Iceberg metadata file. When that fails the table is
    // returned as it was defined as well.
    stubIcebergCreate();
    String metadataLocation = LOCATION + "/metadata/00000.metadata.json";
    stubGlueTable(
        Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE, METADATA_LOCATION, metadataLocation));
    when(mockIcebergCatalog.loadStaticTable(any(TableIdentifier.class), any()))
        .thenThrow(
            S3Exception.builder()
                .statusCode(404)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("NoSuchKey").build())
                .message("The specified key does not exist.")
                .build());

    GlueTable table =
        ops.createTable(
            ICEBERG_TABLE,
            new Column[] {
              GlueColumn.builder()
                  .withName("id")
                  .withType(Types.LongType.get())
                  .withNullable(true)
                  .build()
            },
            null,
            Map.of(GlueConstants.TABLE_FORMAT, "iceberg", GlueConstants.LOCATION, LOCATION),
            new Transform[] {Transforms.identity(new String[] {"id"})},
            Distributions.NONE,
            null,
            Indexes.EMPTY_INDEXES);

    // The metadata read was attempted.
    verify(mockIcebergCatalog).loadStaticTable(TableIdentifier.of(DB, TABLE), metadataLocation);
    assertEquals("id", table.columns()[0].name());
    assertEquals(Types.LongType.get(), table.columns()[0].dataType());
    // Partitioned, but not sorted.
    assertEquals(1, table.partitioning().length);
    assertEquals(Transforms.identity(new String[] {"id"}), table.partitioning()[0]);
    assertEquals(0, table.sortOrder().length);
    assertFalse(table.properties().containsKey(METADATA_LOCATION));
    assertEquals(LOCATION, table.properties().get(GlueConstants.LOCATION));
    verifyNoInteractions(createdTable);
  }

  @Test
  void testCreateIcebergTableReturnsTheLocationWithoutItsTrailingSlashes() {
    // The SDK stores the location without trailing slashes, and a load reports that. The SDK is
    // handed the location without them, and the table built from the definition reports the same.
    // The table is sorted, but not partitioned.
    Catalog.TableBuilder builder = stubIcebergCreate();
    stubThrottledReadBack();

    GlueTable table =
        ops.createTable(
            ICEBERG_TABLE,
            idAndDateColumns(),
            null,
            Map.of(GlueConstants.TABLE_FORMAT, "iceberg", GlueConstants.LOCATION, LOCATION + "//"),
            new Transform[0],
            Distributions.NONE,
            sortedByIdDesc(),
            Indexes.EMPTY_INDEXES);

    assertEquals(LOCATION, table.properties().get(GlueConstants.LOCATION));
    assertEquals(0, table.partitioning().length);
    assertEquals(1, table.sortOrder().length);
    assertEquals(SortDirection.DESCENDING, table.sortOrder()[0].direction());
    verify(builder).withLocation(LOCATION);
    // No comment argument and no comment property: no comment.
    assertNull(table.comment());
    verifyNoInteractions(createdTable);
  }

  @Test
  void testCreateIcebergTableLeavesOutThePropertiesIcebergDoesNotKeep() {
    // Iceberg keeps no table property for its reserved keys: a load does not report them. The
    // table built from the definition does not report them either, while the SDK still got all
    // nine.
    Catalog.TableBuilder builder = stubIcebergCreate();
    stubThrottledReadBack();
    Map<String, String> reserved = new HashMap<>();
    reserved.put("format-version", "1");
    reserved.put("uuid", "00000000-0000-0000-0000-000000000001");
    reserved.put("snapshot-count", "3");
    reserved.put("current-snapshot-id", "1");
    reserved.put("current-snapshot-summary", "x");
    reserved.put("current-snapshot-timestamp-ms", "1");
    reserved.put("current-schema", "0");
    reserved.put("default-partition-spec", "0");
    reserved.put("default-sort-order", "0");
    Map<String, String> props = new HashMap<>(reserved);
    props.put(GlueConstants.TABLE_FORMAT, "iceberg");
    props.put(GlueConstants.LOCATION, LOCATION);
    props.put("write.format.default", "parquet");

    GlueTable table =
        ops.createTable(
            ICEBERG_TABLE,
            new Column[0],
            null,
            props,
            new Transform[0],
            Distributions.NONE,
            null,
            Indexes.EMPTY_INDEXES);

    assertEquals(
        Map.of(
            "write.format.default",
            "parquet",
            TABLE_TYPE_PARAM,
            ICEBERG_TABLE_TYPE_VALUE,
            GlueConstants.TABLE_FORMAT,
            "ICEBERG",
            GlueConstants.LOCATION,
            LOCATION),
        table.properties());
    ArgumentCaptor<Map<String, String>> handedToSdk = ArgumentCaptor.forClass(Map.class);
    verify(builder).withProperties(handedToSdk.capture());
    Map<String, String> expected = new HashMap<>(reserved);
    expected.put("write.format.default", "parquet");
    assertEquals(expected, handedToSdk.getValue());
    verifyNoInteractions(createdTable);
  }

  @Test
  void testCreateIcebergTableRefusesANullValuedPropertyBeforeAnythingIsCreated() {
    // The definition cannot hold a null value, and it is taken before the create. So the request
    // fails before the SDK is called and before Glue is read for the table, with the error the
    // SDK raised before.
    stubIcebergCreate();
    Map<String, String> props = new HashMap<>();
    props.put(GlueConstants.TABLE_FORMAT, "iceberg");
    props.put(GlueConstants.LOCATION, LOCATION);
    props.put("k", null);

    RuntimeException e =
        assertThrows(
            RuntimeException.class,
            () ->
                ops.createTable(
                    ICEBERG_TABLE,
                    new Column[0],
                    null,
                    props,
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));

    assertEquals(RuntimeException.class, e.getClass());
    assertEquals("table ice1: null value in entry: k=null", e.getMessage());
    assertInstanceOf(NullPointerException.class, e.getCause());
    verifyNoInteractions(mockIcebergCatalog, mockClient);
  }

  @Test
  void testCreateIcebergTableReportsANullValuedPropertyBeforeTheAlreadyExistsError() {
    // Before, the SDK's existence check came first, so a null-valued property on a name that
    // already exists was reported as "already exists". Now the null value is refused first,
    // before the SDK is called at all. The builder's create is stubbed to fail the way the SDK
    // fails for a name that exists.
    Catalog.TableBuilder builder = stubIcebergCreate();
    doThrow(new AlreadyExistsException("Table already exists: db.ice1")).when(builder).create();
    Map<String, String> props = new HashMap<>();
    props.put(GlueConstants.TABLE_FORMAT, "iceberg");
    props.put(GlueConstants.LOCATION, LOCATION);
    props.put("k", null);

    RuntimeException e =
        assertThrows(
            RuntimeException.class,
            () ->
                ops.createTable(
                    ICEBERG_TABLE,
                    new Column[0],
                    null,
                    props,
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));

    assertEquals(RuntimeException.class, e.getClass());
    assertEquals("table ice1: null value in entry: k=null", e.getMessage());
    verifyNoInteractions(mockIcebergCatalog, mockClient);
  }

  @Test
  void testCreateIcebergTableHandsANullValuedReservedPropertyToTheSdk() {
    // Iceberg drops its reserved keys before it looks for null values, so a null under one of
    // them is not refused here: the SDK gets it and decides, as before. For a name that exists
    // the SDK's answer is "already exists"; the builder's create is stubbed to give it.
    Catalog.TableBuilder builder = stubIcebergCreate();
    doThrow(new AlreadyExistsException("Table already exists: db.ice1")).when(builder).create();
    Map<String, String> props = new HashMap<>();
    props.put(GlueConstants.TABLE_FORMAT, "iceberg");
    props.put(GlueConstants.LOCATION, LOCATION);
    props.put("uuid", null);

    assertThrows(
        TableAlreadyExistsException.class,
        () ->
            ops.createTable(
                ICEBERG_TABLE,
                new Column[0],
                null,
                props,
                new Transform[0],
                Distributions.NONE,
                null,
                Indexes.EMPTY_INDEXES));

    ArgumentCaptor<Map<String, String>> handedToSdk = ArgumentCaptor.forClass(Map.class);
    verify(builder).withProperties(handedToSdk.capture());
    assertTrue(handedToSdk.getValue().containsKey("uuid"));
    assertNull(handedToSdk.getValue().get("uuid"));
  }

  @Test
  void testCreateIcebergTableDropsAKeyTheSdkDoesNotReceive() {
    // The keys input-format, output-format and serde-lib are not passed to the SDK, whatever
    // their value. A null under one of them never reaches the definition: it is dropped with the
    // key, and the table is created. Another value is dropped as well. That holds before the
    // change as well. The read-back is a stub that holds nothing of the request: the assertion on
    // the returned properties shows that the response is the read-back's, not the definition's,
    // which would carry k and the location.
    Catalog.TableBuilder builder = stubIcebergCreate();
    stubGlueTable(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE));
    stubIcebergTable();
    Map<String, String> props = new HashMap<>();
    props.put(GlueConstants.TABLE_FORMAT, "iceberg");
    props.put(GlueConstants.LOCATION, LOCATION);
    props.put("k", "v");
    props.put(GlueConstants.INPUT_FORMAT_CLASS, null);
    props.put(GlueConstants.OUTPUT_FORMAT, null);
    props.put(GlueConstants.SERDE_LIB, "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe");

    GlueTable table =
        ops.createTable(
            ICEBERG_TABLE,
            new Column[0],
            null,
            props,
            new Transform[0],
            Distributions.NONE,
            null,
            Indexes.EMPTY_INDEXES);

    verify(builder).create();
    ArgumentCaptor<Map<String, String>> handedToSdk = ArgumentCaptor.forClass(Map.class);
    verify(builder).withProperties(handedToSdk.capture());
    assertEquals(Map.of("k", "v"), handedToSdk.getValue());
    assertEquals(
        Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE, GlueConstants.TABLE_FORMAT, "ICEBERG"),
        table.properties());
    verifyNoInteractions(createdTable);
  }

  @Test
  void testRegisterIcebergTableStillFailsWhenTheReadBackIsThrottled() {
    // Only the table the Iceberg SDK creates falls back to its definition when it cannot be read
    // back. A registered table has no definition: a failed read-back is still an error.
    String metadataLocation = LOCATION + "/metadata/00001.metadata.json";
    Table registered = mockIcebergTable();
    when(mockIcebergCatalog.registerTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(registered);
    when(mockIcebergCatalog.loadStaticTable(any(TableIdentifier.class), any()))
        .thenReturn(registered);
    // Every Glue read succeeds until the marker is written; the read-back after it is throttled.
    AtomicBoolean marked = new AtomicBoolean();
    when(mockClient.updateTable(any(UpdateTableRequest.class)))
        .thenAnswer(
            inv -> {
              marked.set(true);
              return UpdateTableResponse.builder().build();
            });
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenAnswer(
            inv -> {
              if (marked.get()) {
                throw ThrottlingException.builder().message("Rate exceeded").build();
              }
              return GetTableResponse.builder()
                  .table(
                      software.amazon.awssdk.services.glue.model.Table.builder()
                          .name(TABLE)
                          .parameters(
                              Map.of(
                                  TABLE_TYPE_PARAM,
                                  ICEBERG_TABLE_TYPE_VALUE,
                                  METADATA_LOCATION,
                                  metadataLocation))
                          .storageDescriptor(StorageDescriptor.builder().build())
                          .build())
                  .build();
            });

    ServiceUnavailableException e =
        assertThrows(
            ServiceUnavailableException.class,
            () ->
                ops.createTable(
                    ICEBERG_TABLE,
                    icebergColumns(),
                    "registered",
                    Map.of(
                        GlueConstants.TABLE_FORMAT, "iceberg", METADATA_LOCATION, metadataLocation),
                    new Transform[0],
                    Distributions.NONE,
                    null,
                    Indexes.EMPTY_INDEXES));

    // The registration itself took place, marker included, and the table is not dropped.
    verify(mockIcebergCatalog).registerTable(TableIdentifier.of(DB, TABLE), metadataLocation);
    ArgumentCaptor<UpdateTableRequest> captor = ArgumentCaptor.forClass(UpdateTableRequest.class);
    verify(mockClient).updateTable(captor.capture());
    assertEquals(
        "true",
        captor
            .getValue()
            .tableInput()
            .parameters()
            .get(GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM));
    // Both ways of dropping the table through the SDK are ruled out, and the Glue delete itself.
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class), anyBoolean());
    verify(mockIcebergCatalog, never()).dropTable(any(TableIdentifier.class));
    verify(mockClient, never()).deleteTable(any(DeleteTableRequest.class));
    assertTrue(e.getMessage().contains("throttled"), e.getMessage());
  }

  @Test
  void testAlterIcebergTableStillFailsWhenTheReadBackIsThrottled() {
    // The same for an Iceberg table that was altered: the change is committed, and a failed
    // read-back is still an error.
    String newName = "ice1_renamed";
    software.amazon.awssdk.services.glue.model.Table rawTable =
        software.amazon.awssdk.services.glue.model.Table.builder()
            .name(TABLE)
            .parameters(Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE))
            .storageDescriptor(StorageDescriptor.builder().build())
            .build();
    // The read at the start of alterTable succeeds; the read-back of the new name is throttled.
    when(mockClient.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().table(rawTable).build())
        .thenThrow(ThrottlingException.builder().message("Rate exceeded").build());
    stubIcebergTable();

    ServiceUnavailableException e =
        assertThrows(
            ServiceUnavailableException.class,
            () -> ops.alterTable(ICEBERG_TABLE, TableChange.rename(newName)));

    // The rename itself took place.
    verify(mockIcebergCatalog)
        .renameTable(TableIdentifier.of(DB, TABLE), TableIdentifier.of(DB, newName));
    assertTrue(e.getMessage().contains("throttled"), e.getMessage());
  }

  @Test
  void testDefinedTableAndItsReadBackDifferOnlyInWhatTheReadAdds() {
    stubIcebergCreate();
    stubThrottledReadBack();

    GlueTable defined =
        ops.createTable(
            ICEBERG_TABLE,
            idAndDateColumns(),
            "iceberg table",
            icebergRequestProperties(),
            partitionedByDate(),
            Distributions.NONE,
            sortedByIdDesc(),
            Indexes.EMPTY_INDEXES);

    // A model of the read-back: Glue as the SDK leaves it after a create (the comment property as
    // the description, the table type, the metadata location, the location and the audit times),
    // and the metadata as Iceberg makes it from the definition (the same schema, partitioning and
    // sort order, the properties of the definition and what Iceberg adds to them).
    String metadataLocation = LOCATION + "/metadata/00000.metadata.json";
    Instant created = Instant.parse("2026-01-01T00:00:00Z");
    Instant updated = Instant.parse("2026-01-02T00:00:00Z");
    doReturn(
            GetTableResponse.builder()
                .table(
                    software.amazon.awssdk.services.glue.model.Table.builder()
                        .name(TABLE)
                        .databaseName(DB)
                        .tableType("EXTERNAL_TABLE")
                        .description("iceberg table")
                        .parameters(
                            Map.of(
                                TABLE_TYPE_PARAM,
                                ICEBERG_TABLE_TYPE_VALUE,
                                METADATA_LOCATION,
                                metadataLocation))
                        .storageDescriptor(StorageDescriptor.builder().location(LOCATION).build())
                        .createTime(created)
                        .updateTime(updated)
                        .build())
                .build())
        .when(mockClient)
        .getTable(any(GetTableRequest.class));
    Schema schema =
        new Schema(
            org.apache.iceberg.types.Types.NestedField.required(
                1, "id", org.apache.iceberg.types.Types.LongType.get(), "key"),
            org.apache.iceberg.types.Types.NestedField.optional(
                2, "dt", org.apache.iceberg.types.Types.DateType.get()));
    Table inTheMetadata = mock(Table.class);
    when(inTheMetadata.schema()).thenReturn(schema);
    when(inTheMetadata.spec()).thenReturn(PartitionSpec.builderFor(schema).identity("dt").build());
    when(inTheMetadata.sortOrder())
        .thenReturn(SortOrder.builderFor(schema).desc("id", NullOrder.NULLS_LAST).build());
    when(inTheMetadata.properties())
        .thenReturn(
            Map.of(
                "k",
                "v",
                "comment",
                "iceberg table",
                "write.format.default",
                "parquet",
                GlueConstants.FORMAT,
                "PARQUET",
                "write.parquet.compression-codec",
                "zstd"));
    when(mockIcebergCatalog.loadStaticTable(TableIdentifier.of(DB, TABLE), metadataLocation))
        .thenReturn(inTheMetadata);
    GlueTable readBack = ops.loadTable(ICEBERG_TABLE);

    // The same, because both come from the definition.
    assertEquals(2, defined.columns().length);
    assertEquals(1, defined.partitioning().length);
    assertEquals(1, defined.sortOrder().length);
    assertEquals(readBack.comment(), defined.comment());
    assertEquals(readBack.columns().length, defined.columns().length);
    for (int i = 0; i < readBack.columns().length; i++) {
      assertEquals(readBack.columns()[i].name(), defined.columns()[i].name());
      assertEquals(readBack.columns()[i].dataType(), defined.columns()[i].dataType());
      assertEquals(readBack.columns()[i].nullable(), defined.columns()[i].nullable());
      assertEquals(readBack.columns()[i].comment(), defined.columns()[i].comment());
    }
    assertArrayEquals(readBack.partitioning(), defined.partitioning());
    assertEquals(readBack.sortOrder().length, defined.sortOrder().length);
    assertEquals(readBack.sortOrder()[0].direction(), defined.sortOrder()[0].direction());
    assertEquals(readBack.sortOrder()[0].nullOrdering(), defined.sortOrder()[0].nullOrdering());
    assertEquals(
        ((NamedReference) readBack.sortOrder()[0].expression()).fieldName()[0],
        ((NamedReference) defined.sortOrder()[0].expression()).fieldName()[0]);
    assertEquals(readBack.distribution(), defined.distribution());
    Map<String, String> withoutWhatTheReadAdds = new HashMap<>(readBack.properties());
    // What only the read gives: the metadata location from Glue, and a default that Iceberg
    // added to the properties in the metadata.
    assertEquals(metadataLocation, withoutWhatTheReadAdds.remove(METADATA_LOCATION));
    assertEquals("zstd", withoutWhatTheReadAdds.remove("write.parquet.compression-codec"));
    assertEquals(withoutWhatTheReadAdds, defined.properties());

    // Only the read has these.
    assertEquals(created, readBack.auditInfo().createTime());
    assertEquals(updated, readBack.auditInfo().lastModifiedTime());
    assertNull(defined.auditInfo().createTime());
    assertNull(defined.auditInfo().lastModifiedTime());
    verifyNoInteractions(createdTable);
  }

  @Test
  void testCreateIcebergTableReturnsWhatTheReadBackHoldsWhenItSucceeds() {
    // A successful read-back decides the response: what Glue and the metadata file hold, not what
    // the request said.
    stubIcebergCreate();
    String metadataLocation = LOCATION + "/metadata/00000.metadata.json";
    // Glue holds no description, so the comment of the request is not reported.
    stubGlueTable(
        Map.of(TABLE_TYPE_PARAM, ICEBERG_TABLE_TYPE_VALUE, METADATA_LOCATION, metadataLocation));
    stubIcebergTable();

    GlueTable table =
        ops.createTable(
            ICEBERG_TABLE,
            new Column[0],
            "requested comment",
            Map.of(GlueConstants.TABLE_FORMAT, "iceberg", GlueConstants.LOCATION, LOCATION),
            new Transform[0],
            Distributions.NONE,
            null,
            Indexes.EMPTY_INDEXES);

    assertNull(table.comment());
    // The request had no columns; the read-back has one.
    assertEquals(1, table.columns().length);
    assertEquals("id", table.columns()[0].name());
    assertEquals(metadataLocation, table.properties().get(METADATA_LOCATION));
    verify(mockClient, times(1)).getTable(any(GetTableRequest.class));
    verifyNoInteractions(createdTable);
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
