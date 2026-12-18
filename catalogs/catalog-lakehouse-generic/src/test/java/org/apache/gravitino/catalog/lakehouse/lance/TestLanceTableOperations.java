/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */
package org.apache.gravitino.catalog.lakehouse.lance;

import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_ALLOW_EXTERNAL_TABLE_PURGE;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_CREATION_MODE;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_SCHEMA_REFRESH_MODE;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_SESSION_INDEX_CACHE_SIZE_BYTES;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_SESSION_METADATA_CACHE_SIZE_BYTES;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_STORAGE_OPTIONS_PREFIX;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_DECLARED;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_REGISTER;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_VERSION;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.Maps;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.catalog.ManagedSchemaOperations;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.lance.common.ops.gravitino.LanceDataTypeConverter;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.relational.utils.ExceptionUtils;
import org.apache.gravitino.utils.PrincipalUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.lance.CacheStats;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.FragmentMetadata;
import org.lance.Session;
import org.lance.SourcedTransaction;
import org.lance.Version;
import org.lance.WriteParams;
import org.lance.index.IndexOptions;
import org.lance.index.IndexParams;
import org.lance.index.IndexType;
import org.lance.index.scalar.ScalarIndexParams;
import org.lance.ipc.LanceScanner;
import org.lance.ipc.ScanOptions;
import org.lance.operation.Append;
import org.mockito.InOrder;
import org.mockito.Mockito;

public class TestLanceTableOperations {

  @TempDir private java.nio.file.Path tempDir;

  private LanceTableOperations lanceTableOps;
  private EntityStore store;
  private ManagedSchemaOperations schemaOps;
  private IdGenerator idGenerator;

  @BeforeEach
  public void setUp() {
    store = mock(EntityStore.class);
    schemaOps = mock(ManagedSchemaOperations.class);
    idGenerator = mock(IdGenerator.class);
    lanceTableOps = spy(new LanceTableOperations(store, schemaOps, idGenerator));
  }

  @AfterEach
  public void tearDown() {
    if (lanceTableOps != null && !lanceTableOps.isClosed()) {
      lanceTableOps.close();
    }
  }

  /** Registered tables persist external ownership and retain the existing dataset on drop. */
  @ParameterizedTest
  @CsvSource(
      value = {"NULL", "false", "true"},
      nullValues = "NULL")
  void testRegisterPersistsExternalAndDropPreservesDataset(String external) throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "registered");
    String location = tempDir.resolve("registered").toString();
    Column[] columns = {Column.of("id", Types.IntegerType.get())};
    when(idGenerator.nextId()).thenReturn(10L);
    try (Dataset ignored = lanceTableOps.createDataset(location, columns, Map.of())) {
      // Seed a dataset owned by the caller before registering it.
    }
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(Table.PROPERTY_LOCATION, location);
    properties.put(LANCE_TABLE_REGISTER, "true");
    properties.putAll(StringIdentifier.newPropertiesWithId(StringIdentifier.fromId(1L), null));
    if (external != null) {
      properties.put(Table.PROPERTY_EXTERNAL, external);
    }
    Map<String, String> original = Map.copyOf(properties);
    AtomicReference<TableEntity> stored = new AtomicReference<>();
    Mockito.doAnswer(
            invocation -> {
              stored.set(invocation.getArgument(0));
              return null;
            })
        .when(store)
        .put(any(TableEntity.class), eq(false));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenAnswer(invocation -> stored.get());
    when(store.delete(ident, Entity.EntityType.TABLE)).thenReturn(true);

    Table created =
        PrincipalUtils.doAs(
            new UserPrincipal("tester"),
            () ->
                lanceTableOps.createTable(
                    ident,
                    columns,
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertEquals("true", created.properties().get(Table.PROPERTY_EXTERNAL));
    Assertions.assertEquals("true", stored.get().properties().get(Table.PROPERTY_EXTERNAL));
    Assertions.assertEquals(
        "true", lanceTableOps.loadTable(ident).properties().get(Table.PROPERTY_EXTERNAL));
    Assertions.assertEquals(original, properties);
    Assertions.assertTrue(lanceTableOps.dropTable(ident));
    verify(store).delete(ident, Entity.EntityType.TABLE);
    try (Dataset dataset = Dataset.open().uri(location).build()) {
      Assertions.assertEquals("id", dataset.getSchema().getFields().get(0).getName());
    }
  }

  /** Legacy registrations retain their data unless the catalog explicitly permits purging it. */
  @ParameterizedTest
  @CsvSource(
      value = {
        "NULL,drop",
        "false,drop",
        "true,drop",
        "NULL,purge",
        "false,purge",
        "true,purge",
        "NULL,overwrite",
        "false,overwrite"
      },
      nullValues = "NULL")
  void testLegacyRegistrationRemoval(String external, String operation) throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "legacy");
    String location = tempDir.resolve("legacy").toString();
    Column[] columns = {Column.of("id", Types.IntegerType.get())};
    when(idGenerator.nextId()).thenReturn(10L);
    try (Dataset ignored = lanceTableOps.createDataset(location, columns, Map.of())) {
      // A historical registration must never transfer ownership to Gravitino implicitly.
    }
    Map<String, String> properties =
        Maps.newHashMap(
            Map.of(
                Table.PROPERTY_TABLE_FORMAT,
                "lance",
                Table.PROPERTY_LOCATION,
                location,
                LANCE_TABLE_REGISTER,
                "true"));
    if (external != null) {
      properties.put(Table.PROPERTY_EXTERNAL, external);
    }
    AtomicReference<TableEntity> stored =
        new AtomicReference<>(tableEntity(ident, List.of(), properties));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenAnswer(invocation -> stored.get());
    when(store.delete(ident, Entity.EntityType.TABLE)).thenReturn(true);
    if ("overwrite".equals(operation)) {
      Map<String, String> replacement = Maps.newHashMap(properties);
      replacement.put(LANCE_CREATION_MODE, "OVERWRITE");
      replacement.putAll(StringIdentifier.newPropertiesWithId(StringIdentifier.fromId(2L), null));
      Mockito.doAnswer(
              invocation -> {
                stored.set(invocation.getArgument(0));
                return null;
              })
          .when(store)
          .put(any(TableEntity.class), eq(false));
      Table replaced =
          PrincipalUtils.doAs(
              new UserPrincipal("tester"),
              () ->
                  lanceTableOps.createTable(
                      ident,
                      columns,
                      null,
                      replacement,
                      new Transform[0],
                      null,
                      new SortOrder[0],
                      new Index[0]));
      Assertions.assertEquals("true", replaced.properties().get(Table.PROPERTY_EXTERNAL));
    } else if ("purge".equals(operation)) {
      Assertions.assertThrowsExactly(
          UnsupportedOperationException.class, () -> lanceTableOps.purgeTable(ident));
    } else {
      Assertions.assertTrue(lanceTableOps.dropTable(ident));
    }
    verify(store, Mockito.times("purge".equals(operation) ? 0 : 1))
        .delete(ident, Entity.EntityType.TABLE);
    try (Dataset dataset = Dataset.open().uri(location).build()) {
      Assertions.assertEquals("id", dataset.getSchema().getFields().get(0).getName());
    }
  }

  @ParameterizedTest
  @CsvSource(
      value = {"true,NULL", "true,false", "true,true", "false,NULL", "false,false", "false,true"},
      nullValues = "NULL")
  void testPurgeRequiresCatalogPermissionForExternalData(boolean external, String catalogPermission)
      throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "purge_policy");
    String location = tempDir.resolve("purge_policy").toString();
    try (Dataset ignored =
        lanceTableOps.createDataset(
            location, new Column[] {Column.of("id", Types.IntegerType.get())}, Map.of())) {
      // Purge must preserve both a real dataset and its metadata when the policy rejects it.
    }
    Map<String, String> properties =
        Map.of(
            Table.PROPERTY_TABLE_FORMAT,
            "lance",
            Table.PROPERTY_LOCATION,
            location,
            Table.PROPERTY_EXTERNAL,
            Boolean.toString(external),
            LANCE_ALLOW_EXTERNAL_TABLE_PURGE,
            "true");
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity(ident, List.of(), properties));
    when(store.delete(ident, Entity.EntityType.TABLE)).thenReturn(true);
    if (catalogPermission != null) {
      lanceTableOps.setCatalogProperties(
          Map.of(LANCE_ALLOW_EXTERNAL_TABLE_PURGE, catalogPermission));
    }

    if (external && !Boolean.parseBoolean(catalogPermission)) {
      UnsupportedOperationException error =
          Assertions.assertThrowsExactly(
              UnsupportedOperationException.class, () -> lanceTableOps.purgeTable(ident));
      Assertions.assertTrue(error.getMessage().contains(LANCE_ALLOW_EXTERNAL_TABLE_PURGE));
      verify(store, never()).delete(any(), any());
      try (Dataset dataset = Dataset.open().uri(location).build()) {
        Assertions.assertEquals("id", dataset.getSchema().getFields().get(0).getName());
      }
    } else {
      Assertions.assertTrue(lanceTableOps.purgeTable(ident));
      verify(store).delete(ident, Entity.EntityType.TABLE);
      Assertions.assertFalse(Files.exists(Paths.get(location, "_versions")));
    }
  }

  @Test
  void testOverwriteCannotPurgeExternalDataWithoutCatalogPermission() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "protected_table");
    String location = tempDir.resolve("protected_table").toString();
    Column[] columns = {Column.of("id", Types.IntegerType.get())};
    try (Dataset ignored = lanceTableOps.createDataset(location, columns, Map.of())) {
      // The existing external dataset is not owned by this overwrite request.
    }
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    location,
                    Table.PROPERTY_EXTERNAL,
                    "true")));
    String replacement = tempDir.resolve("replacement").toString();
    Assertions.assertThrowsExactly(
        UnsupportedOperationException.class,
        () ->
            lanceTableOps.createTable(
                ident,
                columns,
                null,
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    replacement,
                    LANCE_CREATION_MODE,
                    "OVERWRITE",
                    LANCE_ALLOW_EXTERNAL_TABLE_PURGE,
                    "true"),
                new Transform[0],
                null,
                new SortOrder[0],
                new Index[0]));
    verify(store, never()).delete(any(), any());
    verify(store, never()).put(any(), anyBoolean());
    Assertions.assertFalse(Files.exists(Paths.get(replacement)));
    try (Dataset dataset = Dataset.open().uri(location).build()) {
      Assertions.assertEquals("id", dataset.getSchema().getFields().get(0).getName());
    }
  }

  @Test
  public void testCreationModeEnum() {
    // Test that CreationMode enum has expected values
    Assertions.assertEquals(3, LanceTableOperations.CreationMode.values().length);
    Assertions.assertNotNull(LanceTableOperations.CreationMode.valueOf("CREATE"));
    Assertions.assertNotNull(LanceTableOperations.CreationMode.valueOf("EXIST_OK"));
    Assertions.assertNotNull(LanceTableOperations.CreationMode.valueOf("OVERWRITE"));
  }

  @Test
  public void testCreateTableWithInvalidMode() {
    // Arrange
    NameIdentifier ident = NameIdentifier.of("catalog", "schema", "table");
    Column[] columns = new Column[] {Column.of("id", Types.IntegerType.get(), "id column")};
    String location = tempDir.resolve("table6").toString();
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_LOCATION, location);
    properties.put(LANCE_CREATION_MODE, "INVALID_MODE");

    // Act & Assert
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            lanceTableOps.createTable(
                ident,
                columns,
                null,
                properties,
                new Transform[0],
                null,
                new SortOrder[0],
                new Index[0]));
  }

  /**
   * lance-core does not open Hadoop FileSystem on the calling thread, so server-side dataset I/O
   * rejects hdfs and viewfs before touching storage or metadata.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "hdfs://namenode:8020/lake/orders",
        "viewfs://cluster/lake/orders",
        "HDFS://namenode:8020/lake/orders"
      })
  public void testCreateRejectsDistributedFileSystemBeforeMetadataWrite(String location)
      throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "orders");
    Column[] columns = new Column[] {Column.of("id", Types.IntegerType.get())};
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(Table.PROPERTY_LOCATION, location);

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    columns,
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertTrue(exception.getMessage().contains("does not support"));
    Assertions.assertTrue(
        exception.getMessage().toLowerCase(Locale.ROOT).contains("hdfs")
            || exception.getMessage().contains("viewfs"));
    verify(store, never()).put(any(), anyBoolean());
  }

  /** A declared table keeps an hdfs location as metadata and does not create a dataset. */
  @Test
  public void testDeclareStoresHdfsLocationWithoutCreatingDataset() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "declared");
    String location = "hdfs://namenode:8020/lake/declared";
    Column[] columns = new Column[] {Column.of("id", Types.IntegerType.get())};
    when(idGenerator.nextId()).thenReturn(10L);
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(Table.PROPERTY_LOCATION, location);
    properties.put(LANCE_TABLE_DECLARED, "true");
    properties.putAll(StringIdentifier.newPropertiesWithId(StringIdentifier.fromId(1L), null));
    AtomicReference<TableEntity> stored = new AtomicReference<>();
    Mockito.doAnswer(
            invocation -> {
              stored.set(invocation.getArgument(0));
              return null;
            })
        .when(store)
        .put(any(TableEntity.class), eq(false));

    Table created =
        PrincipalUtils.doAs(
            new UserPrincipal("tester"),
            () ->
                lanceTableOps.createTable(
                    ident,
                    columns,
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertEquals(location, created.properties().get(Table.PROPERTY_LOCATION));
    Assertions.assertEquals("true", created.properties().get(LANCE_TABLE_DECLARED));
    verify(lanceTableOps, never()).createDataset(anyString(), any(), anyMap());
  }

  /** Registration must validate the dataset, so an hdfs location is rejected before metadata. */
  @Test
  public void testRegisterRejectsHdfsBeforeMetadataWrite() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "registered");
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(Table.PROPERTY_LOCATION, "hdfs://namenode:8020/lake/registered");
    properties.put(LANCE_TABLE_REGISTER, "true");
    when(store.exists(ident, Entity.EntityType.TABLE)).thenReturn(false);

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[] {Column.of("id", Types.IntegerType.get())},
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertTrue(exception.getMessage().contains("does not support"));
    verify(store, never()).put(any(), anyBoolean());
  }

  /** Dropping a managed hdfs table must fail before the metadata row is removed. */
  @Test
  public void testDropManagedHdfsRejectsBeforeMetadataDelete() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "managed");
    String location = "hdfs://namenode:8020/lake/managed";
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(),
                Map.of(Table.PROPERTY_TABLE_FORMAT, "lance", Table.PROPERTY_LOCATION, location)));

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class, () -> lanceTableOps.dropTable(ident));

    Assertions.assertTrue(exception.getMessage().contains("does not support"));
    verify(store, never()).delete(ident, Entity.EntityType.TABLE);
  }

  /** An external hdfs table drop removes metadata only and does not open the dataset. */
  @Test
  public void testDropExternalHdfsRemovesMetadataOnly() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "external");
    String location = "hdfs://namenode:8020/lake/external";
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(integerColumn("id")),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    location,
                    Table.PROPERTY_EXTERNAL,
                    "true")));
    when(store.delete(ident, Entity.EntityType.TABLE)).thenReturn(true);

    Assertions.assertTrue(lanceTableOps.dropTable(ident));
    verify(store).delete(ident, Entity.EntityType.TABLE);
    verify(lanceTableOps, never()).openDataset(anyString(), anyMap());
  }

  /** Purging an external hdfs dataset is rejected before metadata removal. */
  @Test
  public void testPurgeExternalHdfsRejectsBeforeMetadataDelete() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "external");
    lanceTableOps.setCatalogProperties(Map.of(LANCE_ALLOW_EXTERNAL_TABLE_PURGE, "true"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    "viewfs://cluster/lake/external",
                    Table.PROPERTY_EXTERNAL,
                    "true")));

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class, () -> lanceTableOps.purgeTable(ident));

    Assertions.assertTrue(exception.getMessage().contains("does not support"));
    verify(store, never()).delete(ident, Entity.EntityType.TABLE);
  }

  /** An empty stored schema must not be treated as confirmed when the dataset cannot be opened. */
  @Test
  public void testLoadEmptyHdfsSchemaRejectsInsteadOfReturningStoredMetadata() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "empty");
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    "hdfs://namenode:8020/lake/empty")));

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class, () -> lanceTableOps.loadTable(ident));

    Assertions.assertTrue(exception.getMessage().contains("does not support hdfs"));
    verify(store, never()).update(any(), any(), any(), any());
  }

  /** Lance REST DropTable purges, so a managed hdfs table is rejected before metadata removal. */
  @Test
  public void testPurgeManagedHdfsRejectsBeforeMetadataDelete() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "managed");
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(integerColumn("id")),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    "hdfs://namenode:8020/lake/managed")));

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class, () -> lanceTableOps.purgeTable(ident));

    Assertions.assertTrue(exception.getMessage().contains("does not support hdfs"));
    verify(store, never()).delete(ident, Entity.EntityType.TABLE);
  }

  /** A stored hdfs table with columns loads from metadata and does not open the dataset. */
  @Test
  public void testLoadStoredHdfsTableDoesNotOpenDataset() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "stored");
    String location = "hdfs://namenode:8020/lake/stored";
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(integerColumn("id")),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    location,
                    LANCE_TABLE_VERSION,
                    "3")));

    Table loaded = lanceTableOps.loadTable(ident);

    Assertions.assertEquals(location, loaded.properties().get(Table.PROPERTY_LOCATION));
    Assertions.assertEquals(1, loaded.columns().length);
    verify(lanceTableOps, never()).openDataset(anyString(), anyMap());
  }

  /** A path that is not a legal URI still counts as HDFS when it starts with hdfs://. */
  @Test
  public void testCreateRejectsHdfsLocationThatIsNotALegalUri() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "spaced");
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(Table.PROPERTY_LOCATION, "hdfs://namenode:8020/lake/my table");

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[] {Column.of("id", Types.IntegerType.get())},
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertTrue(exception.getMessage().contains("does not support hdfs"));
    verify(store, never()).put(any(), anyBoolean());
  }

  /** Altering a stored hdfs table opens the dataset, so it is rejected before metadata changes. */
  @Test
  public void testAlterStoredHdfsTableRejectsBeforeMetadataUpdate() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "stored");
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(integerColumn("id")),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    "hdfs://namenode:8020/lake/stored",
                    LANCE_TABLE_VERSION,
                    "3")));

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                lanceTableOps.alterTable(
                    ident, TableChange.deleteColumn(new String[] {"id"}, false)));

    Assertions.assertTrue(exception.getMessage().contains("does not support hdfs"));
    verify(store, never()).update(any(), any(), any(), any());
  }

  /** VERSION_CHECK opens every load, including a table that already has stored columns. */
  @Test
  public void testVersionCheckLoadRejectsHdfsLocation() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "stored");
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "VERSION_CHECK"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(integerColumn("id")),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    "viewfs://cluster/lake/stored",
                    LANCE_TABLE_VERSION,
                    "3")));

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class, () -> lanceTableOps.loadTable(ident));

    Assertions.assertTrue(exception.getMessage().contains("does not support viewfs"));
    verify(store, never()).update(any(), any(), any(), any());
  }

  /**
   * Overwrite purges the existing dataset, so an hdfs table is rejected before metadata removal.
   */
  @Test
  public void testOverwriteManagedHdfsRejectsBeforeMetadataDelete() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "managed");
    String location = "hdfs://namenode:8020/lake/managed";
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(integerColumn("id")),
                Map.of(Table.PROPERTY_TABLE_FORMAT, "lance", Table.PROPERTY_LOCATION, location)));
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(Table.PROPERTY_LOCATION, location);
    properties.put(LANCE_CREATION_MODE, "OVERWRITE");

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[] {Column.of("id", Types.IntegerType.get())},
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertTrue(exception.getMessage().contains("does not support hdfs"));
    verify(store, never()).delete(ident, Entity.EntityType.TABLE);
    verify(store, never()).put(any(), anyBoolean());
  }

  /** Declared hdfs tables must surface the unsupported scheme instead of stale metadata. */
  @Test
  public void testLoadDeclaredHdfsRejectsInsteadOfReturningStoredSchema() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "declared");
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    "hdfs://namenode:8020/lake/declared",
                    LANCE_TABLE_DECLARED,
                    "true")));

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class, () -> lanceTableOps.loadTable(ident));

    Assertions.assertTrue(exception.getMessage().contains("does not support"));
    verify(store, never()).update(any(), any(), any(), any());
  }

  /** Deregister, drop, and existence loads can read a declared hdfs table without opening it. */
  @Test
  public void testStoredMetadataLoadSkipsOpeningHdfsDataset() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "declared");
    String location = "hdfs://namenode:8020/lake/declared";
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    location,
                    LANCE_TABLE_DECLARED,
                    "true")));

    Table loaded = lanceTableOps.loadStoredTable(ident);

    Assertions.assertEquals(location, loaded.properties().get(Table.PROPERTY_LOCATION));
    verify(lanceTableOps, never()).openDataset(anyString(), anyMap());
    verify(store, never()).update(any(), any(), any(), any());
  }

  /**
   * An explicit stored read skips dataset opening and schema repair for every Lance location, while
   * an ordinary load keeps opening and repairing object-store and local datasets.
   */
  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket/declared", "file:///tmp/declared"})
  public void testStoredMetadataLoadSkipsRefreshWhileOrdinaryLoadRepairs(String location)
      throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "declared");
    TableEntity storedEntity =
        tableEntity(
            ident,
            List.of(),
            Map.of(
                Table.PROPERTY_TABLE_FORMAT,
                "lance",
                Table.PROPERTY_LOCATION,
                location,
                LANCE_TABLE_DECLARED,
                "true"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(storedEntity);
    when(idGenerator.nextId()).thenReturn(10L);
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              return updater.apply(storedEntity);
            });
    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true)))));
    when(dataset.version()).thenReturn(3L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(eq(location), anyMap());

    Table stored = lanceTableOps.loadStoredTable(ident);

    Assertions.assertEquals(location, stored.properties().get(Table.PROPERTY_LOCATION));
    Assertions.assertEquals(0, stored.columns().length);
    Assertions.assertEquals("true", stored.properties().get(LANCE_TABLE_DECLARED));
    verify(lanceTableOps, never()).openDataset(anyString(), anyMap());
    verify(store, never()).update(any(), any(), any(), any());

    Table refreshed =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    Assertions.assertEquals(1, refreshed.columns().length);
    Assertions.assertEquals("id", refreshed.columns()[0].name());
    Assertions.assertFalse(refreshed.properties().containsKey(LANCE_TABLE_DECLARED));
    verify(lanceTableOps).openDataset(eq(location), anyMap());
    verify(store).update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  /** A declared managed hdfs table removes only metadata and reports a metadata-only outcome. */
  @Test
  public void testDropDeclaredManagedHdfsRemovesMetadataOnly() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "declared");
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    "hdfs://namenode:8020/lake/declared",
                    LANCE_TABLE_DECLARED,
                    "true")));
    when(store.delete(ident, Entity.EntityType.TABLE)).thenReturn(true);

    Assertions.assertEquals(
        LanceTableOperations.RemovalOutcome.METADATA_ONLY,
        lanceTableOps.dropTableWithOutcome(ident));
    verify(store).delete(ident, Entity.EntityType.TABLE);
    verify(lanceTableOps, never()).openDataset(anyString(), anyMap());
  }

  /**
   * Purging a declared external hdfs table (when external purge is enabled) removes only metadata
   * and reports a metadata-only outcome.
   */
  @Test
  public void testPurgeDeclaredExternalHdfsRemovesMetadataOnly() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "declared_ext");
    lanceTableOps.setCatalogProperties(Map.of(LANCE_ALLOW_EXTERNAL_TABLE_PURGE, "true"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_EXTERNAL,
                    "true",
                    Table.PROPERTY_LOCATION,
                    "hdfs://namenode:8020/lake/declared_ext",
                    LANCE_TABLE_DECLARED,
                    "true")));
    when(store.delete(ident, Entity.EntityType.TABLE)).thenReturn(true);

    Assertions.assertEquals(
        LanceTableOperations.RemovalOutcome.METADATA_ONLY,
        lanceTableOps.purgeTableWithOutcome(ident));
    verify(store).delete(ident, Entity.EntityType.TABLE);
    verify(lanceTableOps, never()).openDataset(anyString(), anyMap());
  }

  /** OVERWRITE must not delete the current dataset when the replacement location is hdfs. */
  @Test
  public void testOverwriteRejectsHdfsBeforePurgingExistingTable() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "orders");
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(integerColumn("id")),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    tempDir.resolve("orders").toString())));
    when(store.delete(ident, Entity.EntityType.TABLE)).thenReturn(true);
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(Table.PROPERTY_LOCATION, "hdfs://namenode:8020/lake/orders");
    properties.put(LANCE_CREATION_MODE, "OVERWRITE");

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[] {Column.of("id", Types.IntegerType.get())},
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertTrue(exception.getMessage().contains("does not support hdfs"));
    verify(lanceTableOps, never()).purgeTable(any());
    verify(store, never()).delete(ident, Entity.EntityType.TABLE);
  }

  /**
   * Declared OVERWRITE targeting hdfs must be rejected before looking up or purging the old table.
   */
  @Test
  public void testDeclaredOverwriteRejectsHdfsBeforeLookupOrPurge() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "orders");
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(Table.PROPERTY_LOCATION, "hdfs://namenode:8020/lake/orders");
    properties.put(LANCE_TABLE_DECLARED, "true");
    properties.put(LANCE_CREATION_MODE, "OVERWRITE");

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[] {Column.of("id", Types.IntegerType.get())},
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertTrue(exception.getMessage().contains("does not support hdfs"));
    verify(lanceTableOps, never()).purgeTable(any());
    verify(store, never()).get(any(), any(), any());
    verify(store, never()).delete(any(), any());
  }

  /**
   * Hadoop paths without an authority that also contain spaces must be recognized before OVERWRITE
   * can purge the existing table.
   */
  @ParameterizedTest
  @ValueSource(strings = {"hdfs:/warehouse/sales reports", "viewfs:/warehouse/sales reports"})
  public void testOverwriteRejectsAuthoritylessHadoopPathsWithSpaces(String location)
      throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "orders");
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(Table.PROPERTY_LOCATION, location);
    properties.put(LANCE_CREATION_MODE, "OVERWRITE");

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[] {Column.of("id", Types.IntegerType.get())},
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertTrue(exception.getMessage().contains("does not support"));
    verify(lanceTableOps, never()).purgeTable(any());
    verify(store, never()).delete(any(), any());
  }

  /** Leading whitespace does not hide an hdfs scheme. */
  @Test
  public void testCreateRejectsHdfsLocationWithLeadingWhitespace() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "orders");
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(Table.PROPERTY_LOCATION, " hdfs://namenode:8020/lake/orders");

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[] {Column.of("id", Types.IntegerType.get())},
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertTrue(exception.getMessage().contains("does not support hdfs"));
    verify(store, never()).put(any(), anyBoolean());
  }

  /** A dataset NotSupported failure on a local path still returns the stored schema. */
  @Test
  public void testLoadReturnsStoredMetadataWhenOpenIsUnsupported() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "declared");
    String location = tempDir.resolve("declared-local").toString();
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(),
                Map.of(
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance",
                    Table.PROPERTY_LOCATION,
                    location,
                    LANCE_TABLE_DECLARED,
                    "true")));
    doThrow(new UnsupportedOperationException("Not supported"))
        .when(lanceTableOps)
        .openDataset(anyString(), anyMap());

    Table loaded = lanceTableOps.loadTable(ident);

    Assertions.assertEquals(location, loaded.properties().get(Table.PROPERTY_LOCATION));
    verify(store, never()).update(any(), any(), any(), any());
  }

  /** Unsupported dataset operations other than hdfs stay wrapped as creation failures. */
  @Test
  public void testCreateWrapsUnsupportedDatasetOperation() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "orders");
    String location = tempDir.resolve("unsupported-type").toString();
    doThrow(new UnsupportedOperationException("unsupported column type"))
        .when(lanceTableOps)
        .createDataset(anyString(), any(), anyMap());
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(Table.PROPERTY_LOCATION, location);

    RuntimeException exception =
        Assertions.assertThrows(
            RuntimeException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[] {Column.of("id", Types.IntegerType.get())},
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertFalse(exception instanceof UnsupportedOperationException);
    Assertions.assertTrue(exception.getMessage().contains("Failed to create Lance dataset"));
    Assertions.assertInstanceOf(UnsupportedOperationException.class, exception.getCause());
    verify(store, never()).put(any(), anyBoolean());
  }

  /** Verifies EXIST_OK does not return a non-Lance entity as a Lance table. */
  @Test
  public void testExistOkRejectsNonLanceTable() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("delta-exist-ok").toString();
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(nonLanceTableEntity(ident, location));
    Map<String, String> properties =
        Map.of(
            Table.PROPERTY_LOCATION,
            location,
            LANCE_CREATION_MODE,
            "EXIST_OK",
            Table.PROPERTY_TABLE_FORMAT,
            "lance");

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[0],
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertTrue(exception.getMessage().contains("not a Lance table"));
    verify(lanceTableOps, never()).openDataset(anyString(), any());
    verify(store, never()).delete(any(), any());
  }

  /** Verifies both overwrite paths reject a non-Lance entity before mutation. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testOverwriteRejectsNonLanceTableBeforeMutation(boolean register) throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location =
        tempDir.resolve(register ? "delta-register-overwrite" : "delta-overwrite").toString();
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(nonLanceTableEntity(ident, location));
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_LOCATION, location);
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(LANCE_CREATION_MODE, "OVERWRITE");
    if (register) {
      properties.put(LANCE_TABLE_REGISTER, "true");
      Mockito.doReturn(mock(Dataset.class)).when(lanceTableOps).openDataset(eq(location), anyMap());
    }

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[0],
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertTrue(exception.getMessage().contains("not a Lance table"));
    verify(store, never()).delete(any(), any());
  }

  /**
   * Verifies a conflict of the table metadata, such as a lock wait timeout, reaches the caller as a
   * conflict and the dataset created for the table is dropped again, so that a retry can create it.
   */
  @Test
  public void testCreateTableDropsDatasetOnMetadataConflict() throws IOException {
    NameIdentifier ident = NameIdentifier.of("catalog", "schema", "table_conflict");
    Column[] columns = new Column[] {Column.of("id", Types.IntegerType.get(), "id column")};
    String location = tempDir.resolve("conflict-create").toString();
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_LOCATION, location);
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    when(idGenerator.nextId()).thenReturn(2L);
    doThrow(new OptimisticLockException("mock conflict")).when(store).put(any(), anyBoolean());

    Assertions.assertThrows(
        OptimisticLockException.class,
        () ->
            lanceTableOps.createTable(
                ident,
                columns,
                null,
                StringIdentifier.newPropertiesWithId(StringIdentifier.fromId(1L), properties),
                new Transform[0],
                null,
                new SortOrder[0],
                new Index[0]));
    Assertions.assertFalse(
        Files.exists(Paths.get(location, "_versions")), "the created dataset must be dropped");
  }

  /** Verifies failed cleanup preserves the registration conflict and the cleanup failure. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testCreateTablePreservesRegistrationFailureWhenDatasetCleanupFails(boolean conflict)
      throws IOException {
    NameIdentifier ident = NameIdentifier.of("catalog", "schema", "table_cleanup_conflict");
    Column[] columns = new Column[] {Column.of("id", Types.IntegerType.get(), "id column")};
    String location = tempDir.resolve("conflict-cleanup").toString();
    Map<String, String> properties =
        Map.of(Table.PROPERTY_LOCATION, location, Table.PROPERTY_TABLE_FORMAT, "lance");
    Dataset dataset = mock(Dataset.class);
    when(dataset.version()).thenReturn(1L);
    Mockito.doReturn(dataset).when(lanceTableOps).createDataset(eq(location), eq(columns), any());
    when(idGenerator.nextId()).thenReturn(2L);
    RuntimeException failure =
        conflict
            ? new OptimisticLockException("metadata lock timeout")
            : new TableAlreadyExistsException("table already registered");
    doThrow(failure).when(store).put(any(), anyBoolean());
    // The native drop throws an IOException if the dataset disappeared before cleanup.
    RuntimeException actual =
        Assertions.assertThrows(
            failure.getClass(),
            () ->
                lanceTableOps.createTable(
                    ident,
                    columns,
                    null,
                    StringIdentifier.newPropertiesWithId(StringIdentifier.fromId(1L), properties),
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));
    Assertions.assertSame(failure, actual);
    Assertions.assertEquals(1, actual.getSuppressed().length);
    Assertions.assertInstanceOf(IOException.class, actual.getSuppressed()[0]);
    Assertions.assertTrue(actual.getSuppressed()[0].getMessage().contains("Not found:"));
    verify(dataset).close();
  }

  /** Verifies a conflict of the table metadata on drop reaches the caller as a conflict. */
  @Test
  public void testDropTablePropagatesMetadataConflict() throws IOException {
    NameIdentifier ident = NameIdentifier.of("catalog", "schema", "table_drop_conflict");
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(
            tableEntity(
                ident,
                List.of(),
                Map.of(
                    Table.PROPERTY_LOCATION,
                    tempDir.resolve("conflict-drop").toString(),
                    Table.PROPERTY_TABLE_FORMAT,
                    "lance")));
    doThrow(new OptimisticLockException("mock conflict"))
        .when(store)
        .delete(eq(ident), eq(Entity.EntityType.TABLE));

    Assertions.assertThrows(OptimisticLockException.class, () -> lanceTableOps.dropTable(ident));
    Assertions.assertThrows(OptimisticLockException.class, () -> lanceTableOps.purgeTable(ident));
  }

  /** Verifies the purge guard preserves the original IllegalArgumentException. */
  @Test
  public void testPurgeTablePropagatesNonLanceGuard() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(nonLanceTableEntity(ident, tempDir.resolve("delta-purge").toString()));

    Assertions.assertThrows(IllegalArgumentException.class, () -> lanceTableOps.purgeTable(ident));
    verify(store, never()).delete(any(), any());
  }

  /** Verifies the drop guard preserves the original IllegalArgumentException. */
  @Test
  public void testDropTablePropagatesNonLanceGuard() throws IOException {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(nonLanceTableEntity(ident, tempDir.resolve("delta-drop").toString()));

    Assertions.assertThrows(IllegalArgumentException.class, () -> lanceTableOps.dropTable(ident));
    verify(store, never()).delete(any(), any());
  }

  @Test
  public void testLoadDeclaredTableSchemaFromLocation() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("declared-table").toString();
    TableEntity tableEntity =
        tableEntity(
            ident,
            List.of(),
            Map.of(
                Table.PROPERTY_LOCATION,
                location,
                LANCE_TABLE_DECLARED,
                "true",
                LANCE_STORAGE_OPTIONS_PREFIX + "endpoint",
                "http://endpoint"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    when(idGenerator.nextId()).thenReturn(10L, 11L);
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              return updater.apply(tableEntity);
            });

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(
            new Schema(
                List.of(
                    Field.nullable("id", new ArrowType.Int(32, true)),
                    Field.nullable("name", new ArrowType.Utf8()))));
    when(dataset.version()).thenReturn(8L);
    Mockito.doReturn(dataset)
        .when(lanceTableOps)
        .openDataset(location, Map.of("endpoint", "http://endpoint"));

    Table loadedTable =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    Assertions.assertEquals(2, loadedTable.columns().length);
    Assertions.assertEquals("id", loadedTable.columns()[0].name());
    Assertions.assertEquals(Types.IntegerType.get(), loadedTable.columns()[0].dataType());
    Assertions.assertEquals("name", loadedTable.columns()[1].name());
    Assertions.assertEquals(Types.StringType.get(), loadedTable.columns()[1].dataType());
    Assertions.assertEquals("8", loadedTable.properties().get(LANCE_TABLE_VERSION));
    Assertions.assertFalse(loadedTable.properties().containsKey(LANCE_TABLE_DECLARED));
  }

  /**
   * Reproduces the concurrent repair-on-load race seen in {@code LanceSparkRESTServiceIT}. When two
   * loads repair the same table at once, the optimistic-locked {@code store.update} of the slower
   * one matches zero rows and the store surfaces an {@link OptimisticLockException}. Before the CAS
   * retry, {@code repairTableMetadata} rethrew it as a fatal error (HTTP 500) instead of tolerating
   * the concurrent update. This test asserts that the lost race is benign and load returns a usable
   * table.
   */
  @Test
  public void testLoadTableSurvivesConcurrentRepairVersionRace() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("concurrent-repair-table").toString();
    TableEntity tableEntity =
        tableEntity(
            ident,
            List.of(),
            Map.of(
                Table.PROPERTY_LOCATION,
                location,
                LANCE_TABLE_DECLARED,
                "true",
                LANCE_STORAGE_OPTIONS_PREFIX + "endpoint",
                "http://endpoint"));
    // The winner of the race already repaired the table to the dataset schema and version.
    TableEntity alreadyRepairedTableEntity =
        tableEntity(
            ident,
            List.of(
                ColumnEntity.builder()
                    .withId(11L)
                    .withName("id")
                    .withDataType(Types.IntegerType.get())
                    .withPosition(0)
                    .withAuditInfo(AuditInfo.EMPTY)
                    .build(),
                ColumnEntity.builder()
                    .withId(12L)
                    .withName("name")
                    .withDataType(Types.StringType.get())
                    .withPosition(1)
                    .withAuditInfo(AuditInfo.EMPTY)
                    .build()),
            Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "8"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    when(idGenerator.nextId()).thenReturn(10L, 11L);

    // First repair attempt loses the optimistic-lock CAS (a concurrent load already bumped the
    // version). The retry re-reads the winner's already-repaired entity, against which the
    // idempotent updater succeeds.
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenThrow(new OptimisticLockException("mock conflict"))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              return updater.apply(alreadyRepairedTableEntity);
            });

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(
            new Schema(
                List.of(
                    Field.nullable("id", new ArrowType.Int(32, true)),
                    Field.nullable("name", new ArrowType.Utf8()))));
    when(dataset.version()).thenReturn(8L);
    Mockito.doReturn(dataset)
        .when(lanceTableOps)
        .openDataset(location, Map.of("endpoint", "http://endpoint"));

    // A lost repair race must not fail the load: the bounded CAS retry recovers and returns the
    // repaired table instead of surfacing the first conflict as RuntimeException("Failed to repair
    // table").
    Table loadedTable =
        Assertions.assertDoesNotThrow(
            () ->
                PrincipalUtils.doAs(
                    new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident)));
    Assertions.assertEquals(2, loadedTable.columns().length);
    Assertions.assertEquals("id", loadedTable.columns()[0].name());
    Assertions.assertEquals("name", loadedTable.columns()[1].name());
  }

  @Test
  public void testRepairStopsAfterBoundedOptimisticLockRetries() throws Exception {
    NameIdentifier ident = prepareDeclaredTableForRepair("repair-conflict-exhausted");
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenThrow(new OptimisticLockException("mock conflict"));
    // Remove the real sleep so this test checks the retry bound without becoming timing-sensitive.
    Mockito.doNothing().when(lanceTableOps).backoffBeforeRetry(any());

    OptimisticLockException failure =
        Assertions.assertThrows(
            OptimisticLockException.class,
            () ->
                PrincipalUtils.doAs(
                    new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident)));
    Assertions.assertInstanceOf(OptimisticLockException.class, failure.getCause());
    verify(store, Mockito.times(5))
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  /** Lock timeouts must not consume the CAS retry budget on either metadata-repair path. */
  @ParameterizedTest
  @CsvSource({
    "true, 1205, 40001",
    "true, 50200, HYT00",
    "true, 0, 55P03",
    "false, 1205, 40001",
    "false, 50200, HYT00",
    "false, 0, 55P03"
  })
  public void testLoadDoesNotRetryLockWaitTimeout(
      boolean nonEmptyDataset, int vendorCode, String sqlState) throws Exception {
    NameIdentifier ident;
    if (nonEmptyDataset) {
      ident = prepareDeclaredTableForRepair("repair-lock-timeout");
    } else {
      ident = NameIdentifier.of("schema", "table");
      String location = tempDir.resolve("empty-lock-timeout").toString();
      TableEntity entity = tableEntity(ident, List.of(), Map.of(Table.PROPERTY_LOCATION, location));
      when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
          .thenReturn(entity);
      Dataset dataset = mock(Dataset.class);
      when(dataset.getSchema()).thenReturn(new Schema(List.of()));
      when(dataset.version()).thenReturn(3L);
      Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());
    }
    RuntimeException driverFailure =
        new RuntimeException(new SQLException("lock wait timeout", sqlState, vendorCode));
    RuntimeException conflict =
        ExceptionUtils.lockWaitTimeoutAsConflict(driverFailure, Entity.EntityType.TABLE, ident);
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenThrow(conflict);

    OptimisticLockException failure =
        Assertions.assertThrows(
            OptimisticLockException.class,
            () ->
                PrincipalUtils.doAs(
                    new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident)));
    Assertions.assertSame(conflict, failure);
    Assertions.assertSame(driverFailure, failure.getCause());
    verify(store).update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
    verify(lanceTableOps, never()).backoffBeforeRetry(any());
  }

  @Test
  public void testRepairDoesNotRetryOrdinaryIoFailure() throws Exception {
    NameIdentifier ident = prepareDeclaredTableForRepair("repair-io-failure");
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenThrow(new IOException("database unavailable"));

    RuntimeException failure =
        Assertions.assertThrows(
            RuntimeException.class,
            () ->
                PrincipalUtils.doAs(
                    new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident)));
    Assertions.assertInstanceOf(IOException.class, failure.getCause());
    verify(store, Mockito.times(1))
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  @Test
  public void testRepairBackoffPreservesThreadInterrupt() {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    Thread.currentThread().interrupt();
    try {
      IOException failure =
          Assertions.assertThrows(IOException.class, () -> lanceTableOps.backoffBeforeRetry(ident));

      Assertions.assertInstanceOf(InterruptedException.class, failure.getCause());
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      // JUnit reuses worker threads, so do not leak this test's interrupt flag into another test.
      Thread.interrupted();
    }
  }

  @Test
  public void testLoadTableWithStoredColumnsDoesNotReadLocation() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("normal-table").toString();
    TableEntity tableEntity =
        tableEntity(
            ident,
            List.of(
                ColumnEntity.builder()
                    .withId(10L)
                    .withName("id")
                    .withDataType(Types.IntegerType.get())
                    .withPosition(0)
                    .withAuditInfo(AuditInfo.EMPTY)
                    .build()),
            Map.of(Table.PROPERTY_LOCATION, location));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);

    Table loadedTable = lanceTableOps.loadTable(ident);

    Assertions.assertEquals(1, loadedTable.columns().length);
    Assertions.assertEquals("id", loadedTable.columns()[0].name());
    verify(lanceTableOps, never()).openDataset(anyString(), any());
  }

  @Test
  public void testVersionCheckRefreshesSchemaFromLocation() throws Exception {
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "version-check"));
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("version-check-table").toString();
    TableEntity tableEntity =
        tableEntity(
            ident,
            List.of(
                ColumnEntity.builder()
                    .withId(10L)
                    .withName("old_col")
                    .withDataType(Types.StringType.get())
                    .withPosition(0)
                    .withAuditInfo(AuditInfo.EMPTY)
                    .build()),
            Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "8"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    when(idGenerator.nextId()).thenReturn(11L, 12L);
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              return updater.apply(tableEntity);
            });

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(
            new Schema(
                List.of(
                    Field.nullable("id", new ArrowType.Int(32, true)),
                    Field.nullable("name", new ArrowType.Utf8()))));
    when(dataset.version()).thenReturn(9L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loadedTable =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    Assertions.assertEquals(2, loadedTable.columns().length);
    Assertions.assertEquals("id", loadedTable.columns()[0].name());
    Assertions.assertEquals("name", loadedTable.columns()[1].name());
    Assertions.assertEquals("9", loadedTable.properties().get(LANCE_TABLE_VERSION));
  }

  @Test
  public void testVersionCheckRefreshKeepsExistingColumnIdsAndComments() throws Exception {
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "version-check"));
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("version-check-keep-ids").toString();
    AuditInfo columnAudit =
        AuditInfo.builder().withCreator("column_creator").withCreateTime(Instant.EPOCH).build();
    TableEntity tableEntity =
        tableEntity(
            ident,
            List.of(
                ColumnEntity.builder()
                    .withId(10L)
                    .withName("id")
                    .withComment("the id")
                    .withDataType(Types.IntegerType.get())
                    .withPosition(0)
                    .withAuditInfo(columnAudit)
                    .build(),
                ColumnEntity.builder()
                    .withId(11L)
                    .withName("dropped")
                    .withDataType(Types.StringType.get())
                    .withPosition(1)
                    .withAuditInfo(columnAudit)
                    .build()),
            Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "8"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    when(idGenerator.nextId()).thenReturn(12L);
    AtomicReference<TableEntity> updated = new AtomicReference<>();
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              updated.set(updater.apply(tableEntity));
              return updated.get();
            });

    // The dataset moved to a new version: "id" is still there, "dropped" is gone and "name" is new.
    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(
            new Schema(
                List.of(
                    Field.nullable("name", new ArrowType.Utf8()),
                    Field.nullable("id", new ArrowType.Int(32, true)))));
    when(dataset.version()).thenReturn(9L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loadedTable =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    Assertions.assertEquals("9", loadedTable.properties().get(LANCE_TABLE_VERSION));
    List<ColumnEntity> columns = updated.get().columns();
    Assertions.assertEquals(2, columns.size());

    ColumnEntity name = columns.get(0);
    Assertions.assertEquals("name", name.name());
    Assertions.assertEquals(12L, name.id());
    Assertions.assertEquals(0, name.position());

    ColumnEntity id = columns.get(1);
    Assertions.assertEquals("id", id.name());
    Assertions.assertEquals(10L, id.id());
    Assertions.assertEquals(1, id.position());
    Assertions.assertEquals("the id", id.comment());
    Assertions.assertEquals(columnAudit, id.auditInfo());
    Assertions.assertEquals("the id", loadedTable.columns()[1].comment());
  }

  @Test
  public void testVersionCheckSkipsRefreshWhenVersionIsCurrent() throws Exception {
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "version-check"));
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("current-version-table").toString();
    TableEntity tableEntity =
        tableEntity(
            ident,
            List.of(
                ColumnEntity.builder()
                    .withId(10L)
                    .withName("id")
                    .withDataType(Types.IntegerType.get())
                    .withPosition(0)
                    .withAuditInfo(AuditInfo.EMPTY)
                    .build()),
            Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "9"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);

    Dataset dataset = mock(Dataset.class);
    when(dataset.version()).thenReturn(9L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loadedTable = lanceTableOps.loadTable(ident);

    Assertions.assertEquals(1, loadedTable.columns().length);
    Assertions.assertEquals("id", loadedTable.columns()[0].name());
    verify(dataset, never()).getSchema();
    verify(store, never())
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  @Test
  public void testVersionCheckRefreshIsIdempotentWhenCurrentEntityWasAlreadyRepaired()
      throws Exception {
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "version-check"));
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("concurrent-version-check-table").toString();
    TableEntity staleTableEntity =
        tableEntity(
            ident,
            List.of(
                ColumnEntity.builder()
                    .withId(10L)
                    .withName("old_col")
                    .withDataType(Types.StringType.get())
                    .withPosition(0)
                    .withAuditInfo(AuditInfo.EMPTY)
                    .build()),
            Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "8"));
    TableEntity alreadyRepairedTableEntity =
        tableEntity(
            ident,
            List.of(
                ColumnEntity.builder()
                    .withId(11L)
                    .withName("id")
                    .withDataType(Types.IntegerType.get())
                    .withPosition(0)
                    .withAuditInfo(AuditInfo.EMPTY)
                    .build(),
                ColumnEntity.builder()
                    .withId(12L)
                    .withName("name")
                    .withDataType(Types.StringType.get())
                    .withPosition(1)
                    .withAuditInfo(AuditInfo.EMPTY)
                    .build()),
            Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "9"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(staleTableEntity);
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              return updater.apply(alreadyRepairedTableEntity);
            });

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(
            new Schema(
                List.of(
                    Field.nullable("id", new ArrowType.Int(32, true)),
                    Field.nullable("name", new ArrowType.Utf8()))));
    when(dataset.version()).thenReturn(9L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loadedTable =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    Assertions.assertEquals(2, loadedTable.columns().length);
    Assertions.assertEquals("id", loadedTable.columns()[0].name());
    Assertions.assertEquals("name", loadedTable.columns()[1].name());
    Assertions.assertEquals("9", loadedTable.properties().get(LANCE_TABLE_VERSION));
  }

  @Test
  public void testAlterTablePersistsUpdatedLanceVersion() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("alter-table").toString();
    TableEntity tableEntity =
        tableEntity(
            ident,
            List.of(
                ColumnEntity.builder()
                    .withId(10L)
                    .withName("id")
                    .withDataType(Types.IntegerType.get())
                    .withPosition(0)
                    .withAuditInfo(AuditInfo.EMPTY)
                    .build()),
            Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "8"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    AtomicReference<TableEntity> storedTable = new AtomicReference<>();
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              TableEntity updated = updater.apply(tableEntity);
              storedTable.set(updated);
              return updated;
            });

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true)))));
    Version version = mock(Version.class);
    when(dataset.getVersion()).thenReturn(version);
    when(version.getId()).thenReturn(9L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table alteredTable =
        PrincipalUtils.doAs(
            new UserPrincipal("tester"),
            () ->
                lanceTableOps.alterTable(
                    ident, TableChange.deleteColumn(new String[] {"id"}, false)));

    Assertions.assertEquals("9", alteredTable.properties().get(LANCE_TABLE_VERSION));
    Assertions.assertEquals("9", storedTable.get().properties().get(LANCE_TABLE_VERSION));
  }

  @ParameterizedTest(name = "recordedVersion={0}")
  @ValueSource(booleans = {false, true})
  public void testAlterTableHydratesRegisteredSchemaBeforeRecordingVersion(boolean recordedVersion)
      throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("alter-registered-table-" + recordedVersion).toString();
    Map<String, String> properties =
        recordedVersion
            ? Map.of(
                Table.PROPERTY_LOCATION,
                location,
                LANCE_TABLE_REGISTER,
                Boolean.TRUE.toString(),
                LANCE_TABLE_VERSION,
                "2")
            : Map.of(
                Table.PROPERTY_LOCATION, location, LANCE_TABLE_REGISTER, Boolean.TRUE.toString());
    AtomicReference<TableEntity> storedTable =
        new AtomicReference<>(tableEntity(ident, List.of(), properties));
    stubMutableTable(ident, storedTable);
    when(idGenerator.nextId()).thenReturn(10L);

    Dataset schemaDataset = mock(Dataset.class);
    when(schemaDataset.version()).thenReturn(3L);
    when(schemaDataset.getSchema())
        .thenReturn(new Schema(List.of(Field.nullable("embedding", new ArrowType.Utf8()))));
    Dataset alterDataset = mock(Dataset.class);
    Version alteredVersion = mock(Version.class);
    when(alterDataset.getVersion()).thenReturn(alteredVersion);
    when(alteredVersion.getId()).thenReturn(4L);
    Mockito.doReturn(schemaDataset, alterDataset)
        .when(lanceTableOps)
        .openDataset(location, Map.of());

    Table alteredTable =
        PrincipalUtils.doAs(
            new UserPrincipal("tester"),
            () ->
                lanceTableOps.alterTable(
                    ident,
                    TableChange.addIndex(
                        Index.IndexType.SCALAR, "embedding_idx", new String[][] {{"embedding"}})));

    Assertions.assertEquals(1, alteredTable.columns().length);
    Assertions.assertEquals("embedding", alteredTable.columns()[0].name());
    Assertions.assertEquals("4", alteredTable.properties().get(LANCE_TABLE_VERSION));
    Assertions.assertEquals(1, alteredTable.index().length);
    Assertions.assertEquals("embedding_idx", alteredTable.index()[0].name());
    Assertions.assertEquals(1, storedTable.get().columns().size());
    Assertions.assertEquals("4", storedTable.get().properties().get(LANCE_TABLE_VERSION));

    InOrder inOrder = Mockito.inOrder(schemaDataset, alterDataset);
    inOrder.verify(schemaDataset).getSchema();
    inOrder.verify(alterDataset).createIndex(any(IndexOptions.class));
    inOrder.verify(alterDataset).getVersion();
    verify(store, Mockito.times(2))
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  @Test
  public void testAlterTableStopsWhenRegisteredSchemaCannotBeHydrated() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("unavailable-registered-table").toString();
    AtomicReference<TableEntity> storedTable =
        new AtomicReference<>(
            tableEntity(
                ident,
                List.of(),
                Map.of(
                    Table.PROPERTY_LOCATION,
                    location,
                    LANCE_TABLE_REGISTER,
                    Boolean.TRUE.toString(),
                    LANCE_TABLE_VERSION,
                    "3")));
    stubMutableTable(ident, storedTable);

    Dataset alterDataset = mock(Dataset.class);
    Version alteredVersion = mock(Version.class);
    when(alterDataset.getVersion()).thenReturn(alteredVersion);
    when(alteredVersion.getId()).thenReturn(4L);
    Mockito.doThrow(new RuntimeException("storage unavailable"))
        .doReturn(alterDataset)
        .when(lanceTableOps)
        .openDataset(location, Map.of());

    IllegalStateException failure =
        Assertions.assertThrows(
            IllegalStateException.class,
            () ->
                lanceTableOps.alterTable(
                    ident,
                    TableChange.addIndex(
                        Index.IndexType.SCALAR, "embedding_idx", new String[][] {{"embedding"}})));

    Assertions.assertTrue(failure.getMessage().contains("schema"));
    Assertions.assertEquals("storage unavailable", failure.getCause().getMessage());
    Assertions.assertTrue(storedTable.get().columns().isEmpty());
    Assertions.assertEquals("3", storedTable.get().properties().get(LANCE_TABLE_VERSION));
    verify(lanceTableOps).openDataset(location, Map.of());
    verify(alterDataset, never()).createIndex(any(IndexOptions.class));
    verify(store, never())
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  @Test
  public void testAddColumnRejectsUnsupportedOptions() {
    Table table = mock(Table.class);
    when(table.properties()).thenReturn(Map.of(Table.PROPERTY_LOCATION, "location"));
    Dataset dataset = mock(Dataset.class);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset("location", Map.of());

    List<TableChange> unsupportedChanges =
        List.of(
            TableChange.addColumn(new String[] {"parent", "nested"}, Types.StringType.get()),
            TableChange.addColumn(new String[] {"required"}, Types.StringType.get(), false),
            TableChange.addColumn(
                new String[] {"first"}, Types.StringType.get(), TableChange.ColumnPosition.first()),
            TableChange.addColumn(
                new String[] {"sequence"}, Types.LongType.get(), null, null, true, true),
            TableChange.addColumn(
                new String[] {"with_default"},
                Types.IntegerType.get(),
                Literals.integerLiteral(1)));

    for (TableChange change : unsupportedChanges) {
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> lanceTableOps.handleLanceTableChange(table, new TableChange[] {change}));
    }
    verify(dataset, never()).addColumns(anyList());
  }

  @Test
  public void testHandleLanceTableChangeValidatesBeforeChangingDataset() {
    Table table = mock(Table.class);
    when(table.properties()).thenReturn(Map.of(Table.PROPERTY_LOCATION, "location"));
    Dataset dataset = mock(Dataset.class);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset("location", Map.of());

    // Each request starts with a valid change, which must not reach the dataset when a later
    // change in the same request is rejected.
    List<TableChange> rejectedChanges =
        List.of(
            TableChange.renameColumn(new String[] {"parent", "nested"}, "renamed"),
            TableChange.deleteColumn(new String[] {"parent", "nested"}, false),
            TableChange.addColumn(new String[] {"required"}, Types.StringType.get(), false),
            TableChange.updateColumnComment(new String[] {"col1"}, "comment"));
    for (TableChange rejected : rejectedChanges) {
      Assertions.assertThrows(
          RuntimeException.class,
          () ->
              lanceTableOps.handleLanceTableChange(
                  table,
                  new TableChange[] {
                    TableChange.deleteColumn(new String[] {"col1"}, false), rejected
                  }));
    }
    verify(lanceTableOps, never()).openDataset("location", Map.of());
    verify(dataset, never()).dropColumns(anyList());
    verify(dataset, never()).alterColumns(anyList());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "rename",
        "addThenRename",
        "renameThenRename",
        "addThenDeleteMissing",
        "deleteTwice",
        "deleteMissingDefault"
      })
  void testInvalidColumnNamesRejectWholeRequest(String path) throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "conflict");
    String location = tempDir.resolve("conflict").toString();
    Column[] columns = {
      Column.of("id", Types.LongType.get()), Column.of("name", Types.StringType.get())
    };
    long version;
    try (Dataset dataset = lanceTableOps.createDataset(location, columns, Map.of())) {
      version = dataset.getVersion().getId();
    }
    List<ColumnEntity> storedColumns = new ArrayList<>();
    for (int i = 0; i < columns.length; i++) {
      storedColumns.add(
          ColumnEntity.builder()
              .withId(10L + i)
              .withName(columns[i].name())
              .withDataType(columns[i].dataType())
              .withPosition(i)
              .withNullable(true)
              .withAuditInfo(AuditInfo.EMPTY)
              .build());
    }
    TableEntity entity =
        tableEntity(
            ident,
            storedColumns,
            Map.of(
                Table.PROPERTY_TABLE_FORMAT,
                "lance",
                Table.PROPERTY_LOCATION,
                location,
                LANCE_TABLE_VERSION,
                String.valueOf(version)));
    when(store.get(ident, Entity.EntityType.TABLE, TableEntity.class)).thenReturn(entity);
    TableChange rename = TableChange.renameColumn(new String[] {"id"}, "name");
    TableChange[] changes =
        switch (path) {
          case "addThenRename" ->
              new TableChange[] {
                TableChange.addColumn(new String[] {"extra"}, Types.StringType.get()), rename
              };
          case "renameThenRename" ->
              new TableChange[] {
                TableChange.renameColumn(new String[] {"id"}, "extra"),
                TableChange.renameColumn(new String[] {"extra"}, "name")
              };
          case "addThenDeleteMissing" ->
              new TableChange[] {
                TableChange.addColumn(new String[] {"extra"}, Types.StringType.get()),
                TableChange.deleteColumn(new String[] {"missing"}, false)
              };
          case "deleteTwice" ->
              new TableChange[] {
                TableChange.deleteColumn(new String[] {"id"}, false),
                TableChange.deleteColumn(new String[] {"id"}, false)
              };
          case "deleteMissingDefault" ->
              new TableChange[] {TableChange.deleteColumn(new String[] {"missing"}, null)};
          default -> new TableChange[] {rename};
        };
    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> lanceTableOps.alterTable(ident, changes));
    String invalidName =
        switch (path) {
          case "addThenDeleteMissing", "deleteMissingDefault" -> "missing";
          case "deleteTwice" -> "id";
          default -> "name";
        };
    Assertions.assertTrue(error.getMessage().contains(invalidName));
    verify(store, never())
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
    try (Dataset dataset = lanceTableOps.openDataset(location)) {
      Assertions.assertEquals(version, dataset.getVersion().getId());
      Assertions.assertEquals(
          List.of("id", "name"),
          dataset.getSchema().getFields().stream()
              .map(Field::getName)
              .collect(Collectors.toList()));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testColumnNamesCanBeReusedAfterEarlierChanges(boolean drop) {
    String location = tempDir.resolve("reuse").toString();
    Column[] columns = {
      Column.of("id", Types.LongType.get()), Column.of("name", Types.StringType.get())
    };
    try (Dataset ignored = lanceTableOps.createDataset(location, columns, Map.of())) {
      // Use real Lance mutations to verify that preflight follows the request order.
    }
    Table table = mock(Table.class);
    when(table.properties()).thenReturn(Map.of(Table.PROPERTY_LOCATION, location));
    TableChange[] changes =
        drop
            ? new TableChange[] {
              TableChange.deleteColumn(new String[] {"name"}, false),
              TableChange.renameColumn(new String[] {"id"}, "name")
            }
            : new TableChange[] {
              TableChange.renameColumn(new String[] {"id"}, "new"),
              TableChange.renameColumn(new String[] {"name"}, "id")
            };
    lanceTableOps.handleLanceTableChange(table, changes);
    try (Dataset dataset = lanceTableOps.openDataset(location)) {
      Assertions.assertEquals(
          drop ? List.of("name") : List.of("new", "id"),
          dataset.getSchema().getFields().stream()
              .map(Field::getName)
              .collect(Collectors.toList()));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"alone", "twice", "thenAdd", "addThenDrop"})
  void testOptionalDeletesRespectRequestOrder(String path) {
    String location = tempDir.resolve("optional-delete").toString();
    Column[] columns = {
      Column.of("id", Types.LongType.get()), Column.of("name", Types.StringType.get())
    };
    long version;
    try (Dataset dataset = lanceTableOps.createDataset(location, columns, Map.of())) {
      version = dataset.getVersion().getId();
    }
    Table table = mock(Table.class);
    when(table.properties()).thenReturn(Map.of(Table.PROPERTY_LOCATION, location));
    TableChange[] changes =
        switch (path) {
          case "twice" ->
              new TableChange[] {
                TableChange.deleteColumn(new String[] {"name"}, false),
                TableChange.deleteColumn(new String[] {"name"}, true)
              };
          case "thenAdd" ->
              new TableChange[] {
                TableChange.deleteColumn(new String[] {"extra"}, true),
                TableChange.addColumn(new String[] {"extra"}, Types.StringType.get())
              };
          case "addThenDrop" ->
              new TableChange[] {
                TableChange.addColumn(new String[] {"extra"}, Types.StringType.get()),
                TableChange.deleteColumn(new String[] {"extra"}, true)
              };
          default -> new TableChange[] {TableChange.deleteColumn(new String[] {"missing"}, true)};
        };
    long result = lanceTableOps.handleLanceTableChange(table, changes);
    if (path.equals("alone")) {
      Assertions.assertEquals(version, result);
    } else {
      Assertions.assertTrue(result > version);
    }
    try (Dataset dataset = lanceTableOps.openDataset(location)) {
      List<String> expected =
          switch (path) {
            case "twice" -> List.of("id");
            case "thenAdd" -> List.of("id", "name", "extra");
            default -> List.of("id", "name");
          };
      Assertions.assertEquals(
          expected,
          dataset.getSchema().getFields().stream()
              .map(Field::getName)
              .collect(Collectors.toList()));
    }
  }

  @Test
  public void testHandleLanceTableChangeRespectsOrder() {
    Table table = mock(Table.class);
    when(table.properties()).thenReturn(Map.of(Table.PROPERTY_LOCATION, "location"));

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(
            new Schema(
                List.of(
                    Field.nullable("old", new ArrowType.Utf8()),
                    Field.nullable("col1", new ArrowType.Utf8()))));
    Version version = mock(Version.class);
    when(dataset.getVersion()).thenReturn(version);
    when(version.getId()).thenReturn(7L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset("location", Map.of());

    TableChange[] changes =
        new TableChange[] {
          TableChange.addColumn(new String[] {"added"}, Types.StringType.get()),
          TableChange.renameColumn(new String[] {"old"}, "renamed"),
          TableChange.addIndex(Index.IndexType.SCALAR, "idx_renamed", new String[][] {{"renamed"}}),
          TableChange.deleteColumn(new String[] {"renamed"}, false)
        };

    long returnedVersion = lanceTableOps.handleLanceTableChange(table, changes);
    Assertions.assertEquals(7L, returnedVersion);

    InOrder inOrder = Mockito.inOrder(dataset);
    inOrder.verify(dataset).addColumns(List.of(Field.nullable("added", new ArrowType.Utf8())));
    inOrder.verify(dataset).alterColumns(anyList());
    inOrder.verify(dataset).createIndex(any(IndexOptions.class));
    inOrder.verify(dataset).dropColumns(anyList());
    inOrder.verify(dataset).getVersion();
  }

  @Test
  public void testHandleLanceTableChangeUsesCatalogStorageOptions() {
    lanceTableOps.setCatalogProperties(
        Map.of(
            LANCE_STORAGE_OPTIONS_PREFIX + "endpoint", "http://catalog-endpoint",
            LANCE_STORAGE_OPTIONS_PREFIX + "secret_access_key", "catalog-secret"));

    Table table = mock(Table.class);
    when(table.properties())
        .thenReturn(
            Map.of(
                Table.PROPERTY_LOCATION,
                "location",
                LANCE_STORAGE_OPTIONS_PREFIX + "access_key_id",
                "table-key"));

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(
            new Schema(
                List.of(
                    Field.nullable("old", new ArrowType.Utf8()),
                    Field.nullable("col1", new ArrowType.Utf8()))));
    Version version = mock(Version.class);
    when(dataset.getVersion()).thenReturn(version);
    when(version.getId()).thenReturn(9L);
    Mockito.doReturn(dataset)
        .when(lanceTableOps)
        .openDataset(
            "location",
            Map.of(
                "endpoint",
                "http://catalog-endpoint",
                "secret_access_key",
                "catalog-secret",
                "access_key_id",
                "table-key"));

    TableChange[] changes =
        new TableChange[] {TableChange.deleteColumn(new String[] {"col1"}, false)};
    long returnedVersion = lanceTableOps.handleLanceTableChange(table, changes);

    Assertions.assertEquals(9L, returnedVersion);
    Mockito.verify(dataset).dropColumns(anyList());
    Mockito.verify(dataset).getVersion();
  }

  @ParameterizedTest
  @CsvSource({"lance.blob, 2.2", "lance.blob.legacy, 2.1"})
  public void testCreateDatasetWithBlobColumnRoundTrips(String blobType, String fileFormatVersion) {
    String location = tempDir.resolve("blob-" + fileFormatVersion).toString();
    Column[] columns =
        new Column[] {
          Column.of("id", Types.IntegerType.get()),
          Column.of("image", Types.ExternalType.of(blobType))
        };

    try (Dataset dataset = lanceTableOps.createDataset(location, columns, Map.of())) {
      Assertions.assertEquals(fileFormatVersion, dataset.getLanceFileFormatVersion());
    }
    try (Dataset dataset = lanceTableOps.openDataset(location, Map.of())) {
      Assertions.assertEquals(
          Types.ExternalType.of(blobType),
          LanceDataTypeConverter.CONVERTER.toGravitino(dataset.getSchema().findField("image")));
    }
  }

  @Test
  public void testCreateDatasetRejectsMixedBlobColumns() {
    Column[] columns =
        new Column[] {
          Column.of("image", Types.ExternalType.of("lance.blob")),
          Column.of("legacy_image", Types.ExternalType.of("lance.blob.legacy"))
        };

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            lanceTableOps.createDataset(
                tempDir.resolve("mixed-blob").toString(), columns, Map.of()));
  }

  @Test
  public void testAddBlobV2ColumnRejectedOnLegacyFileFormatVersion() {
    // The dataset's file format version is pinned to 2.1 through its legacy blob column rather
    // than relying on Lance's default, which has changed across lance-core releases (it is 2.2 as
    // of 12.0.0). What is under test is the version check, not Lance's choice of default.
    String location = tempDir.resolve("add-blob-legacy-dataset").toString();
    try (Dataset dataset =
        lanceTableOps.createDataset(
            location,
            new Column[] {
              Column.of("id", Types.IntegerType.get()),
              Column.of("legacy_image", Types.ExternalType.of("lance.blob.legacy"))
            },
            Map.of())) {
      Assertions.assertEquals("2.1", dataset.getLanceFileFormatVersion());
    }
    Table table = mock(Table.class);
    when(table.properties()).thenReturn(Map.of(Table.PROPERTY_LOCATION, location));

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                lanceTableOps.handleLanceTableChange(
                    table,
                    new TableChange[] {
                      TableChange.addColumn(
                          new String[] {"image"}, Types.ExternalType.of("lance.blob"))
                    }));
    // Both rejection messages mention 2.2, so assert the clause that tells them apart.
    Assertions.assertTrue(
        exception.getMessage().contains("requires Lance file format version 2.2 or later"),
        exception.getMessage());
    Assertions.assertTrue(
        exception.getMessage().contains("the dataset uses 2.1"), exception.getMessage());
  }

  @Test
  public void testAddLegacyBlobColumnRejectedOnBlobV2FileFormatVersion() {
    // Mirror case: a 2.2 dataset rejects the legacy blob encoding. A table created without blob
    // columns also lands on 2.2 with lance-core 12.0.0, so this is the path such a table takes.
    String location = tempDir.resolve("add-blob-v2-dataset").toString();
    try (Dataset dataset =
        lanceTableOps.createDataset(
            location,
            new Column[] {
              Column.of("id", Types.IntegerType.get()),
              Column.of("image", Types.ExternalType.of("lance.blob"))
            },
            Map.of())) {
      Assertions.assertEquals("2.2", dataset.getLanceFileFormatVersion());
    }
    Table table = mock(Table.class);
    when(table.properties()).thenReturn(Map.of(Table.PROPERTY_LOCATION, location));

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                lanceTableOps.handleLanceTableChange(
                    table,
                    new TableChange[] {
                      TableChange.addColumn(
                          new String[] {"legacy_image"}, Types.ExternalType.of("lance.blob.legacy"))
                    }));
    // Mirror assertion: this message mentions 2.2 twice, so match the distinguishing clause.
    Assertions.assertTrue(
        exception
            .getMessage()
            .contains("is not supported by Lance file format version 2.2 or later"),
        exception.getMessage());
  }

  @Test
  public void testAddBlobV2ColumnSucceedsOnDefaultFileFormatVersion() {
    // Unlike the two tests above, this one deliberately depends on Lance's default: the default is
    // what decides whether a table created without blob columns later accepts lance.blob, and
    // docs/lakehouse-generic-lance-table.md states that behaviour as user-facing. The version
    // assertion is therefore a canary - if a lance-core upgrade moves the default below 2.2 this
    // fails, and the documented behaviour has to be revisited rather than quietly flipped.
    String location = tempDir.resolve("add-blob-default").toString();
    try (Dataset dataset =
        lanceTableOps.createDataset(
            location, new Column[] {Column.of("id", Types.IntegerType.get())}, Map.of())) {
      Assertions.assertEquals("2.2", dataset.getLanceFileFormatVersion());
    }
    Table table = mock(Table.class);
    when(table.properties()).thenReturn(Map.of(Table.PROPERTY_LOCATION, location));

    lanceTableOps.handleLanceTableChange(
        table,
        new TableChange[] {
          TableChange.addColumn(new String[] {"image"}, Types.ExternalType.of("lance.blob"))
        });
    try (Dataset dataset = lanceTableOps.openDataset(location, Map.of())) {
      Assertions.assertEquals(
          Types.ExternalType.of("lance.blob"),
          LanceDataTypeConverter.CONVERTER.toGravitino(dataset.getSchema().findField("image")));
    }
  }

  @Test
  public void testVersionCheckSkipsSchemaReadForEmptySchemaWhenVersionUnchanged() throws Exception {
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "version-check"));
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("empty-version-check").toString();
    // Table has empty columns but a known stored version (confirmed-empty state)
    TableEntity tableEntity =
        tableEntity(
            ident, List.of(), Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "5"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);

    Dataset dataset = mock(Dataset.class);
    when(dataset.version()).thenReturn(5L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loaded = lanceTableOps.loadTable(ident);

    Assertions.assertEquals(0, loaded.columns().length);
    // version unchanged — schema read must be skipped even though columns are empty
    verify(dataset, never()).getSchema();
    verify(store, never())
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  @Test
  public void testEmptyDatasetRecordsVersionOnFirstLoad() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("empty-dataset-first").toString();
    TableEntity tableEntity =
        tableEntity(ident, List.of(), Map.of(Table.PROPERTY_LOCATION, location));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              return updater.apply(tableEntity);
            });

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema()).thenReturn(new Schema(List.of()));
    when(dataset.version()).thenReturn(3L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loaded =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    Assertions.assertEquals(0, loaded.columns().length);
    Assertions.assertEquals("3", loaded.properties().get(LANCE_TABLE_VERSION));
    verify(store).update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  @Test
  public void testEmptyDatasetSkipsOpenWhenVersionAlreadyRecorded() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("empty-dataset-second").toString();
    // Simulate the table after first-load recorded lance.version=3 but columns still empty
    TableEntity tableEntity =
        tableEntity(
            ident, List.of(), Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "3"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);

    Table loaded = lanceTableOps.loadTable(ident);

    Assertions.assertEquals(0, loaded.columns().length);
    verify(lanceTableOps, never()).openDataset(anyString(), any());
    verify(store, never())
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  // ---------------------------------------------------------------------------
  //  VERSION_CHECK: dataset becomes empty while stored columns are non-empty
  // ---------------------------------------------------------------------------

  @Test
  public void testVersionCheckClearsStaleColumnsWhenDatasetBecomesEmpty() throws Exception {
    // Regression test for: VERSION_CHECK + stored columns non-empty + dataset schema becomes empty.
    // recordCheckedEmptyVersion must clear the stale stored columns (not preserve them via
    // current.columns()), otherwise the version sentinel locks in permanently stale metadata.
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "version-check"));
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("stale-columns-empty-dataset").toString();
    TableEntity tableEntity =
        tableEntity(
            ident,
            List.of(
                ColumnEntity.builder()
                    .withId(10L)
                    .withName("id")
                    .withDataType(Types.IntegerType.get())
                    .withPosition(0)
                    .withAuditInfo(AuditInfo.EMPTY)
                    .build(),
                ColumnEntity.builder()
                    .withId(11L)
                    .withName("name")
                    .withDataType(Types.StringType.get())
                    .withPosition(1)
                    .withAuditInfo(AuditInfo.EMPTY)
                    .build()),
            Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "8"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              return updater.apply(tableEntity);
            });

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema()).thenReturn(new Schema(List.of()));
    when(dataset.version()).thenReturn(9L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loaded =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    // Stale columns must be cleared; storing [id, name] here would permanently lock them in.
    Assertions.assertEquals(0, loaded.columns().length);
    // The new dataset version must be persisted so future VERSION_CHECK loads see the match.
    Assertions.assertEquals("9", loaded.properties().get(LANCE_TABLE_VERSION));
  }

  @Test
  public void testVersionCheckStaleColumnsAreNotReturnedOnSubsequentLoad() throws Exception {
    // After the fix: once stale columns are cleared and version=9 is recorded, the next loadTable
    // must early-return with empty columns (not re-open the dataset and not return stale data).
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "version-check"));
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("subsequent-empty-load").toString();
    // Simulate the store state after the first load cleared stale columns.
    TableEntity tableEntity =
        tableEntity(
            ident, List.of(), Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "9"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);

    Dataset dataset = mock(Dataset.class);
    when(dataset.version()).thenReturn(9L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loaded = lanceTableOps.loadTable(ident);

    Assertions.assertEquals(0, loaded.columns().length);
    // Version matched: schema read must be skipped entirely.
    verify(dataset, never()).getSchema();
    verify(store, never())
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  // ---------------------------------------------------------------------------
  //  VERSION_CHECK: empty stored columns
  // ---------------------------------------------------------------------------

  @Test
  public void testVersionCheckFirstLoadEmptyStoredColumnsEmptyDataset() throws Exception {
    // VERSION_CHECK + no stored version + empty stored columns + dataset is also empty.
    // Should open dataset, read schema (empty), and record version without creating any columns.
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "version-check"));
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("vc-empty-first-load").toString();
    TableEntity tableEntity =
        tableEntity(ident, List.of(), Map.of(Table.PROPERTY_LOCATION, location));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              return updater.apply(tableEntity);
            });

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema()).thenReturn(new Schema(List.of()));
    when(dataset.version()).thenReturn(5L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loaded =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    Assertions.assertEquals(0, loaded.columns().length);
    Assertions.assertEquals("5", loaded.properties().get(LANCE_TABLE_VERSION));
    verify(store).update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  @Test
  public void testVersionCheckEmptyStoredColumnsVersionBumpedDatasetStillEmpty() throws Exception {
    // VERSION_CHECK + stored empty columns with version=5 + dataset bumped to version=6 (still
    // empty). Should detect version change, read schema (empty), and update version to 6.
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "version-check"));
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("vc-empty-version-bump").toString();
    TableEntity tableEntity =
        tableEntity(
            ident, List.of(), Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_VERSION, "5"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              return updater.apply(tableEntity);
            });

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema()).thenReturn(new Schema(List.of()));
    when(dataset.version()).thenReturn(6L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loaded =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    Assertions.assertEquals(0, loaded.columns().length);
    Assertions.assertEquals("6", loaded.properties().get(LANCE_TABLE_VERSION));
  }

  // ---------------------------------------------------------------------------
  //  DECLARED_AND_EMPTY: non-declared empty stored columns with real dataset schema
  // ---------------------------------------------------------------------------

  @Test
  public void testDeclaredAndEmptyRepairsNonDeclaredEmptyStoredColumnsFromRealDataset()
      throws Exception {
    // DECLARED_AND_EMPTY + non-declared table + empty stored columns (no version) + dataset has a
    // real schema. loadTable should open the dataset, read the schema, and persist the columns.
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("dae-empty-stored-real-schema").toString();
    TableEntity tableEntity =
        tableEntity(ident, List.of(), Map.of(Table.PROPERTY_LOCATION, location));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    when(idGenerator.nextId()).thenReturn(20L, 21L);
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              return updater.apply(tableEntity);
            });

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(
            new Schema(
                List.of(
                    Field.nullable("col_a", new ArrowType.Int(64, true)),
                    Field.nullable("col_b", new ArrowType.Bool()))));
    when(dataset.version()).thenReturn(7L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loaded =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    Assertions.assertEquals(2, loaded.columns().length);
    Assertions.assertEquals("col_a", loaded.columns()[0].name());
    Assertions.assertEquals("col_b", loaded.columns()[1].name());
    Assertions.assertEquals("7", loaded.properties().get(LANCE_TABLE_VERSION));
  }

  // ---------------------------------------------------------------------------
  //  Edge cases: no location, dataset open failure
  // ---------------------------------------------------------------------------

  @Test
  public void testLoadTableWithNoLocationReturnsStoredMetadata() throws Exception {
    // A table without a PROPERTY_LOCATION must return stored metadata immediately without
    // attempting to open any dataset, even in VERSION_CHECK mode.
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "version-check"));
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    // Declared table with empty columns and no location triggers the schema-refresh branch.
    TableEntity tableEntity = tableEntity(ident, List.of(), Map.of(LANCE_TABLE_DECLARED, "true"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);

    Table loaded = lanceTableOps.loadTable(ident);

    Assertions.assertEquals(0, loaded.columns().length);
    verify(lanceTableOps, never()).openDataset(anyString(), any());
    verify(store, never())
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  @Test
  public void testLoadTableFallsBackToStoredMetadataWhenDatasetOpenFails() throws Exception {
    // If the Lance dataset cannot be opened (e.g. storage not accessible), loadTable must return
    // the stored metadata rather than propagating the exception.
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("broken-dataset").toString();
    TableEntity tableEntity =
        tableEntity(ident, List.of(), Map.of(Table.PROPERTY_LOCATION, location));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    Mockito.doThrow(new RuntimeException("storage unavailable"))
        .when(lanceTableOps)
        .openDataset(eq(location), any());

    Table loaded = lanceTableOps.loadTable(ident);

    Assertions.assertEquals(0, loaded.columns().length);
    verify(store, never())
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  // ---------------------------------------------------------------------------
  //  Declared table: dataset open but no recordCheckedEmptyVersion
  // ---------------------------------------------------------------------------

  @Test
  public void testDeclaredTableWithEmptyDatasetDoesNotRecordVersion() throws Exception {
    // Declared tables use lance.declared=true as the "not yet written" signal. When the dataset is
    // empty, the caller should NOT record the checked version (that would advance the version
    // sentinel while the declared flag is still present). The returned table must stay unchanged.
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("declared-empty-dataset").toString();
    TableEntity tableEntity =
        tableEntity(
            ident,
            List.of(),
            Map.of(Table.PROPERTY_LOCATION, location, LANCE_TABLE_DECLARED, "true"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema()).thenReturn(new Schema(List.of()));
    when(dataset.version()).thenReturn(3L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loaded =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    // lance.declared is still present (no schema written yet), no version recorded.
    Assertions.assertTrue(
        Boolean.parseBoolean(loaded.properties().get(LANCE_TABLE_DECLARED)),
        "lance.declared must still be set");
    Assertions.assertNull(
        loaded.properties().get(LANCE_TABLE_VERSION), "lance.version must not be recorded");
    verify(store, never())
        .update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  // ---------------------------------------------------------------------------
  //  VERSION_CHECK: declared table always refreshes even when version matches
  // ---------------------------------------------------------------------------

  @Test
  public void testVersionCheckDeclaredTableAlwaysRefreshesDespiteVersionMatch() throws Exception {
    // In VERSION_CHECK mode the early-return is gated on !declaredOnly, so declared tables must
    // always open the dataset and repair their schema regardless of the stored lance.version.
    lanceTableOps.setCatalogProperties(Map.of(LANCE_SCHEMA_REFRESH_MODE, "version-check"));
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("vc-declared-version-match").toString();
    // Stored version already matches the dataset version.
    TableEntity tableEntity =
        tableEntity(
            ident,
            List.of(),
            Map.of(
                Table.PROPERTY_LOCATION,
                location,
                LANCE_TABLE_DECLARED,
                "true",
                LANCE_TABLE_VERSION,
                "9"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);
    when(idGenerator.nextId()).thenReturn(30L);
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              return updater.apply(tableEntity);
            });

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true)))));
    when(dataset.version()).thenReturn(9L);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(location, Map.of());

    Table loaded =
        PrincipalUtils.doAs(new UserPrincipal("tester"), () -> lanceTableOps.loadTable(ident));

    // Schema must be read and persisted — declared tables bypass the version early-return.
    Assertions.assertEquals(1, loaded.columns().length);
    Assertions.assertEquals("id", loaded.columns()[0].name());
    Assertions.assertFalse(
        loaded.properties().containsKey(LANCE_TABLE_DECLARED),
        "lance.declared must be removed after schema is written");
    verify(dataset).getSchema();
  }

  // ---------------------------------------------------------------------------
  //  Location validation before storage I/O (issue #13696)
  // ---------------------------------------------------------------------------

  @ParameterizedTest
  @ValueSource(strings = {"Dataset not found", "Invalid dataset location"})
  public void testRegisterRejectsLocationWithoutValidLanceDataset(String reason) throws Exception {
    // Registering a table adopts an existing dataset at the caller-supplied location. A location
    // that does not resolve to a valid Lance dataset must be rejected before any metadata is
    // written, otherwise a later explicit purge could delete the unrelated directory.
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("not-a-dataset").toString();
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_LOCATION, location);
    properties.put(LANCE_TABLE_REGISTER, "true");

    IllegalArgumentException storageFailure = new IllegalArgumentException(reason);
    Mockito.doThrow(storageFailure).when(lanceTableOps).openDataset(eq(location), any());

    IllegalArgumentException failure =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[0],
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));
    Assertions.assertTrue(
        failure.getMessage().contains("Could not validate location"),
        "Error must describe a validation failure, got: " + failure.getMessage());
    Assertions.assertTrue(failure.getMessage().contains(location));
    Assertions.assertTrue(failure.getMessage().contains(ident.toString()));
    Assertions.assertTrue(failure.getMessage().contains("dataset existence and format"));
    Assertions.assertSame(storageFailure, failure.getCause());
    verify(store, never()).put(any(), Mockito.anyBoolean());
  }

  @Test
  public void testRegisterRejectsBlankLocation() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    Map<String, String> properties = Maps.newHashMap();
    properties.put(LANCE_TABLE_REGISTER, "true");

    IllegalArgumentException failure =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[0],
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));
    Assertions.assertTrue(
        failure.getMessage().contains("Table location must be specified"),
        "Blank location must be rejected, got: " + failure.getMessage());
    verify(store, never()).put(any(), Mockito.anyBoolean());
  }

  @Test
  public void testRegisterAcceptsLocationWithValidLanceDataset() throws Exception {
    // A location that opens as a valid Lance dataset passes validation and the table metadata is
    // then written to the entity store.
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve("valid-dataset").toString();
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_LOCATION, location);
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(LANCE_TABLE_REGISTER, "true");
    properties.put(StringIdentifier.ID_KEY, StringIdentifier.fromId(1L).toString());

    Dataset dataset = mock(Dataset.class);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(eq(location), anyMap());

    Table registered =
        PrincipalUtils.doAs(
            new UserPrincipal("tester"),
            () ->
                lanceTableOps.createTable(
                    ident,
                    new Column[0],
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertEquals("table", registered.name());
    verify(lanceTableOps).openDataset(eq(location), anyMap());
    verify(dataset).close();
    verify(store).put(any(), Mockito.anyBoolean());
  }

  /** Invalid replacement registration must preserve both metadata and managed data. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testRegisterOverwriteRejectsInvalidLocationBeforeDroppingExistingTable(boolean external)
      throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "original");
    String oldLocation = tempDir.resolve("original-dataset").toString();
    Column[] columns = {Column.of("id", Types.IntegerType.get())};
    try (Dataset ignored = lanceTableOps.createDataset(oldLocation, columns, Map.of())) {
      // The existing dataset must survive rejection of its proposed replacement.
    }
    TableEntity existing =
        tableEntity(
            ident,
            List.of(),
            Map.of(
                Table.PROPERTY_TABLE_FORMAT,
                "lance",
                Table.PROPERTY_LOCATION,
                oldLocation,
                Table.PROPERTY_EXTERNAL,
                Boolean.toString(external)));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(existing);
    when(store.delete(ident, Entity.EntityType.TABLE)).thenReturn(true);
    String invalidLocation = tempDir.resolve("invalid-replacement").toString();
    Map<String, String> properties =
        Maps.newHashMap(
            Map.of(
                Table.PROPERTY_LOCATION,
                invalidLocation,
                Table.PROPERTY_TABLE_FORMAT,
                "lance",
                LANCE_TABLE_REGISTER,
                "true",
                LANCE_CREATION_MODE,
                "OVERWRITE"));
    IllegalArgumentException invalidDataset = new IllegalArgumentException("not a Lance dataset");
    Mockito.doThrow(invalidDataset).when(lanceTableOps).openDataset(eq(invalidLocation), anyMap());

    IllegalArgumentException failure =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                lanceTableOps.createTable(
                    ident,
                    columns,
                    null,
                    properties,
                    new Transform[0],
                    null,
                    new SortOrder[0],
                    new Index[0]));

    Assertions.assertSame(invalidDataset, failure.getCause());
    verify(store, never()).delete(any(), any());
    verify(store, never()).put(any(), anyBoolean());
    try (Dataset preserved = Dataset.open().uri(oldLocation).build()) {
      Assertions.assertEquals("id", preserved.getSchema().getFields().get(0).getName());
    }
  }

  /** Register-overwrite must not destroy a managed dataset, even when reusing its location. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testRegisterOverwriteRejectsManagedTableWithoutDeletingData(boolean reuseLocation)
      throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "managed");
    String originalLocation = tempDir.resolve("managed-original").toString();
    String replacementLocation =
        reuseLocation ? originalLocation : tempDir.resolve("existing-replacement").toString();
    Column[] columns = {Column.of("id", Types.IntegerType.get())};
    try (Dataset ignored = lanceTableOps.createDataset(originalLocation, columns, Map.of())) {
      // Existing managed data belongs to the old table, not to the registration operation.
    }
    if (!reuseLocation) {
      try (Dataset ignored = lanceTableOps.createDataset(replacementLocation, columns, Map.of())) {
        // Both replacement variants are valid datasets.
      }
    }
    TableEntity existing =
        tableEntity(
            ident,
            List.of(),
            Map.of(
                Table.PROPERTY_TABLE_FORMAT,
                "lance",
                Table.PROPERTY_LOCATION,
                originalLocation,
                Table.PROPERTY_EXTERNAL,
                "false"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(existing);
    when(store.delete(ident, Entity.EntityType.TABLE)).thenReturn(true);
    Map<String, String> properties =
        Maps.newHashMap(
            Map.of(
                Table.PROPERTY_LOCATION,
                replacementLocation,
                Table.PROPERTY_TABLE_FORMAT,
                "lance",
                LANCE_TABLE_REGISTER,
                "true",
                LANCE_CREATION_MODE,
                "OVERWRITE"));

    properties.put(StringIdentifier.ID_KEY, StringIdentifier.fromId(2L).toString());
    IllegalArgumentException failure =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PrincipalUtils.doAs(
                    new UserPrincipal("tester"),
                    () ->
                        lanceTableOps.createTable(
                            ident,
                            columns,
                            null,
                            properties,
                            new Transform[0],
                            null,
                            new SortOrder[0],
                            new Index[0])));

    Assertions.assertTrue(failure.getMessage().contains("Cannot overwrite managed Lance table"));
    verify(store, never()).delete(any(), any());
    verify(store, never()).put(any(), anyBoolean());
    try (Dataset original = Dataset.open().uri(originalLocation).build();
        Dataset replacement = Dataset.open().uri(replacementLocation).build()) {
      Assertions.assertEquals("id", original.getSchema().getFields().get(0).getName());
      Assertions.assertEquals("id", replacement.getSchema().getFields().get(0).getName());
    }
  }

  /** Exercise the real SDK against a plain directory, not just a stubbed open failure. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testRegisterRejectsMissingOrPlainDirectoryWithoutChangingItsContents(boolean missing)
      throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "not_a_dataset");
    Path directory = Files.createDirectory(tempDir.resolve("unrelated-directory"));
    Path marker = Files.writeString(directory.resolve("keep.txt"), "unrelated data");
    Map<String, String> properties =
        Maps.newHashMap(
            Map.of(
                Table.PROPERTY_LOCATION,
                (missing ? directory.resolve("missing") : directory).toString(),
                Table.PROPERTY_TABLE_FORMAT,
                "lance",
                LANCE_TABLE_REGISTER,
                "true"));

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            lanceTableOps.createTable(
                ident,
                new Column[0],
                null,
                properties,
                new Transform[0],
                null,
                new SortOrder[0],
                new Index[0]));

    verify(store, never()).put(any(), anyBoolean());
    verify(store, never()).delete(any(), any());
    Assertions.assertTrue(Files.isDirectory(directory));
    Assertions.assertEquals("unrelated data", Files.readString(marker));
  }

  @ParameterizedTest
  @CsvSource({"CREATE,true", "CREATE,false", "OVERWRITE,true", "OVERWRITE,false"})
  void testRegisterStorageFailureIsNotBadInput(String mode, boolean io) throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    Exception storageFailure =
        io ? new IOException("storage timed out") : new RuntimeException("storage unavailable");
    Mockito.doAnswer(
            invocation -> {
              throw storageFailure;
            })
        .when(lanceTableOps)
        .openDataset(anyString(), anyMap());

    RuntimeException failure =
        Assertions.assertThrows(RuntimeException.class, () -> register(ident, mode));

    Assertions.assertFalse(failure instanceof IllegalArgumentException);
    Assertions.assertSame(storageFailure, failure.getCause());
    Assertions.assertTrue(failure.getMessage().contains(storageFailure.getMessage()));
    Assertions.assertTrue(failure.getMessage().contains(ident.toString()));
    verify(store, never()).put(any(), anyBoolean());
    verify(store, never()).delete(any(), any());
  }

  @Test
  void testRegisterCloseFailureIsNotBadInput() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    Dataset dataset = mock(Dataset.class);
    IllegalArgumentException closeFailure =
        new IllegalArgumentException("allocator cleanup failed");
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(anyString(), anyMap());
    doThrow(closeFailure).when(dataset).close();

    RuntimeException failure =
        Assertions.assertThrows(RuntimeException.class, () -> register(ident, "OVERWRITE"));

    Assertions.assertFalse(failure instanceof IllegalArgumentException);
    Assertions.assertSame(closeFailure, failure.getCause());
    Assertions.assertTrue(failure.getMessage().contains(closeFailure.getMessage()));
    verify(store, never()).put(any(), anyBoolean());
    verify(store, never()).delete(any(), any());
  }

  @Test
  void testRegisterCreateChecksExistingNameBeforeAccessingDataset() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    when(store.exists(ident, Entity.EntityType.TABLE)).thenReturn(true);

    TableAlreadyExistsException failure =
        Assertions.assertThrows(TableAlreadyExistsException.class, () -> register(ident, "CREATE"));

    Assertions.assertTrue(failure.getMessage().contains(ident.toString()));
    verify(lanceTableOps, never()).openDataset(anyString(), anyMap());
    verify(store, never()).put(any(), anyBoolean());
    verify(store, never()).delete(any(), any());
  }

  @Test
  void testRegisterCreateRetainsStrictInsertForConcurrentRegistration() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    when(store.exists(ident, Entity.EntityType.TABLE)).thenReturn(false);
    Dataset dataset = mock(Dataset.class);
    Mockito.doReturn(dataset).when(lanceTableOps).openDataset(anyString(), anyMap());
    doThrow(new EntityAlreadyExistsException("concurrent registration"))
        .when(store)
        .put(any(), eq(false));

    Assertions.assertThrows(TableAlreadyExistsException.class, () -> register(ident, "CREATE"));

    verify(store).put(any(), eq(false));
    verify(dataset).close();
    verify(store, never()).delete(any(), any());
  }

  @Test
  void testRegisterCreateMetadataReadFailureStopsBeforeDatasetAccess() throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    IOException readFailure = new IOException("metadata unavailable");
    when(store.exists(ident, Entity.EntityType.TABLE)).thenThrow(readFailure);

    RuntimeException failure =
        Assertions.assertThrows(RuntimeException.class, () -> register(ident, "CREATE"));

    Assertions.assertFalse(failure instanceof IllegalArgumentException);
    Assertions.assertSame(readFailure, failure.getCause());
    Assertions.assertTrue(failure.getMessage().contains(ident.toString()));
    verify(lanceTableOps, never()).openDataset(anyString(), anyMap());
    verify(store, never()).put(any(), anyBoolean());
  }

  private Table register(NameIdentifier ident, String mode) throws Exception {
    Map<String, String> properties = Maps.newHashMap();
    properties.put(Table.PROPERTY_LOCATION, tempDir.resolve("registration").toString());
    properties.put(Table.PROPERTY_TABLE_FORMAT, "lance");
    properties.put(LANCE_TABLE_REGISTER, "true");
    properties.put(LANCE_CREATION_MODE, mode);
    properties.put(StringIdentifier.ID_KEY, StringIdentifier.fromId(1L).toString());
    return PrincipalUtils.doAs(
        new UserPrincipal("tester"),
        () ->
            lanceTableOps.createTable(
                ident,
                new Column[0],
                null,
                properties,
                new Transform[0],
                null,
                new SortOrder[0],
                new Index[0]));
  }

  private static ColumnEntity integerColumn(String name) {
    return ColumnEntity.builder()
        .withId(11L)
        .withName(name)
        .withDataType(Types.IntegerType.get())
        .withPosition(0)
        .withAuditInfo(AuditInfo.EMPTY)
        .build();
  }

  private static TableEntity tableEntity(
      NameIdentifier ident, List<ColumnEntity> columns, Map<String, String> properties) {
    return TableEntity.builder()
        .withId(1L)
        .withName(ident.name())
        .withNamespace(ident.namespace())
        .withComment("comment")
        .withColumns(columns)
        .withProperties(properties)
        .withAuditInfo(
            AuditInfo.builder().withCreator("creator").withCreateTime(Instant.EPOCH).build())
        .build();
  }

  private static TableEntity nonLanceTableEntity(NameIdentifier ident, String location) {
    return tableEntity(
        ident,
        List.of(),
        Map.of(
            Table.PROPERTY_LOCATION,
            location,
            Table.PROPERTY_TABLE_FORMAT,
            "delta",
            Table.PROPERTY_EXTERNAL,
            "true"));
  }

  private void stubMutableTable(NameIdentifier ident, AtomicReference<TableEntity> storedTable)
      throws IOException {
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenAnswer(invocation -> storedTable.get());
    when(store.update(eq(ident), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Function<TableEntity, TableEntity> updater = invocation.getArgument(3);
              TableEntity updated = updater.apply(storedTable.get());
              storedTable.set(updated);
              return updated;
            });
  }

  private NameIdentifier prepareDeclaredTableForRepair(String directoryName) throws Exception {
    NameIdentifier ident = NameIdentifier.of("schema", "table");
    String location = tempDir.resolve(directoryName).toString();
    TableEntity tableEntity =
        tableEntity(
            ident,
            List.of(),
            Map.of(
                Table.PROPERTY_LOCATION,
                location,
                LANCE_TABLE_DECLARED,
                "true",
                LANCE_STORAGE_OPTIONS_PREFIX + "endpoint",
                "http://endpoint"));
    when(store.get(eq(ident), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(tableEntity);

    Dataset dataset = mock(Dataset.class);
    when(dataset.getSchema())
        .thenReturn(new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true)))));
    when(dataset.version()).thenReturn(8L);
    Mockito.doReturn(dataset)
        .when(lanceTableOps)
        .openDataset(location, Map.of("endpoint", "http://endpoint"));
    return ident;
  }

  @Test
  void testLanceSessionCacheHit() throws Exception {
    String location = tempDir.resolve("cache_hit_table").toString();
    Column[] columns = {
      Column.of("id", Types.IntegerType.get()), Column.of("name", Types.StringType.get())
    };
    try (Dataset ignored = lanceTableOps.createDataset(location, columns, Map.of())) {}

    // Verify session is lazily created (null before first open)
    Assertions.assertNull(lanceTableOps.getLanceSession());

    // First open: populates metadata cache
    try (Dataset dataset1 = lanceTableOps.openDataset(location)) {
      Assertions.assertEquals(2, dataset1.getSchema().getFields().size());
    }

    Session session = lanceTableOps.session();
    Assertions.assertNotNull(session);
    CacheStats statsAfterFirst = session.metadataCacheStats();
    Assertions.assertNotNull(statsAfterFirst);

    // Second open: reuses cached metadata (cache hit)
    try (Dataset dataset2 = lanceTableOps.openDataset(location)) {
      Assertions.assertEquals(2, dataset2.getSchema().getFields().size());
    }

    CacheStats statsAfterSecond = session.metadataCacheStats();
    Assertions.assertTrue(
        statsAfterSecond.getHits() > 0,
        "Expected cache hits > 0, but got: " + statsAfterSecond.getHits());
    Assertions.assertTrue(
        statsAfterSecond.getSizeBytes() > 0,
        "Expected cache size > 0 bytes, but got: " + statsAfterSecond.getSizeBytes());
  }

  @Test
  void testLanceSessionLifecycleAndClose() throws Exception {
    String location = tempDir.resolve("lifecycle_table").toString();
    Column[] columns = {Column.of("id", Types.IntegerType.get())};
    try (Dataset ignored = lanceTableOps.createDataset(location, columns, Map.of())) {}

    Assertions.assertFalse(lanceTableOps.isClosed());
    try (Dataset ds = lanceTableOps.openDataset(location)) {
      Assertions.assertNotNull(ds);
    }

    Session session = lanceTableOps.session();
    Assertions.assertFalse(session.isClosed());

    // Close LanceTableOperations
    lanceTableOps.close();
    Assertions.assertTrue(lanceTableOps.isClosed());
    Assertions.assertTrue(session.isClosed());

    // Idempotent close
    Assertions.assertDoesNotThrow(() -> lanceTableOps.close());

    // Operation after close throws IllegalStateException
    IllegalStateException ex =
        Assertions.assertThrows(
            IllegalStateException.class, () -> lanceTableOps.openDataset(location));
    Assertions.assertTrue(ex.getMessage().contains("LanceTableOperations is closed"));
  }

  @Test
  void testStorageOptionsIsolationWithSession() throws Exception {
    String location1 = tempDir.resolve("storage_iso_1").toString();
    String location2 = tempDir.resolve("storage_iso_2").toString();
    Column[] cols1 = {Column.of("col_a", Types.IntegerType.get())};
    Column[] cols2 = {Column.of("col_b", Types.StringType.get())};
    try (Dataset ignored = lanceTableOps.createDataset(location1, cols1, Map.of());
        Dataset ignored2 = lanceTableOps.createDataset(location2, cols2, Map.of())) {}

    Map<String, String> opts1 = Map.of("test.custom.key", "val1");
    Map<String, String> opts2 = Map.of("test.custom.key", "val2");

    try (Dataset ds1 = lanceTableOps.openDataset(location1, opts1);
        Dataset ds2 = lanceTableOps.openDataset(location2, opts2);
        Dataset ds1Again = lanceTableOps.openDataset(location1, opts1);
        Dataset ds1WithOpts2 = lanceTableOps.openDataset(location1, opts2)) {
      Assertions.assertNotNull(ds1);
      Assertions.assertNotNull(ds2);
      Assertions.assertNotNull(ds1Again);
      Assertions.assertNotNull(ds1WithOpts2);

      Assertions.assertEquals(1, ds1.getSchema().getFields().size());
      Assertions.assertEquals("col_a", ds1.getSchema().getFields().get(0).getName());
      Assertions.assertEquals(opts1, ds1.getLatestStorageOptions());

      Assertions.assertEquals(1, ds2.getSchema().getFields().size());
      Assertions.assertEquals("col_b", ds2.getSchema().getFields().get(0).getName());
      Assertions.assertEquals(opts2, ds2.getLatestStorageOptions());

      Assertions.assertEquals(1, ds1Again.getSchema().getFields().size());
      Assertions.assertEquals("col_a", ds1Again.getSchema().getFields().get(0).getName());
      Assertions.assertEquals(opts1, ds1Again.getLatestStorageOptions());

      Assertions.assertEquals(1, ds1WithOpts2.getSchema().getFields().size());
      Assertions.assertEquals("col_a", ds1WithOpts2.getSchema().getFields().get(0).getName());
      Assertions.assertEquals(opts2, ds1WithOpts2.getLatestStorageOptions());

      Session session = lanceTableOps.session();
      Assertions.assertNotNull(session);
      Assertions.assertFalse(session.isClosed());
      try (Session s1 = ds1.session();
          Session s2 = ds2.session();
          Session s3 = ds1Again.session();
          Session s4 = ds1WithOpts2.session()) {
        Assertions.assertTrue(session.isSameAs(s1));
        Assertions.assertTrue(session.isSameAs(s2));
        Assertions.assertTrue(session.isSameAs(s3));
        Assertions.assertTrue(session.isSameAs(s4));
      }
    }
  }

  @Test
  void testStorageOptionsIsolationAcrossEndpointsAtSameUri() throws Exception {
    Path dirA = tempDir.resolve("endpoint_a_dataset");
    Path dirB = tempDir.resolve("endpoint_b_dataset");
    Column[] colsA = {Column.of("col_a", Types.IntegerType.get())};
    Column[] colsB = {Column.of("col_b", Types.StringType.get())};
    try (Dataset ignoredA = lanceTableOps.createDataset(dirA.toString(), colsA, Map.of());
        Dataset ignoredB = lanceTableOps.createDataset(dirB.toString(), colsB, Map.of())) {}

    String bucket = "test-bucket";
    String tableKey = "shared_table";
    String sharedUri = "s3://" + bucket + "/" + tableKey;

    List<String> reqsA = new CopyOnWriteArrayList<>();
    List<String> reqsB = new CopyOnWriteArrayList<>();
    HttpServer serverA = startS3EndpointServer(dirA, bucket, tableKey, reqsA);
    HttpServer serverB = startS3EndpointServer(dirB, bucket, tableKey, reqsB);
    try {
      Map<String, String> optsA = s3StorageOptions(serverA.getAddress().getPort());
      Map<String, String> optsB = s3StorageOptions(serverB.getAddress().getPort());

      try (Dataset dsA = lanceTableOps.openDataset(sharedUri, optsA);
          Dataset dsB = lanceTableOps.openDataset(sharedUri, optsB);
          Dataset dsAAgain = lanceTableOps.openDataset(sharedUri, optsA)) {
        Assertions.assertEquals("col_a", dsA.getSchema().getFields().get(0).getName());
        Assertions.assertEquals(optsA, dsA.getLatestStorageOptions());
        Assertions.assertEquals("col_b", dsB.getSchema().getFields().get(0).getName());
        Assertions.assertEquals(optsB, dsB.getLatestStorageOptions());
        Assertions.assertEquals("col_a", dsAAgain.getSchema().getFields().get(0).getName());
        Assertions.assertEquals(optsA, dsAAgain.getLatestStorageOptions());

        Session sharedSession = lanceTableOps.session();
        try (Session sA = dsA.session();
            Session sB = dsB.session();
            Session sAAgain = dsAAgain.session()) {
          Assertions.assertTrue(sharedSession.isSameAs(sA));
          Assertions.assertTrue(sharedSession.isSameAs(sB));
          Assertions.assertTrue(sharedSession.isSameAs(sAAgain));
        }
      }
      Assertions.assertFalse(reqsA.isEmpty(), "Expected requests to endpoint A");
      Assertions.assertFalse(reqsB.isEmpty(), "Expected requests to endpoint B");
    } finally {
      serverA.stop(0);
      serverB.stop(0);
    }
  }

  @Test
  void testMultiCatalogSessionIsolation() throws Exception {
    String location = tempDir.resolve("multi_catalog_table").toString();
    Column[] cols = {Column.of("id", Types.IntegerType.get())};
    try (Dataset ignored = lanceTableOps.createDataset(location, cols, Map.of())) {}

    LanceTableOperations ops1 = new LanceTableOperations(store, schemaOps, idGenerator);
    LanceTableOperations ops2 = new LanceTableOperations(store, schemaOps, idGenerator);

    try (Dataset d1 = ops1.openDataset(location);
        Dataset d2 = ops2.openDataset(location)) {
      Assertions.assertNotNull(d1);
      Assertions.assertNotNull(d2);
    }

    Session s1 = ops1.session();
    Session s2 = ops2.session();
    Assertions.assertNotNull(s1);
    Assertions.assertNotNull(s2);
    Assertions.assertFalse(s1.isSameAs(s2));

    ops1.close();
    Assertions.assertTrue(s1.isClosed());
    Assertions.assertFalse(s2.isClosed());
    ops2.close();
    Assertions.assertTrue(s2.isClosed());
  }

  @Test
  void testCustomSessionCacheSizeProperties() throws Exception {
    String location = tempDir.resolve("custom_props_table").toString();
    createIndexedDataset(location, 32);

    long emptySessionBytes;
    try (Session emptySession =
        Session.builder().metadataCacheSizeBytes(0).indexCacheSizeBytes(0).build()) {
      emptySessionBytes = emptySession.sizeBytes();
    }

    // Default properties (omitted): both metadata and index caches are active.
    try (LanceTableOperations opsDefault =
        new LanceTableOperations(store, schemaOps, idGenerator)) {
      try (Dataset ds1 = opsDefault.openDataset(location);
          Dataset ds2 = opsDefault.openDataset(location)) {
        Assertions.assertNotNull(ds1);
        Assertions.assertNotNull(ds2);
        scanIndexedFilter(ds2, "id = 5");
      }
      Session defaultSession = opsDefault.session();
      CacheStats defaultMetaStats = defaultSession.metadataCacheStats();
      Assertions.assertTrue(defaultMetaStats.getHits() > 0);
      Assertions.assertTrue(defaultMetaStats.getSizeBytes() > 0);
      Assertions.assertTrue(
          defaultSession.sizeBytes() - defaultMetaStats.getSizeBytes() > emptySessionBytes,
          "Expected default index cache bytes > 0 above baseline " + emptySessionBytes);
    }

    // Zero metadata & zero index cache: caching is disabled for both.
    try (LanceTableOperations opsZero = new LanceTableOperations(store, schemaOps, idGenerator)) {
      opsZero.setCatalogProperties(
          Map.of(
              LANCE_SESSION_METADATA_CACHE_SIZE_BYTES, "0",
              LANCE_SESSION_INDEX_CACHE_SIZE_BYTES, "0"));
      try (Dataset ds1 = opsZero.openDataset(location);
          Dataset ds2 = opsZero.openDataset(location)) {
        Assertions.assertNotNull(ds1);
        Assertions.assertNotNull(ds2);
        scanIndexedFilter(ds2, "id = 5");
      }
      Session zeroSession = opsZero.session();
      CacheStats zeroMetaStats = zeroSession.metadataCacheStats();
      Assertions.assertEquals(0L, zeroMetaStats.getHits());
      Assertions.assertEquals(0L, zeroMetaStats.getSizeBytes());
      Assertions.assertEquals(emptySessionBytes, zeroSession.sizeBytes());
    }

    // Non-zero metadata cache (1 MiB), zero index cache: metadata cache hits on second open while
    // index cache stays empty during an indexed scan.
    try (LanceTableOperations opsMetaOnly =
        new LanceTableOperations(store, schemaOps, idGenerator)) {
      opsMetaOnly.setCatalogProperties(
          Map.of(
              LANCE_SESSION_METADATA_CACHE_SIZE_BYTES, "1048576",
              LANCE_SESSION_INDEX_CACHE_SIZE_BYTES, "0"));
      try (Dataset ds1 = opsMetaOnly.openDataset(location);
          Dataset ds2 = opsMetaOnly.openDataset(location)) {
        Assertions.assertNotNull(ds1);
        Assertions.assertNotNull(ds2);
        scanIndexedFilter(ds2, "id = 5");
      }
      Session metaSession = opsMetaOnly.session();
      CacheStats metaStats = metaSession.metadataCacheStats();
      Assertions.assertTrue(
          metaStats.getHits() > 0, "Expected metadata cache hits > 0, got: " + metaStats.getHits());
      Assertions.assertTrue(
          metaStats.getSizeBytes() > 0,
          "Expected metadata cache bytes > 0, got: " + metaStats.getSizeBytes());
      Assertions.assertEquals(
          emptySessionBytes, metaSession.sizeBytes() - metaStats.getSizeBytes());
    }

    // Zero metadata cache, non-zero index cache (10 MiB): index cache holds data after indexed
    // scan while metadata cache stays at 0 bytes.
    try (LanceTableOperations opsIndexOnly =
        new LanceTableOperations(store, schemaOps, idGenerator)) {
      opsIndexOnly.setCatalogProperties(
          Map.of(
              LANCE_SESSION_METADATA_CACHE_SIZE_BYTES, "0",
              LANCE_SESSION_INDEX_CACHE_SIZE_BYTES, "10485760"));
      try (Dataset ds1 = opsIndexOnly.openDataset(location)) {
        scanIndexedFilter(ds1, "id = 5");
        scanIndexedFilter(ds1, "id = 10");
      }
      Session indexSession = opsIndexOnly.session();
      CacheStats indexOnlyMetaStats = indexSession.metadataCacheStats();
      Assertions.assertEquals(0L, indexOnlyMetaStats.getHits());
      Assertions.assertEquals(0L, indexOnlyMetaStats.getSizeBytes());
      Assertions.assertTrue(
          indexSession.sizeBytes() > emptySessionBytes,
          "Expected index cache bytes > emptySessionBytes ("
              + emptySessionBytes
              + "), got: "
              + indexSession.sizeBytes());
    }

    // Invalid negative value
    try (LanceTableOperations opsInvalid =
        new LanceTableOperations(store, schemaOps, idGenerator)) {
      opsInvalid.setCatalogProperties(Map.of(LANCE_SESSION_METADATA_CACHE_SIZE_BYTES, "-1"));
      IllegalArgumentException ex =
          Assertions.assertThrows(
              IllegalArgumentException.class, () -> opsInvalid.openDataset(location));
      Assertions.assertTrue(ex.getMessage().contains("must be greater than or equal to 0"));
    }

    // Invalid string
    try (LanceTableOperations opsNan = new LanceTableOperations(store, schemaOps, idGenerator)) {
      opsNan.setCatalogProperties(Map.of(LANCE_SESSION_INDEX_CACHE_SIZE_BYTES, "not_a_number"));
      IllegalArgumentException ex2 =
          Assertions.assertThrows(
              IllegalArgumentException.class, () -> opsNan.openDataset(location));
      Assertions.assertTrue(ex2.getMessage().contains("Invalid long value"));
    }
  }

  @Test
  void testConcurrentOpenWithSharedSession() throws Exception {
    String location = tempDir.resolve("concurrent_table").toString();
    Column[] cols = {
      Column.of("id", Types.IntegerType.get()), Column.of("data", Types.StringType.get())
    };
    try (Dataset ignored = lanceTableOps.createDataset(location, cols, Map.of())) {}

    Assertions.assertNotNull(lanceTableOps, "LanceTableOperations must not be null");
    Assertions.assertFalse(lanceTableOps.isClosed(), "LanceTableOperations must not be closed");
    Assertions.assertNull(
        lanceTableOps.getLanceSession(), "Session must not be initialized before opening datasets");

    int threads = 4;
    int iterationsPerThread = 10;
    ExecutorService executor = Executors.newFixedThreadPool(threads);
    try {
      List<Callable<Void>> tasks = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        tasks.add(
            () -> {
              for (int j = 0; j < iterationsPerThread; j++) {
                try (Dataset ds = lanceTableOps.openDataset(location)) {
                  Assertions.assertNotNull(ds, "Opened dataset must not be null");
                  Assertions.assertNotNull(ds.getSchema(), "Dataset schema must not be null");
                  Assertions.assertEquals(2, ds.getSchema().getFields().size());
                }
              }
              return null;
            });
      }
      List<Future<Void>> futures = executor.invokeAll(tasks, 30, TimeUnit.SECONDS);
      for (Future<Void> f : futures) {
        Assertions.assertNotNull(f, "Future task must not be null");
        f.get();
      }
    } finally {
      executor.shutdownNow();
    }

    Session session = lanceTableOps.session();
    Assertions.assertNotNull(session, "Session must be initialized after concurrent opens");
    Assertions.assertTrue(session.metadataCacheStats().getHits() > 0);
  }

  @Test
  void testConcurrentOpenAndCloseWithReadWriteLock() throws Exception {
    String location = tempDir.resolve("concurrent_open_close").toString();
    Column[] cols = {Column.of("id", Types.IntegerType.get())};
    try (Dataset ignored = lanceTableOps.createDataset(location, cols, Map.of())) {}

    int readerThreads = 4;
    ExecutorService executor = Executors.newFixedThreadPool(readerThreads + 1);
    try {
      List<Callable<Void>> tasks = new ArrayList<>();
      for (int i = 0; i < readerThreads; i++) {
        tasks.add(
            () -> {
              for (int j = 0; j < 20; j++) {
                try (Dataset ds = lanceTableOps.openDataset(location)) {
                  Assertions.assertEquals(1, ds.getSchema().getFields().size());
                } catch (IllegalStateException closedEx) {
                  Assertions.assertTrue(
                      closedEx.getMessage().contains("LanceTableOperations is closed"));
                  break;
                }
              }
              return null;
            });
      }
      tasks.add(
          () -> {
            Thread.sleep(5);
            lanceTableOps.close();
            return null;
          });

      List<Future<Void>> futures = executor.invokeAll(tasks, 30, TimeUnit.SECONDS);
      for (Future<Void> f : futures) {
        f.get();
      }
    } finally {
      executor.shutdownNow();
    }

    Assertions.assertTrue(lanceTableOps.isClosed());
    IllegalStateException ex =
        Assertions.assertThrows(
            IllegalStateException.class, () -> lanceTableOps.openDataset(location));
    Assertions.assertTrue(ex.getMessage().contains("LanceTableOperations is closed"));
  }

  private void createIndexedDataset(String location, int rowCount) throws Exception {
    Column[] cols = {Column.of("id", Types.IntegerType.get())};
    try (Dataset emptyDs = lanceTableOps.createDataset(location, cols, Map.of());
        RootAllocator allocator = new RootAllocator();
        VectorSchemaRoot root = VectorSchemaRoot.create(emptyDs.getSchema(), allocator)) {
      IntVector idVector = (IntVector) root.getVector("id");
      idVector.allocateNew(rowCount);
      for (int i = 0; i < rowCount; i++) {
        idVector.setSafe(i, i);
      }
      root.setRowCount(rowCount);
      List<FragmentMetadata> fragments =
          Fragment.write()
              .datasetUri(location)
              .allocator(allocator)
              .data(root)
              .writeParams(new WriteParams.Builder().build())
              .execute();
      try (SourcedTransaction tx =
              emptyDs
                  .newTransactionBuilder()
                  .operation(Append.builder().fragments(fragments).build())
                  .build();
          Dataset committed = tx.commit()) {
        committed.createIndex(
            IndexOptions.builder(
                    List.of("id"),
                    IndexType.BTREE,
                    IndexParams.builder()
                        .setScalarIndexParams(ScalarIndexParams.create("btree"))
                        .build())
                .withIndexName("id_btree_idx")
                .build());
      }
    }
  }

  private static void scanIndexedFilter(Dataset dataset, String filter) throws Exception {
    try (LanceScanner scanner =
            dataset.newScan(new ScanOptions.Builder().filter(filter).useScalarIndex(true).build());
        ArrowReader reader = scanner.scanBatches()) {
      int matched = 0;
      while (reader.loadNextBatch()) {
        matched += reader.getVectorSchemaRoot().getRowCount();
      }
      Assertions.assertEquals(1, matched);
    }
  }

  private static Map<String, String> s3StorageOptions(int port) {
    return Map.of(
        "endpoint", "http://127.0.0.1:" + port,
        "allow_http", "true",
        "access_key_id", "test-access-key",
        "secret_access_key", "test-secret-key",
        "region", "us-east-1",
        "virtual_hosted_style_request", "false");
  }

  private static HttpServer startS3EndpointServer(
      Path datasetRoot, String bucket, String tableKey, List<String> requestLog)
      throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestLog.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
          try {
            handleS3Request(exchange, datasetRoot, bucket, tableKey);
          } catch (Exception e) {
            byte[] err = e.toString().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(500, err.length);
            try (OutputStream os = exchange.getResponseBody()) {
              os.write(err);
            }
          }
        });
    server.start();
    return server;
  }

  private static void handleS3Request(
      HttpExchange exchange, Path datasetRoot, String bucket, String tableKey) throws IOException {
    String method = exchange.getRequestMethod();
    String rawPath = exchange.getRequestURI().getPath();
    String rawQuery = exchange.getRequestURI().getRawQuery();
    String bucketPrefix = "/" + bucket;

    if ("GET".equals(method) && rawQuery != null && rawQuery.contains("list-type=2")) {
      String prefix = "";
      for (String param : rawQuery.split("&")) {
        int eq = param.indexOf('=');
        if (eq > 0 && "prefix".equals(param.substring(0, eq))) {
          prefix = URLDecoder.decode(param.substring(eq + 1), StandardCharsets.UTF_8);
        }
      }
      List<Path> files;
      try (Stream<Path> walk = Files.walk(datasetRoot)) {
        files = walk.filter(Files::isRegularFile).sorted().collect(Collectors.toList());
      }
      StringBuilder xml = new StringBuilder();
      xml.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>")
          .append("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">")
          .append("<Name>")
          .append(bucket)
          .append("</Name>")
          .append("<Prefix>")
          .append(prefix)
          .append("</Prefix>")
          .append("<MaxKeys>1000</MaxKeys>")
          .append("<IsTruncated>false</IsTruncated>");
      int count = 0;
      for (Path file : files) {
        String rel = datasetRoot.relativize(file).toString().replace('\\', '/');
        String key = tableKey + "/" + rel;
        if (key.startsWith(prefix)) {
          count++;
          String etag = md5Hex(Files.readAllBytes(file));
          xml.append("<Contents>")
              .append("<Key>")
              .append(key)
              .append("</Key>")
              .append("<LastModified>2026-01-01T00:00:00.000Z</LastModified>")
              .append("<ETag>\"")
              .append(etag)
              .append("\"</ETag>")
              .append("<Size>")
              .append(Files.size(file))
              .append("</Size>")
              .append("</Contents>");
        }
      }
      xml.append("<KeyCount>").append(count).append("</KeyCount></ListBucketResult>");
      byte[] body = xml.toString().getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().set("Content-Type", "application/xml");
      exchange.sendResponseHeaders(200, body.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(body);
      }
      return;
    }

    String objectKey =
        rawPath.startsWith(bucketPrefix + "/")
            ? rawPath.substring(bucketPrefix.length() + 1)
            : rawPath.startsWith("/") ? rawPath.substring(1) : rawPath;
    String keyPrefix = tableKey + "/";
    if (!objectKey.startsWith(keyPrefix)) {
      exchange.sendResponseHeaders(404, -1);
      exchange.close();
      return;
    }
    Path target = datasetRoot.resolve(objectKey.substring(keyPrefix.length())).normalize();
    if (!target.startsWith(datasetRoot) || !Files.isRegularFile(target)) {
      exchange.sendResponseHeaders(404, -1);
      exchange.close();
      return;
    }

    byte[] allBytes = Files.readAllBytes(target);
    exchange.getResponseHeaders().set("Accept-Ranges", "bytes");
    exchange.getResponseHeaders().set("ETag", "\"" + md5Hex(allBytes) + "\"");
    if ("HEAD".equals(method)) {
      exchange.getResponseHeaders().set("Content-Length", String.valueOf(allBytes.length));
      exchange.sendResponseHeaders(200, -1);
      exchange.close();
      return;
    }

    String rangeHeader = exchange.getRequestHeaders().getFirst("Range");
    if (rangeHeader != null && rangeHeader.startsWith("bytes=")) {
      String spec = rangeHeader.substring("bytes=".length()).trim();
      int dash = spec.indexOf('-');
      String startStr = spec.substring(0, dash);
      String endStr = spec.substring(dash + 1);
      int start =
          startStr.isEmpty()
              ? Math.max(0, allBytes.length - Integer.parseInt(endStr))
              : Integer.parseInt(startStr);
      int end =
          startStr.isEmpty() || endStr.isEmpty()
              ? allBytes.length - 1
              : Math.min(allBytes.length - 1, Integer.parseInt(endStr));
      byte[] slice = Arrays.copyOfRange(allBytes, start, end + 1);
      exchange
          .getResponseHeaders()
          .set("Content-Range", String.format("bytes %d-%d/%d", start, end, allBytes.length));
      exchange.sendResponseHeaders(206, slice.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(slice);
      }
      return;
    }

    exchange.sendResponseHeaders(200, allBytes.length);
    try (OutputStream os = exchange.getResponseBody()) {
      os.write(allBytes);
    }
  }

  private static String md5Hex(byte[] bytes) {
    try {
      byte[] digest = MessageDigest.getInstance("MD5").digest(bytes);
      StringBuilder sb = new StringBuilder(digest.length * 2);
      for (byte b : digest) {
        sb.append(String.format("%02x", b));
      }
      return sb.toString();
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
