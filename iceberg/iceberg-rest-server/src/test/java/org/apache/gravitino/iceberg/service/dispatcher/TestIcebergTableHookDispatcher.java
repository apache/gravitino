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
package org.apache.gravitino.iceberg.service.dispatcher;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.TestCatalogCapabilities;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.OwnerDispatcher;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.CatalogTestUtils;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.iceberg.common.utils.IcebergIdentifierUtils;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.iceberg.service.provider.IcebergConfigProvider;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.lock.TreeLock;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StringType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

public class TestIcebergTableHookDispatcher {

  private static final String TEST_METALAKE = "test_metalake";
  private static final String TEST_CATALOG = "test_catalog";
  private static final String TEST_USER = "test_user";
  private static final Schema TABLE_SCHEMA =
      new Schema(NestedField.required(1, "test_field", StringType.get()));

  private IcebergTableHookDispatcher hookDispatcher;
  private LockManager mockLockManager;
  private TreeLock mockTreeLock;
  private LockManager previousLockManager;
  private IcebergTableOperationDispatcher mockDispatcher;
  private IcebergNamespaceOperationDispatcher mockNamespaceDispatcher;
  private EntityStore mockEntityStore;
  private TableDispatcher mockTableDispatcher;
  private TableDispatcher mockInternalTableDispatcher;
  private OwnerDispatcher mockOwnerDispatcher;
  private OwnerDispatcher mockInternalOwnerDispatcher;
  private IcebergRequestContext mockContext;

  private Config previousConfig;
  private EntityStore previousEntityStore;
  private CatalogManager previousCatalogManager;
  private TableDispatcher previousTableDispatcher;
  private TableDispatcher previousInternalTableDispatcher;
  private OwnerDispatcher previousOwnerDispatcher;
  private OwnerDispatcher previousInternalOwnerDispatcher;

  @BeforeEach
  public void setUp() throws IllegalAccessException {
    // Mock the underlying dispatcher
    mockDispatcher = mock(IcebergTableOperationDispatcher.class);
    mockNamespaceDispatcher = mock(IcebergNamespaceOperationDispatcher.class);

    // Mock GravitinoEnv components
    previousCatalogManager =
        (CatalogManager) FieldUtils.readField(GravitinoEnv.getInstance(), "catalogManager", true);
    CatalogManager catalogs = mock(CatalogManager.class);
    BaseCatalog<?> catalog = mock(BaseCatalog.class);
    when(catalog.capability()).thenReturn(new TestCatalogCapabilities());
    CatalogTestUtils.mockDoWithCatalog(catalogs, catalog);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogs, true);
    mockEntityStore = mock(EntityStore.class);
    mockTableDispatcher = mock(TableDispatcher.class);
    mockInternalTableDispatcher = mock(TableDispatcher.class);
    mockOwnerDispatcher = mock(OwnerDispatcher.class);
    mockInternalOwnerDispatcher = mock(OwnerDispatcher.class);

    Config mockConfig = mock(Config.class);
    when(mockConfig.get(Configs.SCHEMA_SEPARATOR)).thenReturn(":");
    previousConfig = (Config) FieldUtils.readField(GravitinoEnv.getInstance(), "config", true);
    previousEntityStore =
        (EntityStore) FieldUtils.readField(GravitinoEnv.getInstance(), "entityStore", true);
    previousTableDispatcher =
        (TableDispatcher) FieldUtils.readField(GravitinoEnv.getInstance(), "tableDispatcher", true);
    previousInternalTableDispatcher =
        (TableDispatcher)
            FieldUtils.readField(GravitinoEnv.getInstance(), "internalTableDispatcher", true);
    previousOwnerDispatcher =
        (OwnerDispatcher) FieldUtils.readField(GravitinoEnv.getInstance(), "ownerDispatcher", true);
    previousInternalOwnerDispatcher =
        (OwnerDispatcher)
            FieldUtils.readField(GravitinoEnv.getInstance(), "internalOwnerDispatcher", true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", mockConfig, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", mockEntityStore, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "tableDispatcher", mockTableDispatcher, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalTableDispatcher", mockInternalTableDispatcher, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "ownerDispatcher", mockOwnerDispatcher, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalOwnerDispatcher", mockInternalOwnerDispatcher, true);

    previousLockManager =
        (LockManager) FieldUtils.readField(GravitinoEnv.getInstance(), "lockManager", true);
    mockLockManager = mock(LockManager.class);
    mockTreeLock = mock(TreeLock.class);
    when(mockLockManager.createTreeLock(any())).thenReturn(mockTreeLock);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", mockLockManager, true);

    // Create mock IcebergRESTServerContext
    IcebergConfigProvider mockConfigProvider = mock(IcebergConfigProvider.class);
    when(mockConfigProvider.getMetalakeName()).thenReturn(TEST_METALAKE);
    when(mockConfigProvider.getDefaultCatalogName()).thenReturn(TEST_CATALOG);
    IcebergRESTServerContext.create(mockConfigProvider, false, false, true, null);

    // Create hook dispatcher
    hookDispatcher = new IcebergTableHookDispatcher(mockDispatcher, mockNamespaceDispatcher);

    // Mock request context
    mockContext = mock(IcebergRequestContext.class);
    when(mockContext.catalogName()).thenReturn(TEST_CATALOG);
    when(mockContext.userName()).thenReturn(TEST_USER);
  }

  @AfterEach
  public void tearDown() throws IllegalAccessException {
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "catalogManager", previousCatalogManager, true);
    // Restore GravitinoEnv to its prior state so this test doesn't leak singleton state
    // into other tests that share the same JVM.
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", previousConfig, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", previousEntityStore, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "tableDispatcher", previousTableDispatcher, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(),
        "internalTableDispatcher",
        previousInternalTableDispatcher,
        true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "ownerDispatcher", previousOwnerDispatcher, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(),
        "internalOwnerDispatcher",
        previousInternalOwnerDispatcher,
        true);

    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", previousLockManager, true);

    // Reset IcebergRESTServerContext singleton
    Class<?> holderClass =
        Arrays.stream(IcebergRESTServerContext.class.getDeclaredClasses())
            .filter(c -> c.getSimpleName().equals("InstanceHolder"))
            .findFirst()
            .orElseThrow(() -> new RuntimeException("InstanceHolder class not found"));
    FieldUtils.writeStaticField(holderClass, "INSTANCE", null, true);
  }

  @Test
  public void testCreateTableHoldsTheNamespaceBranchLockForReading() {
    // dropNamespace holds the same lock for writing, so a create and a drop of one namespace are
    // serialized on this server.
    Namespace namespace = Namespace.of("A", "B");
    CreateTableRequest request =
        CreateTableRequest.builder().withName("t").withSchema(TABLE_SCHEMA).build();
    when(mockDispatcher.createTable(mockContext, namespace, request))
        .thenReturn(mock(LoadTableResponse.class));

    hookDispatcher.createTable(mockContext, namespace, request);

    ArgumentCaptor<NameIdentifier> lockId = ArgumentCaptor.forClass(NameIdentifier.class);
    verify(mockLockManager).createTreeLock(lockId.capture());
    Assertions.assertArrayEquals(
        new String[] {TEST_METALAKE, TEST_CATALOG}, lockId.getValue().namespace().levels());
    Assertions.assertEquals("A", lockId.getValue().name());
    InOrder order = inOrder(mockTreeLock, mockDispatcher);
    order.verify(mockTreeLock).lock(LockType.READ);
    order.verify(mockDispatcher).createTable(mockContext, namespace, request);
    order.verify(mockTreeLock).unlock();
  }

  @Test
  void testStagedCreateCommitHoldsNamespaceBranchLock() {
    TableIdentifier table = TableIdentifier.of(Namespace.of("A", "B"), "staged");
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableDoesNotExist()), Collections.emptyList());
    when(mockDispatcher.updateTable(mockContext, table, request))
        .thenReturn(mock(LoadTableResponse.class));

    hookDispatcher.updateTable(mockContext, table, request);

    verify(mockLockManager).createTreeLock(NameIdentifier.of(TEST_METALAKE, TEST_CATALOG, "A"));
    InOrder order = inOrder(mockTreeLock, mockDispatcher);
    order.verify(mockTreeLock).lock(LockType.READ);
    order.verify(mockDispatcher).updateTable(mockContext, table, request);
    order.verify(mockTreeLock).unlock();
  }

  @Test
  public void testCreateTableCallsImportAndOwnership() {
    Namespace namespace = Namespace.of("test_schema");
    CreateTableRequest request =
        CreateTableRequest.builder().withName("test_table").withSchema(TABLE_SCHEMA).build();

    LoadTableResponse mockResponse = mock(LoadTableResponse.class);
    when(mockDispatcher.createTable(mockContext, namespace, request)).thenReturn(mockResponse);

    LoadTableResponse result = hookDispatcher.createTable(mockContext, namespace, request);

    Assertions.assertEquals(mockResponse, result);
    verify(mockDispatcher).createTable(mockContext, namespace, request);

    // Verify table import was called
    NameIdentifier expectedIdentifier =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(
            TEST_METALAKE, TEST_CATALOG, TableIdentifier.of(namespace, "test_table"), ":");
    verify(mockInternalTableDispatcher).importTable(eq(expectedIdentifier), any());
    verify(mockTableDispatcher, never()).importTable(any(), any());

    // Verify ownership was set
    ArgumentCaptor<String> userCaptor = ArgumentCaptor.forClass(String.class);
    verify(mockInternalOwnerDispatcher)
        .setOwner(eq(TEST_METALAKE), any(), userCaptor.capture(), eq(Owner.Type.USER));
    verify(mockOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
    Assertions.assertEquals(TEST_USER, userCaptor.getValue());
  }

  @Test
  public void testCreateTableIsNotDroppedWhenImportFails() {
    Namespace namespace = Namespace.of("test_schema");
    CreateTableRequest request =
        CreateTableRequest.builder().withName("test_table").withSchema(TABLE_SCHEMA).build();
    when(mockDispatcher.createTable(mockContext, namespace, request))
        .thenReturn(mock(LoadTableResponse.class));
    RuntimeException importFailure = new RuntimeException("Failed to import table entity");
    when(mockInternalTableDispatcher.importTable(any(), any())).thenThrow(importFailure);

    RuntimeException thrown =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> hookDispatcher.createTable(mockContext, namespace, request));
    Assertions.assertSame(importFailure, thrown);

    verify(mockDispatcher, never()).dropTable(any(), any(), anyBoolean());
    verify(mockInternalOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
  }

  @Test
  public void testStagedCreateCommitIsNotDroppedWhenImportFails() {
    TableIdentifier tableId = TableIdentifier.of("test_schema", "staged_table");
    UpdateTableRequest request =
        new UpdateTableRequest(
            Collections.singletonList(new UpdateRequirement.AssertTableDoesNotExist()),
            Collections.emptyList());
    when(mockDispatcher.updateTable(mockContext, tableId, request))
        .thenReturn(mock(LoadTableResponse.class));
    RuntimeException importFailure = new RuntimeException("Failed to import table entity");
    when(mockInternalTableDispatcher.importTable(any(), any())).thenThrow(importFailure);

    RuntimeException thrown =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> hookDispatcher.updateTable(mockContext, tableId, request));
    Assertions.assertSame(importFailure, thrown);
    verify(mockDispatcher, never()).dropTable(any(), any(), anyBoolean());
    verify(mockInternalOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
  }

  @Test
  public void testDropTableDeletesEntity() throws IOException {
    TableIdentifier tableId = TableIdentifier.of("test_schema", "test_table");

    hookDispatcher.dropTable(mockContext, tableId, false);

    verify(mockDispatcher).dropTable(mockContext, tableId, false);

    NameIdentifier expectedIdentifier =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(
            TEST_METALAKE, TEST_CATALOG, tableId, ":");
    verify(mockEntityStore).delete(expectedIdentifier, Entity.EntityType.TABLE);
  }

  @Test
  public void testDropTableReimportsEntityWhenTableExistsAfterDrop() throws IOException {
    TableIdentifier tableId = TableIdentifier.of("test_schema", "test_table");
    when(mockDispatcher.tableExists(mockContext, tableId)).thenReturn(true);

    hookDispatcher.dropTable(mockContext, tableId, false);

    verify(mockDispatcher).dropTable(mockContext, tableId, false);
    NameIdentifier expectedIdentifier =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(
            TEST_METALAKE, TEST_CATALOG, tableId, ":");
    verify(mockEntityStore, never()).delete(expectedIdentifier, Entity.EntityType.TABLE);
    verify(mockInternalTableDispatcher).importTable(eq(expectedIdentifier), any());
    verify(mockTableDispatcher, never()).importTable(any(), any());
  }

  @Test
  public void testDropTableReimportsEntityWhenTableIsRecreatedDuringDelete() throws IOException {
    TableIdentifier tableId = TableIdentifier.of("test_schema", "test_table");
    when(mockDispatcher.tableExists(mockContext, tableId)).thenReturn(false, true);

    hookDispatcher.dropTable(mockContext, tableId, false);

    verify(mockDispatcher).dropTable(mockContext, tableId, false);
    NameIdentifier expectedIdentifier =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(
            TEST_METALAKE, TEST_CATALOG, tableId, ":");
    verify(mockEntityStore).delete(expectedIdentifier, Entity.EntityType.TABLE);
    verify(mockInternalTableDispatcher).importTable(eq(expectedIdentifier), any());
    verify(mockTableDispatcher, never()).importTable(any(), any());
  }

  @Test
  public void testDropTableCleansUpOrphanedSchemaEntities() throws IOException {
    TableIdentifier tableId = TableIdentifier.of(Namespace.of("parent", "child"), "test_table");
    NameIdentifier schemaIdent = NameIdentifier.of(TEST_METALAKE, TEST_CATALOG, "parent");
    when(mockNamespaceDispatcher.namespaceExists(mockContext, Namespace.of("parent", "child")))
        .thenReturn(false);
    when(mockNamespaceDispatcher.namespaceExists(mockContext, Namespace.of("parent")))
        .thenReturn(false);

    hookDispatcher.dropTable(mockContext, tableId, false);

    verify(mockDispatcher).dropTable(mockContext, tableId, false);
    verify(mockEntityStore).delete(schemaIdent, Entity.EntityType.SCHEMA, true);
  }

  @Test
  public void testDropTableIgnoresNoSuchEntityException() throws IOException {
    TableIdentifier tableId = TableIdentifier.of("test_schema", "test_table");

    NameIdentifier expectedIdentifier =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(
            TEST_METALAKE, TEST_CATALOG, tableId, ":");
    doThrow(new NoSuchEntityException("Table not found"))
        .when(mockEntityStore)
        .delete(expectedIdentifier, Entity.EntityType.TABLE);

    // Should not throw exception
    Assertions.assertDoesNotThrow(() -> hookDispatcher.dropTable(mockContext, tableId, false));

    verify(mockDispatcher).dropTable(mockContext, tableId, false);
  }

  @Test
  public void testDropTableIgnoresReconciliationIOException() throws IOException {
    TableIdentifier tableId = TableIdentifier.of("test_schema", "test_table");

    doThrow(new IOException("IO error")).when(mockEntityStore).delete(any(), any());

    Assertions.assertDoesNotThrow(() -> hookDispatcher.dropTable(mockContext, tableId, false));
    verify(mockDispatcher).dropTable(mockContext, tableId, false);
  }

  @Test
  public void testRenameTableUpdatesEntity() throws IOException {
    TableIdentifier source = TableIdentifier.of("schema1", "old_table");
    TableIdentifier dest = TableIdentifier.of("schema2", "new_table");
    RenameTableRequest request =
        RenameTableRequest.builder().withSource(source).withDestination(dest).build();

    TableEntity mockTableEntity = mock(TableEntity.class);
    when(mockTableEntity.id()).thenReturn(1L);
    when(mockTableEntity.columns()).thenReturn(Collections.emptyList());
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("original_creator").withCreateTime(Instant.now()).build();
    when(mockTableEntity.auditInfo()).thenReturn(auditInfo);

    when(mockEntityStore.update(any(), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenReturn(mockTableEntity);

    hookDispatcher.renameTable(mockContext, request);

    verify(mockDispatcher).renameTable(mockContext, request);

    NameIdentifier sourceIdentifier =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(TEST_METALAKE, TEST_CATALOG, source, ":");
    verify(mockEntityStore)
        .update(eq(sourceIdentifier), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
  }

  @Test
  public void testRenameTableReconcilesSourceAndDestinationEntities() throws IOException {
    TableIdentifier source = TableIdentifier.of("schema1", "old_table");
    TableIdentifier dest = TableIdentifier.of("schema2", "new_table");
    RenameTableRequest request =
        RenameTableRequest.builder().withSource(source).withDestination(dest).build();

    TableEntity mockTableEntity = mock(TableEntity.class);
    when(mockTableEntity.id()).thenReturn(1L);
    when(mockTableEntity.columns()).thenReturn(Collections.emptyList());
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("original_creator").withCreateTime(Instant.now()).build();
    when(mockTableEntity.auditInfo()).thenReturn(auditInfo);
    when(mockEntityStore.update(any(), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenReturn(mockTableEntity);
    when(mockDispatcher.tableExists(mockContext, source)).thenReturn(false, false);
    when(mockDispatcher.tableExists(mockContext, dest)).thenReturn(true);

    hookDispatcher.renameTable(mockContext, request);

    NameIdentifier sourceIdentifier =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(TEST_METALAKE, TEST_CATALOG, source, ":");
    NameIdentifier destIdentifier =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(TEST_METALAKE, TEST_CATALOG, dest, ":");
    verify(mockEntityStore).delete(sourceIdentifier, Entity.EntityType.TABLE);
    verify(mockInternalTableDispatcher).importTable(eq(destIdentifier), any());
    verify(mockTableDispatcher, never()).importTable(any(), any());
  }

  @Test
  public void testRenameTableIgnoresReconciliationImportFailure() throws IOException {
    TableIdentifier source = TableIdentifier.of("schema1", "old_table");
    TableIdentifier dest = TableIdentifier.of("schema2", "new_table");
    RenameTableRequest request =
        RenameTableRequest.builder().withSource(source).withDestination(dest).build();

    TableEntity mockTableEntity = mock(TableEntity.class);
    when(mockTableEntity.id()).thenReturn(1L);
    when(mockTableEntity.columns()).thenReturn(Collections.emptyList());
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("original_creator").withCreateTime(Instant.now()).build();
    when(mockTableEntity.auditInfo()).thenReturn(auditInfo);
    when(mockEntityStore.update(any(), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any()))
        .thenReturn(mockTableEntity);
    when(mockDispatcher.tableExists(mockContext, dest)).thenReturn(true);
    doThrow(new RuntimeException("import failed"))
        .when(mockInternalTableDispatcher)
        .importTable(any(), any());

    Assertions.assertDoesNotThrow(() -> hookDispatcher.renameTable(mockContext, request));

    verify(mockDispatcher).renameTable(mockContext, request);
    verify(mockInternalTableDispatcher).importTable(any(), any());
    verify(mockTableDispatcher, never()).importTable(any(), any());
  }

  @Test
  public void testRenameTableIgnoresNoSuchEntityException() throws IOException {
    TableIdentifier source = TableIdentifier.of("schema1", "old_table");
    TableIdentifier dest = TableIdentifier.of("schema2", "new_table");
    RenameTableRequest request =
        RenameTableRequest.builder().withSource(source).withDestination(dest).build();

    doThrow(new NoSuchEntityException("Entity not found"))
        .when(mockEntityStore)
        .update(any(), any(), any(), any());

    // Should not throw exception
    Assertions.assertDoesNotThrow(() -> hookDispatcher.renameTable(mockContext, request));

    verify(mockDispatcher).renameTable(mockContext, request);
  }

  @Test
  public void testRenameTableThrowsRuntimeExceptionOnIOException() throws IOException {
    TableIdentifier source = TableIdentifier.of("schema1", "old_table");
    TableIdentifier dest = TableIdentifier.of("schema2", "new_table");
    RenameTableRequest request =
        RenameTableRequest.builder().withSource(source).withDestination(dest).build();

    doThrow(new IOException("IO error")).when(mockEntityStore).update(any(), any(), any(), any());

    RuntimeException exception =
        Assertions.assertThrows(
            RuntimeException.class, () -> hookDispatcher.renameTable(mockContext, request));

    Assertions.assertTrue(exception.getMessage().contains("io exception when renaming table"));
    verify(mockDispatcher).renameTable(mockContext, request);
  }

  @Test
  public void testCreateTableThrowsWhenSetOwnerFails() {
    Namespace namespace = Namespace.of("test_schema");
    CreateTableRequest request =
        CreateTableRequest.builder().withName("test_table").withSchema(TABLE_SCHEMA).build();

    LoadTableResponse mockResponse = mock(LoadTableResponse.class);
    when(mockDispatcher.createTable(mockContext, namespace, request)).thenReturn(mockResponse);

    doThrow(new RuntimeException("Set owner failed"))
        .when(mockInternalOwnerDispatcher)
        .setOwner(any(), any(), any(), any());

    RuntimeException thrown =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> hookDispatcher.createTable(mockContext, namespace, request));
    Assertions.assertEquals("Set owner failed", thrown.getMessage());
    verify(mockDispatcher).createTable(mockContext, namespace, request);
    verify(mockOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
  }

  @Test
  public void testCreateTableSkipsImportAndOwnershipForStageCreate() {
    Namespace namespace = Namespace.of("test_schema");
    CreateTableRequest request =
        CreateTableRequest.builder()
            .withName("test_table")
            .withSchema(TABLE_SCHEMA)
            .stageCreate()
            .build();

    LoadTableResponse mockResponse = mock(LoadTableResponse.class);
    when(mockDispatcher.createTable(mockContext, namespace, request)).thenReturn(mockResponse);

    LoadTableResponse result = hookDispatcher.createTable(mockContext, namespace, request);

    Assertions.assertEquals(mockResponse, result);
    verify(mockDispatcher).createTable(mockContext, namespace, request);

    // Verify table import was NOT called for staged create
    verify(mockInternalTableDispatcher, never()).importTable(any(), any());
    verify(mockTableDispatcher, never()).importTable(any(), any());

    // Verify ownership was NOT set for staged create
    verify(mockInternalOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
    verify(mockOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
  }

  @Test
  public void testUpdateTableImportsAndSetsOwnershipForStagedCommit() {
    TableIdentifier tableId = TableIdentifier.of("test_schema", "test_table");
    // A staged create commit carries AssertTableDoesNotExist as its requirement.
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableDoesNotExist()), Collections.emptyList());
    LoadTableResponse mockResponse = mock(LoadTableResponse.class);

    when(mockDispatcher.updateTable(mockContext, tableId, request)).thenReturn(mockResponse);

    LoadTableResponse result = hookDispatcher.updateTable(mockContext, tableId, request);

    Assertions.assertEquals(mockResponse, result);
    verify(mockDispatcher).updateTable(mockContext, tableId, request);

    NameIdentifier gravitinoTableId =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(
            TEST_METALAKE, TEST_CATALOG, tableId, ":");
    verify(mockInternalTableDispatcher).importTable(eq(gravitinoTableId), any());
    verify(mockTableDispatcher, never()).importTable(any(), any());

    ArgumentCaptor<String> userCaptor = ArgumentCaptor.forClass(String.class);
    verify(mockInternalOwnerDispatcher)
        .setOwner(eq(TEST_METALAKE), any(), userCaptor.capture(), eq(Owner.Type.USER));
    verify(mockOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
    Assertions.assertEquals(TEST_USER, userCaptor.getValue());
  }

  /** The creator is available during import without a separate audit update. */
  @Test
  public void testCreateTableRecordsTheCreatorDuringImport() throws IOException {
    Namespace namespace = Namespace.of("test_schema");
    CreateTableRequest request =
        CreateTableRequest.builder().withName("test_table").withSchema(TABLE_SCHEMA).build();
    NameIdentifier identifier =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(
            TEST_METALAKE, TEST_CATALOG, TableIdentifier.of(namespace, "test_table"), ":");
    when(mockInternalTableDispatcher.importTable(eq(identifier), any()))
        .thenAnswer(
            invocation -> {
              AuditInfo audit = invocation.getArgument(1);
              Assertions.assertEquals(TEST_USER, audit.creator());
              Assertions.assertNotNull(audit.createTime());
              return null;
            });

    hookDispatcher.createTable(mockContext, namespace, request);

    verify(mockInternalTableDispatcher).importTable(eq(identifier), any());
    verify(mockEntityStore, never()).update(any(), any(), any(), any());
  }

  @Test
  public void testSchemaChangeCommitSyncsColumnsWhileRunningAsTheCommitter() throws IOException {
    when(mockEntityStore.get(any(), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenThrow(new NoSuchEntityException("Table not registered"));
    TableIdentifier tableId = TableIdentifier.of("test_schema", "test_table");
    Schema newSchema =
        new Schema(
            1,
            NestedField.required(1, "test_field", StringType.get()),
            NestedField.optional(2, "c", StringType.get()));
    UpdateTableRequest request =
        new UpdateTableRequest(
            Collections.emptyList(),
            Arrays.asList(
                new MetadataUpdate.AddSchema(newSchema), new MetadataUpdate.SetCurrentSchema(-1)));
    when(mockDispatcher.updateTable(mockContext, tableId, request))
        .thenReturn(mock(LoadTableResponse.class));

    hookDispatcher.updateTable(mockContext, tableId, request);

    verify(mockInternalTableDispatcher)
        .importTable(
            eq(
                IcebergIdentifierUtils.toGravitinoTableIdentifier(
                    TEST_METALAKE, TEST_CATALOG, tableId, ":")),
            any());
    verify(mockInternalOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
  }

  @Test
  void testColumnRenameUsesLastCommitAttemptWithoutAuthorization() throws IOException {
    IcebergTableHookDispatcher hooks =
        new IcebergTableHookDispatcher(mockDispatcher, mockNamespaceDispatcher, true);
    TableIdentifier table = TableIdentifier.of("db", "Orders");
    NameIdentifier ident = NameIdentifier.of(TEST_METALAKE, TEST_CATALOG, "db", "orders");
    NameIdentifier requested = NameIdentifier.of(TEST_METALAKE, TEST_CATALOG, "db", "Orders");
    TableEntity stored = mock(TableEntity.class);
    ColumnEntity before = mock(ColumnEntity.class);
    when(before.name()).thenReturn("before");
    when(before.id()).thenReturn(42L);
    when(stored.columns()).thenReturn(List.of(before));
    when(mockEntityStore.get(ident, Entity.EntityType.TABLE, TableEntity.class)).thenReturn(stored);
    UpdateTableRequest request =
        UpdateTableRequest.create(
            table, List.of(), List.of(new MetadataUpdate.SetCurrentSchema(2)));
    TableMetadata first = mock(TableMetadata.class);
    when(first.schema()).thenReturn(TABLE_SCHEMA);
    TableMetadata retry = mock(TableMetadata.class);
    when(retry.schema())
        .thenReturn(new Schema(1, NestedField.required(1, "before", StringType.get())));
    TableMetadata committed = mock(TableMetadata.class);
    when(committed.currentSchemaId()).thenReturn(2);
    when(committed.schema())
        .thenReturn(new Schema(2, NestedField.required(1, "after", StringType.get())));
    LoadTableResponse response = mock(LoadTableResponse.class);
    when(response.tableMetadata()).thenReturn(committed);
    when(mockDispatcher.updateTable(eq(mockContext), eq(table), any()))
        .thenAnswer(
            call -> {
              UpdateTableRequest tracked = call.getArgument(2);
              Assertions.assertEquals(table, tracked.identifier());
              tracked.requirements().forEach(r -> r.validate(first));
              tracked.requirements().forEach(r -> r.validate(retry));
              return response;
            });

    Assertions.assertSame(response, hooks.updateTable(mockContext, table, request));
    Assertions.assertTrue(request.requirements().isEmpty());
    verify(mockLockManager).createTreeLock(ident);
    InOrder order = inOrder(mockTreeLock, mockDispatcher, mockInternalTableDispatcher);
    order.verify(mockTreeLock).lock(LockType.WRITE);
    order.verify(mockDispatcher).updateTable(eq(mockContext), eq(table), any());
    order
        .verify(mockInternalTableDispatcher)
        .importTable(requested, AuditInfo.EMPTY, Map.of(42L, 1));
    order.verify(mockTreeLock).unlock();
  }

  @Test
  void testSchemaCommitDoesNotReplayRenameAgainstDifferentStoredLayout() throws IOException {
    TableIdentifier table = TableIdentifier.of("db", "t");
    NameIdentifier ident = NameIdentifier.of(TEST_METALAKE, TEST_CATALOG, "db", "t");
    TableEntity stored = mock(TableEntity.class);
    ColumnEntity other = mock(ColumnEntity.class);
    when(other.name()).thenReturn("different");
    when(stored.columns()).thenReturn(List.of(other));
    when(mockEntityStore.get(ident, Entity.EntityType.TABLE, TableEntity.class)).thenReturn(stored);
    TableMetadata base = mock(TableMetadata.class);
    when(base.schema()).thenReturn(TABLE_SCHEMA);
    TableMetadata committed = mock(TableMetadata.class);
    when(committed.currentSchemaId()).thenReturn(1);
    when(committed.schema())
        .thenReturn(new Schema(1, NestedField.required(1, "new_name", StringType.get())));
    LoadTableResponse response = mock(LoadTableResponse.class);
    when(response.tableMetadata()).thenReturn(committed);
    when(mockDispatcher.updateTable(eq(mockContext), eq(table), any()))
        .thenAnswer(
            call -> {
              UpdateTableRequest tracked = call.getArgument(2);
              tracked.requirements().forEach(r -> r.validate(base));
              return response;
            });
    hookDispatcher.updateTable(
        mockContext,
        table,
        new UpdateTableRequest(List.of(), List.of(new MetadataUpdate.SetCurrentSchema(1))));
    verify(mockInternalTableDispatcher).importTable(ident, AuditInfo.EMPTY, Map.of());
  }

  @Test
  void testFailedSchemaCommitDoesNotChangeColumns() throws IOException {
    TableIdentifier table = TableIdentifier.of("db", "t");
    when(mockEntityStore.get(any(), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(mock(TableEntity.class));
    UpdateTableRequest request =
        new UpdateTableRequest(List.of(), List.of(new MetadataUpdate.SetCurrentSchema(1)));
    when(mockDispatcher.updateTable(eq(mockContext), eq(table), any()))
        .thenThrow(new CommitFailedException("conflict"));

    Assertions.assertThrows(
        CommitFailedException.class, () -> hookDispatcher.updateTable(mockContext, table, request));
    verifyNoInteractions(mockInternalTableDispatcher);
    verify(mockTreeLock).unlock();
  }

  @Test
  void testDefaultAliasUsesSameRegistrationForSchemaCommitAndDrop() throws IOException {
    IcebergTableHookDispatcher hooks =
        new IcebergTableHookDispatcher(mockDispatcher, mockNamespaceDispatcher, true);
    when(mockContext.catalogName()).thenReturn(IcebergConstants.ICEBERG_REST_DEFAULT_CATALOG);
    TableIdentifier table = TableIdentifier.of("db", "Orders");
    NameIdentifier registered = NameIdentifier.of(TEST_METALAKE, TEST_CATALOG, "db", "orders");
    when(mockEntityStore.get(any(), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenReturn(mock(TableEntity.class));
    UpdateTableRequest request =
        new UpdateTableRequest(List.of(), List.of(new MetadataUpdate.SetCurrentSchema(1)));
    when(mockDispatcher.updateTable(eq(mockContext), eq(table), any()))
        .thenReturn(mock(LoadTableResponse.class));
    hooks.updateTable(mockContext, table, request);
    verify(mockEntityStore).get(registered, Entity.EntityType.TABLE, TableEntity.class);
    verify(mockInternalTableDispatcher)
        .importTable(
            NameIdentifier.of(TEST_METALAKE, TEST_CATALOG, "db", "Orders"),
            AuditInfo.EMPTY,
            Map.of());

    when(mockEntityStore.getTableIdForDrop(registered)).thenReturn(42L);
    hooks.dropTable(mockContext, table, true);
    InOrder order = inOrder(mockDispatcher, mockEntityStore);
    order.verify(mockEntityStore).getTableIdForDrop(registered);
    order.verify(mockDispatcher).dropTable(mockContext, table, true);
    order.verify(mockEntityStore).deleteTableIfIdMatches(registered, 42L);
    verify(mockDispatcher, never()).tableExists(any(), any());
    verifyNoInteractions(mockInternalOwnerDispatcher, mockNamespaceDispatcher);
  }

  @Test
  void testFailedDropKeepsRegistrationWithoutAuthorization() throws IOException {
    IcebergTableHookDispatcher hooks =
        new IcebergTableHookDispatcher(mockDispatcher, mockNamespaceDispatcher, true);
    TableIdentifier table = TableIdentifier.of("db", "orders");
    NameIdentifier ident = NameIdentifier.of(TEST_METALAKE, TEST_CATALOG, "db", "orders");
    when(mockEntityStore.getTableIdForDrop(ident)).thenReturn(42L);
    doThrow(new IllegalStateException("drop failed"))
        .when(mockDispatcher)
        .dropTable(mockContext, table, false);
    Assertions.assertThrows(
        IllegalStateException.class, () -> hooks.dropTable(mockContext, table, false));
    verify(mockEntityStore, never()).deleteTableIfIdMatches(ident, 42L);
    verify(mockEntityStore, never()).delete(any(), any());
  }

  @Test
  void testFailedRegistrationLookupStopsDropBeforeIceberg() throws IOException {
    IcebergTableHookDispatcher hooks =
        new IcebergTableHookDispatcher(mockDispatcher, mockNamespaceDispatcher, true);
    TableIdentifier table = TableIdentifier.of("db", "orders");
    when(mockEntityStore.getTableIdForDrop(any())).thenThrow(new IOException("lookup failed"));

    Assertions.assertThrows(
        RuntimeException.class, () -> hooks.dropTable(mockContext, table, false));
    verify(mockDispatcher, never()).dropTable(any(), any(), anyBoolean());
    verify(mockEntityStore, never()).deleteTableIfIdMatches(any(), anyLong());
  }

  @Test
  void testDropDoesNotRetryFailedCleanupByName() throws IOException {
    IcebergTableHookDispatcher hooks =
        new IcebergTableHookDispatcher(mockDispatcher, mockNamespaceDispatcher, true);
    TableIdentifier table = TableIdentifier.of("db", "orders");
    NameIdentifier ident = NameIdentifier.of(TEST_METALAKE, TEST_CATALOG, "db", "orders");
    when(mockEntityStore.getTableIdForDrop(ident)).thenReturn(42L);
    when(mockEntityStore.deleteTableIfIdMatches(ident, 42L))
        .thenThrow(new IOException("cleanup failed"));
    hooks.dropTable(mockContext, table, false);
    verify(mockDispatcher).dropTable(mockContext, table, false);
    verify(mockEntityStore).deleteTableIfIdMatches(ident, 42L);
    verify(mockEntityStore, never()).delete(any(), any());
  }

  @Test
  void testRegisteredTableHooksLeaveUnregisteredTablesAndOwnershipAlone() throws IOException {
    when(mockEntityStore.getTableIdForDrop(any()))
        .thenThrow(new NoSuchEntityException("Table not registered"));
    when(mockEntityStore.get(any(), eq(Entity.EntityType.TABLE), eq(TableEntity.class)))
        .thenThrow(new NoSuchEntityException("Table not registered"));
    IcebergTableHookDispatcher hooks =
        new IcebergTableHookDispatcher(mockDispatcher, mockNamespaceDispatcher, true);
    TableIdentifier table = TableIdentifier.of("db", "t");
    CreateTableRequest create =
        CreateTableRequest.builder().withName("t").withSchema(TABLE_SCHEMA).build();
    UpdateTableRequest staged =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableDoesNotExist()),
            List.of(new MetadataUpdate.AddSchema(TABLE_SCHEMA)));
    UpdateTableRequest update =
        new UpdateTableRequest(List.of(), List.of(new MetadataUpdate.SetCurrentSchema(1)));
    RenameTableRequest rename =
        RenameTableRequest.builder()
            .withSource(table)
            .withDestination(TableIdentifier.of("db", "t2"))
            .build();

    hooks.createTable(mockContext, table.namespace(), create);
    hooks.updateTable(mockContext, table, staged);
    hooks.updateTable(mockContext, table, update);
    hooks.renameTable(mockContext, rename);
    hooks.dropTable(mockContext, rename.destination(), false);

    verify(mockDispatcher).createTable(mockContext, table.namespace(), create);
    verify(mockDispatcher).updateTable(mockContext, table, staged);
    verify(mockDispatcher).updateTable(mockContext, table, update);
    verify(mockDispatcher).renameTable(mockContext, rename);
    verify(mockDispatcher).dropTable(mockContext, rename.destination(), false);
    verify(mockEntityStore, never()).deleteTableIfIdMatches(any(), anyLong());
    verify(mockEntityStore, never()).delete(any(), any());
    verifyNoInteractions(
        mockInternalTableDispatcher, mockInternalOwnerDispatcher, mockNamespaceDispatcher);
  }

  @Test
  public void testOnlySchemaUpdatesCountAsSchemaChanges() {
    Assertions.assertFalse(
        IcebergTableHookDispatcher.changesSchema(
            new UpdateTableRequest(
                Collections.emptyList(),
                Collections.singletonList(
                    new MetadataUpdate.SetProperties(ImmutableMap.of("k", "v"))))));
    Assertions.assertTrue(
        IcebergTableHookDispatcher.changesSchema(
            new UpdateTableRequest(
                Collections.emptyList(),
                Collections.singletonList(new MetadataUpdate.SetCurrentSchema(0)))));
  }

  @Test
  public void testUpdateTableSkipsImportForRegularUpdate() {
    TableIdentifier tableId = TableIdentifier.of("test_schema", "test_table");
    // Regular table update (e.g. property change): no AssertTableDoesNotExist requirement.
    // Import and ownership must NOT be triggered regardless of entity store state.
    UpdateTableRequest request =
        new UpdateTableRequest(Collections.emptyList(), Collections.emptyList());
    LoadTableResponse mockResponse = mock(LoadTableResponse.class);

    when(mockDispatcher.updateTable(mockContext, tableId, request)).thenReturn(mockResponse);

    LoadTableResponse result = hookDispatcher.updateTable(mockContext, tableId, request);

    Assertions.assertEquals(mockResponse, result);
    verify(mockDispatcher).updateTable(mockContext, tableId, request);

    // Verify table import was NOT called for a regular update
    verify(mockInternalTableDispatcher, never()).importTable(any(), any());
    verify(mockTableDispatcher, never()).importTable(any(), any());

    // Verify ownership was NOT set
    verify(mockInternalOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
    verify(mockOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
  }

  @Test
  public void testLoadTablePassesThrough() {
    TableIdentifier tableId = TableIdentifier.of("test_schema", "test_table");
    LoadTableResponse mockResponse = mock(LoadTableResponse.class);

    when(mockDispatcher.loadTable(mockContext, tableId)).thenReturn(mockResponse);

    LoadTableResponse result = hookDispatcher.loadTable(mockContext, tableId);

    Assertions.assertEquals(mockResponse, result);
    verify(mockDispatcher).loadTable(mockContext, tableId);
  }

  @Test
  public void testCreateTablePropagatesImportFailure() {
    Namespace namespace = Namespace.of("test_schema");
    CreateTableRequest request =
        CreateTableRequest.builder().withName("test_table").withSchema(TABLE_SCHEMA).build();

    LoadTableResponse mockResponse = mock(LoadTableResponse.class);
    when(mockDispatcher.createTable(mockContext, namespace, request)).thenReturn(mockResponse);

    // Import failure (the importTable call) must propagate so the caller learns the table exists in
    // Iceberg but is not registered in Gravitino. setOwner is therefore unreachable.
    doThrow(new RuntimeException("Import failed"))
        .when(mockInternalTableDispatcher)
        .importTable(any(), any());

    RuntimeException thrown =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> hookDispatcher.createTable(mockContext, namespace, request));

    Assertions.assertEquals("Import failed", thrown.getMessage());
    verify(mockDispatcher).createTable(mockContext, namespace, request);
    verify(mockInternalTableDispatcher).importTable(any(), any());
    verify(mockTableDispatcher, never()).importTable(any(), any());
    verify(mockInternalOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
    verify(mockOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
  }
}
