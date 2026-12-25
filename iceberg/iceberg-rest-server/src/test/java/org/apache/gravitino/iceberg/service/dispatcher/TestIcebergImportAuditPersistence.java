/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.iceberg.service.dispatcher;

import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.TestCatalog;
import org.apache.gravitino.TestTable;
import org.apache.gravitino.authorization.OwnerDispatcher;
import org.apache.gravitino.cache.NoOpsCache;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.EntityCombinedTable;
import org.apache.gravitino.catalog.ExternalTableIdentity;
import org.apache.gravitino.catalog.SchemaOperationDispatcher;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.TableNormalizeDispatcher;
import org.apache.gravitino.catalog.TableOperationDispatcher;
import org.apache.gravitino.catalog.ViewOperationDispatcher;
import org.apache.gravitino.connector.SupportsExternalId;
import org.apache.gravitino.connector.TestCatalogOperations;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.iceberg.service.IcebergCommitValidation;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.iceberg.service.provider.IcebergConfigProvider;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.meta.ViewEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.EntityChangeLogPoller;
import org.apache.gravitino.storage.relational.RelationalEntityStore;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.service.EntityIdService;
import org.apache.gravitino.tag.TagManager;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.CreateViewRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.CreateNamespaceResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadViewResponse;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StringType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.stubbing.Answer;

/** Exercises IRC hooks, core imports and real database writes together. */
public class TestIcebergImportAuditPersistence extends TestJDBCBackend {
  private static final String METALAKE = "audit_metalake";
  private static final String CATALOG = "audit_catalog";
  private static final AuditInfo ALICE =
      AuditInfo.builder().withCreator("alice").withCreateTime(Instant.EPOCH).build();

  @Nullable private static Object previousConfig;
  @Nullable private static Object previousIdGenerator;
  @Nullable private static Object previousIdResolver;

  @BeforeAll
  static void saveBackendExtensionGlobals() throws IllegalAccessException {
    previousConfig = FieldUtils.readField(GravitinoEnv.getInstance(), "config", true);
    previousIdGenerator = FieldUtils.readField(GravitinoEnv.getInstance(), "idGenerator", true);
    previousIdResolver =
        FieldUtils.readStaticField(EntityIdService.class, "entityIdResolver", true);
  }

  @AfterAll
  static void restoreBackendExtensionGlobals() throws IllegalAccessException {
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", previousConfig, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "idGenerator", previousIdGenerator, true);
    FieldUtils.writeStaticField(
        EntityIdService.class, "entityIdResolver", previousIdResolver, true);
  }

  @TestTemplate
  void testTableHookFillsAuditAfterOrdinaryLoad() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier schema = f.ident("table_schema");
      f.schemas.createSchema(schema, "", Map.of("k1", "v1", "k2", "v2"));
      NameIdentifier table = NameIdentifier.of(METALAKE, CATALOG, schema.name(), "table");
      IcebergTableOperationDispatcher backendDispatcher =
          mock(IcebergTableOperationDispatcher.class);
      CreateTableRequest request = mock(CreateTableRequest.class);
      when(request.name()).thenReturn(table.name());
      Namespace namespace = Namespace.of(schema.name());
      when(backendDispatcher.createTable(f.context, namespace, request))
          .thenAnswer(
              call -> {
                f.source.createTable(
                    table,
                    new Column[] {Column.of("col", Types.StringType.get())},
                    "",
                    Map.of(),
                    new Transform[0],
                    Distributions.NONE,
                    new SortOrder[0],
                    Indexes.EMPTY_INDEXES);
                FieldUtils.writeField(
                    f.source.loadTable(table), "auditInfo", AuditInfo.EMPTY, true);
                f.tables.loadTable(table);
                Assertions.assertNull(
                    f.store
                        .get(table, Entity.EntityType.TABLE, TableEntity.class)
                        .auditInfo()
                        .creator());
                return mock(LoadTableResponse.class);
              });
      new IcebergTableHookDispatcher(
              backendDispatcher, mock(IcebergNamespaceOperationDispatcher.class))
          .createTable(f.context, namespace, request);
      TableEntity stored = f.store.get(table, Entity.EntityType.TABLE, TableEntity.class);
      Assertions.assertEquals("alice", stored.auditInfo().creator());
      Assertions.assertEquals(
          stored.auditInfo().creator(), stored.columns().get(0).auditInfo().creator());
      Assertions.assertEquals(
          stored.auditInfo().createTime(), stored.columns().get(0).auditInfo().createTime());
    }
  }

  @TestTemplate
  void testRecreatedTableDoesNotInheritColumnTagsWithoutAuthorization() throws Exception {
    try (Fixture f = new Fixture();
        InMemoryCatalog iceberg = new InMemoryCatalog()) {
      NameIdentifier schema = f.ident("recreate");
      f.schemas.createSchema(schema, "", Map.of("k1", "v1", "k2", "v2"));
      NameIdentifier table = NameIdentifier.of(METALAKE, CATALOG, schema.name(), "orders");
      TableIdentifier id = TableIdentifier.of(schema.name(), "Orders");
      f.install("internalTableDispatcher", new TableNormalizeDispatcher(f.tables, f.catalogs));
      iceberg.initialize("memory", Map.of());
      iceberg.createNamespace(id.namespace());
      Schema initial = new Schema(NestedField.optional(1, "a", StringType.get()));
      Column[] columns = {Column.of("a", Types.StringType.get())};
      IcebergTableOperationDispatcher backendDispatcher =
          mock(IcebergTableOperationDispatcher.class);
      IcebergTableHookDispatcher hooks =
          new IcebergTableHookDispatcher(
              backendDispatcher, mock(IcebergNamespaceOperationDispatcher.class), true);
      CreateTableRequest create =
          CreateTableRequest.builder().withName(id.name()).withSchema(initial).build();
      when(backendDispatcher.createTable(f.context, id.namespace(), create))
          .thenAnswer(
              call -> {
                f.source.createTable(
                    table,
                    columns,
                    "",
                    Map.of(),
                    new Transform[0],
                    Distributions.NONE,
                    new SortOrder[0],
                    Indexes.EMPTY_INDEXES);
                return CatalogHandlers.createTable(iceberg, id.namespace(), create);
              });
      doAnswer(
              call -> {
                Assertions.assertTrue(iceberg.dropTable(id));
                Assertions.assertTrue(f.source.dropTable(table));
                return null;
              })
          .when(backendDispatcher)
          .dropTable(f.context, id, false);
      when(backendDispatcher.tableExists(f.context, id))
          .thenAnswer(call -> iceberg.tableExists(id));
      when(backendDispatcher.updateTable(eq(f.context), eq(id), any()))
          .thenAnswer(
              call -> {
                UpdateTableRequest request = call.getArgument(2);
                LoadTableResponse response =
                    CatalogHandlers.updateTable(
                        iceberg, id, IcebergCommitValidation.withValidation(request));
                f.exposeFieldIds(table, response.tableMetadata().schema());
                return response;
              });

      LoadTableResponse original = hooks.createTable(f.context, id.namespace(), create);
      f.tables.loadTable(table);
      TableEntity registered = f.store.get(table, Entity.EntityType.TABLE, TableEntity.class);
      TagManager tags = new TagManager(RandomIdGenerator.INSTANCE, f.store);
      String parent = CATALOG + "." + schema.name() + ".orders";
      tags.createTag(METALAKE, "original", "", Map.of());
      tags.associateTagsForMetadataObject(
          METALAKE,
          MetadataObjects.of(parent, "a", MetadataObject.Type.COLUMN),
          new String[] {"original"},
          new String[0]);

      Assertions.assertEquals(1, tags.listMetadataObjectsForTag(METALAKE, "original").length);
      hooks.dropTable(f.context, id, false);
      Assertions.assertFalse(f.store.exists(table, Entity.EntityType.TABLE));
      LoadTableResponse replacement = hooks.createTable(f.context, id.namespace(), create);
      Assertions.assertNotEquals(
          original.tableMetadata().uuid(), replacement.tableMetadata().uuid());
      Assertions.assertEquals(1, replacement.tableMetadata().schema().findField("a").fieldId());
      hooks.updateTable(f.context, id, schemaChange(1, 1, "b"));
      Assertions.assertFalse(f.store.exists(table, Entity.EntityType.TABLE));
      f.tables.loadTable(table);

      TableEntity current = f.store.get(table, Entity.EntityType.TABLE, TableEntity.class);
      Assertions.assertNotEquals(registered.id(), current.id());
      Assertions.assertNotEquals(registered.columns().get(0).id(), current.columns().get(0).id());
      Assertions.assertEquals("b", current.columns().get(0).name());
      Assertions.assertArrayEquals(
          new String[0],
          tags.listTagsForMetadataObject(
              METALAKE, MetadataObjects.of(parent, "b", MetadataObject.Type.COLUMN)));
      Assertions.assertArrayEquals(
          new MetadataObject[0], tags.listMetadataObjectsForTag(METALAKE, "original"));
    }
  }

  @TestTemplate
  void testDropRetiresOldRegistrationEvenIfNameAlreadyRecreated() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      f.tables.loadTable(table);
      long oldId = f.store.getTableId(table);
      f.tagColumn(table, "original");
      TableIdentifier id = TableIdentifier.of("recreate", table.name());
      IcebergTableOperationDispatcher operations = mock(IcebergTableOperationDispatcher.class);
      doAnswer(
              call -> {
                Assertions.assertTrue(f.source.dropTable(table));
                // The name exists again before the dropping replica starts its cleanup.
                f.createSourceTable(table);
                return null;
              })
          .when(operations)
          .dropTable(f.context, id, false);
      when(operations.tableExists(f.context, id)).thenAnswer(call -> f.source.tableExists(table));

      f.dropWithoutAuthorization(operations, id);

      Assertions.assertFalse(f.store.exists(table, Entity.EntityType.TABLE));
      f.tables.loadTable(table);
      Assertions.assertNotEquals(oldId, f.store.getTableId(table));
      f.checkColumnTag(table, "original", false);
    }
  }

  @TestTemplate
  void testDropOfUnregisteredTablePreservesPeerImport() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      Assertions.assertFalse(f.store.exists(table, Entity.EntityType.TABLE));
      TableIdentifier id = TableIdentifier.of("recreate", table.name());
      IcebergTableOperationDispatcher operations = mock(IcebergTableOperationDispatcher.class);
      doAnswer(
              call -> {
                Assertions.assertTrue(f.source.dropTable(table));
                // A peer imports and tags the replacement before this replica can clean up.
                f.createSourceTable(table);
                f.tables.loadTable(table);
                f.tagColumn(table, "replacement");
                return null;
              })
          .when(operations)
          .dropTable(f.context, id, false);

      f.dropWithoutAuthorization(operations, id);

      f.checkColumnTag(table, "replacement", true);
    }
  }

  @TestTemplate
  void testDelayedDropCannotDeleteReplacementRegistration() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      f.tables.loadTable(table);
      long oldId = f.store.getTableId(table);
      TableIdentifier id = TableIdentifier.of("recreate", table.name());
      IcebergTableOperationDispatcher operations = mock(IcebergTableOperationDispatcher.class);
      doAnswer(
              call -> {
                Assertions.assertTrue(f.source.dropTable(table));
                return null;
              })
          .when(operations)
          .dropTable(f.context, id, false);
      doAnswer(
              call -> {
                // A peer has already retired the old registration and published a new one at this
                // name.
                Assertions.assertTrue(f.store.delete(table, Entity.EntityType.TABLE));
                f.createSourceTable(table);
                f.tables.loadTable(table);
                f.tagColumn(table, "replacement");
                return call.callRealMethod();
              })
          .when(f.store)
          .deleteTableIfMatches(eq(table), any());

      f.dropWithoutAuthorization(operations, id);
      f.tables.loadTable(table);

      Assertions.assertNotEquals(oldId, f.store.getTableId(table));
      f.checkColumnTag(table, "replacement", true);
    }
  }

  @TestTemplate
  void testDelayedDropPreservesPeerTagsAfterOrdinaryLoad() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      f.exposeFieldIds(table, singleField(1, "a"));
      f.tables.loadTable(table);
      long oldId = f.store.getTableId(table);
      f.tagColumn(table, "original");
      TableIdentifier id = TableIdentifier.of("recreate", table.name());
      IcebergTableOperationDispatcher operations = mock(IcebergTableOperationDispatcher.class);
      when(operations.tableUuid(f.context, id)).thenReturn("original-uuid");
      doAnswer(
              call -> {
                Assertions.assertTrue(f.source.dropTable(table));
                f.createSourceTable(table);
                f.exposeFieldIds(table, "new-uuid", singleField(1, "a"));
                f.tables.loadTable(table);
                f.tagColumn(table, "replacement");
                f.checkColumnTag(table, "replacement", true);
                return null;
              })
          .when(operations)
          .dropTable(f.context, id, false);

      f.dropWithoutAuthorization(operations, id);
      f.tables.loadTable(table);

      Assertions.assertNotEquals(oldId, f.store.getTableId(table));
      f.checkColumnTag(table, "replacement", true);
      Assertions.assertEquals(
          0,
          new TagManager(RandomIdGenerator.INSTANCE, f.store)
              .listMetadataObjectsForTag(METALAKE, "original")
              .length);
    }
  }

  private static Schema singleField(int id, String name) {
    return new Schema(NestedField.optional(id, name, StringType.get()));
  }

  @TestTemplate
  void testPeerRegistersOriginalBetweenLookupAndDrop() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      f.exposeFieldIds(table, singleField(1, "a"));
      TableIdentifier id = TableIdentifier.of("recreate", table.name());
      IcebergTableOperationDispatcher operations = mock(IcebergTableOperationDispatcher.class);
      when(operations.tableUuid(f.context, id)).thenReturn("original-uuid");
      doAnswer(
              call -> {
                f.tables.loadTable(table);
                f.tagColumn(table, "original");
                Assertions.assertTrue(f.source.dropTable(table));
                return null;
              })
          .when(operations)
          .dropTable(f.context, id, false);
      f.dropWithoutAuthorization(operations, id);
      Assertions.assertFalse(f.store.exists(table, Entity.EntityType.TABLE));
      f.createSourceTable(table);
      f.exposeFieldIds(table, "new-uuid", singleField(1, "a"));
      f.tables.loadTable(table);
      f.checkColumnTag(table, "original", false);
    }
  }

  @TestTemplate
  void testRenameMovesRegistrationWithoutAuthorization() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      NameIdentifier archived = NameIdentifier.of(table.namespace(), "archived");
      f.exposeFieldIds(table, singleField(1, "a"));
      Assertions.assertTrue(f.tables.loadTable(table).properties().isEmpty());
      long originalId = f.store.getTableId(table);
      f.tagColumn(table, "original");
      TableIdentifier id = TableIdentifier.of("recreate", table.name());
      RenameTableRequest rename =
          RenameTableRequest.builder()
              .withSource(id)
              .withDestination(TableIdentifier.of("recreate", archived.name()))
              .build();
      IcebergTableOperationDispatcher operations = mock(IcebergTableOperationDispatcher.class);
      IcebergTableHookDispatcher hooks =
          new IcebergTableHookDispatcher(
              operations, mock(IcebergNamespaceOperationDispatcher.class), true);
      when(operations.tableUuid(f.context, id)).thenReturn("original-uuid");
      doAnswer(
              call -> {
                Assertions.assertTrue(f.source.dropTable(table));
                f.createSourceTable(archived);
                f.exposeFieldIds(archived, singleField(1, "a"));
                return null;
              })
          .when(operations)
          .renameTable(f.context, rename);
      hooks.renameTable(f.context, rename);
      Assertions.assertEquals(originalId, f.store.getTableId(archived));
      Assertions.assertEquals(
          "original-uuid",
          ExternalTableIdentity.storedId(f.store.getTableForReconciliation(archived)));
      Assertions.assertFalse(f.store.exists(table, Entity.EntityType.TABLE));

      f.createSourceTable(table);
      f.exposeFieldIds(table, "replacement-uuid", singleField(1, "a"));
      when(operations.updateTable(eq(f.context), eq(id), any()))
          .thenAnswer(
              call -> {
                f.exposeFieldIds(table, "replacement-uuid", singleField(1, "b"));
                return mock(LoadTableResponse.class);
              });
      hooks.updateTable(f.context, id, schemaChange(1, 1, "b"));
      Assertions.assertFalse(f.store.exists(table, Entity.EntityType.TABLE));
      f.tables.loadTable(table);
      f.tables.loadTable(archived);
      f.checkColumnTag(archived, "original", true);
      Assertions.assertEquals(
          0,
          new TagManager(RandomIdGenerator.INSTANCE, f.store)
              .listTagsForMetadataObject(
                  METALAKE,
                  MetadataObjects.of(CATALOG + ".recreate.orders", "b", MetadataObject.Type.COLUMN))
              .length);
    }
  }

  @TestTemplate
  void testRenameMovesRegistrationCreatedDuringBackendRename() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      NameIdentifier archived = NameIdentifier.of(table.namespace(), "archived");
      f.exposeFieldIds(table, singleField(1, "a"));
      TableIdentifier id = TableIdentifier.of("recreate", table.name());
      RenameTableRequest rename =
          RenameTableRequest.builder()
              .withSource(id)
              .withDestination(TableIdentifier.of("recreate", archived.name()))
              .build();
      IcebergTableOperationDispatcher operations = mock(IcebergTableOperationDispatcher.class);
      when(operations.tableUuid(f.context, id)).thenReturn("original-uuid");
      doAnswer(
              call -> {
                f.tables.loadTable(table);
                f.tagColumn(table, "original");
                Assertions.assertTrue(f.source.dropTable(table));
                f.createSourceTable(archived);
                f.exposeFieldIds(archived, singleField(1, "a"));
                return null;
              })
          .when(operations)
          .renameTable(f.context, rename);
      new IcebergTableHookDispatcher(
              operations, mock(IcebergNamespaceOperationDispatcher.class), true)
          .renameTable(f.context, rename);
      Assertions.assertFalse(f.store.exists(table, Entity.EntityType.TABLE));
      f.checkColumnTag(archived, "original", true);
    }
  }

  @TestTemplate
  void testReplacementImportRethrowsConflictWhenPeerHasNotImported() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      f.exposeFieldIds(table, singleField(1, "a"));
      f.tables.loadTable(table);
      f.exposeFieldIds(table, "replacement-uuid", singleField(1, "a"));
      doReturn(false).when(f.store).deleteTableIfMatches(eq(table), any());
      Assertions.assertThrows(OptimisticLockException.class, () -> f.tables.loadTable(table));
    }
  }

  @TestTemplate
  void testReplacementImportReloadsRegistrationPublishedByPeer() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      f.exposeFieldIds(table, singleField(1, "a"));
      f.tables.loadTable(table);
      TableEntity old = f.store.getTableForReconciliation(table);
      f.exposeFieldIds(table, "replacement-uuid", singleField(1, "a"));
      f.tables.loadTable(table);
      TableEntity replacement = f.store.getTableForReconciliation(table);
      f.store.delete(table, Entity.EntityType.TABLE);
      f.store.put(old, false);
      doAnswer(
              call -> {
                f.store.delete(table, Entity.EntityType.TABLE);
                f.store.put(replacement, false);
                return false;
              })
          .when(f.store)
          .deleteTableIfMatches(eq(table), any());
      EntityCombinedTable result = (EntityCombinedTable) f.tables.loadTable(table);
      Assertions.assertEquals(replacement.id(), result.tableFromGravitino().id());
    }
  }

  @TestTemplate
  void testOrdinaryLoadRepairsSameNameReplacementAfterFailedImport() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      f.exposeFieldIds(table, singleField(1, "a"));
      f.tables.loadTable(table);
      f.tagColumn(table, "original");
      TableIdentifier id = TableIdentifier.of("recreate", table.name());
      IcebergTableOperationDispatcher operations = mock(IcebergTableOperationDispatcher.class);
      when(operations.updateTable(eq(f.context), eq(id), any()))
          .thenAnswer(
              call -> {
                f.exposeFieldIds(table, singleField(2, "a"));
                return mock(LoadTableResponse.class);
              });
      long originalColumn = f.store.getTableForReconciliation(table).columns().get(0).id();
      doThrow(new IOException("injected reconciliation failure"))
          .doCallRealMethod()
          .when(f.store)
          .update(eq(table), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
      new IcebergTableHookDispatcher(
              operations, mock(IcebergNamespaceOperationDispatcher.class), true)
          .updateTable(f.context, id, schemaChange(1, 2, "a"));
      // A tag lookup validates the column by loading the table, which would repair it here.
      Assertions.assertEquals(
          originalColumn, f.store.getTableForReconciliation(table).columns().get(0).id());
      f.tables.loadTable(table);
      Assertions.assertNotEquals(
          originalColumn, f.store.getTableForReconciliation(table).columns().get(0).id());
      f.checkColumnTag(table, "original", false);
    }
  }

  @TestTemplate
  void testDelayedOrdinaryLoadPreservesPeerColumnTag() throws Exception {
    checkDelayedOrdinaryLoadPreservesPeerColumnTag(true);
  }

  @TestTemplate
  void testRegistrationChangeBeforeReconciliationPreservesPeerColumnTag() throws Exception {
    checkDelayedOrdinaryLoadPreservesPeerColumnTag(false);
  }

  private void checkDelayedOrdinaryLoadPreservesPeerColumnTag(boolean pauseBeforeRegistrationRead)
      throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      f.exposeFieldIds(table, singleField(1, "a"));
      f.tables.loadTable(table);
      f.exposeFieldIds(table, singleField(1, "b"));

      TagManager tags = new TagManager(RandomIdGenerator.INSTANCE, f.store);
      MetadataObject c =
          MetadataObjects.of(CATALOG + ".recreate.orders", "c", MetadataObject.Type.COLUMN);
      tags.createTag(METALAKE, "peer", "", Map.of());
      AtomicBoolean peerImported = new AtomicBoolean();
      AtomicLong peerColumnId = new AtomicLong();
      Answer<Object> importOnPeer =
          call -> {
            if (peerImported.compareAndSet(false, true)) {
              // The original load has read [b#1]. Run the peer under a separate set of tree locks.
              LockManager localLocks = GravitinoEnv.getInstance().lockManager();
              f.install("lockManager", new LockManager(GravitinoEnv.getInstance().config()));
              try {
                f.exposeFieldIds(
                    table,
                    new Schema(
                        NestedField.optional(1, "b", StringType.get()),
                        NestedField.optional(2, "c", StringType.get())));
                f.tables.loadTable(table);
                tags.associateTagsForMetadataObject(
                    METALAKE, c, new String[] {"peer"}, new String[0]);
                TableEntity registered = f.store.getTableForReconciliation(table);
                peerColumnId.set(registered.columns().get(1).id());
              } finally {
                f.install("lockManager", localLocks);
              }
            }
            return call.callRealMethod();
          };
      if (pauseBeforeRegistrationRead) {
        doAnswer(importOnPeer).when(f.store).getTableForReconciliation(table);
      } else {
        doAnswer(importOnPeer)
            .when(f.store)
            .update(eq(table), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
      }

      f.tables.loadTable(table);
      f.tables.loadTable(table);

      Assertions.assertTrue(peerImported.get());
      TableEntity registered = f.store.getTableForReconciliation(table);
      Assertions.assertEquals(peerColumnId.get(), registered.columns().get(1).id().longValue());
      Assertions.assertArrayEquals(
          new String[] {"peer"}, tags.listTagsForMetadataObject(METALAKE, c));
      Assertions.assertArrayEquals(
          new MetadataObject[] {c}, tags.listMetadataObjectsForTag(METALAKE, "peer"));
    }
  }

  @TestTemplate
  void testRepeatedRenamesWithStaleLocalRegistration() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      f.exposeFieldIds(table, singleField(1, "a"));
      f.tables.loadTable(table);
      f.tagColumn(table, "original");
      TableEntity stale = f.store.getTableForReconciliation(table);
      f.exposeFieldIds(table, singleField(1, "b"));
      f.tables.loadTable(table);
      doReturn(stale).when(f.store).get(table, Entity.EntityType.TABLE, TableEntity.class);
      f.exposeFieldIds(table, singleField(1, "c"));
      f.tables.loadTable(table);
      TableEntity current = f.store.getTableForReconciliation(table);
      Assertions.assertEquals(stale.columns().get(0).id(), current.columns().get(0).id());
      Assertions.assertEquals("c", current.columns().get(0).name());
      Assertions.assertArrayEquals(
          new MetadataObject[] {
            MetadataObjects.of(CATALOG + ".recreate.orders", "c", MetadataObject.Type.COLUMN)
          },
          new TagManager(RandomIdGenerator.INSTANCE, f.store)
              .listMetadataObjectsForTag(METALAKE, "original"));
    }
  }

  @TestTemplate
  void testTwoSwapsBeforeEitherImportPreserveBothTags() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier table = f.createDropTestTable();
      Schema original =
          new Schema(
              NestedField.optional(1, "a", StringType.get()),
              NestedField.optional(2, "b", StringType.get()));
      f.exposeFieldIds(table, original);
      f.tables.loadTable(table);
      f.tagColumn(table, "original");
      TagManager tags = new TagManager(RandomIdGenerator.INSTANCE, f.store);
      MetadataObject b =
          MetadataObjects.of(CATALOG + ".recreate.orders", "b", MetadataObject.Type.COLUMN);
      tags.createTag(METALAKE, "second", "", Map.of());
      tags.associateTagsForMetadataObject(METALAKE, b, new String[] {"second"}, new String[0]);
      TableIdentifier id = TableIdentifier.of("recreate", table.name());
      IcebergTableOperationDispatcher backend = mock(IcebergTableOperationDispatcher.class);
      IcebergTableHookDispatcher hooks =
          new IcebergTableHookDispatcher(
              backend, mock(IcebergNamespaceOperationDispatcher.class), true);
      Schema swapped =
          new Schema(
              NestedField.optional(2, "a", StringType.get()),
              NestedField.optional(1, "b", StringType.get()));
      List<AuditInfo> imports = f.deferImports(table);
      for (Schema schema : List.of(swapped, original)) {
        UpdateTableRequest request =
            new UpdateTableRequest(
                List.of(),
                List.of(
                    new MetadataUpdate.AddSchema(schema), new MetadataUpdate.SetCurrentSchema(-1)));
        when(backend.updateTable(f.context, id, request))
            .thenAnswer(
                call -> {
                  f.exposeFieldIds(table, schema);
                  return mock(LoadTableResponse.class);
                });
        hooks.updateTable(f.context, id, request);
      }
      Assertions.assertEquals(2, imports.size());
      f.install("internalTableDispatcher", f.tables);
      for (AuditInfo audit : imports) {
        f.tables.importTable(table, audit);
        f.checkColumnTag(table, "original", true);
        Assertions.assertArrayEquals(
            new String[] {"second"}, tags.listTagsForMetadataObject(METALAKE, b));
        Assertions.assertArrayEquals(
            new MetadataObject[] {b}, tags.listMetadataObjectsForTag(METALAKE, "second"));
      }
    }
  }

  @TestTemplate
  void testMixedCaseHiveSchemaCommitKeepsTagsWithIcebergFields() throws Exception {
    try (Fixture f = new Fixture();
        InMemoryCatalog iceberg = new InMemoryCatalog()) {
      NameIdentifier schema = f.ident("tag_schema");
      f.schemas.createSchema(schema, "", Map.of("k1", "v1", "k2", "v2"));
      // The test catalog folds table names like the Iceberg Hive backend.
      f.install("internalTableDispatcher", new TableNormalizeDispatcher(f.tables, f.catalogs));
      NameIdentifier table = NameIdentifier.of(METALAKE, CATALOG, schema.name(), "orders");
      TableIdentifier id = TableIdentifier.of(schema.name(), "Orders");
      iceberg.initialize("memory", Map.of());
      iceberg.createNamespace(id.namespace());
      Schema before =
          new Schema(
              NestedField.optional(1, "a", StringType.get()),
              NestedField.optional(2, "b", StringType.get()),
              NestedField.optional(3, "c", StringType.get()),
              NestedField.optional(4, "d", StringType.get()));
      iceberg.createTable(id, before);
      Column[] columns =
          before.columns().stream()
              .map(field -> Column.of(field.name(), Types.StringType.get()))
              .toArray(Column[]::new);
      f.tables.createTable(table, columns, "", Map.of("k1", "v1"), new Transform[0]);
      f.exposeFieldIds(table, before);
      TagManager tags = new TagManager(RandomIdGenerator.INSTANCE, f.store);
      String parent = CATALOG + "." + schema.name() + ".orders";
      for (Column column : columns) {
        String tag = "tag_" + column.name();
        tags.createTag(METALAKE, tag, "", Map.of());
        tags.associateTagsForMetadataObject(
            METALAKE,
            MetadataObjects.of(parent, column.name(), MetadataObject.Type.COLUMN),
            new String[] {tag},
            new String[0]);
      }

      // Mirror the committed schema in the fixture's external catalog. The name and type of
      // d stay the same, so only the change of field ID reveals the replacement.
      IcebergTableOperationDispatcher backendDispatcher =
          mock(IcebergTableOperationDispatcher.class);
      when(backendDispatcher.updateTable(eq(f.context), eq(id), any()))
          .thenAnswer(
              call -> {
                UpdateTableRequest tracked = call.getArgument(2);
                LoadTableResponse response =
                    CatalogHandlers.updateTable(
                        iceberg, id, IcebergCommitValidation.withValidation(tracked));
                f.exposeFieldIds(table, response.tableMetadata().schema());
                return response;
              });
      Schema after =
          new Schema(
              1,
              NestedField.optional(1, "renamed", StringType.get()),
              NestedField.optional(2, "c", StringType.get()),
              NestedField.optional(3, "b", StringType.get()),
              NestedField.optional(5, "d", StringType.get()));
      new IcebergTableHookDispatcher(
              backendDispatcher, mock(IcebergNamespaceOperationDispatcher.class))
          .updateTable(
              f.context,
              id,
              new UpdateTableRequest(
                  List.of(),
                  List.of(
                      new MetadataUpdate.AddSchema(after),
                      new MetadataUpdate.SetCurrentSchema(-1))));

      for (Map.Entry<String, String> entry :
          Map.of("renamed", "tag_a", "c", "tag_b", "b", "tag_c").entrySet()) {
        MetadataObject column =
            MetadataObjects.of(parent, entry.getKey(), MetadataObject.Type.COLUMN);
        Assertions.assertArrayEquals(
            new String[] {entry.getValue()}, tags.listTagsForMetadataObject(METALAKE, column));
        Assertions.assertArrayEquals(
            new MetadataObject[] {column},
            tags.listMetadataObjectsForTag(METALAKE, entry.getValue()));
      }
      Assertions.assertEquals(
          0,
          tags.listTagsForMetadataObject(
                  METALAKE, MetadataObjects.of(parent, "d", MetadataObject.Type.COLUMN))
              .length);
      Assertions.assertEquals(0, tags.listMetadataObjectsForTag(METALAKE, "tag_d").length);
    }
  }

  @TestTemplate
  void testOverlappingSchemaCommitsDoNotTransferTagsToReplacement() throws Exception {
    // A replaces a, B renames the replacement to c, then B imports before A.
    checkOverlappingCommits(schemaChange(1, 2, "a"), schemaChange(2, 2, "c"), "c", List.of(1, 0));
  }

  @TestTemplate
  void testRenameThenReplacementDoesNotTransferTags() throws Exception {
    // A renames a to b, B replaces b, then A imports before B.
    checkOverlappingCommits(schemaChange(1, 1, "b"), schemaChange(2, 2, "b"), "b", List.of(0, 1));
  }

  private void checkOverlappingCommits(
      UpdateTableRequest firstRequest,
      UpdateTableRequest secondRequest,
      String finalName,
      List<Integer> importOrder)
      throws Exception {
    try (Fixture f = new Fixture();
        InMemoryCatalog iceberg = new InMemoryCatalog()) {
      NameIdentifier schema = f.ident("overlap");
      f.schemas.createSchema(schema, "", Map.of("k1", "v1", "k2", "v2"));
      NameIdentifier table = NameIdentifier.of(METALAKE, CATALOG, schema.name(), "orders");
      TableIdentifier id = TableIdentifier.of(schema.name(), table.name());
      iceberg.initialize("memory", Map.of());
      iceberg.createNamespace(id.namespace());
      iceberg.createTable(id, new Schema(NestedField.optional(1, "a", StringType.get())));
      f.tables.createTable(
          table,
          new Column[] {Column.of("a", Types.StringType.get())},
          "",
          Map.of("k1", "v1"),
          new Transform[0]);
      TagManager tags = new TagManager(RandomIdGenerator.INSTANCE, f.store);
      String parent = CATALOG + "." + schema.name() + ".orders";
      tags.createTag(METALAKE, "original", "", Map.of());
      tags.associateTagsForMetadataObject(
          METALAKE,
          MetadataObjects.of(parent, "a", MetadataObject.Type.COLUMN),
          new String[] {"original"},
          new String[0]);

      IcebergTableOperationDispatcher backendDispatcher =
          mock(IcebergTableOperationDispatcher.class);
      IcebergNamespaceOperationDispatcher namespaces =
          mock(IcebergNamespaceOperationDispatcher.class);
      IcebergTableHookDispatcher first =
          new IcebergTableHookDispatcher(backendDispatcher, namespaces, true);
      IcebergTableHookDispatcher second =
          new IcebergTableHookDispatcher(backendDispatcher, namespaces, true);
      f.exposeFieldIds(table, iceberg.loadTable(id).schema());
      f.tables.loadTable(table);
      // Defer both imports so each replica observes the same stored column at commit time.
      List<AuditInfo> imports = f.deferImports(table);
      when(backendDispatcher.updateTable(eq(f.context), eq(id), any()))
          .thenAnswer(
              call -> {
                UpdateTableRequest tracked = call.getArgument(2);
                return CatalogHandlers.updateTable(
                    iceberg, id, IcebergCommitValidation.withValidation(tracked));
              });
      first.updateTable(f.context, id, firstRequest);
      second.updateTable(f.context, id, secondRequest);
      Schema latest = iceberg.loadTable(id).schema();
      Assertions.assertEquals(2, latest.findField(finalName).fieldId());
      Assertions.assertEquals(2, imports.size());
      f.exposeFieldIds(table, latest);
      f.install("internalTableDispatcher", f.tables);
      for (int index : importOrder) {
        f.tables.importTable(table, imports.get(index));
      }
      Assertions.assertEquals(
          finalName,
          f.store.get(table, Entity.EntityType.TABLE, TableEntity.class).columns().get(0).name());
      Assertions.assertArrayEquals(
          new String[0],
          tags.listTagsForMetadataObject(
              METALAKE, MetadataObjects.of(parent, finalName, MetadataObject.Type.COLUMN)));
      Assertions.assertEquals(0, tags.listMetadataObjectsForTag(METALAKE, "original").length);
    }
  }

  private static UpdateTableRequest schemaChange(int schemaId, int fieldId, String name) {
    Schema schema = new Schema(schemaId, NestedField.optional(fieldId, name, StringType.get()));
    return new UpdateTableRequest(
        List.of(),
        List.of(new MetadataUpdate.AddSchema(schema), new MetadataUpdate.SetCurrentSchema(-1)));
  }

  @TestTemplate
  void testTableAuditRecoveryPreservesColumnFields() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier schema = f.ident("column_audit_schema");
      f.schemas.createSchema(schema, "", Map.of("k1", "v1", "k2", "v2"));
      NameIdentifier table = NameIdentifier.of(METALAKE, CATALOG, schema.name(), "table");
      Column[] columns = {
        Column.of(
            "missing",
            Types.StringType.get(),
            "comment",
            false,
            false,
            Column.DEFAULT_VALUE_NOT_SET),
        Column.of("modified", Types.StringType.get()),
        Column.of("owned", Types.StringType.get())
      };
      f.source.createTable(
          table,
          columns,
          "",
          Map.of(),
          new Transform[0],
          Distributions.NONE,
          new SortOrder[0],
          Indexes.EMPTY_INDEXES);
      FieldUtils.writeField(f.source.loadTable(table), "auditInfo", AuditInfo.EMPTY, true);
      f.tables.loadTable(table);
      AuditInfo modified =
          AuditInfo.builder()
              .withCreateTime(Instant.EPOCH.plusSeconds(1))
              .withLastModifier("modifier")
              .withLastModifiedTime(Instant.EPOCH.plusSeconds(2))
              .build();
      AuditInfo owned =
          AuditInfo.builder()
              .withCreator("bob")
              .withCreateTime(Instant.EPOCH.plusSeconds(3))
              .withLastModifier("editor")
              .withLastModifiedTime(Instant.EPOCH.plusSeconds(4))
              .build();
      TableEntity before =
          f.store.update(
              table,
              TableEntity.class,
              Entity.EntityType.TABLE,
              current ->
                  TableEntity.builder()
                      .withId(current.id())
                      .withName(current.name())
                      .withNamespace(current.namespace())
                      .withComment(current.comment())
                      .withProperties(current.properties())
                      .withAuditInfo(current.auditInfo())
                      .withColumns(
                          current.columns().stream()
                              .map(
                                  column ->
                                      ColumnEntity.toColumnEntity(
                                          columns[column.position()],
                                          column.position(),
                                          column.id(),
                                          "modified".equals(column.name())
                                              ? modified
                                              : "owned".equals(column.name())
                                                  ? owned
                                                  : AuditInfo.EMPTY))
                              .collect(Collectors.toList()))
                      .build());
      f.tables.importTable(table, ALICE);
      TableEntity stored = f.store.get(table, Entity.EntityType.TABLE, TableEntity.class);
      Map<String, ColumnEntity> storedColumns =
          stored.columns().stream().collect(Collectors.toMap(ColumnEntity::name, column -> column));
      Assertions.assertEquals("alice", stored.auditInfo().creator());
      Assertions.assertEquals("alice", storedColumns.get("missing").auditInfo().creator());
      Assertions.assertEquals(Instant.EPOCH, storedColumns.get("missing").auditInfo().createTime());
      Assertions.assertEquals("alice", storedColumns.get("modified").auditInfo().creator());
      Assertions.assertEquals(
          modified.createTime(), storedColumns.get("modified").auditInfo().createTime());
      Assertions.assertEquals(
          modified.lastModifier(), storedColumns.get("modified").auditInfo().lastModifier());
      Assertions.assertEquals(
          modified.lastModifiedTime(),
          storedColumns.get("modified").auditInfo().lastModifiedTime());
      Assertions.assertEquals(columns.length, storedColumns.size());
      for (ColumnEntity expected : before.columns()) {
        ColumnEntity actual = storedColumns.get(expected.name());
        if ("owned".equals(expected.name())) {
          Assertions.assertEquals(expected, actual);
        }
        Assertions.assertEquals(expected.id(), actual.id());
        Assertions.assertEquals(expected.name(), actual.name());
        Assertions.assertEquals(expected.position(), actual.position());
        Assertions.assertEquals(expected.dataType(), actual.dataType());
        Assertions.assertEquals(expected.comment(), actual.comment());
        Assertions.assertEquals(expected.nullable(), actual.nullable());
        Assertions.assertEquals(expected.autoIncrement(), actual.autoIncrement());
        Assertions.assertEquals(expected.defaultValue(), actual.defaultValue());
      }
    }
  }

  @TestTemplate
  void testTableImportReturnsRecreatedEntityWithoutOldAudit() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier schema = f.ident("recreated_table_schema");
      f.schemas.createSchema(schema, "", Map.of("k1", "v1", "k2", "v2"));
      NameIdentifier table = NameIdentifier.of(METALAKE, CATALOG, schema.name(), "table");
      f.source.createTable(
          table,
          new Column[] {Column.of("col", Types.StringType.get())},
          "",
          Map.of(),
          new Transform[0],
          Distributions.NONE,
          new SortOrder[0],
          Indexes.EMPTY_INDEXES);
      FieldUtils.writeField(f.source.loadTable(table), "auditInfo", AuditInfo.EMPTY, true);
      f.tables.loadTable(table);
      TableEntity observed = f.store.get(table, Entity.EntityType.TABLE, TableEntity.class);
      AtomicBoolean replaced = new AtomicBoolean();
      doAnswer(
              call -> {
                if (replaced.compareAndSet(false, true)) {
                  f.store.delete(table, Entity.EntityType.TABLE);
                  TableEntity recreated =
                      TableEntity.builder()
                          .withId(RandomIdGenerator.INSTANCE.nextId())
                          .withName(observed.name())
                          .withNamespace(observed.namespace())
                          .withColumns(
                              Arrays.asList(
                                  ColumnEntity.toColumnEntity(
                                      Column.of("col", Types.StringType.get()),
                                      0,
                                      RandomIdGenerator.INSTANCE.nextId(),
                                      AuditInfo.EMPTY)))
                          .withAuditInfo(AuditInfo.EMPTY)
                          .build();
                  f.store.put(recreated, false);
                }
                return call.callRealMethod();
              })
          .when(f.store)
          .update(eq(table), eq(TableEntity.class), eq(Entity.EntityType.TABLE), any());
      EntityCombinedTable imported = (EntityCombinedTable) f.tables.importTable(table, ALICE);
      Assertions.assertNull(imported.auditInfo().creator());
      TableEntity stored = f.store.get(table, Entity.EntityType.TABLE, TableEntity.class);
      Assertions.assertTrue(replaced.get());
      Assertions.assertNotEquals(observed.id(), stored.id());
      Assertions.assertEquals(stored.id(), imported.tableFromGravitino().id());
      Assertions.assertNull(stored.auditInfo().creator());
      Assertions.assertNull(stored.auditInfo().createTime());
      Assertions.assertNull(stored.columns().get(0).auditInfo().creator());
      Assertions.assertNull(f.tables.loadTable(table).auditInfo().creator());
    }
  }

  @TestTemplate
  void testViewHookFillsAuditAfterOrdinaryLoad() throws Exception {
    try (Fixture f = new Fixture()) {
      NameIdentifier schema = f.ident("view_schema");
      f.schemas.createSchema(schema, "", Map.of("k1", "v1", "k2", "v2"));
      NameIdentifier view = NameIdentifier.of(METALAKE, CATALOG, schema.name(), "view");
      IcebergViewOperationDispatcher backendDispatcher = mock(IcebergViewOperationDispatcher.class);
      CreateViewRequest request = mock(CreateViewRequest.class);
      when(request.name()).thenReturn(view.name());
      Namespace namespace = Namespace.of(schema.name());
      when(backendDispatcher.createView(f.context, namespace, request))
          .thenAnswer(
              call -> {
                f.source.views.put(view, sourceView(view.name(), Map.of()));
                f.views.loadView(view);
                return mock(LoadViewResponse.class);
              });
      new IcebergViewHookDispatcher(
              backendDispatcher, mock(IcebergNamespaceOperationDispatcher.class), METALAKE)
          .createView(f.context, namespace, request);
      Assertions.assertEquals(
          "alice",
          f.store.get(view, Entity.EntityType.VIEW, ViewEntity.class).auditInfo().creator());
    }
  }

  @TestTemplate
  void testNamespaceHookAuditsOnlyCreatedNamespaces() throws Exception {
    try (Fixture f = new Fixture()) {
      for (int scenario = 0; scenario < 3; scenario++) {
        boolean parentExists = scenario != 0;
        boolean knownAudit = scenario == 1;
        String root = "parent_" + scenario;
        Namespace parent = Namespace.of(root);
        Namespace leaf = Namespace.of(root, "leaf");
        if (parentExists) {
          f.createSourceSchema(
              root,
              knownAudit
                  ? AuditInfo.builder()
                      .withCreator("original")
                      .withCreateTime(Instant.EPOCH)
                      .build()
                  : AuditInfo.EMPTY);
        }
        IcebergNamespaceOperationDispatcher backendDispatcher =
            mock(IcebergNamespaceOperationDispatcher.class);
        when(backendDispatcher.namespaceExists(f.context, parent)).thenReturn(parentExists);
        CreateNamespaceRequest request =
            CreateNamespaceRequest.builder().withNamespace(leaf).build();
        when(backendDispatcher.createNamespace(f.context, request))
            .thenAnswer(
                call -> {
                  if (!parentExists) {
                    f.createSourceSchema(root, AuditInfo.EMPTY);
                  }
                  f.createSourceSchema(root + ":leaf", AuditInfo.EMPTY);
                  return mock(CreateNamespaceResponse.class);
                });
        AtomicBoolean ordinaryLoadWon = new AtomicBoolean();
        doAnswer(
                call -> {
                  // The backend branch lock has been released, but the hook has not imported yet.
                  if (ordinaryLoadWon.compareAndSet(false, true)) {
                    f.schemas.loadSchema(f.ident(root));
                    f.schemas.loadSchema(f.ident(root + ":leaf"));
                  }
                  return call.callRealMethod();
                })
            .when(f.schemas)
            .importSchema(any(), any());
        new IcebergNamespaceHookDispatcher(backendDispatcher).createNamespace(f.context, request);
        SchemaEntity parentEntity =
            f.store.get(f.ident(root), Entity.EntityType.SCHEMA, SchemaEntity.class);
        SchemaEntity leafEntity =
            f.store.get(f.ident(root + ":leaf"), Entity.EntityType.SCHEMA, SchemaEntity.class);
        Assertions.assertEquals(
            parentExists ? knownAudit ? "original" : null : "alice",
            parentEntity.auditInfo().creator());
        Assertions.assertEquals("alice", leafEntity.auditInfo().creator());
        Assertions.assertNotNull(leafEntity.auditInfo().createTime());
        if (parentExists) {
          Assertions.assertEquals(
              knownAudit ? Instant.EPOCH : null, parentEntity.auditInfo().createTime());
        }
      }
    }
  }

  private static View sourceView(String name, Map<String, String> properties) {
    View view = mock(View.class);
    when(view.name()).thenReturn(name);
    when(view.properties()).thenReturn(properties);
    when(view.auditInfo()).thenReturn(AuditInfo.EMPTY);
    when(view.columns()).thenReturn(new Column[0]);
    when(view.representations())
        .thenReturn(
            new Representation[] {
              SQLRepresentation.builder().withDialect("spark").withSql("SELECT 1").build()
            });
    return view;
  }

  private class Fixture implements AutoCloseable {
    private final Map<String, Object> previous = new HashMap<>();
    private final RelationalEntityStore store;
    private final CatalogManager catalogs;
    private final SecretManager secrets;
    private final SchemaOperationDispatcher schemas;
    private final TableOperationDispatcher tables;
    private final ViewOperationDispatcher views;
    private final TestCatalogOperations source;
    private final IcebergRequestContext context;
    private final Class<?> contextHolder;
    private final Object previousContext;

    private Fixture() throws Exception {
      Config config = new Config(false) {};
      config.set(Configs.CATALOG_LOAD_ISOLATED, false);
      config.set(Configs.CACHE_ENABLED, false);
      config.set(Configs.SCHEMA_SEPARATOR, ":");
      install("config", config);
      install("idGenerator", RandomIdGenerator.INSTANCE);
      install("lockManager", new LockManager(config));
      store = spy(new RelationalEntityStore());
      FieldUtils.writeField(store, "backend", backend, true);
      FieldUtils.writeField(store, "cache", new NoOpsCache(config), true);
      // The extension owns the real backend; background cache polling is outside these tests.
      FieldUtils.writeField(
          store, "entityChangeLogPoller", mock(EntityChangeLogPoller.class), true);
      createAndInsertMakeLake(METALAKE);
      secrets = new SecretManager(config);
      catalogs = new CatalogManager(config, store, RandomIdGenerator.INSTANCE, secrets);
      install("catalogManager", catalogs);
      install("entityStore", store);
      catalogs.createCatalog(
          NameIdentifier.of(METALAKE, CATALOG),
          Catalog.Type.RELATIONAL,
          "test",
          "",
          Map.of(
              TestCatalog.PROPERTY_KEY1,
              "v1",
              TestCatalog.PROPERTY_KEY2,
              "v2",
              TestCatalog.PROPERTY_KEY5_PREFIX + "1",
              "v3"));
      source =
          catalogs.doWithCatalog(
              NameIdentifier.of(METALAKE, CATALOG),
              c -> (TestCatalogOperations) ((TestCatalog) c).ops());
      schemas =
          spy(new SchemaOperationDispatcher(catalogs, store, RandomIdGenerator.INSTANCE, secrets));
      tables =
          new TableOperationDispatcher(
              catalogs, store, RandomIdGenerator.INSTANCE, () -> schemas, secrets);
      views =
          new ViewOperationDispatcher(
              catalogs, store, RandomIdGenerator.INSTANCE, () -> schemas, secrets);
      install("internalSchemaDispatcher", schemas);
      install("internalTableDispatcher", tables);
      install("internalViewDispatcher", views);
      install("internalOwnerDispatcher", mock(OwnerDispatcher.class));
      contextHolder =
          Arrays.stream(IcebergRESTServerContext.class.getDeclaredClasses())
              .filter(c -> c.getSimpleName().equals("InstanceHolder"))
              .findFirst()
              .orElseThrow();
      previousContext = FieldUtils.readStaticField(contextHolder, "INSTANCE", true);
      IcebergConfigProvider provider = mock(IcebergConfigProvider.class);
      when(provider.getMetalakeName()).thenReturn(METALAKE);
      when(provider.getDefaultCatalogName()).thenReturn(CATALOG);
      IcebergRESTServerContext.create(provider, false, false, true, null);
      context = mock(IcebergRequestContext.class);
      when(context.catalogName()).thenReturn(CATALOG);
      when(context.userName()).thenReturn("alice");
    }

    private NameIdentifier createDropTestTable() throws Exception {
      schemas.createSchema(ident("recreate"), "", Map.of("k1", "v1", "k2", "v2"));
      NameIdentifier table = NameIdentifier.of(METALAKE, CATALOG, "recreate", "orders");
      createSourceTable(table);
      return table;
    }

    private void createSourceTable(NameIdentifier table) {
      source.createTable(
          table,
          new Column[] {Column.of("a", Types.StringType.get())},
          "",
          Map.of(),
          new Transform[0],
          Distributions.NONE,
          new SortOrder[0],
          Indexes.EMPTY_INDEXES);
    }

    private void dropWithoutAuthorization(
        IcebergTableOperationDispatcher operations, TableIdentifier id) {
      new IcebergTableHookDispatcher(
              operations, mock(IcebergNamespaceOperationDispatcher.class), true)
          .dropTable(context, id, false);
    }

    private MetadataObject column(NameIdentifier table) {
      return MetadataObjects.of(
          CATALOG + ".recreate." + table.name(), "a", MetadataObject.Type.COLUMN);
    }

    private void tagColumn(NameIdentifier table, String tag) throws Exception {
      TagManager tags = new TagManager(RandomIdGenerator.INSTANCE, store);
      tags.createTag(METALAKE, tag, "", Map.of());
      tags.associateTagsForMetadataObject(
          METALAKE, column(table), new String[] {tag}, new String[0]);
    }

    private void checkColumnTag(NameIdentifier table, String tag, boolean expected)
        throws Exception {
      TagManager tags = new TagManager(RandomIdGenerator.INSTANCE, store);
      Assertions.assertArrayEquals(
          expected ? new String[] {tag} : new String[0],
          tags.listTagsForMetadataObject(METALAKE, column(table)));
      Assertions.assertArrayEquals(
          expected ? new MetadataObject[] {column(table)} : new MetadataObject[0],
          tags.listMetadataObjectsForTag(METALAKE, tag));
    }

    private List<AuditInfo> deferImports(NameIdentifier table) throws IllegalAccessException {
      TableDispatcher queued = mock(TableDispatcher.class);
      List<AuditInfo> imports = new ArrayList<>();
      when(queued.importTable(eq(table), any()))
          .thenAnswer(
              call -> {
                imports.add(call.getArgument(1));
                return null;
              });
      install("internalTableDispatcher", queued);
      return imports;
    }

    private void exposeFieldIds(NameIdentifier table, Schema schema) {
      exposeFieldIds(table, "original-uuid", schema);
    }

    private void exposeFieldIds(NameIdentifier table, String uuid, Schema schema) {
      TestTable snapshot =
          mock(
              TestTable.class,
              withSettings()
                  .extraInterfaces(SupportsExternalId.class)
                  .defaultAnswer(delegatesTo(source.loadTable(table))));
      doReturn(uuid).when((SupportsExternalId) snapshot).externalId();
      doReturn(schema.columns().stream().map(this::externalColumn).toArray(Column[]::new))
          .when(snapshot)
          .columns();
      source.replaceTable(table, snapshot);
    }

    private Column externalColumn(NestedField field) {
      Column column =
          mock(
              Column.class,
              withSettings()
                  .extraInterfaces(SupportsExternalId.class)
                  .defaultAnswer(delegatesTo(Column.of(field.name(), Types.StringType.get()))));
      doReturn(Integer.toString(field.fieldId())).when((SupportsExternalId) column).externalId();
      return column;
    }

    private void install(String field, Object value) throws IllegalAccessException {
      if (!previous.containsKey(field)) {
        previous.put(field, FieldUtils.readField(GravitinoEnv.getInstance(), field, true));
      }
      FieldUtils.writeField(GravitinoEnv.getInstance(), field, value, true);
    }

    private NameIdentifier ident(String schema) {
      return NameIdentifier.of(METALAKE, CATALOG, schema);
    }

    private void createSourceSchema(String name, AuditInfo audit) throws Exception {
      Object schema = source.createSchema(ident(name), "", Map.of("k1", "v1", "k2", "v2"));
      FieldUtils.writeField(schema, "auditInfo", audit, true);
    }

    /** {@inheritDoc} */
    @Override
    public void close() throws Exception {
      catalogs.close();
      secrets.close();
      FieldUtils.writeStaticField(contextHolder, "INSTANCE", previousContext, true);
      for (Map.Entry<String, Object> entry : previous.entrySet()) {
        FieldUtils.writeField(GravitinoEnv.getInstance(), entry.getKey(), entry.getValue(), true);
      }
    }
  }
}
