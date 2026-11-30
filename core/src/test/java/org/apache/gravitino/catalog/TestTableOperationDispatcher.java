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
package org.apache.gravitino.catalog;

import static org.apache.gravitino.Configs.TREE_LOCK_CLEAN_INTERVAL;
import static org.apache.gravitino.Configs.TREE_LOCK_MAX_NODE_IN_MEMORY;
import static org.apache.gravitino.Configs.TREE_LOCK_MIN_NODE_IN_MEMORY;
import static org.apache.gravitino.Entity.EntityType.SCHEMA;
import static org.apache.gravitino.Entity.EntityType.TABLE;
import static org.apache.gravitino.StringIdentifier.ID_KEY;
import static org.apache.gravitino.TestBasePropertiesMetadata.COMMENT_KEY;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.withSettings;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityFieldLimits;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.TestCatalog;
import org.apache.gravitino.TestColumn;
import org.apache.gravitino.TestTable;
import org.apache.gravitino.auth.AuthConstants;
import org.apache.gravitino.authorization.OwnerDispatcher;
import org.apache.gravitino.connector.GenericTable;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.connector.SupportsTableSourceIdentity;
import org.apache.gravitino.connector.TestCatalogOperations;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.connector.capability.CapabilityResult;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.hook.TableHookDispatcher;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.SupportsTableIdentifier;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.FunctionExpression;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.UnparsedExpression;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.po.ColumnPO;
import org.apache.gravitino.storage.relational.po.TablePO;
import org.apache.gravitino.storage.relational.utils.POConverters;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestTableOperationDispatcher extends TestOperationDispatcher {
  static TableOperationDispatcher tableOperationDispatcher;
  static SchemaOperationDispatcher schemaOperationDispatcher;

  /**
   * Existence checks keep live-source validation and import fallbacks without refreshing columns.
   *
   * @param scenario the source identity or failure to exercise
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "unchanged",
        "no-id",
        "missing",
        "missing-schema",
        "malformed",
        "changed",
        "cold",
        "failure"
      })
  public void testImportedTableExistenceUsesSourceIdentifier(String scenario) throws Exception {
    NameIdentifier schema =
        NameIdentifier.of(metalake, catalog, "table_existence_probe_" + scenario);
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(schema, "comment", props);
    NameIdentifier ident = NameIdentifier.of(metalake, catalog, schema.name(), "t");
    createTable(ident);
    TestCatalog base =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    Object original = base.ops();
    TestCatalogOperations source =
        mock(
            TestCatalogOperations.class,
            withSettings()
                .extraInterfaces(SupportsTableIdentifier.class)
                .defaultAnswer(delegatesTo(original)));
    Table table = ((TestCatalogOperations) original).loadTable(ident);
    doReturn(table).when(source).loadTable(ident);
    doReturn(table.properties().get(ID_KEY))
        .when((SupportsTableIdentifier) source)
        .loadTableIdentifier(ident);
    SupportsTableIdentifier probe = (SupportsTableIdentifier) source;
    if ("no-id".equals(scenario)) {
      doReturn(null).when(probe).loadTableIdentifier(ident);
    } else if ("missing".equals(scenario)) {
      doThrow(new NoSuchTableException("missing")).when(probe).loadTableIdentifier(ident);
    } else if ("missing-schema".equals(scenario)) {
      doThrow(new NoSuchSchemaException("missing schema")).when(probe).loadTableIdentifier(ident);
    } else if ("malformed".equals(scenario)) {
      doReturn("malformed").when(probe).loadTableIdentifier(ident);
    } else if ("changed".equals(scenario)) {
      doReturn(StringIdentifier.fromId(Long.MAX_VALUE).toString())
          .when(probe)
          .loadTableIdentifier(ident);
    } else if ("cold".equals(scenario)) {
      entityStore.delete(ident, TABLE);
    } else if ("failure".equals(scenario)) {
      doThrow(new IllegalStateException("metastore unavailable"))
          .when(probe)
          .loadTableIdentifier(ident);
    }
    FieldUtils.writeField(base, "ops", source, true);
    try {
      if ("failure".equals(scenario)) {
        Assertions.assertThrows(
            IllegalStateException.class, () -> tableOperationDispatcher.tableExists(ident));
      } else {
        Assertions.assertEquals(
            !scenario.startsWith("missing"), tableOperationDispatcher.tableExists(ident));
      }
      boolean fullLoad = List.of("cold", "malformed", "changed").contains(scenario);
      verify(source, times(fullLoad ? 1 : 0)).loadTable(ident);
      verify(probe, times("cold".equals(scenario) ? 0 : 1)).loadTableIdentifier(ident);
      if (!scenario.startsWith("missing") && !"failure".equals(scenario)) {
        Assertions.assertNotNull(entityStore.get(ident, TABLE, TableEntity.class));
      }
    } finally {
      FieldUtils.writeField(base, "ops", original, true);
    }
  }

  /**
   * Column validation refreshes external schema changes without disabling table probes.
   *
   * @param order the order of table and column validation
   * @throws Exception if setup or validation fails
   */
  @ParameterizedTest
  @ValueSource(strings = {"single", "table-first", "column-first"})
  public void testColumnValidationRefreshesExternalChanges(String order) throws Exception {
    NameIdentifier schema = NameIdentifier.of(metalake, catalog, "column_refresh_" + order);
    schemaOperationDispatcher.createSchema(schema, "comment", Map.of("k1", "v1", "k2", "v2"));
    NameIdentifier ident = NameIdentifier.of(metalake, catalog, schema.name(), "t");
    createTable(ident);
    TestCatalog base =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations original = (TestCatalogOperations) base.ops();
    TestCatalogOperations source =
        mock(
            TestCatalogOperations.class,
            withSettings()
                .extraInterfaces(SupportsTableIdentifier.class)
                .defaultAnswer(delegatesTo(original)));
    doReturn(original.loadTable(ident).properties().get(ID_KEY))
        .when((SupportsTableIdentifier) source)
        .loadTableIdentifier(ident);
    MetadataObject table =
        MetadataObjects.of(catalog + "." + schema.name(), "t", MetadataObject.Type.TABLE);
    MetadataObject column =
        MetadataObjects.of(table.fullName(), "external", MetadataObject.Type.COLUMN);
    List<MetadataObject> batch =
        "table-first".equals(order)
            ? List.of(table, column, column)
            : List.of(column, column, table);
    GravitinoEnv env = GravitinoEnv.getInstance();
    Object previous = FieldUtils.readField(env, "internalTableDispatcher", true);
    FieldUtils.writeField(base, "ops", source, true);
    FieldUtils.writeField(env, "internalTableDispatcher", tableOperationDispatcher, true);
    try {
      original.alterTable(
          ident, TableChange.addColumn(new String[] {"external"}, Types.StringType.get()));
      Assertions.assertTrue(tableOperationDispatcher.tableExists(ident));
      Assertions.assertTrue(
          entityStore.get(ident, TABLE, TableEntity.class).columns().stream()
              .noneMatch(c -> c.name().equals("external")));
      verify(source, never()).loadTable(ident);
      clearInvocations(source);
      if ("single".equals(order)) {
        MetadataObjectUtil.checkMetadataObject(metalake, column);
      } else {
        MetadataObjectUtil.checkMetadataObjects(metalake, batch);
      }
      ColumnEntity added =
          entityStore.get(ident, TABLE, TableEntity.class).columns().stream()
              .filter(c -> c.name().equals("external"))
              .findFirst()
              .orElseThrow();
      Assertions.assertTrue(added.id() > 0);
      verify(source, times(1)).loadTable(ident);
      original.alterTable(ident, TableChange.deleteColumn(new String[] {"external"}, false));
      clearInvocations(source);
      if ("single".equals(order)) {
        MetadataObjectUtil.checkMetadataObject(metalake, column);
      } else {
        MetadataObjectUtil.checkMetadataObjects(metalake, batch);
      }
      Assertions.assertTrue(
          entityStore.get(ident, TABLE, TableEntity.class).columns().stream()
              .noneMatch(c -> c.name().equals("external")));
      verify(source, times(1)).loadTable(ident);
    } finally {
      FieldUtils.writeField(base, "ops", original, true);
      FieldUtils.writeField(env, "internalTableDispatcher", previous, true);
    }
  }

  @BeforeAll
  public static void initialize() throws IOException, IllegalAccessException {
    schemaOperationDispatcher =
        new SchemaOperationDispatcher(catalogManager, entityStore, idGenerator, secretManager);
    tableOperationDispatcher =
        new TableOperationDispatcher(
            catalogManager,
            entityStore,
            idGenerator,
            () -> schemaOperationDispatcher,
            secretManager);

    Config config = mock(Config.class);
    doReturn(100000L).when(config).get(TREE_LOCK_MAX_NODE_IN_MEMORY);
    doReturn(1000L).when(config).get(TREE_LOCK_MIN_NODE_IN_MEMORY);
    doReturn(36000L).when(config).get(TREE_LOCK_CLEAN_INTERVAL);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalSchemaDispatcher", schemaOperationDispatcher, true);
  }

  /**
   * Imports write creation audit once and recover safely after competing imports or deletion.
   *
   * @param scenario the source audit and competing-import ordering to exercise
   */
  @ParameterizedTest
  @ValueSource(strings = {"missing", "reported", "modified", "load", "raced", "deleted"})
  public void testImportCreationAudit(String scenario) throws Exception {
    Instant importTime = Instant.EPOCH.plusSeconds(60);
    AuditInfo importAudit =
        AuditInfo.builder().withCreator("alice").withCreateTime(importTime).build();
    AuditInfo catalogAudit =
        "reported".equals(scenario)
            ? AuditInfo.builder().withCreator("catalog_user").withCreateTime(Instant.EPOCH).build()
            : "modified".equals(scenario)
                ? AuditInfo.builder()
                    .withCreateTime(Instant.EPOCH)
                    .withLastModifier("modifier")
                    .withLastModifiedTime(Instant.EPOCH)
                    .build()
                : AuditInfo.EMPTY;
    String expectedCreator =
        "reported".equals(scenario) ? "catalog_user" : "load".equals(scenario) ? null : "alice";
    Instant expectedTime =
        "reported".equals(scenario) || "modified".equals(scenario)
            ? Instant.EPOCH
            : "load".equals(scenario) ? null : importTime;
    NameIdentifier schemaIdent =
        NameIdentifier.of(metalake, catalog, "schema_import_audit_table_" + scenario);
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(schemaIdent, "comment", props);
    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations operations = (TestCatalogOperations) testCatalog.ops();
    NameIdentifier identifier =
        NameIdentifier.of(metalake, catalog, schemaIdent.name(), "table_import_audit");
    Column[] columns = {
      TestColumn.builder().withName("col").withPosition(0).withType(Types.StringType.get()).build()
    };
    tableOperationDispatcher.createTable(identifier, columns, "comment", props, new Transform[0]);
    TestTable catalogTable = (TestTable) operations.loadTable(identifier);
    FieldUtils.writeField(catalogTable, "auditInfo", catalogAudit, true);
    entityStore.delete(identifier, TABLE);
    clearInvocations(entityStore);

    if ("raced".equals(scenario) || "deleted".equals(scenario)) {
      tableOperationDispatcher.loadTable(identifier);
      clearInvocations(entityStore);
    }
    if ("deleted".equals(scenario)) {
      doAnswer(
              call -> {
                entityStore.delete(identifier, TABLE);
                throw new OptimisticLockException("Registration deleted during audit recovery");
              })
          .when(entityStore)
          .update(eq(identifier), eq(TableEntity.class), eq(TABLE), any());
    }
    Table loaded =
        "load".equals(scenario)
            ? tableOperationDispatcher.loadTable(identifier)
            : tableOperationDispatcher.importTable(identifier, importAudit);

    if ("deleted".equals(scenario)) {
      EntityCombinedTable combined = (EntityCombinedTable) loaded;
      Assertions.assertFalse(combined.imported());
      Assertions.assertNull(combined.tableFromGravitino());
      Assertions.assertNull(loaded.auditInfo().creator());
      Assertions.assertEquals(identifier.name(), loaded.name());
      Assertions.assertEquals("col", loaded.columns()[0].name());
      verify(entityStore, never()).put(any(TableEntity.class), anyBoolean());
      verify(entityStore).update(eq(identifier), eq(TableEntity.class), eq(TABLE), any());
      reset(entityStore);
      tableOperationDispatcher.loadTable(identifier);
      Assertions.assertNull(
          entityStore.get(identifier, TABLE, TableEntity.class).auditInfo().creator());
      return;
    }

    TableEntity imported = entityStore.get(identifier, TABLE, TableEntity.class);
    Assertions.assertEquals(expectedCreator, imported.auditInfo().creator());
    Assertions.assertEquals(expectedCreator, loaded.auditInfo().creator());
    Assertions.assertEquals(expectedTime, loaded.auditInfo().createTime());
    Assertions.assertEquals(
        "modified".equals(scenario) ? "modifier" : null, imported.auditInfo().lastModifier());
    Assertions.assertEquals(
        "modified".equals(scenario) ? Instant.EPOCH : null,
        imported.auditInfo().lastModifiedTime());
    Assertions.assertEquals(expectedTime, imported.auditInfo().createTime());
    for (ColumnEntity column : imported.columns()) {
      Assertions.assertEquals(expectedCreator, column.auditInfo().creator());
      Assertions.assertEquals(expectedTime, column.auditInfo().createTime());
    }
    if ("raced".equals(scenario)) {
      verify(entityStore, never()).put(any(TableEntity.class), anyBoolean());
      verify(entityStore).update(eq(identifier), eq(TableEntity.class), eq(TABLE), any());
    } else {
      verify(entityStore).put(any(TableEntity.class), anyBoolean());
      verify(entityStore, never()).update(any(), any(), any(), any());
    }

    clearInvocations(entityStore);
    tableOperationDispatcher.importTable(
        identifier,
        AuditInfo.builder().withCreator("bob").withCreateTime(importTime.plusSeconds(60)).build());
    Assertions.assertEquals(
        "load".equals(scenario) ? "bob" : expectedCreator,
        entityStore.get(identifier, TABLE, TableEntity.class).auditInfo().creator());
    Assertions.assertEquals(
        "load".equals(scenario) ? importTime.plusSeconds(60) : expectedTime,
        entityStore.get(identifier, TABLE, TableEntity.class).auditInfo().createTime());
    verify(entityStore, never()).put(any(), anyBoolean());
    if ("load".equals(scenario)) {
      verify(entityStore).update(eq(identifier), eq(TableEntity.class), eq(TABLE), any());
    } else {
      verify(entityStore, never()).update(any(), any(), any(), any());
    }
  }

  /** Explicit imports require audit information. */
  @Test
  public void testImportRejectsNullAudit() {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            tableOperationDispatcher.importTable(
                NameIdentifier.of(metalake, catalog, "schema", "missing"), null));
  }

  /** Checks blocked source DDL permits warm sibling metadata reads. */
  @Test
  public void testBlockedSourceDropDoesNotBlockSiblingMetadataReads() throws Exception {
    Namespace ns = Namespace.of(metalake, catalog, "drop_source_lock_scope");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(ns.levels()), "comment", Map.of("k1", "v1", "k2", "v2"));
    NameIdentifier target = NameIdentifier.of(ns, "target");
    NameIdentifier sibling = NameIdentifier.of(ns, "sibling");
    createTable(target);
    createTable(sibling);
    NameIdentifier completedDrop = NameIdentifier.of(ns, "completed_drop");
    createTable(completedDrop);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    TestCatalog base =
        catalogManager.doWithCatalog(NameIdentifier.of(metalake, catalog), c -> (TestCatalog) c);
    TestCatalogOperations original = (TestCatalogOperations) base.ops();
    TestCatalogOperations source = spy(original);
    FieldUtils.writeField(base, "ops", source, true);
    doAnswer(
            invocation -> {
              started.countDown();
              Assertions.assertTrue(release.await(5, TimeUnit.SECONDS));
              return invocation.callRealMethod();
            })
        .when(source)
        .dropTable(target);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    Future<Boolean> drop = executor.submit(() -> tableOperationDispatcher.dropTable(target));
    try {
      Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
      // Cleanup for a completed drop must not queue a schema writer behind the blocked drop.
      Assertions.assertTrue(
          executor
              .submit(() -> tableOperationDispatcher.dropTable(completedDrop))
              .get(3, TimeUnit.SECONDS));
      executor
          .submit(
              () -> {
                Assertions.assertEquals(2, tableOperationDispatcher.listTables(ns).length);
                Assertions.assertEquals(
                    "sibling", tableOperationDispatcher.loadTable(sibling).name());
              })
          .get(3, TimeUnit.SECONDS);
      Assertions.assertFalse(drop.isDone());
      release.countDown();
      Assertions.assertTrue(drop.get(5, TimeUnit.SECONDS));
    } finally {
      release.countDown();
      executor.shutdownNow();
      FieldUtils.writeField(base, "ops", original, true);
    }
  }

  @Test
  void testSchemaCleanupProbeFailureAndRecreatedSchemaPreserveRegistration() throws Exception {
    for (boolean failProbe : new boolean[] {true, false}) {
      Namespace ns = Namespace.of(metalake, catalog, "cleanup_probe_" + failProbe);
      NameIdentifier schemaIdent = NameIdentifier.of(ns.levels());
      schemaOperationDispatcher.createSchema(
          schemaIdent, "comment", Map.of("k1", "v1", "k2", "v2"));
      NameIdentifier tableIdent = NameIdentifier.of(ns, "t");
      createTable(tableIdent);
      TestCatalog base =
          catalogManager.doWithCatalog(NameIdentifier.of(metalake, catalog), c -> (TestCatalog) c);
      TestCatalogOperations original = (TestCatalogOperations) base.ops();
      TestCatalogOperations source = spy(original);
      FieldUtils.writeField(base, "ops", source, true);
      try {
        if (failProbe) {
          doThrow(new IllegalStateException("schema probe failed"))
              .when(source)
              .schemaExists(schemaIdent);
        } else {
          // The schema reappears between the read probe and the write-locked recheck.
          doReturn(false, true).when(source).schemaExists(schemaIdent);
        }
        clearInvocations(entityStore);
        Assertions.assertTrue(tableOperationDispatcher.dropTable(tableIdent));
        verify(source, times(failProbe ? 1 : 2)).schemaExists(schemaIdent);
        verify(entityStore, never()).delete(eq(schemaIdent), eq(SCHEMA), anyBoolean());
      } finally {
        FieldUtils.writeField(base, "ops", original, true);
      }
    }
  }

  /** Checks external comments preserve complete responses and column identities. */
  @Test
  public void testExternalCommentsAreProjectedForStorageAndPreservedInResponses() throws Exception {
    Namespace ns = Namespace.of(metalake, catalog, "external_comment_projection");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(ns.levels()), "comment", Map.of("k1", "v1", "k2", "v2"));
    NameIdentifier ident = NameIdentifier.of(ns, "native_table");
    String sourceComment = "a\0" + "😀".repeat(3000) + "tail";
    catalogManager.doWithCatalog(
        NameIdentifier.of(metalake, catalog),
        c -> {
          TestCatalogOperations ops = (TestCatalogOperations) c.ops();
          ops.createTable(
              ident,
              new Column[] {Column.of("c", Types.StringType.get(), sourceComment)},
              "comment",
              Map.of("k1", "v1", "k2", "v2"),
              new Transform[0]);
          return null;
        });
    Table imported = tableOperationDispatcher.loadTable(ident);
    Assertions.assertEquals(sourceComment, imported.columns()[0].comment());
    TableEntity stored = entityStore.get(ident, TABLE, TableEntity.class);
    String projection = ColumnEntity.commentForStorage(sourceComment);
    Assertions.assertEquals(projection, stored.columns().get(0).comment());
    Assertions.assertFalse(projection.contains("\0"));
    Assertions.assertTrue(projection.length() <= EntityFieldLimits.MAX_COLUMN_COMMENT_LENGTH);
    long columnId = stored.columns().get(0).id();
    // A second native comment change exercises the existing-column update path.
    String updated = "b\0" + "x".repeat(5000);
    catalogManager.doWithCatalog(
        NameIdentifier.of(metalake, catalog),
        c -> {
          ((TestCatalogOperations) c.ops())
              .alterTable(ident, TableChange.updateColumnComment(new String[] {"c"}, updated));
          return null;
        });
    Assertions.assertEquals(
        updated, tableOperationDispatcher.loadTable(ident).columns()[0].comment());
    TableEntity reloaded = entityStore.get(ident, TABLE, TableEntity.class);
    Assertions.assertEquals(columnId, reloaded.columns().get(0).id());
    Assertions.assertEquals(
        ColumnEntity.commentForStorage(updated), reloaded.columns().get(0).comment());
    clearInvocations(entityStore);
    Assertions.assertEquals(
        updated, tableOperationDispatcher.loadTable(ident).columns()[0].comment());
    String changedSuffix = updated + "different suffix";
    catalogManager.doWithCatalog(
        NameIdentifier.of(metalake, catalog),
        c -> {
          ((TestCatalogOperations) c.ops())
              .alterTable(
                  ident, TableChange.updateColumnComment(new String[] {"c"}, changedSuffix));
          return null;
        });
    Assertions.assertEquals(
        changedSuffix, tableOperationDispatcher.loadTable(ident).columns()[0].comment());
    verify(entityStore, never()).update(eq(ident), eq(TableEntity.class), eq(TABLE), any());
  }

  @Test
  void testColumnDifferenceUsesBoundedCommentProjection() throws Exception {
    Column source = Column.of("c", Types.StringType.get(), "a".repeat(5000));
    ColumnEntity stored = ColumnEntity.toColumnEntity(source, 0, 1L, AuditInfo.EMPTY);
    String same =
        (String)
            MethodUtils.invokeMethod(
                tableOperationDispatcher, true, "columnDifferenceContent", source, 0, stored);
    Assertions.assertEquals("", same);
    Column changed = Column.of("c", Types.StringType.get(), "b\0" + "b".repeat(5000));
    String difference =
        (String)
            MethodUtils.invokeMethod(
                tableOperationDispatcher, true, "columnDifferenceContent", changed, 0, stored);
    Assertions.assertFalse(difference.contains("\0"));
    Assertions.assertFalse(difference.contains("b".repeat(4097)));
    Assertions.assertTrue(difference.contains("b".repeat(4096)));
  }

  @Test
  void testUnicodeCommentsExceedingStorageFailBeforeSourceDdl() throws Exception {
    Namespace ns = Namespace.of(metalake, catalog, "unicode_comment_request");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(ns.levels()), "comment", Map.of("k1", "v1", "k2", "v2"));
    NameIdentifier ident = NameIdentifier.of(ns, "t");
    TestCatalog base =
        catalogManager.doWithCatalog(NameIdentifier.of(metalake, catalog), c -> (TestCatalog) c);
    TestCatalogOperations original = (TestCatalogOperations) base.ops();
    TestCatalogOperations source = spy(original);
    FieldUtils.writeField(base, "ops", source, true);
    try {
      for (String comment : new String[] {"a".repeat(4095) + "😀", "😀".repeat(4096)}) {
        IllegalArgumentException error =
            Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                    tableOperationDispatcher.createTable(
                        ident,
                        new Column[] {Column.of("c", Types.StringType.get(), comment)},
                        "comment",
                        Map.of("k1", "v1", "k2", "v2"),
                        new Transform[0]));
        Assertions.assertTrue(error.getMessage().contains("4096 UTF-16"));
      }
      verify(source, never()).createTable(any(), any(), any(), any(), any(Transform[].class));
      createTable(ident);
      clearInvocations(source);
      for (String comment : new String[] {"a".repeat(4095) + "😀", "😀".repeat(4096)}) {
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.alterTable(
                    ident,
                    TableChange.addColumn(
                        new String[] {"added"}, Types.StringType.get(), comment)));
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.alterTable(
                    ident, TableChange.updateColumnComment(new String[] {"col1"}, comment)));
      }
      verify(source, never()).alterTable(any(), any(TableChange[].class));
    } finally {
      FieldUtils.writeField(base, "ops", original, true);
    }
  }

  /** Checks invalid request comments cannot partially apply source DDL. */
  @Test
  public void testNulColumnCommentsFailBeforeSourceDdl() throws Exception {
    Namespace ns = Namespace.of(metalake, catalog, "nul_comment_request");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(ns.levels()), "comment", Map.of("k1", "v1", "k2", "v2"));
    NameIdentifier ident = NameIdentifier.of(ns, "t");
    IllegalArgumentException createError =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.createTable(
                    ident,
                    new Column[] {Column.of("c", Types.StringType.get(), "bad\0comment")},
                    "comment",
                    Map.of("k1", "v1", "k2", "v2"),
                    new Transform[0]));
    Assertions.assertTrue(createError.getMessage().contains("Column comment for c"));
    Assertions.assertFalse(tableOperationDispatcher.tableExists(ident));
    createTable(ident);
    IllegalArgumentException addError =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.alterTable(
                    ident,
                    TableChange.addColumn(
                        new String[] {"added"}, Types.StringType.get(), "bad\0comment")));
    Assertions.assertTrue(addError.getMessage().contains("Column comment for added"));
    IllegalArgumentException alterError =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.alterTable(
                    ident, TableChange.updateColumnComment(new String[] {"col1"}, "bad\0comment")));
    Assertions.assertTrue(alterError.getMessage().contains("Column comment for col1"));
    Assertions.assertEquals(1, tableOperationDispatcher.loadTable(ident).columns().length);
  }

  @Test
  void testManagedCreateOutcomeSkipsConcurrentExistOkOwnerInitialization() throws Exception {
    Namespace ns = Namespace.of(metalake, catalog, "managed_create_outcome");
    Map<String, String> props = Map.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(ns.levels()), "", props);
    NameIdentifier ident = NameIdentifier.of(ns, "t");
    TestCatalog source =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations originalOps = (TestCatalogOperations) source.ops();
    TestCatalogOperations operations = spy(originalOps);
    Capability originalCapability = source.capability();
    Capability managed =
        new Capability() {
          @Override
          public CapabilityResult managedStorage(Scope scope) {
            return scope == Scope.TABLE
                ? CapabilityResult.SUPPORTED
                : originalCapability.managedStorage(scope);
          }
        };
    doAnswer(
            invocation -> {
              try {
                return originalOps.loadTable(ident);
              } catch (NoSuchTableException e) {
                return invocation.callRealMethod();
              }
            })
        .when(operations)
        .createTable(eq(ident), any(), any(), any(), any(), any(), any(), any());
    FieldUtils.writeField(source, "capability", managed, true);
    FieldUtils.writeField(source, "ops", operations, true);
    OwnerDispatcher owners = mock(OwnerDispatcher.class);
    CountDownLatch initializing = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              initializing.countDown();
              Assertions.assertTrue(release.await(30, TimeUnit.SECONDS));
              return null;
            })
        .when(owners)
        .setOwner(any(), any(), any(), any());
    TableHookDispatcher hook = new TableHookDispatcher(tableOperationDispatcher, () -> owners);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<Table> first =
          executor.submit(() -> hook.createTable(ident, new Column[0], "", props));
      Assertions.assertTrue(initializing.await(30, TimeUnit.SECONDS));
      // The table exists, but its creator has not initialized ownership. A second create returning
      // it must not try to claim it, even though an owner lookup would still return empty.
      EntityCombinedTable existing =
          (EntityCombinedTable) hook.createTable(ident, new Column[0], "", props);
      Assertions.assertTrue(existing.createdTableId().isEmpty());
      Assertions.assertFalse(existing.properties().containsKey(ID_KEY));
      release.countDown();
      EntityCombinedTable created = (EntityCombinedTable) first.get(30, TimeUnit.SECONDS);
      long id = StringIdentifier.fromProperties(originalOps.loadTable(ident).properties()).id();
      Assertions.assertEquals(id, created.createdTableId().orElseThrow());
      verify(owners, times(1)).setOwner(eq(metalake), any(), any(), any());
      verify(owners, never()).getOwner(any(), any());
    } finally {
      release.countDown();
      executor.shutdownNow();
      Assertions.assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
      FieldUtils.writeField(source, "capability", originalCapability, true);
      FieldUtils.writeField(source, "ops", originalOps, true);
    }
  }

  @Test
  void testManagedCreateWithoutReturnedIdentifierUsesStoredIdentity() throws Exception {
    Namespace ns = Namespace.of(metalake, catalog, "managed_sanitized_create");
    Map<String, String> props = Map.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(ns.levels()), "", props);
    NameIdentifier ident = NameIdentifier.of(ns, "t");
    TestCatalog source =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations originalOps = (TestCatalogOperations) source.ops();
    TestCatalogOperations operations = spy(originalOps);
    Capability originalCapability = source.capability();
    Capability managed =
        new Capability() {
          @Override
          public CapabilityResult managedStorage(Scope scope) {
            return scope == Scope.TABLE
                ? CapabilityResult.SUPPORTED
                : originalCapability.managedStorage(scope);
          }
        };
    doAnswer(
            invocation -> {
              Table table;
              try {
                table = originalOps.loadTable(ident);
              } catch (NoSuchTableException e) {
                table = (Table) invocation.callRealMethod();
                TableEntity entity =
                    TableEntity.builder()
                        .withId(StringIdentifier.fromProperties(table.properties()).id())
                        .withName(ident.name())
                        .withNamespace(ns)
                        .withProperties(table.properties())
                        .withColumns(List.of())
                        .withAuditInfo(AuditInfo.EMPTY)
                        .build();
                entityStore.put(entity, false);
              }
              // A valid managed connector can drop the identifier from its returned table and keep
              // it in storage. The same result is used for a new table and for EXIST_OK.
              return GenericTable.builder()
                  .withName(table.name())
                  .withColumns(new Column[0])
                  .withPartitioning(new Transform[0])
                  .withDistribution(Distributions.NONE)
                  .withSortOrders(new SortOrder[0])
                  .withIndexes(Indexes.EMPTY_INDEXES)
                  .withProperties(StringIdentifier.newPropertiesWithoutId(table.properties()))
                  .withAuditInfo(AuditInfo.EMPTY)
                  .build();
            })
        .when(operations)
        .createTable(eq(ident), any(), any(), any(), any(), any(), any(), any());
    FieldUtils.writeField(source, "capability", managed, true);
    FieldUtils.writeField(source, "ops", operations, true);
    OwnerDispatcher owners = mock(OwnerDispatcher.class);
    TableHookDispatcher hook = new TableHookDispatcher(tableOperationDispatcher, () -> owners);
    try {
      EntityCombinedTable created =
          (EntityCombinedTable) hook.createTable(ident, new Column[0], "", props);
      long createdId = entityStore.get(ident, TABLE, TableEntity.class).id();
      Assertions.assertEquals(createdId, created.createdTableId().orElseThrow());
      Assertions.assertTrue(
          ((EntityCombinedTable) hook.createTable(ident, new Column[0], "", props))
              .createdTableId()
              .isEmpty());
      verify(owners, times(1)).setOwner(eq(metalake), any(), any(), any());

      // A replacement observed by the fallback belongs to another request.
      TableEntity replacement =
          TableEntity.builder()
              .withId(idGenerator.nextId())
              .withName(ident.name())
              .withNamespace(ns)
              .withColumns(List.of())
              .withAuditInfo(AuditInfo.EMPTY)
              .build();
      entityStore.delete(ident, TABLE);
      entityStore.put(replacement, false);
      Assertions.assertTrue(
          ((EntityCombinedTable) hook.createTable(ident, new Column[0], "", props))
              .createdTableId()
              .isEmpty());
      entityStore.delete(ident, TABLE);
      Assertions.assertTrue(
          ((EntityCombinedTable) hook.createTable(ident, new Column[0], "", props))
              .createdTableId()
              .isEmpty());
      verify(owners, times(1)).setOwner(any(), any(), any(), any());

      IOException failure = new IOException("entity store unavailable");
      doThrow(failure).when(entityStore).get(ident, TABLE, TableEntity.class);
      GravitinoRuntimeException error =
          Assertions.assertThrows(
              GravitinoRuntimeException.class,
              () -> hook.createTable(ident, new Column[0], "", props));
      Assertions.assertSame(failure, error.getCause());
      Assertions.assertTrue(error.getMessage().contains(ident.toString()));
      verify(owners, times(1)).setOwner(any(), any(), any(), any());
    } finally {
      FieldUtils.writeField(source, "capability", originalCapability, true);
      FieldUtils.writeField(source, "ops", originalOps, true);
    }
  }

  @Test
  public void testCreateAndListTables() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema41");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);

    NameIdentifier tableIdent1 = NameIdentifier.of(tableNs, "table1");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(1)
              .withType(Types.StringType.get())
              .build()
        };

    Table table1 =
        tableOperationDispatcher.createTable(
            tableIdent1, columns, "comment", props, new Transform[0]);
    Assertions.assertEquals(
        entityStore.get(tableIdent1, TABLE, TableEntity.class).id(),
        ((EntityCombinedTable) table1).createdTableId().orElseThrow());
    Assertions.assertEquals("table1", table1.name());
    Assertions.assertEquals("comment", table1.comment());
    testProperties(props, table1.properties());
    Assertions.assertEquals(0, table1.partitioning().length);
    testColumns(columns, table1.columns());

    // Test required table properties exception
    Map<String, String> illegalTableProperties =
        new HashMap<String, String>() {
          {
            put("k2", "v2");
          }
        };
    testPropertyException(
        () ->
            tableOperationDispatcher.createTable(
                tableIdent1, columns, "comment", illegalTableProperties, new Transform[0]),
        "Properties or property prefixes are required and must be set");

    // Test reserved table properties exception
    illegalTableProperties.put(COMMENT_KEY, "table comment");
    illegalTableProperties.put(ID_KEY, "gravitino.v1.uidfdsafdsa");
    testPropertyException(
        () ->
            tableOperationDispatcher.createTable(
                tableIdent1, columns, "comment", illegalTableProperties, new Transform[0]),
        "Properties or property prefixes are reserved and cannot be set",
        "comment",
        "gravitino.identifier");

    // Check if the Table entity is stored in the EntityStore
    TableEntity tableEntity = entityStore.get(tableIdent1, TABLE, TableEntity.class);
    Assertions.assertNotNull(tableEntity);
    Assertions.assertEquals("table1", tableEntity.name());

    Assertions.assertFalse(table1.properties().containsKey(ID_KEY));

    Optional<NameIdentifier> ident1 =
        Arrays.stream(tableOperationDispatcher.listTables(tableNs))
            .filter(s -> s.name().equals("table1"))
            .findFirst();
    Assertions.assertTrue(ident1.isPresent());

    // Source creation succeeds, but a failed registration must not be reported as success.
    IOException registrationFailure = new IOException("store unavailable");
    doThrow(registrationFailure).when(entityStore).put(any(), anyBoolean());
    NameIdentifier tableIdent2 = NameIdentifier.of(tableNs, "table2");
    GravitinoRuntimeException error =
        Assertions.assertThrows(
            GravitinoRuntimeException.class,
            () ->
                tableOperationDispatcher.createTable(
                    tableIdent2, columns, "comment", props, new Transform[0]));
    Assertions.assertSame(registrationFailure, error.getCause());
    Assertions.assertTrue(error.getMessage().contains(tableIdent2.toString()));
    Assertions.assertTrue(error.getMessage().contains("created in the external catalog"));
    Assertions.assertTrue(error.getMessage().contains("use loadTable to import it"));
    Assertions.assertTrue(error.getMessage().contains("Do not repeat createTable"));
    Assertions.assertFalse(entityStore.exists(tableIdent2, TABLE));
    catalogManager.doWithCatalog(
        NameIdentifier.of(metalake, catalog),
        source -> {
          Table created = ((TestCatalogOperations) source.ops()).loadTable(tableIdent2);
          Assertions.assertEquals("table2", created.name());
          Assertions.assertEquals("comment", created.comment());
          return null;
        });
    reset(entityStore);
    Assertions.assertThrows(
        TableAlreadyExistsException.class,
        () ->
            tableOperationDispatcher.createTable(
                tableIdent2, columns, "comment", props, new Transform[0]));
    Assertions.assertFalse(entityStore.exists(tableIdent2, TABLE));
    tableOperationDispatcher.loadTable(tableIdent2);
    Assertions.assertTrue(entityStore.exists(tableIdent2, TABLE));
  }

  @Test
  void testCreateTableReportsRegistrationConflict() throws Exception {
    NameIdentifier schema = NameIdentifier.of(metalake, catalog, "table_conflict_schema");
    schemaOperationDispatcher.createSchema(schema, "", Map.of("k1", "v1", "k2", "v2"));
    NameIdentifier ident = NameIdentifier.of(metalake, catalog, schema.name(), "conflicting_table");
    Column[] columns = {
      TestColumn.builder().withName("id").withPosition(0).withType(Types.IntegerType.get()).build()
    };
    EntityAlreadyExistsException conflict =
        new EntityAlreadyExistsException("concurrent registration");
    doThrow(conflict).when(entityStore).put(any(TableEntity.class), eq(true));
    try {
      TableAlreadyExistsException failure =
          Assertions.assertThrows(
              TableAlreadyExistsException.class,
              () ->
                  tableOperationDispatcher.createTable(
                      ident, columns, "", Map.of("k1", "v1", "k2", "v2"), new Transform[0]));
      Assertions.assertSame(conflict, failure.getCause());
      Assertions.assertTrue(failure.getMessage().contains(ident.toString()));
      Assertions.assertTrue(failure.getMessage().contains("reconcile"));
      Assertions.assertFalse(failure.getMessage().contains("use loadTable to import"));
      Table source =
          catalogManager
              .loadCatalogAndWrap(NameIdentifier.of(metalake, catalog))
              .doWithTableOps(ops -> ops.loadTable(ident));
      Assertions.assertEquals(ident.name(), source.name());
    } finally {
      reset(entityStore);
    }
  }

  @Test
  public void testCreateAndLoadTable() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema51");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);

    NameIdentifier tableIdent1 = NameIdentifier.of(tableNs, "table11");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(1)
              .withType(Types.StringType.get())
              .build()
        };

    Table table1 =
        tableOperationDispatcher.createTable(
            tableIdent1, columns, "comment", props, new Transform[0]);
    Table loadedTable1 = tableOperationDispatcher.loadTable(tableIdent1);
    Assertions.assertEquals(table1.name(), loadedTable1.name());
    Assertions.assertEquals(table1.comment(), loadedTable1.comment());
    testProperties(table1.properties(), loadedTable1.properties());
    Assertions.assertEquals(0, loadedTable1.partitioning().length);
    Assertions.assertArrayEquals(table1.columns(), loadedTable1.columns());
    // Audit info is gotten from the entity store
    Assertions.assertEquals(AuthConstants.ANONYMOUS_USER, loadedTable1.auditInfo().creator());

    // Case 2: Test if the table entity is not found in the entity store
    reset(entityStore);
    entityStore.delete(tableIdent1, TABLE);
    entityStore.delete(NameIdentifier.of(tableNs.levels()), SCHEMA);
    doThrow(new NoSuchEntityException(""))
        .when(entityStore)
        .get(any(), eq(Entity.EntityType.TABLE), any());
    Table loadedTable2 = tableOperationDispatcher.loadTable(tableIdent1);
    // Succeed to import the topic entity
    Assertions.assertTrue(entityStore.exists(NameIdentifier.of(tableNs.levels()), SCHEMA));
    Assertions.assertTrue(entityStore.exists(tableIdent1, TABLE));
    // Audit info is gotten from the catalog, not from the entity store
    Assertions.assertEquals("test", loadedTable2.auditInfo().creator());

    // Case 3: Test if the entity store is failed to get the table entity
    reset(entityStore);
    entityStore.delete(tableIdent1, TABLE);
    entityStore.delete(NameIdentifier.of(tableNs.levels()), SCHEMA);
    doThrow(new IOException()).when(entityStore).get(any(), eq(Entity.EntityType.TABLE), any());
    Table loadedTable3 = tableOperationDispatcher.loadTable(tableIdent1);
    // Succeed to import the topic entity
    Assertions.assertTrue(entityStore.exists(NameIdentifier.of(tableNs.levels()), SCHEMA));
    Assertions.assertTrue(entityStore.exists(tableIdent1, TABLE));
    // Audit info is gotten from the catalog, not from the entity store
    Assertions.assertEquals("test", loadedTable3.auditInfo().creator());

    // Case 4: An external rename or conflicting path must not overwrite the stored identity.
    reset(entityStore);
    TableEntity storedBeforeConflict = entityStore.get(tableIdent1, TABLE, TableEntity.class);
    TableEntity mismatchedEntity =
        TableEntity.builder()
            .withId(1L)
            .withName("table11")
            .withNamespace(tableNs)
            .withAuditInfo(
                AuditInfo.builder().withCreator("gravitino").withCreateTime(Instant.now()).build())
            .build();
    doReturn(mismatchedEntity).when(entityStore).get(any(), eq(Entity.EntityType.TABLE), any());
    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> tableOperationDispatcher.loadTable(tableIdent1));
    Assertions.assertTrue(
        exception
            .getMessage()
            .contains("does not automatically reconcile conflicting external table registrations"));
    Assertions.assertTrue(
        exception
            .getMessage()
            .contains("metadata-only unregister of an individual external table"));
    Assertions.assertTrue(exception.getMessage().contains("force-drop and recreate"));
    Assertions.assertTrue(
        exception.getMessage().contains("privileges, tags, and other relationships"));
    Assertions.assertTrue(exception.getMessage().contains("catalog-specific recovery guidance"));
    verify(entityStore).put(any(TableEntity.class), eq(false));

    // The rejected import leaves the existing entity and its identity unchanged.
    reset(entityStore);
    TableEntity storedAfterConflict = entityStore.get(tableIdent1, TABLE, TableEntity.class);
    Assertions.assertEquals(storedBeforeConflict.id(), storedAfterConflict.id());
    Assertions.assertEquals(storedBeforeConflict.name(), storedAfterConflict.name());
  }

  @Test
  public void testTableOperationDispatcherRejectsNullSchemaDispatcherSupplier() {
    Assertions.assertThrows(
        NullPointerException.class,
        () ->
            new TableOperationDispatcher(
                catalogManager, entityStore, idGenerator, null, secretManager));
  }

  @Test
  void testImportTableAfterRegistrationDeletionReusesIdentifier() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_soft_deleted_table_identifier");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(tableNs.levels()), "comment", ImmutableMap.of("k1", "v1", "k2", "v2"));
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_soft_deleted_identifier");
    tableOperationDispatcher.createTable(
        tableIdent,
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        },
        "comment",
        ImmutableMap.of("k1", "v1"),
        new Transform[0]);
    TableEntity tableEntity = entityStore.get(tableIdent, TABLE, TableEntity.class);
    entityStore.delete(tableIdent, TABLE);

    reset(entityStore);
    Assertions.assertDoesNotThrow(() -> tableOperationDispatcher.loadTable(tableIdent));
    Assertions.assertEquals(
        tableEntity.id(), entityStore.get(tableIdent, TABLE, TableEntity.class).id());
    verify(entityStore).put(any(TableEntity.class), eq(false));
  }

  @Test
  public void testCreateTableFailsFastWhenSchemaDispatcherSupplierReturnsNull() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema-null-dispatcher");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);

    Supplier<SchemaDispatcher> nullSchemaDispatcherSupplier = () -> null;
    TableOperationDispatcher dispatcher =
        new TableOperationDispatcher(
            catalogManager, entityStore, idGenerator, nullSchemaDispatcherSupplier, secretManager);
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_null_dispatcher");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> dispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]));
    Assertions.assertEquals(
        "schemaDispatcherSupplier returned null. "
            + "SchemaDispatcher must be available for table operations.",
        exception.getMessage());
  }

  /** Verifies a cold table lookup preserves the missing-schema signal. */
  @Test
  public void testColdLoadWithMissingSchemaPreservesSchemaError() {
    NameIdentifier ident =
        NameIdentifier.of(metalake, catalog, "schema_missing_import", "missing_table");
    NoSuchSchemaException error =
        Assertions.assertThrows(
            NoSuchSchemaException.class, () -> tableOperationDispatcher.loadTable(ident));
    Assertions.assertTrue(error.getMessage().contains("schema_missing_import"));
    Assertions.assertFalse(tableOperationDispatcher.tableExists(ident));
  }

  /**
   * Verifies managed tables do not require external schema import when no registration is present.
   *
   * @throws Exception if fixture setup or concurrent verification fails
   */
  @Test
  public void testManagedTableWithoutStoreRowDoesNotImportSchema() throws Exception {
    Namespace ns = Namespace.of(metalake, catalog, "schema_managed_load");
    NameIdentifier ident = NameIdentifier.of(ns, "managed_table");
    TestCatalog source =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations operations = (TestCatalogOperations) source.ops();
    operations.createSchema(NameIdentifier.of(ns.levels()), "", Map.of());
    operations.createTable(
        ident,
        new Column[] {Column.of("col", Types.StringType.get())},
        "managed",
        Map.of(),
        new Transform[0],
        Distributions.NONE,
        new SortOrder[0],
        Indexes.EMPTY_INDEXES);
    Capability original = source.capability();
    Capability managed =
        new Capability() {
          @Override
          public CapabilityResult managedStorage(Scope scope) {
            return scope == Scope.TABLE
                ? CapabilityResult.SUPPORTED
                : original.managedStorage(scope);
          }
        };
    FieldUtils.writeField(source, "capability", managed, true);
    SchemaDispatcher schemaDispatcher = mock(SchemaDispatcher.class);
    TableOperationDispatcher dispatcher =
        new TableOperationDispatcher(
            catalogManager, entityStore, idGenerator, () -> schemaDispatcher, secretManager);
    try {
      clearInvocations(entityStore);
      Assertions.assertEquals("managed", dispatcher.loadTable(ident).comment());
      verify(entityStore, times(1)).get(ident, TABLE, TableEntity.class);
      verifyNoInteractions(schemaDispatcher);
      Assertions.assertFalse(entityStore.exists(ident, TABLE));
    } finally {
      FieldUtils.writeField(source, "capability", original, true);
    }
  }

  /**
   * Verifies a native table is imported from one source read and keeps its identity on warm loads.
   *
   * @param explicitImport whether to import with caller-provided audit information
   * @throws Exception if fixture setup or concurrent verification fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testNativeTableImportLoadsSourceOnce(boolean explicitImport) throws Exception {
    Namespace ns = Namespace.of(metalake, catalog, "schema_import_once_" + explicitImport);
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(ns.levels()), "", ImmutableMap.of("k1", "v1", "k2", "v2"));
    NameIdentifier ident = NameIdentifier.of(ns, "native_table");
    TestCatalog source =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations original = (TestCatalogOperations) source.ops();
    original.createTable(
        ident,
        new Column[] {Column.of("col", Types.StringType.get())},
        "native",
        Map.of(),
        new Transform[0],
        Distributions.NONE,
        new SortOrder[0],
        Indexes.EMPTY_INDEXES);
    FieldUtils.writeField(original.loadTable(ident), "auditInfo", AuditInfo.EMPTY, true);
    TestCatalogOperations operations = spy(original);
    FieldUtils.writeField(source, "ops", operations, true);
    try {
      AuditInfo importAudit =
          AuditInfo.builder().withCreator("alice").withCreateTime(Instant.EPOCH).build();
      Table loaded =
          explicitImport
              ? tableOperationDispatcher.importTable(ident, importAudit)
              : tableOperationDispatcher.loadTable(ident);
      Assertions.assertEquals("native", loaded.comment());
      Assertions.assertTrue(entityStore.exists(ident, TABLE));
      Assertions.assertEquals(explicitImport ? "alice" : null, loaded.auditInfo().creator());
      Assertions.assertEquals(
          explicitImport ? "alice" : null,
          entityStore.get(ident, TABLE, TableEntity.class).auditInfo().creator());
      verify(operations, times(1)).loadTable(ident);
      long importedId = entityStore.get(ident, TABLE, TableEntity.class).id();
      clearInvocations(entityStore);
      tableOperationDispatcher.loadTable(ident);
      // Accepted cost: the preflight and warm metadata path each read the registration.
      verify(entityStore, times(2)).get(ident, TABLE, TableEntity.class);
      verify(operations, times(2)).loadTable(ident);
      Assertions.assertEquals(importedId, entityStore.get(ident, TABLE, TableEntity.class).id());
      Assertions.assertEquals(
          explicitImport ? "alice" : null,
          entityStore.get(ident, TABLE, TableEntity.class).auditInfo().creator());
    } finally {
      FieldUtils.writeField(source, "ops", original, true);
    }
  }

  /**
   * Verifies importing a native table does not contend with a sibling table write lock.
   *
   * @throws Exception if fixture setup or concurrent verification fails
   */
  @Test
  public void testNativeImportDoesNotWaitForSiblingTableWriteLock() throws Exception {
    Namespace ns = Namespace.of(metalake, catalog, "schema_import_sibling");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(ns.levels()), "", ImmutableMap.of("k1", "v1", "k2", "v2"));
    NameIdentifier ident = NameIdentifier.of(ns, "native_table");
    TestCatalog source =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    ((TestCatalogOperations) source.ops())
        .createTable(
            ident,
            new Column[] {Column.of("col", Types.StringType.get())},
            "native",
            Map.of(),
            new Transform[0],
            Distributions.NONE,
            new SortOrder[0],
            Indexes.EMPTY_INDEXES);
    try (TreeLockTestSupport.HeldLock other =
        TreeLockTestSupport.HeldLock.acquire(
            NameIdentifier.of(ns, "other_table"), LockType.WRITE)) {
      TreeLockTestSupport.assertRunsConcurrentlyWith(
          other, () -> tableOperationDispatcher.loadTable(ident));
    }
    Assertions.assertTrue(entityStore.exists(ident, TABLE));
  }

  /**
   * Verifies a blocked source import leaves sibling cold and warm table loads available.
   *
   * @throws Exception if fixture setup or concurrent verification fails
   */
  @Test
  public void testSlowNativeImportAllowsSiblingColdAndWarmLoads() throws Exception {
    Namespace ns = Namespace.of(metalake, catalog, "schema_import_parallel");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(ns.levels()), "", ImmutableMap.of("k1", "v1", "k2", "v2"));
    NameIdentifier slow = NameIdentifier.of(ns, "slow_native");
    NameIdentifier cold = NameIdentifier.of(ns, "cold_native");
    NameIdentifier warm = NameIdentifier.of(ns, "warm_table");
    tableOperationDispatcher.createTable(
        warm,
        new Column[] {Column.of("col", Types.StringType.get())},
        "warm",
        ImmutableMap.of("k1", "v1", "k2", "v2"));
    TestCatalog source =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations original = (TestCatalogOperations) source.ops();
    for (NameIdentifier ident : new NameIdentifier[] {slow, cold}) {
      original.createTable(
          ident,
          new Column[] {Column.of("col", Types.StringType.get())},
          "native",
          Map.of(),
          new Transform[0],
          Distributions.NONE,
          new SortOrder[0],
          Indexes.EMPTY_INDEXES);
    }
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    TestCatalogOperations operations = spy(original);
    doAnswer(
            invocation -> {
              entered.countDown();
              Assertions.assertTrue(
                  release.await(30, TimeUnit.SECONDS), "Slow source was not released");
              return invocation.callRealMethod();
            })
        .when(operations)
        .loadTable(slow);
    FieldUtils.writeField(source, "ops", operations, true);
    ExecutorService executor = Executors.newFixedThreadPool(3);
    Future<Table> slowLoad = executor.submit(() -> tableOperationDispatcher.loadTable(slow));
    try {
      Assertions.assertTrue(entered.await(30, TimeUnit.SECONDS));
      Future<Table> coldLoad = executor.submit(() -> tableOperationDispatcher.loadTable(cold));
      Future<Table> warmLoad = executor.submit(() -> tableOperationDispatcher.loadTable(warm));
      Assertions.assertEquals(cold.name(), coldLoad.get(10, TimeUnit.SECONDS).name());
      Assertions.assertEquals(warm.name(), warmLoad.get(10, TimeUnit.SECONDS).name());
      Assertions.assertFalse(slowLoad.isDone());
      verify(operations, times(1)).loadTable(cold);
      verify(operations, times(1)).loadTable(warm);
    } finally {
      release.countDown();
      try {
        Assertions.assertEquals(slow.name(), slowLoad.get(30, TimeUnit.SECONDS).name());
        verify(operations, times(1)).loadTable(slow);
      } finally {
        executor.shutdownNow();
        Assertions.assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
        FieldUtils.writeField(source, "ops", original, true);
      }
    }
  }

  /**
   * Verifies the import write lock waits for a reader after the preflight read can complete.
   *
   * @throws Exception if fixture setup or concurrent verification fails
   */
  @Test
  public void testNativeImportWaitsForSameTableReadLock() throws Exception {
    Namespace ns = Namespace.of(metalake, catalog, "schema_import_same");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(ns.levels()), "", ImmutableMap.of("k1", "v1", "k2", "v2"));
    NameIdentifier ident = NameIdentifier.of(ns, "native_table");
    TestCatalog source =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    ((TestCatalogOperations) source.ops())
        .createTable(
            ident,
            new Column[] {Column.of("col", Types.StringType.get())},
            "native",
            Map.of(),
            new Transform[0],
            Distributions.NONE,
            new SortOrder[0],
            Indexes.EMPTY_INDEXES);
    try (TreeLockTestSupport.HeldLock same =
        TreeLockTestSupport.HeldLock.acquire(ident, LockType.READ)) {
      TreeLockTestSupport.assertWaitsFor(same, () -> tableOperationDispatcher.loadTable(ident));
    }
  }

  @Test
  public void testConcurrentImportTableReusesExistingEntity() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema52");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);

    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "tableConcurrent");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(1)
              .withType(Types.StringType.get())
              .build()
        };

    Table table =
        tableOperationDispatcher.createTable(
            tableIdent, columns, "comment", props, new Transform[0]);
    TableEntity importedTableEntity = entityStore.get(tableIdent, TABLE, TableEntity.class);

    AuditInfo concurrentAudit =
        AuditInfo.builder().withCreator("concurrent").withCreateTime(Instant.now()).build();
    TableEntity concurrentTableEntity =
        TableEntity.builder()
            .withId(importedTableEntity.id())
            .withName(tableIdent.name())
            .withNamespace(tableIdent.namespace())
            .withColumns(
                IntStream.range(0, table.columns().length)
                    .mapToObj(
                        i ->
                            ColumnEntity.toColumnEntity(table.columns()[i], i, 0L, concurrentAudit))
                    .collect(Collectors.toList()))
            .withAuditInfo(concurrentAudit)
            .build();

    // Simulate HA race: first two gets return not-found (so both the pre-import check and the
    // internalLoadTable inside importTable proceed to store.put), then put throws
    // EntityAlreadyExistsException, and the dispatcher-level retry sees the entity on the third
    // get.
    reset(entityStore);
    doThrow(new NoSuchEntityException("mock error"))
        .doThrow(new NoSuchEntityException("mock error"))
        .doReturn(concurrentTableEntity)
        .when(entityStore)
        .get(any(), eq(Entity.EntityType.TABLE), any());
    doThrow(new EntityAlreadyExistsException("mock conflict"))
        .when(entityStore)
        .put(any(), anyBoolean());

    Table loadedTable =
        Assertions.assertDoesNotThrow(() -> tableOperationDispatcher.loadTable(tableIdent));
    Assertions.assertEquals(tableIdent.name(), loadedTable.name());
    Assertions.assertEquals("comment", loadedTable.comment());
    verify(entityStore).put(any(TableEntity.class), eq(false));
  }

  @Test
  public void testImportWithoutStoredIdDoesNotOverwriteConcurrentImport() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_import_no_id");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_import_no_id");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };

    // Create the table outside Gravitino without a stored Gravitino id, so loading imports it
    // under a freshly generated id.
    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    ((TestCatalogOperations) testCatalog.ops())
        .createTable(
            tableIdent,
            columns,
            "comment",
            props,
            new Transform[0],
            Distributions.NONE,
            new SortOrder[0],
            Indexes.EMPTY_INDEXES);

    // A generated id carries no identity, so the import must not overwrite a registration another
    // node may have written for the same table meanwhile. A plain insert conflicts instead, and
    // loadTable reloads the winner's entity.
    reset(entityStore);
    try {
      tableOperationDispatcher.loadTable(tableIdent);
      verify(entityStore).put(any(TableEntity.class), eq(false));
      verify(entityStore, never()).put(any(TableEntity.class), eq(true));
    } finally {
      reset(entityStore);
    }
  }

  @Test
  public void testConcurrentImportTableFailsOnMismatchedIdentifier() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schemaConcurrentMismatch");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);

    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "tableConcurrentMismatch");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(1)
              .withType(Types.StringType.get())
              .build()
        };

    Table table =
        tableOperationDispatcher.createTable(
            tableIdent, columns, "comment", props, new Transform[0]);
    TableEntity importedTableEntity = entityStore.get(tableIdent, TABLE, TableEntity.class);

    AuditInfo concurrentAudit =
        AuditInfo.builder().withCreator("concurrent").withCreateTime(Instant.now()).build();
    TableEntity mismatchedTableEntity =
        TableEntity.builder()
            .withId(importedTableEntity.id() + 1)
            .withName(tableIdent.name())
            .withNamespace(tableIdent.namespace())
            .withColumns(
                IntStream.range(0, table.columns().length)
                    .mapToObj(
                        i ->
                            ColumnEntity.toColumnEntity(table.columns()[i], i, 0L, concurrentAudit))
                    .collect(Collectors.toList()))
            .withAuditInfo(concurrentAudit)
            .build();

    // Simulate genuine multi-catalog conflict: put fails, and the dispatcher-level retry finds
    // an entity with a mismatched ID (operateOnEntity returns null → imported=false → error
    // thrown).
    reset(entityStore);
    doThrow(new NoSuchEntityException("mock error"))
        .doThrow(new NoSuchEntityException("mock error"))
        .doReturn(mismatchedTableEntity)
        .when(entityStore)
        .get(any(), eq(Entity.EntityType.TABLE), any());
    doThrow(new EntityAlreadyExistsException("mock conflict"))
        .when(entityStore)
        .put(any(), anyBoolean());

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> tableOperationDispatcher.loadTable(tableIdent));
    Assertions.assertTrue(
        exception
            .getMessage()
            .contains("does not automatically reconcile conflicting external table registrations"));
    Assertions.assertTrue(exception.getMessage().contains("catalog-specific recovery guidance"));
    verify(entityStore).put(any(TableEntity.class), eq(false));
  }

  @Test
  public void testCreateAndAlterTable() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema61");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);

    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table21");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(1)
              .withType(Types.StringType.get())
              .build()
        };

    Table table =
        tableOperationDispatcher.createTable(
            tableIdent, columns, "comment", props, new Transform[0]);

    // Test immutable table properties
    TableChange[] illegalChange =
        new TableChange[] {TableChange.setProperty(COMMENT_KEY, "new comment")};
    testPropertyException(
        () -> tableOperationDispatcher.alterTable(tableIdent, illegalChange),
        "Property comment is immutable or reserved, cannot be set");

    TableChange[] changes =
        new TableChange[] {TableChange.setProperty("k3", "v3"), TableChange.removeProperty("k1")};

    Table alteredTable = tableOperationDispatcher.alterTable(tableIdent, changes);
    Assertions.assertEquals(table.name(), alteredTable.name());
    Assertions.assertEquals(table.comment(), alteredTable.comment());
    Map<String, String> expectedProps = ImmutableMap.of("k2", "v2", "k3", "v3");
    testProperties(expectedProps, alteredTable.properties());
    // Audit info is gotten from gravitino entity store
    Assertions.assertEquals(AuthConstants.ANONYMOUS_USER, alteredTable.auditInfo().creator());
    Assertions.assertEquals(AuthConstants.ANONYMOUS_USER, alteredTable.auditInfo().lastModifier());

    // Case 2: Test if the table entity is not found in the entity store
    reset(entityStore);
    doThrow(new NoSuchEntityException("")).when(entityStore).update(any(), any(), any(), any());
    Table alteredTable2 = tableOperationDispatcher.alterTable(tableIdent, changes);
    // Audit info is gotten from the catalog, not from the entity store
    Assertions.assertEquals("test", alteredTable2.auditInfo().creator());
    Assertions.assertEquals("test", alteredTable2.auditInfo().lastModifier());

    // Case 3: Test if the entity store is failed to update the table entity
    reset(entityStore);
    doThrow(new IOException()).when(entityStore).update(any(), any(), any(), any());
    Table alteredTable3 = tableOperationDispatcher.alterTable(tableIdent, changes);
    // Audit info is gotten from the catalog, not from the entity store
    Assertions.assertEquals("test", alteredTable3.auditInfo().creator());
    Assertions.assertEquals("test", alteredTable3.auditInfo().lastModifier());

    // Case 4: The external alter has already succeeded, so an internal mirror conflict is
    // best-effort. Returning an error here could make the client apply the external change twice.
    reset(entityStore);
    doThrow(new OptimisticLockException("mock conflict"))
        .when(entityStore)
        .update(any(), any(), any(), any());
    Table alteredTable4 = tableOperationDispatcher.alterTable(tableIdent, changes);
    Assertions.assertEquals("test", alteredTable4.auditInfo().creator());
    Assertions.assertEquals("test", alteredTable4.auditInfo().lastModifier());

    // Case 5: Test if the table entity is not matched.
    reset(entityStore);
    TableEntity unmatchedEntity =
        TableEntity.builder()
            .withId(1L)
            .withName("table21")
            .withNamespace(tableNs)
            .withAuditInfo(
                AuditInfo.builder().withCreator("gravitino").withCreateTime(Instant.now()).build())
            .build();
    doReturn(unmatchedEntity).when(entityStore).update(any(), any(), any(), any());
    Table alteredTable5 = tableOperationDispatcher.alterTable(tableIdent, changes);
    // Audit info is gotten from the catalog, not from the entity store
    Assertions.assertEquals("test", alteredTable5.auditInfo().creator());
    Assertions.assertEquals("test", alteredTable5.auditInfo().lastModifier());
  }

  @Test
  public void testRenameTableSurfacesStoreUpdateFailure() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_rename_store_failure");
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_before_rename");
    NameIdentifier renamedTableIdent = NameIdentifier.of(tableNs, "table_after_rename");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };

    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);

    reset(entityStore);
    doThrow(new NoSuchEntityException("mock update conflict"))
        .when(entityStore)
        .update(any(), any(), any(), any());

    GravitinoRuntimeException exception =
        Assertions.assertThrows(
            GravitinoRuntimeException.class,
            () ->
                tableOperationDispatcher.alterTable(
                    tableIdent, TableChange.rename(renamedTableIdent.name())));
    Assertions.assertTrue(exception.getMessage().contains(tableIdent.toString()));
    Assertions.assertTrue(exception.getMessage().contains(renamedTableIdent.toString()));
    reset(entityStore);
  }

  @Test
  public void testRenameTableFailsBeforeExternalChangeWhenStoreReadFails() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_rename_store_read_failure");
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_before_failed_rename");
    NameIdentifier renamedTableIdent = NameIdentifier.of(tableNs, "table_after_failed_rename");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };

    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);

    reset(entityStore);
    doThrow(new IOException("mock store read failure"))
        .when(entityStore)
        .get(any(), eq(TABLE), any());

    Assertions.assertThrows(
        GravitinoRuntimeException.class,
        () ->
            tableOperationDispatcher.alterTable(
                tableIdent, TableChange.rename(renamedTableIdent.name())));

    catalogManager.doWithCatalog(
        NameIdentifier.of(metalake, catalog),
        liveCatalog -> {
          TestCatalogOperations testCatalogOperations = (TestCatalogOperations) liveCatalog.ops();
          Assertions.assertDoesNotThrow(() -> testCatalogOperations.loadTable(tableIdent));
          Assertions.assertThrows(
              NoSuchTableException.class, () -> testCatalogOperations.loadTable(renamedTableIdent));
          return null;
        });
    reset(entityStore);
  }

  @Test
  public void testRejectsOversizedTableNameBeforeExternalChange() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_table_name_limit");
    NameIdentifier validTableIdent = NameIdentifier.of(tableNs, "valid_table");
    String oversizedName = "a".repeat(EntityFieldLimits.MAX_NAME_LENGTH + 1);
    NameIdentifier oversizedTableIdent = NameIdentifier.of(tableNs, oversizedName);
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };

    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);

    IllegalArgumentException createException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.createTable(
                    oversizedTableIdent, columns, "comment", props, new Transform[0]));
    Assertions.assertEquals(
        "The name of the table must not exceed 128 characters", createException.getMessage());

    tableOperationDispatcher.createTable(
        validTableIdent, columns, "comment", props, new Transform[0]);
    IllegalArgumentException renameException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.alterTable(
                    validTableIdent, TableChange.rename(oversizedName)));
    Assertions.assertEquals(
        "The name of the table must not exceed 128 characters", renameException.getMessage());

    catalogManager.doWithCatalog(
        NameIdentifier.of(metalake, catalog),
        liveCatalog -> {
          TestCatalogOperations testCatalogOperations = (TestCatalogOperations) liveCatalog.ops();
          Assertions.assertDoesNotThrow(() -> testCatalogOperations.loadTable(validTableIdent));
          Assertions.assertThrows(
              NoSuchTableException.class,
              () -> testCatalogOperations.loadTable(oversizedTableIdent));
          return null;
        });
  }

  /**
   * Verifies native columns at the old and new boundaries survive import and repeated loads.
   *
   * @param length the native column name length
   * @throws IOException if the test store cannot be accessed
   */
  @ParameterizedTest
  @ValueSource(ints = {128, 129, 300})
  public void testImportNativeTableWithLongColumnName(int length) throws IOException {
    Namespace ns = Namespace.of(metalake, catalog, "schema_native_long_column_" + length);
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(ns.levels()), "", ImmutableMap.of("k1", "v1", "k2", "v2"));
    NameIdentifier ident = NameIdentifier.of(ns, "native_table");
    String columnName = "c".repeat(length);
    Column[] columns = new Column[] {Column.of(columnName, Types.StringType.get())};
    TestCatalog source =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    ((TestCatalogOperations) source.ops())
        .createTable(
            ident,
            columns,
            "native",
            Map.of(),
            new Transform[0],
            Distributions.NONE,
            new SortOrder[0],
            Indexes.EMPTY_INDEXES);
    Assertions.assertEquals(
        columnName, tableOperationDispatcher.loadTable(ident).columns()[0].name());
    Assertions.assertEquals(
        columnName, entityStore.get(ident, TABLE, TableEntity.class).columns().get(0).name());
    Assertions.assertEquals(
        columnName, tableOperationDispatcher.loadTable(ident).columns()[0].name());
  }

  @Test
  public void testRejectsOversizedColumnFieldsBeforeExternalChange() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_column_field_limits");
    NameIdentifier validTableIdent = NameIdentifier.of(tableNs, "valid_table");
    NameIdentifier invalidNameTableIdent = NameIdentifier.of(tableNs, "invalid_column_name");
    NameIdentifier invalidCommentTableIdent = NameIdentifier.of(tableNs, "invalid_column_comment");
    String oversizedName = "a".repeat(EntityFieldLimits.MAX_COLUMN_NAME_LENGTH + 1);
    String oversizedComment = "a".repeat(EntityFieldLimits.MAX_COLUMN_COMMENT_LENGTH + 1);
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    Column validColumn =
        TestColumn.builder()
            .withName("col1")
            .withPosition(0)
            .withType(Types.StringType.get())
            .withComment("comment")
            .build();

    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);

    IllegalArgumentException createNameException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.createTable(
                    invalidNameTableIdent,
                    new Column[] {
                      TestColumn.builder()
                          .withName(oversizedName)
                          .withPosition(0)
                          .withType(Types.StringType.get())
                          .build()
                    },
                    "comment",
                    props,
                    new Transform[0]));
    Assertions.assertEquals(
        "The name of the column must not exceed 300 characters", createNameException.getMessage());

    IllegalArgumentException createCommentException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.createTable(
                    invalidCommentTableIdent,
                    new Column[] {
                      TestColumn.builder()
                          .withName("col1")
                          .withPosition(0)
                          .withType(Types.StringType.get())
                          .withComment(oversizedComment)
                          .build()
                    },
                    "comment",
                    props,
                    new Transform[0]));
    Assertions.assertEquals(
        "The comment of the column must not exceed 4096 characters",
        createCommentException.getMessage());

    tableOperationDispatcher.createTable(
        validTableIdent, new Column[] {validColumn}, "comment", props, new Transform[0]);

    IllegalArgumentException addNameException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.alterTable(
                    validTableIdent,
                    TableChange.addColumn(new String[] {oversizedName}, Types.StringType.get())));
    Assertions.assertEquals(
        "The name of the column must not exceed 300 characters", addNameException.getMessage());

    IllegalArgumentException addCommentException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.alterTable(
                    validTableIdent,
                    TableChange.addColumn(
                        new String[] {"col2"}, Types.StringType.get(), oversizedComment)));
    Assertions.assertEquals(
        "The comment of the column must not exceed 4096 characters",
        addCommentException.getMessage());

    IllegalArgumentException renameException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.alterTable(
                    validTableIdent,
                    TableChange.renameColumn(new String[] {"col1"}, oversizedName)));
    Assertions.assertEquals(
        "The name of the column must not exceed 300 characters", renameException.getMessage());

    IllegalArgumentException updateCommentException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tableOperationDispatcher.alterTable(
                    validTableIdent,
                    TableChange.updateColumnComment(new String[] {"col1"}, oversizedComment)));
    Assertions.assertEquals(
        "The comment of the column must not exceed 4096 characters",
        updateCommentException.getMessage());

    catalogManager.doWithCatalog(
        NameIdentifier.of(metalake, catalog),
        liveCatalog -> {
          TestCatalogOperations testCatalogOperations = (TestCatalogOperations) liveCatalog.ops();
          Assertions.assertThrows(
              NoSuchTableException.class,
              () -> testCatalogOperations.loadTable(invalidNameTableIdent));
          Assertions.assertThrows(
              NoSuchTableException.class,
              () -> testCatalogOperations.loadTable(invalidCommentTableIdent));
          Column[] catalogColumns = testCatalogOperations.loadTable(validTableIdent).columns();
          Assertions.assertEquals(1, catalogColumns.length);
          Assertions.assertEquals(validColumn.name(), catalogColumns[0].name());
          Assertions.assertEquals(validColumn.comment(), catalogColumns[0].comment());
          return null;
        });
  }

  @Test
  public void testCreateAndDropTable() throws IOException {
    NameIdentifier tableIdent = NameIdentifier.of(metalake, catalog, "schema71", "table31");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(1)
              .withType(Types.StringType.get())
              .build()
        };

    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(tableIdent.namespace().levels()), "comment", props);

    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);

    boolean dropped = tableOperationDispatcher.dropTable(tableIdent);
    Assertions.assertTrue(dropped);
    Assertions.assertFalse(tableOperationDispatcher.dropTable(tableIdent));

    // Test if the entity store is failed to drop the table entity
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);
    reset(entityStore);
    doThrow(new IOException()).when(entityStore).delete(any(), any(), anyBoolean());
    Assertions.assertThrows(
        RuntimeException.class, () -> tableOperationDispatcher.dropTable(tableIdent));

    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);
    reset(entityStore);
    doThrow(new OptimisticLockException("mock conflict"))
        .when(entityStore)
        .delete(any(), any(), anyBoolean());
    Assertions.assertThrows(
        OptimisticLockException.class, () -> tableOperationDispatcher.dropTable(tableIdent));
  }

  @Test
  public void testImportTablePropagatesOptimisticLockConflict() throws IOException {
    NameIdentifier tableIdent =
        NameIdentifier.of(metalake, catalog, "schema_import_occ", "table_import_occ");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(tableIdent.namespace().levels()), "comment", props);
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);
    entityStore.delete(tableIdent, TABLE);

    reset(entityStore);
    doThrow(new NoSuchEntityException("mock error")).when(entityStore).get(any(), eq(TABLE), any());
    doThrow(new OptimisticLockException("mock conflict"))
        .when(entityStore)
        .put(any(TableEntity.class), anyBoolean());
    try {
      Assertions.assertThrows(
          OptimisticLockException.class, () -> tableOperationDispatcher.loadTable(tableIdent));
    } finally {
      reset(entityStore);
    }
  }

  @Test
  public void testPurgeTablePropagatesOptimisticLockConflict() throws IOException {
    NameIdentifier tableIdent =
        NameIdentifier.of(metalake, catalog, "schema_purge_occ", "table_purge_occ");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(tableIdent.namespace().levels()), "comment", props);
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);

    reset(entityStore);
    doThrow(new OptimisticLockException("mock conflict"))
        .when(entityStore)
        .delete(any(), any(), anyBoolean());

    Assertions.assertThrows(
        OptimisticLockException.class, () -> tableOperationDispatcher.purgeTable(tableIdent));
  }

  @Test
  public void testDropTableCleansUpAutoDroppedParentSchemas() throws Exception {
    reset(entityStore);
    NameIdentifier schemaIdent =
        NameIdentifier.of(metalake, catalog, "dropTableParentA:dropTableParentB");
    NameIdentifier ancestorIdent = NameIdentifier.of(metalake, catalog, "dropTableParentA");
    Namespace tableNs =
        Namespace.of(
            schemaIdent.namespace().level(0), schemaIdent.namespace().level(1), schemaIdent.name());
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_auto_drop_parent");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };

    schemaOperationDispatcher.createSchema(schemaIdent, "comment", props);
    putSchemaEntity(ancestorIdent);
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);

    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations testCatalogOperations = (TestCatalogOperations) testCatalog.ops();
    Assertions.assertTrue(testCatalogOperations.dropSchema(schemaIdent, false));
    Assertions.assertFalse(testCatalogOperations.schemaExists(schemaIdent));
    Assertions.assertFalse(testCatalogOperations.schemaExists(ancestorIdent));

    Assertions.assertTrue(tableOperationDispatcher.dropTable(tableIdent));
    Assertions.assertFalse(entityStore.exists(schemaIdent, SCHEMA));
    Assertions.assertFalse(entityStore.exists(ancestorIdent, SCHEMA));
  }

  @Test
  public void testDropMissingTableCleansUpSchemas() throws Exception {
    reset(entityStore);
    NameIdentifier schemaIdent =
        NameIdentifier.of(metalake, catalog, "dropTableGoneA:dropTableGoneB");
    NameIdentifier ancestorIdent = NameIdentifier.of(metalake, catalog, "dropTableGoneA");
    Namespace tableNs =
        Namespace.of(
            schemaIdent.namespace().level(0), schemaIdent.namespace().level(1), schemaIdent.name());
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_already_gone");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };

    schemaOperationDispatcher.createSchema(schemaIdent, "comment", props);
    putSchemaEntity(ancestorIdent);
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);

    // Simulate an out-of-band drop: the backend already removed the table and auto-dropped the
    // now-empty namespaces, so the catalog no longer knows the table (dropTable returns false),
    // while Gravitino still holds the orphaned schema entities.
    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations testCatalogOperations = (TestCatalogOperations) testCatalog.ops();
    Assertions.assertTrue(testCatalogOperations.dropTable(tableIdent));
    Assertions.assertTrue(testCatalogOperations.dropSchema(schemaIdent, false));
    Assertions.assertFalse(testCatalogOperations.schemaExists(schemaIdent));
    Assertions.assertFalse(testCatalogOperations.schemaExists(ancestorIdent));

    // dropTable returns false because the table is already gone from the catalog. Preserve the
    // table entity because the same result can be caused by a concurrent rename, while still
    // cleaning up orphaned schema entities.
    Assertions.assertFalse(tableOperationDispatcher.dropTable(tableIdent));
    Assertions.assertTrue(entityStore.exists(tableIdent, TABLE));
    Assertions.assertFalse(entityStore.exists(schemaIdent, SCHEMA));
    Assertions.assertFalse(entityStore.exists(ancestorIdent, SCHEMA));
  }

  @Test
  public void testPurgeMissingTableCleansUpSchemas() throws Exception {
    reset(entityStore);
    NameIdentifier schemaIdent =
        NameIdentifier.of(metalake, catalog, "purgeTableGoneA:purgeTableGoneB");
    NameIdentifier ancestorIdent = NameIdentifier.of(metalake, catalog, "purgeTableGoneA");
    Namespace tableNs =
        Namespace.of(
            schemaIdent.namespace().level(0), schemaIdent.namespace().level(1), schemaIdent.name());
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_already_gone");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };

    schemaOperationDispatcher.createSchema(schemaIdent, "comment", props);
    putSchemaEntity(ancestorIdent);
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);

    // Simulate an out-of-band drop: the backend already removed the table and auto-dropped the
    // now-empty namespaces, so the catalog no longer knows the table (purgeTable returns false),
    // while Gravitino still holds the orphaned schema entities.
    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations testCatalogOperations = (TestCatalogOperations) testCatalog.ops();
    Assertions.assertTrue(testCatalogOperations.purgeTable(tableIdent));
    Assertions.assertTrue(testCatalogOperations.dropSchema(schemaIdent, false));
    Assertions.assertFalse(testCatalogOperations.schemaExists(schemaIdent));
    Assertions.assertFalse(testCatalogOperations.schemaExists(ancestorIdent));

    // purgeTable returns false because the table is already gone from the catalog. Preserve the
    // table entity because the same result can be caused by a concurrent rename, while still
    // cleaning up orphaned schema entities.
    Assertions.assertFalse(tableOperationDispatcher.purgeTable(tableIdent));
    Assertions.assertTrue(entityStore.exists(tableIdent, TABLE));
    Assertions.assertFalse(entityStore.exists(schemaIdent, SCHEMA));
    Assertions.assertFalse(entityStore.exists(ancestorIdent, SCHEMA));
  }

  @Test
  public void testCreateTableNeedImportingSchema() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema181");
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "topic81");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations testCatalogOperations = (TestCatalogOperations) testCatalog.ops();
    testCatalogOperations.createSchema(
        NameIdentifier.of(tableNs.levels()), "", Collections.emptyMap());
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(1)
              .withType(Types.StringType.get())
              .build()
        };
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props);
    Assertions.assertTrue(entityStore.exists(NameIdentifier.of(tableNs.levels()), SCHEMA));
    Assertions.assertTrue(entityStore.exists(tableIdent, TABLE));
  }

  /**
   * Verifies that persisted defaults only trigger synchronization when their content changes.
   *
   * @param originalDefault the initial column default
   * @param changedDefault the default applied outside Gravitino
   */
  @ParameterizedTest
  @MethodSource("columnDefaultChanges")
  public void testLoadTableComparesPersistedDefaults(
      Expression originalDefault, Expression changedDefault) throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_default_" + idGenerator.nextId());
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_defaults");
    tableOperationDispatcher.createTable(
        tableIdent,
        new Column[] {
          Column.of("unchanged", Types.StringType.get(), "comment", true, false, Literals.NULL),
          Column.of("col", Types.StringType.get(), "comment", true, false, originalDefault)
        },
        "comment",
        props);

    // Use the production relational serialization/deserialization path. The connector snapshot
    // contains DTOs, while persisted columns are restored as API expressions.
    doAnswer(
            invocation -> {
              TableEntity table = (TableEntity) invocation.callRealMethod();
              TablePO tablePO =
                  POConverters.initializeTablePOWithVersion(
                      table,
                      TablePO.builder().withMetalakeId(1L).withCatalogId(2L).withSchemaId(3L));
              return TableEntity.builder()
                  .withId(table.id())
                  .withName(table.name())
                  .withNamespace(table.namespace())
                  .withComment(table.comment())
                  .withProperties(table.properties())
                  .withColumns(
                      POConverters.fromColumnPOs(
                          POConverters.initializeColumnPOs(
                              tablePO, table.columns(), ColumnPO.ColumnOpType.CREATE)))
                  .withPartitioning(table.partitioning())
                  .withDistribution(table.distribution())
                  .withSortOrders(table.sortOrders())
                  .withIndexes(table.indexes())
                  .withAuditInfo(table.auditInfo())
                  .build();
            })
        .when(entityStore)
        .get(tableIdent, TABLE, TableEntity.class);
    TableEntity original = entityStore.get(tableIdent, TABLE, TableEntity.class);
    clearInvocations(entityStore);
    for (int i = 0; i < 10; i++) {
      Table loaded = tableOperationDispatcher.loadTable(tableIdent);
      Assertions.assertNotEquals(
          original.columns().get(0).defaultValue().getClass(),
          loaded.columns()[0].defaultValue().getClass());
      Assertions.assertEquals(
          DTOConverters.toFunctionArg(original.columns().get(0).defaultValue()),
          loaded.columns()[0].defaultValue());
      Assertions.assertEquals(
          DTOConverters.toDTO(
                  Column.of("col", Types.StringType.get(), "comment", true, false, originalDefault))
              .defaultValue(),
          loaded.columns()[1].defaultValue());
    }
    verify(entityStore, never()).update(eq(tableIdent), eq(TableEntity.class), eq(TABLE), any());
    Assertions.assertEquals(
        original.auditInfo(), entityStore.get(tableIdent, TABLE, TableEntity.class).auditInfo());

    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    ((TestCatalogOperations) testCatalog.ops())
        .alterTable(
            tableIdent, TableChange.updateColumnDefaultValue(new String[] {"col"}, changedDefault));
    tableOperationDispatcher.loadTable(tableIdent);
    verify(entityStore, times(1)).update(eq(tableIdent), eq(TableEntity.class), eq(TABLE), any());
    TableEntity updatedTable = entityStore.get(tableIdent, TABLE, TableEntity.class);
    Map<String, ColumnEntity> updatedColumns =
        updatedTable.columns().stream()
            .collect(Collectors.toMap(ColumnEntity::name, Function.identity()));
    Assertions.assertEquals(original.columns().get(0), updatedColumns.get("unchanged"));
    ColumnEntity updated = updatedColumns.get("col");
    Assertions.assertEquals(original.columns().get(1).id(), updated.id());
    Assertions.assertEquals(
        DTOConverters.toDTO(
                Column.of("col", Types.StringType.get(), "comment", true, false, changedDefault))
            .defaultValue(),
        DTOConverters.toDTO(
                Column.of(
                    "col", Types.StringType.get(), "comment", true, false, updated.defaultValue()))
            .defaultValue());
    for (int i = 0; i < 10; i++) {
      tableOperationDispatcher.loadTable(tableIdent);
    }
    verify(entityStore, times(1)).update(eq(tableIdent), eq(TableEntity.class), eq(TABLE), any());
  }

  private static Stream<Arguments> columnDefaultChanges() {
    return Stream.of(
        Arguments.of(Column.DEFAULT_VALUE_NOT_SET, Literals.NULL),
        Arguments.of(Literals.NULL, Column.DEFAULT_VALUE_NOT_SET),
        Arguments.of(Literals.stringLiteral("a"), Literals.stringLiteral("b")),
        Arguments.of(Literals.integerLiteral(1), Literals.integerLiteral(2)),
        Arguments.of(Literals.integerLiteral(1), Literals.stringLiteral("1")),
        Arguments.of(FunctionExpression.of("now"), FunctionExpression.of("current_date")),
        Arguments.of(
            FunctionExpression.of("f", FunctionExpression.of("g", Literals.integerLiteral(1))),
            FunctionExpression.of("f", FunctionExpression.of("g", Literals.integerLiteral(2)))),
        Arguments.of(
            UnparsedExpression.of("CURRENT_TIMESTAMP"), UnparsedExpression.of("CURRENT_DATE")),
        Arguments.of(NamedReference.field("a"), NamedReference.field("b")));
  }

  @Test
  public void testCreateAndLoadTableWithColumn() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema91");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);

    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table41");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .withComment("comment1")
              .withNullable(true)
              .withAutoIncrement(true)
              .withDefaultValue(Literals.stringLiteral("1"))
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(1)
              .withType(Types.StringType.get())
              .withComment("comment2")
              .withNullable(false)
              .withAutoIncrement(false)
              .withDefaultValue(Literals.stringLiteral("2"))
              .build()
        };

    Table table1 =
        tableOperationDispatcher.createTable(
            tableIdent, columns, "comment", props, new Transform[0]);

    Table loadedTable1 = tableOperationDispatcher.loadTable(tableIdent);
    Assertions.assertEquals(table1.name(), loadedTable1.name());
    Assertions.assertEquals(table1.comment(), loadedTable1.comment());
    testProperties(table1.properties(), loadedTable1.properties());
    testColumns(columns, loadedTable1.columns());

    // The columns from table and table entity should be the same after creating.
    TableEntity tableEntity = entityStore.get(tableIdent, TABLE, TableEntity.class);
    Assertions.assertNotNull(tableEntity);
    Assertions.assertEquals("table41", tableEntity.name());
    testColumnAndColumnEntities(columns, tableEntity.columns());

    // Test if the column from table is not matched with the column from table entity
    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations testCatalogOperations = (TestCatalogOperations) testCatalog.ops();

    // 1. Update the existing column
    Table alteredTable2 =
        testCatalogOperations.alterTable(
            tableIdent, TableChange.renameColumn(new String[] {"col1"}, "col3"));
    Table loadedTable2 = tableOperationDispatcher.loadTable(tableIdent);
    testColumns(alteredTable2.columns(), loadedTable2.columns());

    // columns in table entity should be updated to match the columns in table
    TableEntity tableEntity2 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(alteredTable2.columns(), tableEntity2.columns());

    // 2. Add a new column
    Table alteredTable3 =
        testCatalogOperations.alterTable(
            tableIdent,
            TableChange.addColumn(
                new String[] {"col4"},
                Types.StringType.get(),
                "comment4",
                TableChange.ColumnPosition.first(),
                true,
                true,
                Literals.stringLiteral("4")));

    Table loadedTable3 = tableOperationDispatcher.loadTable(tableIdent);
    testColumns(alteredTable3.columns(), loadedTable3.columns());

    TableEntity tableEntity3 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(alteredTable3.columns(), tableEntity3.columns());

    // 3. Drop a column
    Table alteredTable4 =
        testCatalogOperations.alterTable(
            tableIdent, TableChange.deleteColumn(new String[] {"col2"}, true));
    Table loadedTable4 = tableOperationDispatcher.loadTable(tableIdent);
    testColumns(alteredTable4.columns(), loadedTable4.columns());

    TableEntity tableEntity4 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(alteredTable4.columns(), tableEntity4.columns());

    // No column for the table
    Table alteredTable5 =
        testCatalogOperations.alterTable(
            tableIdent,
            TableChange.deleteColumn(new String[] {"col3"}, true),
            TableChange.deleteColumn(new String[] {"col4"}, true));
    Table loadedTable5 = tableOperationDispatcher.loadTable(tableIdent);
    Assertions.assertEquals(0, alteredTable5.columns().length);
    Assertions.assertEquals(0, loadedTable5.columns().length);

    TableEntity tableEntity5 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    Assertions.assertEquals(0, tableEntity5.columns().size());

    // Re-add columns to the table
    Table alteredTable6 =
        testCatalogOperations.alterTable(
            tableIdent,
            TableChange.addColumn(
                new String[] {"col5"},
                Types.StringType.get(),
                "comment5",
                TableChange.ColumnPosition.first(),
                true,
                true,
                Literals.stringLiteral("5")),
            TableChange.addColumn(
                new String[] {"col6"},
                Types.StringType.get(),
                "comment6",
                TableChange.ColumnPosition.first(),
                false,
                false,
                Literals.stringLiteral("2")));
    Table loadedTable6 = tableOperationDispatcher.loadTable(tableIdent);
    testColumns(alteredTable6.columns(), loadedTable6.columns());

    TableEntity tableEntity6 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(alteredTable6.columns(), tableEntity6.columns());
  }

  @Test
  public void testAlterTableKeepsColumnIdsAcrossRenames() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_column_rename");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_column_rename");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("a")
              .withPosition(0)
              .withType(Types.IntegerType.get())
              .build(),
          TestColumn.builder()
              .withName("b")
              .withPosition(1)
              .withType(Types.IntegerType.get())
              .build(),
          TestColumn.builder()
              .withName("c")
              .withPosition(2)
              .withType(Types.IntegerType.get())
              .build()
        };
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);
    Map<String, Long> ids = columnIds(tableIdent);

    // A rename keeps the column id.
    tableOperationDispatcher.alterTable(
        tableIdent, TableChange.renameColumn(new String[] {"a"}, "a1"));
    Map<String, Long> afterRename = columnIds(tableIdent);
    Assertions.assertEquals(ids.get("a"), afterRename.get("a1"));
    Assertions.assertFalse(afterRename.containsKey("a"));

    // Swapping two names through a temporary name swaps the ids with them.
    tableOperationDispatcher.alterTable(
        tableIdent,
        TableChange.renameColumn(new String[] {"b"}, "tmp"),
        TableChange.renameColumn(new String[] {"c"}, "b"),
        TableChange.renameColumn(new String[] {"tmp"}, "c"));
    Map<String, Long> afterSwap = columnIds(tableIdent);
    Assertions.assertEquals(ids.get("b"), afterSwap.get("c"));
    Assertions.assertEquals(ids.get("c"), afterSwap.get("b"));

    // A new column that takes a renamed column's old name gets a new id.
    tableOperationDispatcher.alterTable(
        tableIdent,
        TableChange.renameColumn(new String[] {"a1"}, "a2"),
        TableChange.addColumn(new String[] {"a1"}, Types.IntegerType.get()));
    Map<String, Long> afterRenameAndAdd = columnIds(tableIdent);
    Assertions.assertEquals(ids.get("a"), afterRenameAndAdd.get("a2"));
    Assertions.assertFalse(ids.containsValue(afterRenameAndAdd.get("a1")));

    // Dropping a column and adding one with the same name in one change gives a new id.
    tableOperationDispatcher.alterTable(
        tableIdent,
        TableChange.deleteColumn(new String[] {"b"}, false),
        TableChange.addColumn(new String[] {"b"}, Types.IntegerType.get()));
    Map<String, Long> afterDropAndAdd = columnIds(tableIdent);
    Assertions.assertNotEquals(afterSwap.get("b"), afterDropAndAdd.get("b"));
    Assertions.assertEquals(ids.get("b"), afterDropAndAdd.get("c"));
  }

  @Test
  public void testLoadDoesNotUndoConcurrentColumnRename() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_load_race");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_load_race");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("c1")
              .withPosition(0)
              .withType(Types.IntegerType.get())
              .build(),
          TestColumn.builder()
              .withName("c2")
              .withPosition(1)
              .withType(Types.IntegerType.get())
              .build()
        };
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);
    long c1Id = columnIds(tableIdent).get("c1");

    // An alter renames c1 in the catalog. A load then sees c1_new in the catalog but c1 in the
    // store, and decides to replace the column before the alter has written the store.
    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    ((TestCatalogOperations) testCatalog.ops())
        .alterTable(tableIdent, TableChange.renameColumn(new String[] {"c1"}, "c1_new"));

    // The alter's store write, which keeps the column id, lands just before the load's write.
    AtomicBoolean alterWritten = new AtomicBoolean(false);
    doAnswer(
            invocation -> {
              if (alterWritten.compareAndSet(false, true)) {
                entityStore.update(
                    tableIdent,
                    TableEntity.class,
                    TABLE,
                    (TableEntity old) -> renameStoredColumn(old, "c1", "c1_new"));
              }
              return invocation.callRealMethod();
            })
        .when(entityStore)
        .update(any(), any(), any(), any());
    try {
      tableOperationDispatcher.loadTable(tableIdent);
    } finally {
      reset(entityStore);
    }

    Assertions.assertTrue(alterWritten.get());
    Map<String, Long> ids = columnIds(tableIdent);
    Assertions.assertEquals(c1Id, ids.get("c1_new"));
    Assertions.assertFalse(ids.containsKey("c1"));
  }

  private static TableEntity renameStoredColumn(TableEntity table, String from, String to) {
    List<ColumnEntity> columns =
        table.columns().stream()
            .map(
                c ->
                    c.name().equals(from)
                        ? ColumnEntity.builder()
                            .withId(c.id())
                            .withName(to)
                            .withPosition(c.position())
                            .withDataType(c.dataType())
                            .withComment(c.comment())
                            .withNullable(c.nullable())
                            .withAutoIncrement(c.autoIncrement())
                            .withDefaultValue(c.defaultValue())
                            .withAuditInfo((AuditInfo) c.auditInfo())
                            .build()
                        : c)
            .collect(Collectors.toList());
    return TableEntity.builder()
        .withId(table.id())
        .withName(table.name())
        .withNamespace(table.namespace())
        .withComment(table.comment())
        .withProperties(table.properties())
        .withColumns(columns)
        .withPartitioning(table.partitioning())
        .withDistribution(table.distribution())
        .withSortOrders(table.sortOrders())
        .withIndexes(table.indexes())
        .withAuditInfo(table.auditInfo())
        .build();
  }

  @Test
  public void testLoadFailsWhenCatalogReportsNoColumns() throws IOException {
    NameIdentifier tableIdent = createTableReportingNoColumns("schema_null_columns_load");
    Map<String, Long> ids = columnIds(tableIdent);

    IllegalStateException e =
        Assertions.assertThrows(
            IllegalStateException.class, () -> tableOperationDispatcher.loadTable(tableIdent));

    Assertions.assertTrue(e.getMessage().contains("without a column list"), e.getMessage());
    Assertions.assertTrue(e.getMessage().contains(catalog), e.getMessage());
    Assertions.assertEquals(ids, columnIds(tableIdent));
  }

  @Test
  public void testAlterKeepsStoredColumnsWhenCatalogReportsNoColumns() throws IOException {
    NameIdentifier tableIdent = createTableReportingNoColumns("schema_null_columns_alter");
    Map<String, Long> ids = columnIds(tableIdent);

    Table altered =
        tableOperationDispatcher.alterTable(tableIdent, TableChange.setProperty("k3", "v3"));

    // The catalog applied the change, the stored columns are kept and reported instead.
    Assertions.assertEquals(
        "v3", testCatalogOperations().loadTable(tableIdent).properties().get("k3"));
    Assertions.assertEquals(ids, columnIds(tableIdent));
    Assertions.assertArrayEquals(
        new String[] {"c1"}, Arrays.stream(altered.columns()).map(Column::name).toArray());
  }

  @Test
  public void testRenameCompletesWhenCatalogReportsNoColumns() throws IOException {
    NameIdentifier tableIdent = createTableReportingNoColumns("schema_null_columns_rename");
    Map<String, Long> ids = columnIds(tableIdent);
    NameIdentifier newIdent = NameIdentifier.of(tableIdent.namespace(), "table_null_columns_new");

    Table altered =
        tableOperationDispatcher.alterTable(tableIdent, TableChange.rename(newIdent.name()));

    // The rename completes, so the hook's authorization rename that follows it runs too.
    Assertions.assertEquals(newIdent.name(), altered.name());
    Assertions.assertArrayEquals(
        new String[] {"c1"}, Arrays.stream(altered.columns()).map(Column::name).toArray());
    Assertions.assertFalse(entityStore.exists(tableIdent, TABLE));
    Assertions.assertEquals(ids, columnIds(newIdent));
  }

  @Test
  public void testAlterUnstoredTableFailsWhenCatalogReportsNoColumns() {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_null_columns_unstored");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_null_columns");
    // Created in the catalog only, so Gravitino has no stored table and no id for it.
    testCatalogOperations()
        .replaceTable(
            tableIdent,
            TestTable.builder()
                .withName(tableIdent.name())
                .withProperties(props)
                .withAuditInfo(
                    AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
                .build());

    Assertions.assertThrows(
        IllegalStateException.class,
        () -> tableOperationDispatcher.alterTable(tableIdent, TableChange.setProperty("k3", "v3")));
    Assertions.assertEquals(
        "v3", testCatalogOperations().loadTable(tableIdent).properties().get("k3"));
  }

  @Test
  public void testCreateFailsWhenCatalogReportsNoColumns() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_null_columns_create");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_null_columns");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("c1")
              .withPosition(0)
              .withType(Types.IntegerType.get())
              .build()
        };

    TestCatalogOperations ops = testCatalogOperations();
    ops.setReportNoColumnsOnCreate(true);
    try {
      Assertions.assertThrows(
          IllegalStateException.class,
          () ->
              tableOperationDispatcher.createTable(
                  tableIdent, columns, "comment", props, new Transform[0]));
    } finally {
      ops.setReportNoColumnsOnCreate(false);
    }

    Assertions.assertFalse(entityStore.exists(tableIdent, TABLE));
  }

  private NameIdentifier createTableReportingNoColumns(String schemaName) {
    Namespace tableNs = Namespace.of(metalake, catalog, schemaName);
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_null_columns");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("c1")
              .withPosition(0)
              .withType(Types.IntegerType.get())
              .build()
        };
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);

    testCatalogOperations()
        .replaceTable(
            tableIdent,
            TestTable.builder()
                .withName(tableIdent.name())
                .withComment("comment")
                .withProperties(props)
                .withAuditInfo(
                    AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
                .build());
    return tableIdent;
  }

  private TestCatalogOperations testCatalogOperations() {
    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    return (TestCatalogOperations) testCatalog.ops();
  }

  @Test
  public void testRenameIntoNameOfStaleStoredColumn() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_stale_column");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_stale_column");
    // The names are chosen so that the stale column "b" comes before "z" in the stored columns'
    // HashMap iteration order.
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("z")
              .withPosition(0)
              .withType(Types.IntegerType.get())
              .build(),
          TestColumn.builder()
              .withName("b")
              .withPosition(1)
              .withType(Types.IntegerType.get())
              .build(),
          TestColumn.builder()
              .withName("c")
              .withPosition(2)
              .withType(Types.IntegerType.get())
              .build()
        };
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);
    Map<String, Long> ids = columnIds(tableIdent);

    // Drop b outside Gravitino, so the store still has it, then rename z to b through Gravitino.
    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    ((TestCatalogOperations) testCatalog.ops())
        .alterTable(tableIdent, TableChange.deleteColumn(new String[] {"b"}, false));
    tableOperationDispatcher.alterTable(
        tableIdent, TableChange.renameColumn(new String[] {"z"}, "b"));

    Map<String, Long> afterRename = columnIds(tableIdent);
    Assertions.assertEquals(ids.get("z"), afterRename.get("b"));
    Assertions.assertEquals(ids.get("c"), afterRename.get("c"));
    Assertions.assertEquals(2, afterRename.size());
  }

  @Test
  public void testAlterTableKeepsColumnIdWhenRenameDiffersInCase() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_column_rename_case");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_column_rename_case");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col")
              .withPosition(0)
              .withType(Types.IntegerType.get())
              .build()
        };
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);
    // A catalog that matches column names case-insensitively, such as MySQL, accepts "col" for a
    // column stored as "Col".
    entityStore.update(
        tableIdent,
        TableEntity.class,
        TABLE,
        (TableEntity old) -> renameStoredColumn(old, "col", "Col"));
    long colId = columnIds(tableIdent).get("Col");

    tableOperationDispatcher.alterTable(
        tableIdent, TableChange.renameColumn(new String[] {"col"}, "renamed"));

    Map<String, Long> ids = columnIds(tableIdent);
    Assertions.assertEquals(ImmutableMap.of("renamed", colId), ids);
  }

  @Test
  public void testAlignNameChangesWithStoredColumns() {
    List<ColumnEntity> stored =
        Arrays.asList(storedColumn("Col"), storedColumn("Other"), storedColumn("dup"));

    Map<String, String> changes = new HashMap<>();
    changes.put("col", "renamed");
    changes.put("OTHER", null);
    Map<String, String> expected = new HashMap<>();
    expected.put("Col", "renamed");
    expected.put("Other", null);
    Assertions.assertEquals(
        expected, TableOperationDispatcher.alignNameChangesWithStoredColumns(changes, stored));

    // An exact match wins, and a name matching several stored columns is left as it is.
    List<ColumnEntity> ambiguous =
        Arrays.asList(
            storedColumn("a"), storedColumn("A"), storedColumn("Dup"), storedColumn("DUP"));
    Map<String, String> exactAndAmbiguous = ImmutableMap.of("a", "b", "dup", "c");
    Assertions.assertEquals(
        exactAndAmbiguous,
        TableOperationDispatcher.alignNameChangesWithStoredColumns(exactAndAmbiguous, ambiguous));
  }

  @Test
  public void testAlignNameChangesWithCatalogColumns() {
    Column[] folded = {catalogColumn("customerid"), catalogColumn("cust"), catalogColumn("amount")};

    // A rename target that differs in case from a catalog column is mapped to it.
    Map<String, String> changes = new HashMap<>();
    changes.put("cust_id", "CustomerId");
    changes.put("cust2", "CUST");
    changes.put("amount2", "amount");
    changes.put("dropped", null);
    Map<String, String> expected = new HashMap<>();
    expected.put("cust_id", "customerid");
    expected.put("cust2", "cust");
    expected.put("amount2", "amount");
    expected.put("dropped", null);
    Assertions.assertEquals(
        expected, TableOperationDispatcher.alignNameChangesWithCatalogColumns(changes, folded));

    // A column is not taken from a rename that names it exactly, and several matches are ambiguous.
    Map<String, String> claimed = ImmutableMap.of("a", "x", "b", "X");
    Assertions.assertEquals(
        claimed,
        TableOperationDispatcher.alignNameChangesWithCatalogColumns(
            claimed, new Column[] {catalogColumn("x")}));
    Map<String, String> ambiguous = ImmutableMap.of("a", "Xy");
    Assertions.assertEquals(
        ambiguous,
        TableOperationDispatcher.alignNameChangesWithCatalogColumns(
            ambiguous, new Column[] {catalogColumn("xy"), catalogColumn("XY")}));

    // A catalog that reports no columns leaves the changes as they are.
    Assertions.assertEquals(
        ambiguous, TableOperationDispatcher.alignNameChangesWithCatalogColumns(ambiguous, null));
  }

  @Test
  public void testWithCatalogColumnNames() {
    Column requested = Column.of("UserId", Types.LongType.get(), "the user", false, false, null);
    Column other = catalogColumn("Other");

    Column[] named =
        TableOperationDispatcher.withCatalogColumnNames(
            new Column[] {requested, other},
            new Column[] {catalogColumn("userid"), catalogColumn("different")});
    Assertions.assertEquals("userid", named[0].name());
    Assertions.assertEquals(Types.LongType.get(), named[0].dataType());
    Assertions.assertEquals("the user", named[0].comment());
    Assertions.assertFalse(named[0].nullable());
    Assertions.assertEquals("Other", named[1].name());

    // Columns that do not line up with the request keep the requested names.
    Column[] mismatched = {requested};
    Assertions.assertArrayEquals(
        mismatched,
        TableOperationDispatcher.withCatalogColumnNames(
            mismatched, new Column[] {catalogColumn("userid"), catalogColumn("extra")}));
  }

  private static Column catalogColumn(String name) {
    return Column.of(name, Types.IntegerType.get());
  }

  private static ColumnEntity storedColumn(String name) {
    return ColumnEntity.builder()
        .withId(RandomIdGenerator.INSTANCE.nextId())
        .withName(name)
        .withPosition(0)
        .withDataType(Types.IntegerType.get())
        .withNullable(true)
        .withAutoIncrement(false)
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
        .build();
  }

  @Test
  public void testResolveColumnNameChanges() {
    Assertions.assertEquals(
        ImmutableMap.of("a", "c"),
        TableOperationDispatcher.resolveColumnNameChanges(
            TableChange.renameColumn(new String[] {"a"}, "b"),
            TableChange.renameColumn(new String[] {"b"}, "c")));

    // Renaming back to the original name is not a change.
    Assertions.assertEquals(
        ImmutableMap.of(),
        TableOperationDispatcher.resolveColumnNameChanges(
            TableChange.renameColumn(new String[] {"a"}, "b"),
            TableChange.renameColumn(new String[] {"b"}, "a")));

    Map<String, String> dropped =
        TableOperationDispatcher.resolveColumnNameChanges(
            TableChange.deleteColumn(new String[] {"a"}, false),
            TableChange.addColumn(new String[] {"a"}, Types.IntegerType.get()),
            TableChange.renameColumn(new String[] {"a"}, "b"));
    Assertions.assertEquals(1, dropped.size());
    Assertions.assertTrue(dropped.containsKey("a"));
    Assertions.assertNull(dropped.get("a"));

    // A column renamed and then dropped is dropped under its original name.
    Map<String, String> renamedThenDropped =
        TableOperationDispatcher.resolveColumnNameChanges(
            TableChange.renameColumn(new String[] {"a"}, "b"),
            TableChange.deleteColumn(new String[] {"b"}, false));
    Assertions.assertEquals(1, renamedThenDropped.size());
    Assertions.assertTrue(renamedThenDropped.containsKey("a"));
    Assertions.assertNull(renamedThenDropped.get("a"));

    // A column added and dropped in the same change never existed before it.
    Assertions.assertEquals(
        ImmutableMap.of(),
        TableOperationDispatcher.resolveColumnNameChanges(
            TableChange.addColumn(new String[] {"x"}, Types.IntegerType.get()),
            TableChange.deleteColumn(new String[] {"x"}, false)));

    // Dropping a missing column with ifExists only marks that name as dropped, and a later rename
    // of another column is still tracked.
    Map<String, String> missingThenRenamed =
        TableOperationDispatcher.resolveColumnNameChanges(
            TableChange.deleteColumn(new String[] {"missing"}, true),
            TableChange.renameColumn(new String[] {"a"}, "b"));
    Assertions.assertEquals(2, missingThenRenamed.size());
    Assertions.assertNull(missingThenRenamed.get("missing"));
    Assertions.assertEquals("b", missingThenRenamed.get("a"));

    // Nested fields are not columns of their own.
    Assertions.assertEquals(
        ImmutableMap.of(),
        TableOperationDispatcher.resolveColumnNameChanges(
            TableChange.renameColumn(new String[] {"s", "x"}, "y"),
            TableChange.deleteColumn(new String[] {"s", "z"}, false)));
  }

  @Test
  public void testIsSameDefaultValue() {
    Expression literal = Literals.stringLiteral("1");
    Assertions.assertTrue(
        TableOperationDispatcher.isSameDefaultValue(DTOConverters.toFunctionArg(literal), literal));
    Assertions.assertFalse(
        TableOperationDispatcher.isSameDefaultValue(literal, Literals.stringLiteral("2")));

    // A missing default value is the same as an unset one.
    Assertions.assertTrue(TableOperationDispatcher.isSameDefaultValue(null, null));
    Assertions.assertTrue(
        TableOperationDispatcher.isSameDefaultValue(null, Column.DEFAULT_VALUE_NOT_SET));
    Assertions.assertFalse(TableOperationDispatcher.isSameDefaultValue(null, literal));

    // A default value that cannot be converted is reported as changed instead of throwing.
    Expression unsupported = () -> Expression.EMPTY_EXPRESSION;
    Assertions.assertTrue(TableOperationDispatcher.isSameDefaultValue(unsupported, unsupported));
    Assertions.assertFalse(TableOperationDispatcher.isSameDefaultValue(unsupported, literal));
    Assertions.assertFalse(
        TableOperationDispatcher.isSameDefaultValue(unsupported, Column.DEFAULT_VALUE_NOT_SET));
  }

  private Map<String, Long> columnIds(NameIdentifier tableIdent) throws IOException {
    return entityStore.get(tableIdent, TABLE, TableEntity.class).columns().stream()
        .collect(Collectors.toMap(ColumnEntity::name, ColumnEntity::id));
  }

  @Test
  public void testCreateAndAlterTableWithColumn() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema101");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);

    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table51");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .withComment("comment1")
              .withNullable(true)
              .withAutoIncrement(true)
              .withDefaultValue(Literals.stringLiteral("1"))
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(1)
              .withType(Types.StringType.get())
              .withComment("comment2")
              .withNullable(false)
              .withAutoIncrement(false)
              .withDefaultValue(Literals.stringLiteral("2"))
              .build()
        };

    Table table1 =
        tableOperationDispatcher.createTable(
            tableIdent, columns, "comment", props, new Transform[0]);
    testColumns(columns, table1.columns());

    // 1. Rename the column
    Table alteredTable1 =
        tableOperationDispatcher.alterTable(
            tableIdent, TableChange.renameColumn(new String[] {"col1"}, "col3"));
    Column[] expectedColumns =
        new Column[] {
          TestColumn.builder()
              .withName("col3")
              .withPosition(0)
              .withType(Types.StringType.get())
              .withComment("comment1")
              .withNullable(true)
              .withAutoIncrement(true)
              .withDefaultValue(Literals.stringLiteral("1"))
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(1)
              .withType(Types.StringType.get())
              .withComment("comment2")
              .withNullable(false)
              .withAutoIncrement(false)
              .withDefaultValue(Literals.stringLiteral("2"))
              .build()
        };
    testColumns(expectedColumns, alteredTable1.columns());

    TableEntity tableEntity1 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(expectedColumns, tableEntity1.columns());

    // 2. Add a new column
    Table alteredTable2 =
        tableOperationDispatcher.alterTable(
            tableIdent,
            TableChange.addColumn(
                new String[] {"col4"},
                Types.StringType.get(),
                "comment4",
                TableChange.ColumnPosition.first(),
                true,
                true,
                Literals.stringLiteral("4")));
    Column[] expectedColumns2 =
        new Column[] {
          TestColumn.builder()
              .withName("col4")
              .withPosition(0)
              .withType(Types.StringType.get())
              .withComment("comment4")
              .withNullable(true)
              .withAutoIncrement(true)
              .withDefaultValue(Literals.stringLiteral("4"))
              .build(),
          TestColumn.builder()
              .withName("col3")
              .withPosition(1)
              .withType(Types.StringType.get())
              .withComment("comment1")
              .withNullable(true)
              .withAutoIncrement(true)
              .withDefaultValue(Literals.stringLiteral("1"))
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(2)
              .withType(Types.StringType.get())
              .withComment("comment2")
              .withNullable(false)
              .withAutoIncrement(false)
              .withDefaultValue(Literals.stringLiteral("2"))
              .build()
        };

    testColumns(expectedColumns2, alteredTable2.columns());

    TableEntity tableEntity2 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(expectedColumns2, tableEntity2.columns());

    // 3. Drop a column
    Table alteredTable3 =
        tableOperationDispatcher.alterTable(
            tableIdent,
            TableChange.deleteColumn(new String[] {"col2"}, true),
            TableChange.deleteColumn(new String[] {"col3"}, true));
    Column[] expectedColumns3 =
        new Column[] {
          TestColumn.builder()
              .withName("col4")
              .withPosition(0)
              .withType(Types.StringType.get())
              .withComment("comment4")
              .withNullable(true)
              .withAutoIncrement(true)
              .withDefaultValue(Literals.stringLiteral("4"))
              .build()
        };
    testColumns(expectedColumns3, alteredTable3.columns());

    TableEntity tableEntity3 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(expectedColumns3, tableEntity3.columns());

    // 4. Update column default value
    Table alteredTable4 =
        tableOperationDispatcher.alterTable(
            tableIdent,
            TableChange.updateColumnDefaultValue(
                new String[] {"col4"}, Literals.stringLiteral("5")));

    Column[] expectedColumns4 =
        new Column[] {
          TestColumn.builder()
              .withName("col4")
              .withPosition(0)
              .withType(Types.StringType.get())
              .withComment("comment4")
              .withNullable(true)
              .withAutoIncrement(true)
              .withDefaultValue(Literals.stringLiteral("5"))
              .build()
        };
    testColumns(expectedColumns4, alteredTable4.columns());

    TableEntity tableEntity4 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(expectedColumns4, tableEntity4.columns());

    // 5. Update column type
    Table alteredTable5 =
        tableOperationDispatcher.alterTable(
            tableIdent,
            TableChange.updateColumnType(new String[] {"col4"}, Types.IntegerType.get()));

    Column[] expectedColumns5 =
        new Column[] {
          TestColumn.builder()
              .withName("col4")
              .withPosition(0)
              .withType(Types.IntegerType.get())
              .withComment("comment4")
              .withNullable(true)
              .withAutoIncrement(true)
              .withDefaultValue(Literals.stringLiteral("5"))
              .build()
        };

    testColumns(expectedColumns5, alteredTable5.columns());

    TableEntity tableEntity5 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(expectedColumns5, tableEntity5.columns());

    // 6. Update column comment
    Table alteredTable6 =
        tableOperationDispatcher.alterTable(
            tableIdent, TableChange.updateColumnComment(new String[] {"col4"}, "new comment"));

    Column[] expectedColumns6 =
        new Column[] {
          TestColumn.builder()
              .withName("col4")
              .withPosition(0)
              .withType(Types.IntegerType.get())
              .withComment("new comment")
              .withNullable(true)
              .withAutoIncrement(true)
              .withDefaultValue(Literals.stringLiteral("5"))
              .build()
        };

    testColumns(expectedColumns6, alteredTable6.columns());

    TableEntity tableEntity6 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(expectedColumns6, tableEntity6.columns());

    // 7. Update column nullable
    Table alteredTable7 =
        tableOperationDispatcher.alterTable(
            tableIdent, TableChange.updateColumnNullability(new String[] {"col4"}, false));

    Column[] expectedColumns7 =
        new Column[] {
          TestColumn.builder()
              .withName("col4")
              .withPosition(0)
              .withType(Types.IntegerType.get())
              .withComment("new comment")
              .withNullable(false)
              .withAutoIncrement(true)
              .withDefaultValue(Literals.stringLiteral("5"))
              .build()
        };

    testColumns(expectedColumns7, alteredTable7.columns());

    TableEntity tableEntity7 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(expectedColumns7, tableEntity7.columns());

    // 8. Update column auto increment
    Table alteredTable8 =
        tableOperationDispatcher.alterTable(
            tableIdent, TableChange.updateColumnAutoIncrement(new String[] {"col4"}, false));

    Column[] expectedColumns8 =
        new Column[] {
          TestColumn.builder()
              .withName("col4")
              .withPosition(0)
              .withType(Types.IntegerType.get())
              .withComment("new comment")
              .withNullable(false)
              .withAutoIncrement(false)
              .withDefaultValue(Literals.stringLiteral("5"))
              .build()
        };

    testColumns(expectedColumns8, alteredTable8.columns());

    TableEntity tableEntity8 = entityStore.get(tableIdent, TABLE, TableEntity.class);
    testColumnAndColumnEntities(expectedColumns8, tableEntity8.columns());
  }

  @Test
  public void testCreateAndDropTableWithColumn() throws IOException {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema111");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(tableNs.levels()), "comment", props);

    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table61");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .withComment("comment1")
              .withNullable(true)
              .withAutoIncrement(true)
              .withDefaultValue(Literals.stringLiteral("1"))
              .build(),
          TestColumn.builder()
              .withName("col2")
              .withPosition(1)
              .withType(Types.StringType.get())
              .withComment("comment2")
              .withNullable(false)
              .withAutoIncrement(false)
              .withDefaultValue(Literals.stringLiteral("2"))
              .build()
        };

    Table table1 =
        tableOperationDispatcher.createTable(
            tableIdent, columns, "comment", props, new Transform[0]);
    testColumns(columns, table1.columns());

    // Delete table
    boolean dropped = tableOperationDispatcher.dropTable(tableIdent);
    Assertions.assertTrue(dropped);
    Assertions.assertFalse(entityStore.exists(tableIdent, TABLE));
  }

  private static void testColumns(Column[] expectedColumns, Column[] actualColumns) {
    int expectedSize = expectedColumns == null ? 0 : expectedColumns.length;
    int actualSize = actualColumns == null ? 0 : actualColumns.length;
    Assertions.assertEquals(expectedSize, actualSize);
    for (int i = 0; i < expectedSize; i++) {
      Column expectedColumn = expectedColumns[i];
      Column actualColumn = actualColumns[i];
      Assertions.assertEquals(expectedColumn.name().toLowerCase(), actualColumn.name());
      Assertions.assertEquals(expectedColumn.dataType(), actualColumn.dataType());
      Assertions.assertEquals(expectedColumn.comment(), actualColumn.comment());
      Assertions.assertEquals(expectedColumn.nullable(), actualColumn.nullable());
      Assertions.assertEquals(expectedColumn.autoIncrement(), actualColumn.autoIncrement());
      Assertions.assertEquals(
          DTOConverters.toDTO(expectedColumn).defaultValue(), actualColumn.defaultValue());
    }
  }

  private static void testColumnAndColumnEntities(
      Column[] expectedColumns, List<ColumnEntity> ColumnEntities) {
    Map<String, Column> expectedColumnMap =
        expectedColumns == null
            ? Collections.emptyMap()
            : Arrays.stream(expectedColumns)
                .collect(Collectors.toMap(Column::name, Function.identity()));
    Map<String, ColumnEntity> actualColumnMap =
        ColumnEntities == null
            ? Collections.emptyMap()
            : ColumnEntities.stream()
                .collect(Collectors.toMap(ColumnEntity::name, Function.identity()));

    Assertions.assertEquals(expectedColumnMap.size(), actualColumnMap.size());
    expectedColumnMap.forEach(
        (name, expectedColumn) -> {
          ColumnEntity actualColumn = actualColumnMap.get(name);
          TestColumn e = (TestColumn) expectedColumn;
          Assertions.assertNotNull(actualColumn);
          Assertions.assertEquals(e.name(), actualColumn.name());
          Assertions.assertEquals(e.position(), actualColumn.position());
          Assertions.assertEquals(e.dataType(), actualColumn.dataType());
          Assertions.assertEquals(e.comment(), actualColumn.comment());
          Assertions.assertEquals(e.nullable(), actualColumn.nullable());
          Assertions.assertEquals(e.autoIncrement(), actualColumn.autoIncrement());
          Assertions.assertEquals(
              DTOConverters.toDTO(e).defaultValue(),
              actualColumn.defaultValue().equals(Column.DEFAULT_VALUE_NOT_SET)
                  ? Column.DEFAULT_VALUE_NOT_SET
                  : DTOConverters.toFunctionArg(actualColumn.defaultValue()));
        });
  }

  @Test
  public void testCreateAndAlterTableRejectMaskedPlaceholder() {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_masked_table");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(tableNs.levels()), "comment", ImmutableMap.of("k1", "v1", "k2", "v2"));

    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table_masked");
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };
    Map<String, String> createProps =
        ImmutableMap.of("k1", HiddenPropertyMaskUtils.MASKED_VALUE, "k2", "v2");
    testMaskedPlaceholderRejected(
        () ->
            tableOperationDispatcher.createTable(
                tableIdent, columns, "comment", createProps, new Transform[0]),
        "k1");

    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    tableOperationDispatcher.createTable(tableIdent, columns, "comment", props, new Transform[0]);
    testMaskedPlaceholderRejected(
        () ->
            tableOperationDispatcher.alterTable(
                tableIdent, TableChange.setProperty("k3", HiddenPropertyMaskUtils.MASKED_VALUE)),
        "k3");
  }

  private void putSchemaEntity(NameIdentifier ident) throws IOException {
    SchemaEntity entity =
        SchemaEntity.builder()
            .withId(idGenerator.nextId())
            .withName(ident.name())
            .withNamespace(ident.namespace())
            .withAuditInfo(
                AuditInfo.builder().withCreator("tester").withCreateTime(Instant.now()).build())
            .build();
    entityStore.put(entity, true);
  }

  public static TableOperationDispatcher getTableOperationDispatcher() {
    return tableOperationDispatcher;
  }

  @Test
  public void testCreateTableRunsConcurrentlyWithCreateOfAnotherTable() throws Exception {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_create_lock_1");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(tableNs.levels()), "comment", ImmutableMap.of("k1", "v1", "k2", "v2"));

    // Another in-flight create holds the WRITE lock on its own table node.
    try (TreeLockTestSupport.HeldLock inFlightCreate =
        TreeLockTestSupport.HeldLock.acquire(
            NameIdentifier.of(tableNs, "other_table"), LockType.WRITE)) {
      TreeLockTestSupport.assertRunsConcurrentlyWith(
          inFlightCreate, () -> createTable(NameIdentifier.of(tableNs, "table1")));
    }
  }

  @Test
  public void testCreateTableWaitsForCreateOfSameName() throws Exception {
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_create_lock_2");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(tableNs.levels()), "comment", ImmutableMap.of("k1", "v1", "k2", "v2"));
    NameIdentifier tableIdent = NameIdentifier.of(tableNs, "table1");

    TreeLockTestSupport.HeldLock sameNameCreate =
        TreeLockTestSupport.HeldLock.acquire(tableIdent, LockType.WRITE);
    TreeLockTestSupport.assertWaitsFor(sameNameCreate, () -> createTable(tableIdent));
  }

  @Test
  public void testCreateTableWaitsForSchemaWriteLock() throws Exception {
    // Rename and drop of tables in the schema take the schema WRITE lock.
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_create_lock_3");
    NameIdentifier schemaIdent = NameIdentifier.of(tableNs.levels());
    schemaOperationDispatcher.createSchema(
        schemaIdent, "comment", ImmutableMap.of("k1", "v1", "k2", "v2"));

    TreeLockTestSupport.HeldLock schemaWriter =
        TreeLockTestSupport.HeldLock.acquire(schemaIdent, LockType.WRITE);
    TreeLockTestSupport.assertWaitsFor(
        schemaWriter, () -> createTable(NameIdentifier.of(tableNs, "table1")));
  }

  @Test
  public void testCreateTableWaitsForCatalogWriteLock() throws Exception {
    // dropSchema and createSchema take the catalog WRITE lock.
    Namespace tableNs = Namespace.of(metalake, catalog, "schema_create_lock_4");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(tableNs.levels()), "comment", ImmutableMap.of("k1", "v1", "k2", "v2"));

    TreeLockTestSupport.HeldLock catalogWriter =
        TreeLockTestSupport.HeldLock.acquire(NameIdentifier.of(metalake, catalog), LockType.WRITE);
    TreeLockTestSupport.assertWaitsFor(
        catalogWriter, () -> createTable(NameIdentifier.of(tableNs, "table1")));
  }

  /**
   * A connector without the source identity capability keeps matching a recreated table to the
   * stored registration by name, as before.
   */
  @Test
  public void testNativeRecreateWithoutSourceIdentityReusesRegistration() throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("native_recreate_no_capability");
    createTable(ident);
    TableEntity before = entityStore.get(ident, TABLE, TableEntity.class);
    Assertions.assertNull(
        before.properties().get(TableOperationDispatcher.SOURCE_IDENTITY_PROPERTY));
    TestCatalog base = loadTestCatalog();
    TestCatalogOperations original = (TestCatalogOperations) base.ops();

    recreateNatively(original, ident);

    Table loaded = tableOperationDispatcher.loadTable(ident);
    TableEntity after = entityStore.get(ident, TABLE, TableEntity.class);
    Assertions.assertEquals(before.id(), after.id());
    Assertions.assertEquals(before.auditInfo().creator(), after.auditInfo().creator());
    Assertions.assertEquals("native", loaded.comment());
  }

  /** A table that is created again in the source is imported as a new table. */
  @Test
  public void testNativeRecreateWithSourceIdentityImportsNewRegistration() throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("native_recreate_new_generation");
    Map<String, String> identities = new ConcurrentHashMap<>();
    identities.put(ident.name(), "generation-1");
    try (IdentitySource source = IdentitySource.install(loadTestCatalog(), identities)) {
      createTable(ident);
      TableEntity before = entityStore.get(ident, TABLE, TableEntity.class);
      Assertions.assertEquals(
          "generation-1",
          before.properties().get(TableOperationDispatcher.SOURCE_IDENTITY_PROPERTY));

      // The table is dropped and created again in the source, without the Gravitino identifier.
      recreateNatively(source.original, ident);
      identities.put(ident.name(), "generation-2");

      Table loaded = tableOperationDispatcher.loadTable(ident);
      TableEntity after = entityStore.get(ident, TABLE, TableEntity.class);
      Assertions.assertEquals("native", loaded.comment());
      Assertions.assertNotEquals(before.id(), after.id());
      // The creator comes from the source, not from the registration of the previous table.
      Assertions.assertEquals("test", after.auditInfo().creator());
      Assertions.assertEquals(
          "generation-2",
          after.properties().get(TableOperationDispatcher.SOURCE_IDENTITY_PROPERTY));
      Assertions.assertTrue(
          after.columns().stream()
              .noneMatch(c -> before.columns().stream().anyMatch(b -> b.id().equals(c.id()))));

      // A second load is a plain load of the new registration.
      tableOperationDispatcher.loadTable(ident);
      Assertions.assertEquals(after.id(), entityStore.get(ident, TABLE, TableEntity.class).id());
    }
  }

  /** The bindings of the previous table are removed with its registration. */
  @Test
  public void testNativeRecreateRemovesBindingsOfPreviousRegistration() throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("native_recreate_bindings");
    Map<String, String> identities = new ConcurrentHashMap<>();
    identities.put(ident.name(), "generation-1");
    try (IdentitySource source = IdentitySource.install(loadTestCatalog(), identities)) {
      createTable(ident);
      TableEntity before = entityStore.get(ident, TABLE, TableEntity.class);
      recreateNatively(source.original, ident);
      identities.put(ident.name(), "generation-2");

      tableOperationDispatcher.loadTable(ident);

      TableEntity after = entityStore.get(ident, TABLE, TableEntity.class);
      Assertions.assertNotEquals(before.id(), after.id());
      // Nothing is stored under the previous ID any more, so nothing bound to it can apply.
      Assertions.assertTrue(
          entityStore.list(ident.namespace(), TableEntity.class, TABLE).stream()
              .noneMatch(t -> t.id().equals(before.id())));
    }
  }

  /** The same physical table, altered in the source, keeps its registration. */
  @Test
  public void testNativeAlterWithSameSourceIdentityKeepsRegistration() throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("native_alter_same_generation");
    Map<String, String> identities = new ConcurrentHashMap<>();
    identities.put(ident.name(), "generation-1");
    try (IdentitySource source = IdentitySource.install(loadTestCatalog(), identities)) {
      createTable(ident);
      TableEntity before = entityStore.get(ident, TABLE, TableEntity.class);
      // Simulate a source where the identifier is lost but the table is the same physical table.
      Table table = source.original.loadTable(ident);
      Map<String, String> withoutId = new HashMap<>(table.properties());
      withoutId.remove(ID_KEY);
      source.original.dropTable(ident);
      source.original.createTable(
          ident,
          table.columns(),
          table.comment(),
          withoutId,
          table.partitioning(),
          table.distribution(),
          table.sortOrder(),
          table.index());

      tableOperationDispatcher.loadTable(ident);

      TableEntity after = entityStore.get(ident, TABLE, TableEntity.class);
      Assertions.assertEquals(before.id(), after.id());
      Assertions.assertEquals(before.auditInfo().creator(), after.auditInfo().creator());
    }
  }

  /** Altering through Gravitino keeps the recorded identity, so a later recreate is detected. */
  @Test
  public void testAlterKeepsSourceIdentityAndLaterRecreateIsDetected() throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("alter_keeps_identity");
    Map<String, String> identities = new ConcurrentHashMap<>();
    identities.put(ident.name(), "generation-1");
    try (IdentitySource source = IdentitySource.install(loadTestCatalog(), identities)) {
      createTable(ident);
      TableEntity created = entityStore.get(ident, TABLE, TableEntity.class);

      tableOperationDispatcher.alterTable(ident, TableChange.updateComment("new comment"));

      TableEntity altered = entityStore.get(ident, TABLE, TableEntity.class);
      Assertions.assertEquals(created.id(), altered.id());
      Assertions.assertEquals(
          "generation-1",
          altered.properties().get(TableOperationDispatcher.SOURCE_IDENTITY_PROPERTY));

      recreateNatively(source.original, ident);
      identities.put(ident.name(), "generation-2");
      tableOperationDispatcher.loadTable(ident);
      Assertions.assertNotEquals(
          created.id(), entityStore.get(ident, TABLE, TableEntity.class).id());
    }
  }

  /**
   * A registration that has no identity yet, such as one made before the connector reported
   * identities, records the current identity on load. Later recreates are then detected.
   */
  @Test
  public void testLoadRecordsMissingSourceIdentity() throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("load_records_identity");
    createTable(ident);
    TableEntity legacy = entityStore.get(ident, TABLE, TableEntity.class);
    Assertions.assertNull(
        legacy.properties().get(TableOperationDispatcher.SOURCE_IDENTITY_PROPERTY));

    Map<String, String> identities = new ConcurrentHashMap<>();
    identities.put(ident.name(), "generation-1");
    try (IdentitySource source = IdentitySource.install(loadTestCatalog(), identities)) {
      tableOperationDispatcher.loadTable(ident);
      TableEntity recorded = entityStore.get(ident, TABLE, TableEntity.class);
      Assertions.assertEquals(legacy.id(), recorded.id());
      Assertions.assertEquals(
          "generation-1",
          recorded.properties().get(TableOperationDispatcher.SOURCE_IDENTITY_PROPERTY));
      // Recording does not claim a modification of the table.
      Assertions.assertEquals(
          legacy.auditInfo().lastModifier(), recorded.auditInfo().lastModifier());
      Assertions.assertEquals(legacy.columns().size(), recorded.columns().size());

      recreateNatively(source.original, ident);
      identities.put(ident.name(), "generation-2");
      tableOperationDispatcher.loadTable(ident);
      Assertions.assertNotEquals(
          legacy.id(), entityStore.get(ident, TABLE, TableEntity.class).id());
    }
  }

  /** A registration without identity adopts the identity of a table that has no Gravitino ID. */
  @Test
  public void testRegistrationWithoutIdentityAdoptsNativeTable() throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("adopt_native_table");
    createTable(ident);
    TableEntity legacy = entityStore.get(ident, TABLE, TableEntity.class);
    Map<String, String> identities = new ConcurrentHashMap<>();
    identities.put(ident.name(), "generation-2");
    try (IdentitySource source = IdentitySource.install(loadTestCatalog(), identities)) {
      recreateNatively(source.original, ident);

      tableOperationDispatcher.loadTable(ident);

      // Nothing can tell the generations apart, so the name-based match applies, and the identity
      // is recorded from now on.
      TableEntity after = entityStore.get(ident, TABLE, TableEntity.class);
      Assertions.assertEquals(legacy.id(), after.id());
      Assertions.assertEquals(
          "generation-2",
          after.properties().get(TableOperationDispatcher.SOURCE_IDENTITY_PROPERTY));
    }
  }

  /** A source that reports no identity, or a blank one, keeps the name-based behavior. */
  @ParameterizedTest
  @ValueSource(strings = {"null", "blank"})
  public void testSourceWithoutIdentityKeepsNameBasedMatch(String reported) throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("no_identity_" + reported);
    Map<String, String> identities = new ConcurrentHashMap<>();
    if ("blank".equals(reported)) {
      identities.put(ident.name(), "  ");
    }
    try (IdentitySource source = IdentitySource.install(loadTestCatalog(), identities)) {
      createTable(ident);
      TableEntity before = entityStore.get(ident, TABLE, TableEntity.class);
      Assertions.assertNull(
          before.properties().get(TableOperationDispatcher.SOURCE_IDENTITY_PROPERTY));

      recreateNatively(source.original, ident);
      tableOperationDispatcher.loadTable(ident);

      Assertions.assertEquals(before.id(), entityStore.get(ident, TABLE, TableEntity.class).id());
    }
  }

  /**
   * A source that cannot answer fails the load of a table without Gravitino ID, and keeps the
   * stored registration, instead of falling back to name matching.
   */
  @Test
  public void testSourceIdentityFailureFailsLoadAndKeepsRegistration() throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("identity_failure_on_load");
    Map<String, String> identities = new ConcurrentHashMap<>();
    identities.put(ident.name(), "generation-1");
    try (IdentitySource source = IdentitySource.install(loadTestCatalog(), identities)) {
      createTable(ident);
      TableEntity before = entityStore.get(ident, TABLE, TableEntity.class);
      recreateNatively(source.original, ident);
      doThrow(new IllegalStateException("source unavailable"))
          .when((SupportsTableSourceIdentity) source.mock)
          .loadTableSourceIdentity(ident);

      Assertions.assertThrows(
          IllegalStateException.class, () -> tableOperationDispatcher.loadTable(ident));
      Assertions.assertEquals(before.id(), entityStore.get(ident, TABLE, TableEntity.class).id());
    }
  }

  /** A failure to read the identity at create time does not fail the create. */
  @Test
  public void testSourceIdentityFailureDoesNotFailCreateOrLoadOfRegisteredTable() throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("identity_failure_on_create");
    Map<String, String> identities = new ConcurrentHashMap<>();
    try (IdentitySource source = IdentitySource.install(loadTestCatalog(), identities)) {
      doThrow(new IllegalStateException("source unavailable"))
          .when((SupportsTableSourceIdentity) source.mock)
          .loadTableSourceIdentity(ident);

      Table created = createTable(ident);

      Assertions.assertNotNull(created);
      TableEntity stored = entityStore.get(ident, TABLE, TableEntity.class);
      Assertions.assertNull(
          stored.properties().get(TableOperationDispatcher.SOURCE_IDENTITY_PROPERTY));
      // The table carries its Gravitino ID, so loading it needs no comparison.
      Assertions.assertNotNull(tableOperationDispatcher.loadTable(ident));
      Assertions.assertEquals(stored.id(), entityStore.get(ident, TABLE, TableEntity.class).id());
    }
  }

  /** A cold native table is imported with its identity. */
  @Test
  public void testImportRecordsSourceIdentity() throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("import_records_identity");
    Map<String, String> identities = new ConcurrentHashMap<>();
    identities.put(ident.name(), "generation-1");
    try (IdentitySource source = IdentitySource.install(loadTestCatalog(), identities)) {
      recreateNatively(source.original, ident);

      tableOperationDispatcher.loadTable(ident);

      TableEntity stored = entityStore.get(ident, TABLE, TableEntity.class);
      Assertions.assertEquals(
          "generation-1",
          stored.properties().get(TableOperationDispatcher.SOURCE_IDENTITY_PROPERTY));
    }
  }

  /**
   * The identity is internal. Properties reported to clients come from the source and never include
   * it.
   */
  @Test
  public void testSourceIdentityIsNotExposedAsTableProperty() throws Exception {
    NameIdentifier ident = createSchemaAndTableIdent("identity_not_exposed");
    Map<String, String> identities = new ConcurrentHashMap<>();
    identities.put(ident.name(), "generation-1");
    try (IdentitySource source = IdentitySource.install(loadTestCatalog(), identities)) {
      createTable(ident);
      Table loaded = tableOperationDispatcher.loadTable(ident);
      Assertions.assertFalse(
          loaded.properties().containsKey(TableOperationDispatcher.SOURCE_IDENTITY_PROPERTY));
    }
  }

  private NameIdentifier createSchemaAndTableIdent(String schemaName) {
    NameIdentifier schema = NameIdentifier.of(metalake, catalog, schemaName);
    schemaOperationDispatcher.createSchema(schema, "comment", Map.of("k1", "v1", "k2", "v2"));
    return NameIdentifier.of(metalake, catalog, schemaName, "t");
  }

  private static TestCatalog loadTestCatalog() {
    return (TestCatalog)
        catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
  }

  /** Drops the table in the source and creates it again, without the Gravitino identifier. */
  private static void recreateNatively(TestCatalogOperations ops, NameIdentifier ident) {
    ops.dropTable(ident);
    ops.createTable(
        ident,
        new Column[] {
          TestColumn.builder()
              .withName("native_col")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        },
        "native",
        ImmutableMap.of("k1", "v1", "k2", "v2"),
        new Transform[0],
        Distributions.NONE,
        new SortOrder[0],
        Indexes.EMPTY_INDEXES);
  }

  /** Replaces the operations of the test catalog with ones that report source identities. */
  private static final class IdentitySource implements AutoCloseable {
    private final TestCatalog catalog;
    private final TestCatalogOperations original;
    private final TestCatalogOperations mock;

    private IdentitySource(
        TestCatalog catalog, TestCatalogOperations original, TestCatalogOperations mock) {
      this.catalog = catalog;
      this.original = original;
      this.mock = mock;
    }

    static IdentitySource install(TestCatalog catalog, Map<String, String> identities)
        throws Exception {
      TestCatalogOperations original = (TestCatalogOperations) catalog.ops();
      TestCatalogOperations mock =
          mock(
              TestCatalogOperations.class,
              withSettings()
                  .extraInterfaces(SupportsTableSourceIdentity.class)
                  .defaultAnswer(delegatesTo(original)));
      doAnswer(invocation -> identities.get(((NameIdentifier) invocation.getArgument(0)).name()))
          .when((SupportsTableSourceIdentity) mock)
          .loadTableSourceIdentity(any());
      FieldUtils.writeField(catalog, "ops", mock, true);
      return new IdentitySource(catalog, original, mock);
    }

    @Override
    public void close() throws Exception {
      FieldUtils.writeField(catalog, "ops", original, true);
    }
  }

  private static Table createTable(NameIdentifier ident) {
    Column[] columns =
        new Column[] {
          TestColumn.builder()
              .withName("col1")
              .withPosition(0)
              .withType(Types.StringType.get())
              .build()
        };
    return tableOperationDispatcher.createTable(
        ident, columns, "comment", ImmutableMap.of("k1", "v1", "k2", "v2"), new Transform[0]);
  }

  public static SchemaOperationDispatcher getSchemaOperationDispatcher() {
    return schemaOperationDispatcher;
  }
}
