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
package org.apache.gravitino.storage.relational.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.integration.test.util.GravitinoITUtils;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.SemanticModelEntity;
import org.apache.gravitino.semantic.AIContext;
import org.apache.gravitino.semantic.CustomExtension;
import org.apache.gravitino.semantic.Dataset;
import org.apache.gravitino.semantic.DialectExpression;
import org.apache.gravitino.semantic.Expression;
import org.apache.gravitino.semantic.Metric;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelRevisionSelector;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.EntityChangeLogNameIdentifierCodec;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.mapper.EntityChangeLogMapper;
import org.apache.gravitino.storage.relational.mapper.SchemaMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SemanticModelMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SemanticModelMetricMapper;
import org.apache.gravitino.storage.relational.mapper.SemanticModelVersionInfoMapper;
import org.apache.gravitino.storage.relational.po.SchemaPO;
import org.apache.gravitino.storage.relational.po.SemanticModelPO;
import org.apache.gravitino.storage.relational.po.cache.EntityChangeRecord;
import org.apache.gravitino.storage.relational.po.cache.OperateType;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;

public class TestSemanticModelMetaService extends TestJDBCBackend {

  private final String metalakeName = GravitinoITUtils.genRandomName("tst_semantic_metalake");
  private final String catalogName = GravitinoITUtils.genRandomName("tst_semantic_catalog");
  private final String schemaName = GravitinoITUtils.genRandomName("tst_semantic_schema");

  private Namespace namespace;
  private long schemaId;

  @BeforeEach
  public void prepare() throws IOException {
    createAndInsertMakeLake(metalakeName);
    createAndInsertCatalog(metalakeName, catalogName);
    SchemaEntity schema = createAndInsertSchema(metalakeName, catalogName, schemaName);
    schemaId = schema.id();
    namespace = NamespaceUtil.ofSemanticModel(metalakeName, catalogName, schemaName);
  }

  @TestTemplate
  public void testInsertLoadListOverwriteAndIdLookup() throws IOException {
    String semanticModelName = GravitinoITUtils.genRandomName("sales_model");
    SemanticModelEntity original =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            semanticModelName,
            "orders",
            "initial comment",
            "initial");

    SemanticModelMetaService.getInstance().insertSemanticModel(original, false);

    assertEquals(
        original.id(),
        SemanticModelMetaService.getInstance()
            .getSemanticModelIdBySchemaIdAndName(schemaId, semanticModelName));
    assertEquals(
        original,
        SemanticModelMetaService.getInstance()
            .getSemanticModelByIdentifier(original.nameIdentifier()));
    List<SemanticModelEntity> listed =
        SemanticModelMetaService.getInstance().listSemanticModelsByNamespace(namespace);
    assertEquals(1, listed.size());
    assertEquals(original, listed.get(0));

    SemanticModelEntity duplicate =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            semanticModelName,
            "duplicate_orders",
            "duplicate comment",
            "duplicate");
    assertThrows(
        EntityAlreadyExistsException.class,
        () -> SemanticModelMetaService.getInstance().insertSemanticModel(duplicate, false));

    SemanticModelEntity overwritten =
        semanticModelEntity(
            original.id(),
            semanticModelName,
            "orders_overwritten",
            "overwritten comment",
            "overwritten");
    SemanticModelMetaService.getInstance().insertSemanticModel(overwritten, true);
    SemanticModelEntity loaded =
        SemanticModelMetaService.getInstance()
            .getSemanticModelByIdentifier(overwritten.nameIdentifier());
    assertEquals(overwritten.definition(), loaded.definition());
    assertEquals(overwritten.comment(), loaded.comment());
    assertEquals(2, loaded.revision());
    assertEquals(2, listSemanticModelVersions(original.id()).size());

    assertThrows(
        NoSuchEntityException.class,
        () ->
            SemanticModelMetaService.getInstance()
                .getSemanticModelIdBySchemaIdAndName(schemaId, "missing_model"));
  }

  @TestTemplate
  public void testGetSemanticModelPublishedStates() throws IOException {
    SemanticModelMetaService service = SemanticModelMetaService.getInstance();
    assertTrue(service.getSemanticModelPublishedStates(List.of()).isEmpty());

    String publishedName = GravitinoITUtils.genRandomName("published_state_model");
    String draftName = GravitinoITUtils.genRandomName("draft_state_model");
    String missingName = GravitinoITUtils.genRandomName("missing_state_model");

    SemanticModelEntity published =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(), publishedName, "orders_pub", "published", "v1");
    SemanticModelEntity draftBase =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(), draftName, "orders_draft", "draft", "v1");
    SemanticModelEntity draft =
        SemanticModelEntity.builder()
            .withId(draftBase.id())
            .withName(draftName)
            .withNamespace(namespace)
            .withComment(draftBase.comment())
            .withDefinition(draftBase.definition())
            .withProperties(draftBase.properties())
            .withAuditInfo(draftBase.auditInfo())
            .withRevision(1, SemanticModel.Status.DRAFT, null, null)
            .build();
    NameIdentifier missingIdent = NameIdentifier.of(namespace, missingName);

    service.insertSemanticModel(published, false);
    service.insertSemanticModel(draft, false);

    Map<NameIdentifier, Boolean> states =
        service.getSemanticModelPublishedStates(
            List.of(published.nameIdentifier(), draft.nameIdentifier(), missingIdent));
    assertEquals(2, states.size());
    assertEquals(Boolean.TRUE, states.get(published.nameIdentifier()));
    assertEquals(Boolean.FALSE, states.get(draft.nameIdentifier()));
    assertFalse(states.containsKey(missingIdent));
  }

  @TestTemplate
  public void testUpdateCreatesSnapshotAndRenameOnlyUpdatesIdentity() throws IOException {
    String oldName = GravitinoITUtils.genRandomName("sales_model_old");
    String newName = GravitinoITUtils.genRandomName("sales_model_new");
    SemanticModelEntity original =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(), oldName, "orders_v1", "v1 comment", "v1");
    SemanticModelMetaService.getInstance().insertSemanticModel(original, false);
    long lastChangeId = maxEntityChangeId();

    SemanticModelEntity expected =
        semanticModelEntity(original.id(), oldName, "orders_v2", "v2 comment", "v2");
    SemanticModelEntity updated =
        SemanticModelMetaService.getInstance()
            .updateSemanticModel(original.nameIdentifier(), ignored -> expected);

    assertEquals(expected.definition(), updated.definition());
    assertEquals(2, updated.revision());
    SemanticModelEntity renamed =
        semanticModelEntity(original.id(), newName, "orders_v2", "v2 comment", "v2");
    SemanticModelMetaService service = SemanticModelMetaService.getInstance();
    assertEquals(
        2, service.updateSemanticModel(original.nameIdentifier(), ignored -> renamed).revision());
    assertEquals(
        newName,
        service
            .getSemanticModelByIdentifier(
                renamed.nameIdentifier(), SemanticModelRevisionSelector.numbered(1))
            .name());
    assertThrows(
        NoSuchEntityException.class,
        () ->
            SemanticModelMetaService.getInstance()
                .getSemanticModelByIdentifier(original.nameIdentifier()));
    assertEquals(
        updated.definition(),
        service.getSemanticModelByIdentifier(renamed.nameIdentifier()).definition());
    assertEquals(
        original.id(),
        SemanticModelMetaService.getInstance()
            .getSemanticModelIdBySchemaIdAndName(schemaId, newName));

    Map<Integer, VersionState> versions = listSemanticModelVersions(original.id());
    assertEquals(2, versions.size());
    assertEquals("v1 comment", versions.get(1).comment);
    assertTrue(versions.get(1).datasets.contains("orders_v1"));
    assertEquals("v2 comment", versions.get(2).comment);
    assertTrue(versions.get(2).datasets.contains("orders_v2"));
    assertEquals(0L, versions.get(1).deletedAt);
    assertEquals(0L, versions.get(2).deletedAt);

    long[] identityVersions = semanticModelIdentityVersions(original.id());
    assertEquals(2L, identityVersions[0]);
    assertEquals(2L, identityVersions[1]);
    assertEntityChange(lastChangeId, oldName, OperateType.ALTER);
  }

  @TestTemplate
  public void testDottedNameRenameAndDropChangeLog() throws IOException {
    String oldName = GravitinoITUtils.genRandomName("sales_model") + ".old";
    String newName = GravitinoITUtils.genRandomName("sales_model") + ".new";
    SemanticModelEntity original =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(), oldName, "orders", "original", "v1");
    SemanticModelMetaService.getInstance().insertSemanticModel(original, false);
    long lastChangeId = maxEntityChangeId();

    SemanticModelEntity renamed =
        semanticModelEntity(original.id(), newName, "orders", "original", "v1");
    SemanticModelMetaService.getInstance()
        .updateSemanticModel(original.nameIdentifier(), ignored -> renamed);
    assertEntityChange(lastChangeId, oldName, OperateType.ALTER);

    lastChangeId = maxEntityChangeId();
    assertTrue(
        SemanticModelMetaService.getInstance().deleteSemanticModel(renamed.nameIdentifier()));
    assertEntityChange(lastChangeId, newName, OperateType.DROP);
  }

  @TestTemplate
  public void testUpdateRejectsNamespaceChange() throws IOException {
    String semanticModelName = GravitinoITUtils.genRandomName("namespace_change_model");
    SemanticModelEntity original =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            semanticModelName,
            "orders",
            "original comment",
            "original");
    SemanticModelMetaService.getInstance().insertSemanticModel(original, false);

    String targetSchemaName = GravitinoITUtils.genRandomName("target_semantic_schema");
    createAndInsertSchema(metalakeName, catalogName, targetSchemaName);
    Namespace targetNamespace =
        NamespaceUtil.ofSemanticModel(metalakeName, catalogName, targetSchemaName);
    SemanticModelEntity moved =
        SemanticModelEntity.builder()
            .withId(original.id())
            .withName(original.name())
            .withNamespace(targetNamespace)
            .withComment(original.comment())
            .withDefinition(original.definition())
            .withProperties(original.properties())
            .withAuditInfo(original.auditInfo())
            .build();

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SemanticModelMetaService.getInstance()
                    .updateSemanticModel(original.nameIdentifier(), ignored -> moved));
    assertEquals(
        "Semantic Model namespace cannot change from " + namespace + " to " + targetNamespace,
        exception.getMessage());
    assertEquals(
        original,
        SemanticModelMetaService.getInstance()
            .getSemanticModelByIdentifier(original.nameIdentifier()));
    assertTrue(
        SemanticModelMetaService.getInstance()
            .listSemanticModelsByNamespace(targetNamespace)
            .isEmpty());
    assertEquals(1L, semanticModelIdentityVersions(original.id())[0]);
    assertEquals(1, listSemanticModelVersions(original.id()).size());
  }

  @TestTemplate
  public void testRenameMovesModelAcrossSchemas() throws IOException {
    SemanticModelMetaService service = SemanticModelMetaService.getInstance();
    String oldName = GravitinoITUtils.genRandomName("move_model_old");
    String newName = GravitinoITUtils.genRandomName("move_model_new");
    SemanticModelEntity original =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(), oldName, "orders_v1", "v1 comment", "v1");
    service.insertSemanticModel(original, false);
    service.updateSemanticModel(
        original.nameIdentifier(),
        ignored -> semanticModelEntity(original.id(), oldName, "orders_v2", "v2 comment", "v2"));
    SemanticModelEntity latest = service.getSemanticModelByIdentifier(original.nameIdentifier());

    String targetSchemaName = GravitinoITUtils.genRandomName("target_semantic_schema");
    long targetSchemaId = createAndInsertSchema(metalakeName, catalogName, targetSchemaName).id();
    Namespace targetNamespace =
        NamespaceUtil.ofSemanticModel(metalakeName, catalogName, targetSchemaName);
    long lastChangeId = maxEntityChangeId();

    SemanticModelEntity moved =
        service.updateSemanticModel(
            original.nameIdentifier(),
            null,
            true,
            current -> withIdentity((SemanticModelEntity) current, targetNamespace, newName));

    assertEquals(targetNamespace, moved.namespace());
    assertEquals(newName, moved.name());
    assertEquals(2, moved.revision());
    assertEquals(latest.definition(), moved.definition());
    assertThrows(
        NoSuchEntityException.class,
        () -> service.getSemanticModelByIdentifier(original.nameIdentifier()));
    assertTrue(service.listSemanticModelsByNamespace(namespace).isEmpty());
    assertEquals(
        List.of(moved.nameIdentifier()),
        service.listSemanticModelsByNamespace(targetNamespace).stream()
            .map(SemanticModelEntity::nameIdentifier)
            .toList());
    assertEquals(
        original.id(), service.getSemanticModelIdBySchemaIdAndName(targetSchemaId, newName));
    assertEquals(
        "v1 comment",
        service
            .getSemanticModelByIdentifier(
                moved.nameIdentifier(), SemanticModelRevisionSelector.numbered(1))
            .comment());
    assertEquals(2L, semanticModelIdentityVersions(original.id())[0]);
    assertEquals(2, listSemanticModelVersions(original.id()).size());
    assertEquals(
        List.of(targetSchemaId),
        liveSchemaIds("semantic_model_version_info", original.id()).stream().distinct().toList());
    assertEquals(
        List.of(targetSchemaId),
        liveSchemaIds("semantic_model_metric_meta", original.id()).stream().distinct().toList());
    assertEntityChange(lastChangeId, oldName, OperateType.ALTER);

    // Cascading the source schema must not touch the moved model or its dependents.
    assertTrue(
        SchemaMetaService.getInstance()
            .deleteSchema(NameIdentifier.of(metalakeName, catalogName, schemaName), true));
    SemanticModelEntity afterCascade = service.getSemanticModelByIdentifier(moved.nameIdentifier());
    assertEquals(moved.definition(), afterCascade.definition());
    assertEquals(2, liveSchemaIds("semantic_model_version_info", original.id()).size());
    assertEquals(1, liveSchemaIds("semantic_model_metric_meta", original.id()).size());

    // Cascading the target schema removes it with the schema.
    assertTrue(
        SchemaMetaService.getInstance()
            .deleteSchema(NameIdentifier.of(metalakeName, catalogName, targetSchemaName), true));
    assertThrows(
        NoSuchEntityException.class,
        () -> service.getSemanticModelByIdentifier(moved.nameIdentifier()));
    assertTrue(liveSchemaIds("semantic_model_version_info", original.id()).isEmpty());
    assertTrue(liveSchemaIds("semantic_model_metric_meta", original.id()).isEmpty());
  }

  @TestTemplate
  public void testMoveRejectsTargetNameConflictAndMissingSchema() throws IOException {
    SemanticModelMetaService service = SemanticModelMetaService.getInstance();
    String name = GravitinoITUtils.genRandomName("move_conflict_model");
    SemanticModelEntity original =
        semanticModelEntity(RandomIdGenerator.INSTANCE.nextId(), name, "orders", "comment", "v1");
    service.insertSemanticModel(original, false);

    String targetSchemaName = GravitinoITUtils.genRandomName("target_semantic_schema");
    createAndInsertSchema(metalakeName, catalogName, targetSchemaName);
    Namespace targetNamespace =
        NamespaceUtil.ofSemanticModel(metalakeName, catalogName, targetSchemaName);
    SemanticModelEntity occupant =
        SemanticModelEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(name)
            .withNamespace(targetNamespace)
            .withDefinition(original.definition())
            .withProperties(Map.of())
            .withAuditInfo(AUDIT_INFO)
            .build();
    service.insertSemanticModel(occupant, false);

    assertThrows(
        EntityAlreadyExistsException.class,
        () ->
            service.updateSemanticModel(
                original.nameIdentifier(),
                null,
                true,
                current -> withIdentity((SemanticModelEntity) current, targetNamespace, name)));
    Namespace missingNamespace =
        NamespaceUtil.ofSemanticModel(metalakeName, catalogName, "missing_schema");
    assertThrows(
        NoSuchEntityException.class,
        () ->
            service.updateSemanticModel(
                original.nameIdentifier(),
                null,
                true,
                current -> withIdentity((SemanticModelEntity) current, missingNamespace, name)));
    assertEquals(original, service.getSemanticModelByIdentifier(original.nameIdentifier()));
    assertEquals(
        List.of(schemaId),
        liveSchemaIds("semantic_model_version_info", original.id()).stream().distinct().toList());
  }

  @TestTemplate
  public void testInsertWaitsForConcurrentSchemaCascadeDelete() throws Exception {
    String semanticModelName = GravitinoITUtils.genRandomName("concurrent_create_model");
    SemanticModelEntity semanticModel =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(), semanticModelName, "orders", "comment", "create");
    SchemaPO observedSchemaPO = getObservedSchemaPO();
    CountDownLatch schemaDeleteLocked = new CountDownLatch(1);
    CountDownLatch allowDeleteCommit = new CountDownLatch(1);
    CountDownLatch insertStarted = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    Future<Throwable> deleteResult =
        startSchemaCascadeDelete(observedSchemaPO, schemaDeleteLocked, allowDeleteCommit, executor);

    try {
      assertTrue(schemaDeleteLocked.await(30, TimeUnit.SECONDS));
      Future<Throwable> insertResult =
          executor.submit(
              () -> {
                insertStarted.countDown();
                try {
                  SemanticModelMetaService.getInstance().insertSemanticModel(semanticModel, false);
                  return null;
                } catch (Throwable throwable) {
                  return throwable;
                }
              });
      assertTrue(insertStarted.await(30, TimeUnit.SECONDS));
      assertThrows(TimeoutException.class, () -> insertResult.get(500, TimeUnit.MILLISECONDS));

      allowDeleteCommit.countDown();
      assertNull(deleteResult.get(30, TimeUnit.SECONDS));
      assertInstanceOf(NoSuchEntityException.class, insertResult.get(30, TimeUnit.SECONDS));
    } finally {
      allowDeleteCommit.countDown();
      executor.shutdownNow();
    }

    assertEquals(0, countSemanticModelIdentities(semanticModel.id()));
    assertTrue(listSemanticModelVersions(semanticModel.id()).isEmpty());
    assertTrue(
        SessionUtils.getWithoutCommit(
                SemanticModelMetricMapper.class,
                mapper -> mapper.selectSemanticModelMetricsByModelIdForUpdate(semanticModel.id()))
            .isEmpty());
  }

  @TestTemplate
  public void testUpdateWaitsForConcurrentSchemaCascadeDelete() throws Exception {
    String semanticModelName = GravitinoITUtils.genRandomName("concurrent_update_model");
    SemanticModelEntity original =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            semanticModelName,
            "orders_v1",
            "v1 comment",
            "v1");
    SemanticModelMetaService.getInstance().insertSemanticModel(original, false);
    SemanticModelEntity updated =
        semanticModelEntity(original.id(), semanticModelName, "orders_v2", "v2 comment", "v2");
    SchemaPO observedSchemaPO = getObservedSchemaPO();
    CountDownLatch schemaDeleteLocked = new CountDownLatch(1);
    CountDownLatch allowDeleteCommit = new CountDownLatch(1);
    CountDownLatch updateStarted = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    Future<Throwable> deleteResult =
        startSchemaCascadeDelete(observedSchemaPO, schemaDeleteLocked, allowDeleteCommit, executor);

    try {
      assertTrue(schemaDeleteLocked.await(30, TimeUnit.SECONDS));
      Future<Throwable> updateResult =
          executor.submit(
              () -> {
                updateStarted.countDown();
                try {
                  SemanticModelMetaService.getInstance()
                      .updateSemanticModel(original.nameIdentifier(), ignored -> updated);
                  return null;
                } catch (Throwable throwable) {
                  return throwable;
                }
              });
      assertTrue(updateStarted.await(30, TimeUnit.SECONDS));
      assertThrows(TimeoutException.class, () -> updateResult.get(500, TimeUnit.MILLISECONDS));

      allowDeleteCommit.countDown();
      assertNull(deleteResult.get(30, TimeUnit.SECONDS));
      assertInstanceOf(NoSuchEntityException.class, updateResult.get(30, TimeUnit.SECONDS));
    } finally {
      allowDeleteCommit.countDown();
      executor.shutdownNow();
    }

    assertThrows(
        NoSuchEntityException.class,
        () ->
            SemanticModelMetaService.getInstance()
                .getSemanticModelByIdentifier(original.nameIdentifier()));
    Map<Integer, VersionState> versions = listSemanticModelVersions(original.id());
    assertEquals(1, versions.size());
    assertTrue(versions.get(1).deletedAt > 0L);
    assertTrue(
        SessionUtils.getWithoutCommit(
                SemanticModelMetricMapper.class,
                mapper -> mapper.selectSemanticModelMetricsByModelIdForUpdate(original.id()))
            .isEmpty());
  }

  @TestTemplate
  public void testOptimisticUpdateRollsBackInsertedSnapshot() throws IOException {
    String semanticModelName = GravitinoITUtils.genRandomName("optimistic_model");
    SemanticModelEntity original =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            semanticModelName,
            "orders_v1",
            "v1 comment",
            "v1");
    SemanticModelMetaService.getInstance().insertSemanticModel(original, false);
    SemanticModelEntity expected =
        semanticModelEntity(original.id(), semanticModelName, "orders_v2", "v2 comment", "v2");

    assertThrows(
        NoSuchEntityException.class,
        () ->
            SemanticModelMetaService.getInstance()
                .updateSemanticModel(
                    original.nameIdentifier(),
                    ignored -> {
                      SemanticModelMetaService.getInstance()
                          .deleteSemanticModel(original.nameIdentifier());
                      return expected;
                    }));

    Map<Integer, VersionState> versions = listSemanticModelVersions(original.id());
    assertEquals(1, versions.size());
    assertTrue(versions.containsKey(1));
    assertTrue(versions.get(1).deletedAt > 0L);
  }

  @TestTemplate
  public void testDropUsesObservedNameAfterConcurrentSnapshotWrite() throws IOException {
    String semanticModelName = GravitinoITUtils.genRandomName("optimistic_drop_model");
    SemanticModelEntity original =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            semanticModelName,
            "orders_v1",
            "v1 comment",
            "v1");
    SemanticModelMetaService.getInstance().insertSemanticModel(original, false);
    SemanticModelPO stalePO =
        SemanticModelMetaService.getInstance()
            .getSemanticModelPOByIdentifier(original.nameIdentifier());
    SemanticModelEntity updated =
        semanticModelEntity(original.id(), semanticModelName, "orders_v2", "v2 comment", "v2");
    SemanticModelMetaService.getInstance()
        .updateSemanticModel(original.nameIdentifier(), ignored -> updated);

    SemanticModelMetaService service = SemanticModelMetaService.getInstance();
    service.deleteObservedSemanticModel(original.nameIdentifier(), stalePO);

    assertThrows(
        NoSuchEntityException.class,
        () -> service.getSemanticModelByIdentifier(original.nameIdentifier()));
    Map<Integer, VersionState> versions = listSemanticModelVersions(original.id());
    assertEquals(2, versions.size());
    assertTrue(versions.get(1).deletedAt > 0L);
    assertTrue(versions.get(2).deletedAt > 0L);
  }

  @TestTemplate
  public void testAlterAndDropGuardTheObservedName() throws IOException {
    String name = GravitinoITUtils.genRandomName("observed_name");
    SemanticModelEntity original =
        semanticModelEntity(RandomIdGenerator.INSTANCE.nextId(), name, "orders", "original", "v1");
    SemanticModelMetaService service = SemanticModelMetaService.getInstance();
    service.insertSemanticModel(original, false);
    SemanticModelPO observed = service.getSemanticModelPOByIdentifier(original.nameIdentifier());
    SemanticModelEntity renamed =
        semanticModelEntity(original.id(), name + "_renamed", "orders", "original", "v1");
    SemanticModelEntity updated =
        semanticModelEntity(original.id(), name, "orders", "changed", "v1");

    assertThrows(
        NoSuchEntityException.class,
        () ->
            service.updateSemanticModel(
                original.nameIdentifier(),
                ignored -> {
                  renameObservedModel(service, original, renamed);
                  return updated;
                }));
    assertThrows(
        NoSuchEntityException.class,
        () -> service.deleteObservedSemanticModel(original.nameIdentifier(), observed));
    assertEquals(
        "original", service.getSemanticModelByIdentifier(renamed.nameIdentifier()).comment());
    assertEquals(1, listSemanticModelVersions(original.id()).size());
  }

  @TestTemplate
  public void testPublishThroughStalePathIsRejectedAfterRenameOrMove() throws IOException {
    String name = GravitinoITUtils.genRandomName("stale_publish");
    SemanticModelEntity published =
        semanticModelEntity(RandomIdGenerator.INSTANCE.nextId(), name, "orders", "original", "v1");
    SemanticModelEntity draft =
        SemanticModelEntity.builder()
            .withId(published.id())
            .withName(name)
            .withNamespace(namespace)
            .withComment(published.comment())
            .withDefinition(published.definition())
            .withProperties(published.properties())
            .withAuditInfo(published.auditInfo())
            .withRevision(1, SemanticModel.Status.DRAFT, null, null)
            .build();
    SemanticModelMetaService service = SemanticModelMetaService.getInstance();
    service.insertSemanticModel(draft, false);
    SemanticModelPO observed = service.getSemanticModelPOByIdentifier(draft.nameIdentifier());

    String targetSchemaName = GravitinoITUtils.genRandomName("publish_target_schema");
    createAndInsertSchema(metalakeName, catalogName, targetSchemaName);
    Namespace targetNamespace =
        NamespaceUtil.ofSemanticModel(metalakeName, catalogName, targetSchemaName);
    String renamed = name + "_renamed";
    service.updateSemanticModel(
        draft.nameIdentifier(),
        null,
        true,
        current -> withIdentity((SemanticModelEntity) current, targetNamespace, renamed));

    // The path resolved before the move is stale, so publishing through it must not succeed.
    assertThrows(
        NoSuchEntityException.class,
        () -> service.publishObservedRevision(draft.nameIdentifier(), observed, 1, "publisher"));
    NameIdentifier moved = NameIdentifier.of(targetNamespace, renamed);
    assertEquals(
        SemanticModel.Status.DRAFT,
        service
            .getSemanticModelByIdentifier(moved, SemanticModelRevisionSelector.numbered(1))
            .status());

    // A fresh read of the new path publishes normally.
    service.publishRevision(moved, 1, "publisher");
    assertEquals(
        SemanticModel.Status.PUBLISHED,
        service
            .getSemanticModelByIdentifier(moved, SemanticModelRevisionSelector.numbered(1))
            .status());
  }

  @TestTemplate
  public void testAlterRenameAndDropGuardTheObservedSchema() throws IOException {
    String name = GravitinoITUtils.genRandomName("observed_schema");
    SemanticModelEntity original =
        semanticModelEntity(RandomIdGenerator.INSTANCE.nextId(), name, "orders", "original", "v1");
    SemanticModelMetaService service = SemanticModelMetaService.getInstance();
    service.insertSemanticModel(original, false);
    SemanticModelPO observed = service.getSemanticModelPOByIdentifier(original.nameIdentifier());
    String targetSchemaName = GravitinoITUtils.genRandomName("target_semantic_schema");
    createAndInsertSchema(metalakeName, catalogName, targetSchemaName);
    Namespace targetNamespace =
        NamespaceUtil.ofSemanticModel(metalakeName, catalogName, targetSchemaName);
    // A concurrent move keeps the name, so only the schema guard detects the stale identifier.
    Runnable moveKeepingName =
        () -> {
          try {
            service.updateSemanticModel(
                original.nameIdentifier(),
                null,
                true,
                current -> withIdentity((SemanticModelEntity) current, targetNamespace, name));
          } catch (IOException e) {
            throw new AssertionError(e);
          }
        };

    assertThrows(
        NoSuchEntityException.class,
        () ->
            service.updateSemanticModel(
                original.nameIdentifier(),
                ignored -> {
                  moveKeepingName.run();
                  return semanticModelEntity(original.id(), name, "orders", "changed", "v1");
                }));
    NameIdentifier moved = NameIdentifier.of(targetNamespace, name);
    assertEquals("original", service.getSemanticModelByIdentifier(moved).comment());
    assertThrows(
        NoSuchEntityException.class,
        () -> service.deleteObservedSemanticModel(original.nameIdentifier(), observed));
    assertEquals(1, listSemanticModelVersions(original.id()).size());

    // A stale rename through the old path fails after the model moves again.
    SemanticModelPO movedObserved = service.getSemanticModelPOByIdentifier(moved);
    assertThrows(
        NoSuchEntityException.class,
        () ->
            service.updateSemanticModel(
                moved,
                null,
                true,
                current -> {
                  try {
                    service.updateSemanticModel(
                        moved,
                        null,
                        true,
                        model -> withIdentity((SemanticModelEntity) model, namespace, name));
                  } catch (IOException e) {
                    throw new AssertionError(e);
                  }
                  return withIdentity((SemanticModelEntity) current, targetNamespace, "other");
                }));
    assertEquals(
        original.id(), service.getSemanticModelByIdentifier(original.nameIdentifier()).id());
    assertThrows(
        NoSuchEntityException.class,
        () -> service.deleteObservedSemanticModel(moved, movedObserved));
  }

  @TestTemplate
  public void testStaleDropReportsAlreadyDeleted() throws IOException {
    String semanticModelName = GravitinoITUtils.genRandomName("already_deleted_model");
    SemanticModelEntity original =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(), semanticModelName, "orders", "original", "v1");
    SemanticModelMetaService service = SemanticModelMetaService.getInstance();
    service.insertSemanticModel(original, false);
    SemanticModelPO stalePO = service.getSemanticModelPOByIdentifier(original.nameIdentifier());

    assertTrue(service.deleteSemanticModel(original.nameIdentifier()));
    assertThrows(
        NoSuchEntityException.class,
        () -> service.deleteObservedSemanticModel(original.nameIdentifier(), stalePO));
    assertEquals(1, listSemanticModelVersions(original.id()).size());
  }

  @TestTemplate
  public void testSoftDropVersionRetentionAndLegacyGarbageCollection() throws IOException {
    String semanticModelName = GravitinoITUtils.genRandomName("retention_model");
    SemanticModelEntity current =
        semanticModelEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            semanticModelName,
            "orders_v1",
            "v1 comment",
            "v1");
    SemanticModelMetaService.getInstance().insertSemanticModel(current, false);
    for (int version = 2; version <= 3; version++) {
      SemanticModelEntity next =
          semanticModelEntity(
              current.id(),
              semanticModelName,
              "orders_v" + version,
              "v" + version + " comment",
              "v" + version);
      current =
          SemanticModelMetaService.getInstance()
              .updateSemanticModel(current.nameIdentifier(), ignored -> next);
    }

    assertTrue(isRetentionCandidate(current.id(), 1L));
    assertEquals(
        2,
        SemanticModelMetaService.getInstance()
            .deleteSemanticModelVersionsByRetentionCount(1L, 100));
    Map<Integer, VersionState> retainedVersions = listSemanticModelVersions(current.id());
    assertTrue(retainedVersions.get(1).deletedAt > 0L);
    assertTrue(retainedVersions.get(2).deletedAt > 0L);
    assertEquals(0L, retainedVersions.get(3).deletedAt);
    assertFalse(isRetentionCandidate(current.id(), 1L));

    SemanticModelEntity finalCurrent = current;
    long lastChangeId = maxEntityChangeId();
    assertTrue(
        SemanticModelMetaService.getInstance().deleteSemanticModel(finalCurrent.nameIdentifier()));
    assertThrows(
        NoSuchEntityException.class,
        () ->
            SemanticModelMetaService.getInstance()
                .getSemanticModelByIdentifier(finalCurrent.nameIdentifier()));
    assertTrue(listSemanticModelVersions(finalCurrent.id()).get(3).deletedAt > 0L);
    assertEntityChange(lastChangeId, semanticModelName, OperateType.DROP);

    int deleted =
        SemanticModelMetaService.getInstance()
            .deleteSemanticModelMetasByLegacyTimeline(Instant.now().toEpochMilli() + 1000, 100);
    assertEquals(7, deleted);
    assertEquals(0, listSemanticModelVersions(finalCurrent.id()).size());
    assertEquals(0, countSemanticModelIdentities(finalCurrent.id()));
  }

  private boolean isRetentionCandidate(long modelId, long retentionCount) {
    return SessionUtils.getWithoutCommit(
        SemanticModelVersionInfoMapper.class,
        mapper ->
            mapper.selectSemanticModelVersionsByRetentionCount(retentionCount).stream()
                .anyMatch(candidate -> candidate.semanticModelId() == modelId));
  }

  private SemanticModelEntity semanticModelEntity(
      Long id, String name, String datasetName, String comment, String extensionData) {
    return SemanticModelEntity.builder()
        .withId(id)
        .withName(name)
        .withNamespace(namespace)
        .withComment(comment)
        .withDefinition(
            SemanticModelDefinition.builder()
                .withAIContext(AIContext.of("AI context for " + datasetName))
                .withDatasets(
                    new Dataset[] {
                      Dataset.builder()
                          .withName(datasetName)
                          .withSource(NameIdentifier.of("sales", "mart", datasetName))
                          .build()
                    })
                .withMetrics(
                    new Metric[] {
                      Metric.builder()
                          .withName("metric_" + datasetName)
                          .withExpression(
                              Expression.builder()
                                  .withDialects(
                                      new DialectExpression[] {
                                        DialectExpression.builder()
                                            .withDialect("ansi")
                                            .withExpression("COUNT(*)")
                                            .build()
                                      })
                                  .build())
                          .build()
                    })
                .withCustomExtensions(
                    new CustomExtension[] {
                      CustomExtension.builder()
                          .withVendorName("test")
                          .withData(extensionData)
                          .build()
                    })
                .build())
        .withProperties(ImmutableMap.of("dataset", datasetName))
        .withAuditInfo(AUDIT_INFO)
        .build();
  }

  private static SemanticModelEntity withIdentity(
      SemanticModelEntity current, Namespace newNamespace, String newName) {
    return SemanticModelEntity.builder()
        .withId(current.id())
        .withName(newName)
        .withNamespace(newNamespace)
        .withComment(current.comment())
        .withDefinition(current.definition())
        .withProperties(current.properties())
        .withAuditInfo(current.auditInfo())
        .withRevision(
            current.revision(), current.status(), current.publishedBy(), current.publishedAt())
        .build();
  }

  private List<Long> liveSchemaIds(String table, Long semanticModelId) {
    List<Long> schemaIds = new ArrayList<>();
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                String.format(
                    "SELECT schema_id FROM %s WHERE semantic_model_id = %d AND deleted_at = 0",
                    table, semanticModelId))) {
      while (resultSet.next()) {
        schemaIds.add(resultSet.getLong("schema_id"));
      }
      return schemaIds;
    } catch (SQLException e) {
      throw new RuntimeException("SQL execution failed", e);
    }
  }

  private SchemaPO getObservedSchemaPO() {
    return SessionUtils.getWithoutCommit(
        SchemaMetaMapper.class, mapper -> mapper.selectSchemaMetaById(schemaId));
  }

  private Future<Throwable> startSchemaCascadeDelete(
      SchemaPO observedSchemaPO,
      CountDownLatch schemaDeleteLocked,
      CountDownLatch allowDeleteCommit,
      ExecutorService executor) {
    return executor.submit(
        () -> {
          try {
            // Reproduce the schema-row lock and Semantic Model cleanup portion of
            // SchemaMetaService.deleteSchema(..., true) in one controllable transaction. The
            // public cascade has no test hook between those operations.
            SessionUtils.doMultipleWithCommit(
                () -> {
                  int deleted =
                      SessionUtils.getWithoutCommit(
                          SchemaMetaMapper.class,
                          mapper ->
                              mapper.softDeleteSchemaMetaBySchemaIdAndVersion(
                                  observedSchemaPO.getSchemaId(),
                                  observedSchemaPO.getCurrentVersion()));
                  assertEquals(1, deleted);
                  schemaDeleteLocked.countDown();
                  try {
                    assertTrue(allowDeleteCommit.await(30, TimeUnit.SECONDS));
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                  }
                },
                () ->
                    SessionUtils.doWithoutCommit(
                        SemanticModelMetaMapper.class,
                        mapper ->
                            mapper.softDeleteSemanticModelMetasBySchemaIds(
                                List.of(observedSchemaPO.getSchemaId()))),
                () ->
                    SessionUtils.doWithoutCommit(
                        SemanticModelVersionInfoMapper.class,
                        mapper ->
                            mapper.softDeleteSemanticModelVersionsBySchemaIds(
                                List.of(observedSchemaPO.getSchemaId()))),
                () ->
                    SessionUtils.doWithoutCommit(
                        SemanticModelMetricMapper.class,
                        mapper ->
                            mapper.softDeleteSemanticModelMetricsBySchemaIds(
                                List.of(observedSchemaPO.getSchemaId()))));
            return null;
          } catch (Throwable throwable) {
            return throwable;
          }
        });
  }

  private static void renameObservedModel(
      SemanticModelMetaService service, SemanticModelEntity original, SemanticModelEntity renamed) {
    try {
      service.updateSemanticModel(original.nameIdentifier(), current -> renamed);
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }

  private Map<Integer, VersionState> listSemanticModelVersions(Long semanticModelId) {
    Map<Integer, VersionState> versions = new HashMap<>();
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                String.format(
                    "SELECT version, semantic_model_comment,"
                        + " datasets, deleted_at"
                        + " FROM semantic_model_version_info WHERE semantic_model_id = %d",
                    semanticModelId))) {
      while (resultSet.next()) {
        versions.put(
            resultSet.getInt("version"),
            new VersionState(
                resultSet.getString("semantic_model_comment"),
                resultSet.getString("datasets"),
                resultSet.getLong("deleted_at")));
      }
      return versions;
    } catch (SQLException e) {
      throw new RuntimeException("SQL execution failed", e);
    }
  }

  private long[] semanticModelIdentityVersions(Long semanticModelId) {
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                String.format(
                    "SELECT current_version, last_version FROM semantic_model_meta"
                        + " WHERE semantic_model_id = %d",
                    semanticModelId))) {
      assertTrue(resultSet.next());
      return new long[] {resultSet.getLong("current_version"), resultSet.getLong("last_version")};
    } catch (SQLException e) {
      throw new RuntimeException("SQL execution failed", e);
    }
  }

  private int countSemanticModelIdentities(Long semanticModelId) {
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                String.format(
                    "SELECT count(*) FROM semantic_model_meta WHERE semantic_model_id = %d",
                    semanticModelId))) {
      assertTrue(resultSet.next());
      return resultSet.getInt(1);
    } catch (SQLException e) {
      throw new RuntimeException("SQL execution failed", e);
    }
  }

  private long maxEntityChangeId() {
    return SessionUtils.doWithCommitAndFetchResult(
        EntityChangeLogMapper.class, EntityChangeLogMapper::selectMaxChangeId);
  }

  private void assertEntityChange(
      long lastConsumedId, String semanticModelName, OperateType operateType) {
    List<EntityChangeRecord> changes =
        SessionUtils.doWithCommitAndFetchResult(
            EntityChangeLogMapper.class, mapper -> mapper.selectEntityChanges(lastConsumedId, 100));
    String fullName =
        EntityChangeLogNameIdentifierCodec.encode(
            NameIdentifierUtil.ofSemanticModel(
                metalakeName, catalogName, schemaName, semanticModelName));
    assertTrue(
        changes.stream()
            .anyMatch(
                record ->
                    record.getMetalakeName().equals(metalakeName)
                        && record.getEntityType().equals(Entity.EntityType.SEMANTIC_MODEL.name())
                        && record.getFullName().equals(fullName)
                        && record.getOperateType() == operateType));
  }

  private static class VersionState {
    private final String comment;
    private final String datasets;
    private final long deletedAt;

    private VersionState(String comment, String datasets, long deletedAt) {
      this.comment = comment;
      this.datasets = datasets;
      this.deletedAt = deletedAt;
    }
  }
}
