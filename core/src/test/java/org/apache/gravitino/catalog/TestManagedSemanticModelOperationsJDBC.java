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

import static org.apache.gravitino.semantic.SemanticModelTestUtils.sources;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.cache.CaffeineEntityCache;
import org.apache.gravitino.cache.EntityCache;
import org.apache.gravitino.cache.NoOpsCache;
import org.apache.gravitino.exceptions.IllegalSemanticModelException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelRevisionException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.SemanticModelAlreadyExistsException;
import org.apache.gravitino.meta.SemanticModelEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.semantic.CustomExtension;
import org.apache.gravitino.semantic.Dataset;
import org.apache.gravitino.semantic.DialectExpression;
import org.apache.gravitino.semantic.Dialects;
import org.apache.gravitino.semantic.Expression;
import org.apache.gravitino.semantic.Metric;
import org.apache.gravitino.semantic.Relationship;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelChange;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelRevision;
import org.apache.gravitino.semantic.SemanticModelRevisionSelector;
import org.apache.gravitino.semantic.SemanticModelSource;
import org.apache.gravitino.semantic.SemanticModelSourceUpdate;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.RelationalEntityStore;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.mapper.SemanticModelMetricMapper;
import org.apache.gravitino.storage.relational.mapper.SemanticModelVersionInfoMapper;
import org.apache.gravitino.storage.relational.po.SemanticModelMetricPO;
import org.apache.gravitino.storage.relational.service.SemanticModelMetaService;
import org.apache.gravitino.storage.relational.service.SemanticModelSourceService;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;

/** Verifies managed create and load through a real relational persistence backend. */
public class TestManagedSemanticModelOperationsJDBC extends TestJDBCBackend {

  private final AtomicInteger writeValidationCount = new AtomicInteger();

  private Config previousConfig;
  private NameIdentifier modelIdent;
  private ManagedSemanticModelOperations operations;
  private RelationalEntityStore store;

  @BeforeAll
  public void captureEnvironmentConfig() {
    // BackendTestExtension replaces GravitinoEnv.config before each backend invocation.
    previousConfig = GravitinoEnv.getInstance().config();
  }

  @BeforeEach
  public void prepareManagedOperations() throws IOException, IllegalAccessException {
    writeValidationCount.set(0);
    String metalake = "managed_semantic_model_metalake";
    String catalog = "managed_semantic_model_catalog";
    String schema = "managed_semantic_model_schema";
    createAndInsertMakeLake(metalake);
    createAndInsertCatalog(metalake, catalog);
    createAndInsertSchema(metalake, catalog, schema);

    Namespace namespace = NamespaceUtil.ofSemanticModel(metalake, catalog, schema);
    modelIdent = NameIdentifier.of(namespace, "sales_model");

    Config config = new Config(false) {};
    config.set(Configs.CACHE_ENABLED, false);
    store = new RelationalEntityStore();
    FieldUtils.writeField(store, "backend", backend, true);
    FieldUtils.writeField(store, "cache", new NoOpsCache(config), true);
    operations =
        new ManagedSemanticModelOperations(
            store,
            RandomIdGenerator.INSTANCE,
            (ident, definition) -> {
              SemanticModelValidator.validateDefinition(definition);
              writeValidationCount.incrementAndGet();
            });
  }

  @AfterEach
  public void restoreEnvironmentConfig() throws IllegalAccessException {
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", previousConfig, true);
  }

  @TestTemplate
  public void testCreateThenLoadRoundTrip() throws Exception {
    SemanticModelDefinition definition = definition("orders");

    SemanticModel created =
        operations.createSemanticModel(
            modelIdent,
            "Persisted model",
            definition,
            Map.of("domain", "sales"),
            sources(definition));
    SemanticModel loaded = operations.loadSemanticModel(modelIdent);

    assertNotSame(created, loaded);
    assertEquals(created, loaded);
    assertEquals(definition, loaded.definition());
    assertEquals(1, writeValidationCount.get());
    assertTrue(backend.exists(modelIdent, Entity.EntityType.SEMANTIC_MODEL));
    assertEquals(
        sources(definition).sources(),
        liveAssociations(((SemanticModelEntity) created).id()).stream()
            .map(Association::source)
            .toList());
    assertFalse(((SemanticModelEntity) loaded).sourceUpdate().replacesSources());
  }

  @TestTemplate
  public void testListAlterAndDropRoundTrip() throws Exception {
    SemanticModel created =
        operations.createSemanticModel(
            modelIdent,
            "Original",
            definition("orders"),
            Map.of("domain", "sales"),
            sources(definition("orders")));
    NameIdentifier renamedIdent = NameIdentifier.of(modelIdent.namespace(), "renamed_sales_model");
    SemanticModelDefinition replacement = definition("invoices");

    operations.alterSemanticModel(
        modelIdent,
        SemanticModelSourceUpdate.preserve(),
        SemanticModelChange.rename(renamedIdent.name()));
    SemanticModel altered =
        operations.alterSemanticModel(
            renamedIdent,
            sources(replacement),
            1,
            SemanticModelChange.updateComment("Updated"),
            SemanticModelChange.removeProperty("domain"),
            SemanticModelChange.setProperty("tier", "gold"),
            SemanticModelChange.replaceDefinition(replacement));

    assertEquals(renamedIdent.name(), altered.name());
    assertEquals("Updated", altered.comment());
    assertEquals(replacement, altered.definition());
    assertEquals(Map.of("tier", "gold"), altered.properties());
    assertEquals(created.auditInfo().creator(), altered.auditInfo().creator());
    assertEquals(created.auditInfo().createTime(), altered.auditInfo().createTime());
    assertEquals(created.auditInfo().creator(), altered.auditInfo().lastModifier());
    assertNotNull(altered.auditInfo().lastModifiedTime());
    assertEquals(2, writeValidationCount.get());
    assertArrayEquals(
        new NameIdentifier[] {renamedIdent}, operations.listSemanticModels(modelIdent.namespace()));
    assertFalse(backend.exists(modelIdent, Entity.EntityType.SEMANTIC_MODEL));
    assertTrue(backend.exists(renamedIdent, Entity.EntityType.SEMANTIC_MODEL));
    assertEquals(altered, operations.loadSemanticModel(renamedIdent));
    long modelId = ((SemanticModelEntity) created).id();
    assertEquals(
        sources(replacement).sources(),
        liveAssociations(modelId).stream().map(Association::source).toList());
    assertTrue(operations.dropSemanticModel(renamedIdent));
    assertTrue(liveAssociations(modelId).isEmpty());
    assertFalse(operations.dropSemanticModel(renamedIdent));
  }

  @TestTemplate
  public void testRenameMovesModelToAnotherSchema() throws Exception {
    SemanticModel created =
        operations.createSemanticModel(
            modelIdent,
            "Original",
            definition("orders"),
            Map.of("domain", "sales"),
            sources(definition("orders")));
    long modelId = ((SemanticModelEntity) created).id();
    List<Association> associations = liveAssociations(modelId);
    String targetSchema = "managed_semantic_model_target";
    createAndInsertSchema(
        modelIdent.namespace().level(0), modelIdent.namespace().level(1), targetSchema);
    Namespace targetNamespace =
        Namespace.of(
            modelIdent.namespace().level(0), modelIdent.namespace().level(1), targetSchema);
    NameIdentifier movedIdent = NameIdentifier.of(targetNamespace, "moved_sales_model");

    SemanticModel moved =
        operations.alterSemanticModel(
            modelIdent,
            SemanticModelSourceUpdate.preserve(),
            SemanticModelChange.rename(movedIdent.name(), targetSchema));

    assertEquals(movedIdent.name(), moved.name());
    assertEquals(targetNamespace, ((SemanticModelEntity) moved).namespace());
    assertEquals(created.revision(), moved.revision());
    assertEquals(created.status(), moved.status());
    assertEquals(created.definition(), moved.definition());
    assertEquals(1, writeValidationCount.get());
    assertFalse(backend.exists(modelIdent, Entity.EntityType.SEMANTIC_MODEL));
    assertArrayEquals(new NameIdentifier[0], operations.listSemanticModels(modelIdent.namespace()));
    assertArrayEquals(
        new NameIdentifier[] {movedIdent}, operations.listSemanticModels(targetNamespace));
    assertEquals(moved, operations.loadSemanticModel(movedIdent));
    assertEquals(associations, liveAssociations(modelId));

    // A move back to the original schema restores the original identifier.
    operations.alterSemanticModel(
        movedIdent,
        SemanticModelSourceUpdate.preserve(),
        SemanticModelChange.rename(modelIdent.name(), modelIdent.namespace().level(2)));
    assertEquals(created.definition(), operations.loadSemanticModel(modelIdent).definition());
    assertFalse(backend.exists(movedIdent, Entity.EntityType.SEMANTIC_MODEL));
  }

  @TestTemplate
  public void testRejectedAlterIsAtomicAndRenameConflictIsTyped() throws Exception {
    SemanticModel original =
        operations.createSemanticModel(
            modelIdent,
            "Original",
            definition("orders"),
            Map.of("owner", "sales"),
            sources(definition("orders")));
    List<Association> originalAssociations =
        liveAssociations(((SemanticModelEntity) original).id());
    NameIdentifier existingIdent = NameIdentifier.of(modelIdent.namespace(), "existing_model");
    operations.createSemanticModel(
        existingIdent, null, definition("customers"), Map.of(), sources(definition("customers")));
    SemanticModelDefinition duplicateDatasets =
        SemanticModelDefinition.builder()
            .withDatasets(
                new Dataset[] {
                  definition("duplicate").datasets()[0], definition("duplicate").datasets()[0]
                })
            .build();

    assertThrows(
        IllegalSemanticModelException.class,
        () ->
            operations.alterSemanticModel(
                modelIdent,
                sources(duplicateDatasets),
                1,
                SemanticModelChange.updateComment("Must not persist"),
                SemanticModelChange.setProperty("owner", "changed"),
                SemanticModelChange.replaceDefinition(duplicateDatasets)));
    assertThrows(
        SemanticModelAlreadyExistsException.class,
        () ->
            operations.alterSemanticModel(
                modelIdent,
                SemanticModelSourceUpdate.preserve(),
                SemanticModelChange.rename(existingIdent.name())));

    SemanticModel loaded = operations.loadSemanticModel(modelIdent);
    assertEquals(original, loaded);
    assertEquals(originalAssociations, liveAssociations(((SemanticModelEntity) loaded).id()));
    assertEquals("existing_model", operations.loadSemanticModel(existingIdent).name());
    assertEquals(2, writeValidationCount.get());
  }

  @TestTemplate
  public void testExplicitRebindingAndMetadataPreservationThroughEntityStore() throws Exception {
    TableEntity source = createAndInsertTableEntity(modelIdent.namespace(), "orders");
    SemanticModelDefinition definition =
        SemanticModelDefinition.builder()
            .withDatasets(
                new Dataset[] {
                  Dataset.builder()
                      .withName("orders")
                      .withSource(
                          NameIdentifier.of(
                              modelIdent.namespace().level(1),
                              modelIdent.namespace().level(2),
                              source.name()))
                      .build()
                })
            .build();
    SemanticModelSourceUpdate initial =
        SemanticModelSourceUpdate.replace(
            List.of(new SemanticModelSource("orders", Entity.EntityType.TABLE, source.id())));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            operations.createSemanticModel(
                modelIdent, null, definition, Map.of(), SemanticModelSourceUpdate.preserve()));
    SemanticModelEntity created =
        (SemanticModelEntity)
            operations.createSemanticModel(modelIdent, null, definition, Map.of(), initial);
    List<Association> original = liveAssociations(created.id());
    assertEquals(initial.sources(), original.stream().map(Association::source).toList());

    backend.delete(source.nameIdentifier(), source.type(), false);
    NameIdentifier renamedIdent = NameIdentifier.of(modelIdent.namespace(), "renamed_model");
    operations.alterSemanticModel(
        modelIdent,
        SemanticModelSourceUpdate.preserve(),
        SemanticModelChange.rename(renamedIdent.name()));
    operations.alterSemanticModel(
        renamedIdent,
        SemanticModelSourceUpdate.preserve(),
        SemanticModelChange.updateComment("updated after deletion"),
        SemanticModelChange.setProperty("owner", "analytics"));
    assertEquals(original, liveAssociations(created.id()));
    assertEquals(1, writeValidationCount.get());

    TableEntity recreated = createAndInsertTableEntity(modelIdent.namespace(), "orders");
    SemanticModelSourceUpdate rebound =
        SemanticModelSourceUpdate.replace(
            List.of(new SemanticModelSource("orders", Entity.EntityType.TABLE, recreated.id())));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            operations.alterSemanticModel(
                renamedIdent,
                SemanticModelSourceUpdate.preserve(),
                1,
                SemanticModelChange.replaceDefinition(definition)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            operations.alterSemanticModel(
                renamedIdent, rebound, SemanticModelChange.updateComment("invalid intent")));
    assertEquals(original, liveAssociations(created.id()));

    // Explicit replacement rebinds the source even though the definition is unchanged.
    operations.alterSemanticModel(
        renamedIdent, rebound, 2, SemanticModelChange.replaceDefinition(definition));
    assertEquals(
        rebound.sources(),
        liveAssociations(created.id()).stream().map(Association::source).toList());
    assertEquals(definition, operations.loadSemanticModel(renamedIdent).definition());
    assertEquals(2, writeValidationCount.get());
  }

  /**
   * Verifies that a replacement retains the resolved source ID if the source is recreated before
   * the model write.
   *
   * @throws Exception if persistence fails
   */
  @TestTemplate
  public void testReplacementRetainsResolvedIdAfterSourceRecreation() throws Exception {
    TableEntity source = createAndInsertTableEntity(modelIdent.namespace(), "orders");
    NameIdentifier sourceIdent =
        NameIdentifier.of(
            modelIdent.namespace().level(1), modelIdent.namespace().level(2), source.name());
    SemanticModelDefinition initialDefinition = definition("orders", sourceIdent);
    SemanticModelEntity created =
        (SemanticModelEntity)
            operations.createSemanticModel(
                modelIdent,
                null,
                initialDefinition,
                Map.of(),
                SemanticModelSourceUpdate.replace(
                    List.of(
                        new SemanticModelSource("orders", Entity.EntityType.TABLE, source.id()))));

    SemanticModelDefinition replacementDefinition = definition("recent_orders", sourceIdent);
    SemanticModelSourceUpdate resolvedUpdate =
        SemanticModelSourceUpdate.replace(
            List.of(
                new SemanticModelSource("recent_orders", Entity.EntityType.TABLE, source.id())));

    // Reproduce source recreation after validation has resolved the ID, but before the model write.
    assertTrue(backend.delete(source.nameIdentifier(), source.type(), false));
    TableEntity recreated = createAndInsertTableEntity(modelIdent.namespace(), source.name());
    assertNotEquals(source.id(), recreated.id());

    operations.alterSemanticModel(
        modelIdent,
        resolvedUpdate,
        1,
        SemanticModelChange.replaceDefinition(replacementDefinition));

    assertEquals(replacementDefinition, operations.loadSemanticModel(modelIdent).definition());
    assertEquals(
        resolvedUpdate.sources(),
        liveAssociations(created.id()).stream().map(Association::source).toList());
    assertEquals(2, writeValidationCount.get());
  }

  @TestTemplate
  void testRevisionHistoryAndConditionalAlter() {
    SemanticModelDefinition original = definition("orders");
    SemanticModel created =
        operations.createSemanticModel(
            modelIdent, "Original", original, Map.of(), sources(original));
    assertEquals(1, created.revision());
    assertEquals(SemanticModel.Status.PUBLISHED, created.status());
    assertEquals(created.auditInfo().creator(), created.publishedBy());
    assertEquals(created.auditInfo().createTime(), created.publishedAt());

    SemanticModelDefinition replacement = definition("invoices");
    SemanticModelChange change = SemanticModelChange.replaceDefinition(replacement);
    assertThrows(
        IllegalArgumentException.class,
        () -> operations.alterSemanticModel(modelIdent, sources(replacement), change));
    assertThrows(
        IllegalArgumentException.class,
        () -> operations.alterSemanticModel(modelIdent, sources(replacement), 0, change));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            operations.alterSemanticModel(
                modelIdent,
                sources(replacement),
                created.revision(),
                change,
                SemanticModelChange.rename("invalid")));
    assertArrayEquals(new int[] {1}, revisionNumbers(operations, modelIdent));

    SemanticModel saved =
        operations.alterSemanticModel(modelIdent, sources(replacement), created.revision(), change);
    assertEquals(2, saved.revision());
    assertEquals(saved.auditInfo().lastModifiedTime(), saved.publishedAt());
    assertThrows(
        OptimisticLockException.class,
        () ->
            operations.alterSemanticModel(
                modelIdent, sources(replacement), created.revision(), change));
    assertEquals(saved, operations.loadSemanticModel(modelIdent));
    assertEquals(
        saved,
        operations.loadSemanticModelRevision(modelIdent, SemanticModelRevisionSelector.LATEST));
    assertArrayEquals(new int[] {2, 1}, revisionNumbers(operations, modelIdent));

    NameIdentifier renamed = NameIdentifier.of(modelIdent.namespace(), "renamed");
    assertThrows(
        OptimisticLockException.class,
        () ->
            operations.alterSemanticModel(
                modelIdent,
                SemanticModelSourceUpdate.preserve(),
                1,
                SemanticModelChange.rename(renamed.name())));
    assertEquals(
        2,
        operations
            .alterSemanticModel(
                modelIdent,
                SemanticModelSourceUpdate.preserve(),
                2,
                SemanticModelChange.rename(renamed.name()))
            .revision());
    assertThrows(
        NoSuchSemanticModelException.class, () -> operations.loadSemanticModel(modelIdent));
    SemanticModel r1 =
        operations.loadSemanticModelRevision(renamed, SemanticModelRevisionSelector.numbered(1));
    assertEquals(renamed.name(), r1.name());
    assertEquals(original, r1.definition());
    assertArrayEquals(new int[] {2, 1}, revisionNumbers(operations, renamed));
  }

  @TestTemplate
  void testDraftOnlyModelResolvesIdentityIdWithAndWithoutCache() throws Exception {
    ManagedSemanticModelOperations deferred =
        new ManagedSemanticModelOperations(
            store, RandomIdGenerator.INSTANCE, (ident, definition) -> {}, ident -> false);
    TableEntity source = createAndInsertTableEntity(modelIdent.namespace(), "orders");
    SemanticModelEntity draft =
        (SemanticModelEntity)
            deferred.createSemanticModel(
                modelIdent,
                null,
                definitionWithMetric(source, "order_count"),
                Map.of(),
                associations(source));
    NameIdentifier missingModel = NameIdentifier.of(modelIdent.namespace(), "missing_model");
    NameIdentifier missingSchema =
        NameIdentifier.of(
            modelIdent.namespace().level(0),
            modelIdent.namespace().level(1),
            "missing_schema",
            modelIdent.name());

    Config cacheConfig = new Config(false) {};
    cacheConfig.set(Configs.CACHE_ENABLED, true);
    CaffeineEntityCache caffeine = new CaffeineEntityCache(cacheConfig);
    try {
      for (EntityCache cache : List.of(new NoOpsCache(cacheConfig), caffeine)) {
        FieldUtils.writeField(store, "cache", cache, true);
        // Consumer reads see only the active revision, which a draft-only model does not have.
        assertThrows(
            NoSuchEntityException.class,
            () ->
                store.get(modelIdent, Entity.EntityType.SEMANTIC_MODEL, SemanticModelEntity.class));
        assertEquals(draft.id(), store.getSemanticModelId(modelIdent));
        assertThrows(NoSuchEntityException.class, () -> store.getSemanticModelId(missingModel));
        assertThrows(NoSuchEntityException.class, () -> store.getSemanticModelId(missingSchema));
      }
    } finally {
      caffeine.clear();
    }
  }

  @TestTemplate
  void testRenameAndMoveKeepRevisionsAndPublicationState() throws Exception {
    AtomicInteger policyCalls = new AtomicInteger();
    ManagedSemanticModelOperations deferred =
        new ManagedSemanticModelOperations(
            store,
            RandomIdGenerator.INSTANCE,
            (ident, definition) -> {},
            ident -> {
              policyCalls.incrementAndGet();
              return false;
            });
    TableEntity sourceA = createAndInsertTableEntity(modelIdent.namespace(), "orders");
    TableEntity sourceB = createAndInsertTableEntity(modelIdent.namespace(), "invoices");
    deferred.createSemanticModel(
        modelIdent,
        "Draft one",
        definitionWithMetric(sourceA, "order_count"),
        Map.of(),
        associations(sourceA));
    SemanticModel r1 = deferred.publishSemanticModelRevision(modelIdent, 1, "reviewer");
    // Revision 2 stays a draft above the published revision 1.
    SemanticModel r2 =
        deferred.alterSemanticModel(
            modelIdent,
            associations(sourceB),
            1,
            SemanticModelChange.replaceDefinition(definitionWithMetric(sourceB, "invoice_count")));
    assertEquals(SemanticModel.Status.DRAFT, r2.status());
    policyCalls.set(0);

    String targetSchema = "managed_semantic_model_target";
    createAndInsertSchema(
        modelIdent.namespace().level(0), modelIdent.namespace().level(1), targetSchema);
    Namespace targetNamespace =
        Namespace.of(
            modelIdent.namespace().level(0), modelIdent.namespace().level(1), targetSchema);
    NameIdentifier renamedIdent = NameIdentifier.of(modelIdent.namespace(), "renamed_model");
    NameIdentifier movedIdent = NameIdentifier.of(targetNamespace, "moved_model");

    SemanticModel renamed =
        deferred.alterSemanticModel(
            modelIdent,
            SemanticModelSourceUpdate.preserve(),
            SemanticModelChange.rename(renamedIdent.name()));
    SemanticModel moved =
        deferred.alterSemanticModel(
            renamedIdent,
            SemanticModelSourceUpdate.preserve(),
            SemanticModelChange.rename(movedIdent.name(), targetSchema));

    for (SemanticModel result : List.of(renamed, moved)) {
      assertEquals(r2.revision(), result.revision());
      assertEquals(SemanticModel.Status.DRAFT, result.status());
    }
    // The renames neither save a revision nor consult the publication policy.
    assertEquals(0, policyCalls.get());
    assertArrayEquals(new int[] {2, 1}, revisionNumbers(deferred, movedIdent));
    // The active revision is still the published revision 1; the draft is still the latest.
    SemanticModel active = deferred.loadSemanticModel(movedIdent);
    assertEquals(r1.revision(), active.revision());
    assertEquals(SemanticModel.Status.PUBLISHED, active.status());
    assertEquals(r1.definition(), active.definition());
    SemanticModel latest =
        deferred.loadSemanticModelRevision(movedIdent, SemanticModelRevisionSelector.LATEST);
    assertEquals(r2.revision(), latest.revision());
    assertEquals(r2.definition(), latest.definition());
  }

  @TestTemplate
  void testDeferredPublishingAndRetentionAcrossConsumers() throws Exception {
    ManagedSemanticModelOperations deferred =
        new ManagedSemanticModelOperations(
            store, RandomIdGenerator.INSTANCE, (ident, definition) -> {}, ident -> false);
    TableEntity sourceA = createAndInsertTableEntity(modelIdent.namespace(), "orders");
    TableEntity sourceB = createAndInsertTableEntity(modelIdent.namespace(), "invoices");
    SemanticModelDefinition original = definitionWithMetric(sourceA, "order_count");
    SemanticModelDefinition replacement = definitionWithMetric(sourceB, "invoice_count");

    SemanticModelEntity draft =
        (SemanticModelEntity)
            deferred.createSemanticModel(
                modelIdent, "Draft one", original, Map.of(), associations(sourceA));
    assertEquals(1, draft.revision());
    assertEquals(SemanticModel.Status.DRAFT, draft.status());
    assertNull(draft.publishedAt());
    assertNull(draft.publishedBy());
    assertTrue(deferred.semanticModelExists(modelIdent));
    assertEquals(List.of(modelIdent), store.listSemanticModelIdentifiers(modelIdent.namespace()));
    assertThrows(NoSuchSemanticModelException.class, () -> deferred.loadSemanticModel(modelIdent));
    assertEquals(0, deferred.listSemanticModels(modelIdent.namespace()).length);
    assertEquals(0, deferred.listMetrics(modelIdent.namespace()).length);
    assertEquals(0, deferred.listMetricInfos(modelIdent.namespace()).length);
    assertFalse(hasAssociation(sourceA));
    assertEquals(
        draft,
        deferred.loadSemanticModelRevision(modelIdent, SemanticModelRevisionSelector.LATEST));
    assertThrows(
        SemanticModelAlreadyExistsException.class,
        () ->
            deferred.createSemanticModel(
                modelIdent, null, original, Map.of(), associations(sourceA)));

    SemanticModel r1 = deferred.publishSemanticModelRevision(modelIdent, 1, "reviewer");
    assertEquals("reviewer", r1.publishedBy());
    assertNotNull(r1.publishedAt());
    assertEquals(SemanticModel.Status.PUBLISHED, r1.status());
    assertEquals(draft.auditInfo(), r1.auditInfo());
    assertEquals(r1, deferred.publishSemanticModelRevision(modelIdent, 1, "different_reviewer"));
    assertTrue(hasAssociation(sourceA));

    SemanticModel r2 =
        deferred.alterSemanticModel(
            modelIdent,
            associations(sourceB),
            1,
            SemanticModelChange.replaceDefinition(replacement));
    assertEquals(SemanticModel.Status.DRAFT, r2.status());
    assertArrayEquals(
        new NameIdentifier[] {modelIdent}, deferred.listSemanticModels(modelIdent.namespace()));
    assertEquals(r1, deferred.loadSemanticModel(modelIdent));
    assertEquals("order_count", deferred.listMetrics(modelIdent.namespace())[0].name());
    assertEquals(
        "order_count", deferred.listMetricInfos(modelIdent.namespace())[0].metric().name());
    assertEquals(Set.of("order_count", "invoice_count"), metricIdentities(draft.id()));
    assertTrue(hasAssociation(sourceA));
    assertFalse(hasAssociation(sourceB));
    assertThrows(
        OptimisticLockException.class,
        () -> deferred.publishSemanticModelRevision(modelIdent, 1, "reviewer"));
    assertThrows(
        NoSuchSemanticModelRevisionException.class,
        () -> deferred.publishSemanticModelRevision(modelIdent, 9, "reviewer"));

    deferred.publishSemanticModelRevision(modelIdent, 2, "reviewer");
    assertEquals(2, deferred.loadSemanticModel(modelIdent).revision());
    assertEquals("invoice_count", deferred.listMetrics(modelIdent.namespace())[0].name());
    assertEquals(
        "invoice_count", deferred.listMetricInfos(modelIdent.namespace())[0].metric().name());
    assertEquals(Set.of("invoice_count"), metricIdentities(draft.id()));
    assertFalse(hasAssociation(sourceA));
    assertTrue(hasAssociation(sourceB));

    deferred.alterSemanticModel(
        modelIdent,
        SemanticModelSourceUpdate.preserve(),
        SemanticModelChange.updateComment("Unpublished"));
    operations.alterSemanticModel(
        modelIdent, associations(sourceA), 3, SemanticModelChange.replaceDefinition(original));
    assertTrue(hasAssociation(sourceA));
    assertFalse(hasAssociation(sourceB));

    SemanticModelMetaService.getInstance().deleteSemanticModelVersionsByRetentionCount(1L, 100);
    assertArrayEquals(new int[] {4, 2, 1}, revisionNumbers(deferred, modelIdent));
    assertThrows(
        NoSuchSemanticModelRevisionException.class,
        () ->
            deferred.loadSemanticModelRevision(
                modelIdent, SemanticModelRevisionSelector.numbered(3)));
    assertEquals(3, retainedSourceRangeCount(draft.id()));
    assertFalse(
        SessionUtils.getWithoutCommit(
                SemanticModelVersionInfoMapper.class,
                mapper -> mapper.selectSemanticModelVersionsByRetentionCount(1L))
            .stream()
            .anyMatch(candidate -> candidate.semanticModelId().equals(draft.id())));
  }

  @TestTemplate
  void testRetentionProtectsAnOlderActiveRevisionAndPrunesUnusedRanges() throws Exception {
    ManagedSemanticModelOperations deferred =
        new ManagedSemanticModelOperations(
            store, RandomIdGenerator.INSTANCE, (ident, definition) -> {}, ident -> false);
    TableEntity sourceA = createAndInsertTableEntity(modelIdent.namespace(), "orders");
    TableEntity sourceB = createAndInsertTableEntity(modelIdent.namespace(), "invoices");
    SemanticModelDefinition original = definitionWithMetric(sourceA, "order_count");
    SemanticModelDefinition replacement = definitionWithMetric(sourceB, "invoice_count");
    SemanticModelEntity created =
        (SemanticModelEntity)
            operations.createSemanticModel(
                modelIdent, null, original, Map.of(), associations(sourceA));
    deferred.alterSemanticModel(
        modelIdent, associations(sourceB), 1, SemanticModelChange.replaceDefinition(replacement));
    deferred.alterSemanticModel(
        modelIdent, associations(sourceA), 2, SemanticModelChange.replaceDefinition(original));

    SemanticModelMetaService.getInstance().deleteSemanticModelVersionsByRetentionCount(1L, 100);
    assertArrayEquals(new int[] {3, 1}, revisionNumbers(deferred, modelIdent));
    assertEquals(2, retainedSourceRangeCount(created.id()));
    assertEquals(created, deferred.loadSemanticModel(modelIdent));
    assertTrue(hasAssociation(sourceA));
    assertFalse(hasAssociation(sourceB));
  }

  private static int[] revisionNumbers(
      ManagedSemanticModelOperations managed, NameIdentifier ident) {
    return Arrays.stream(managed.listSemanticModelRevisions(ident))
        .mapToInt(SemanticModelRevision::revision)
        .toArray();
  }

  private static Set<String> metricIdentities(long modelId) {
    return SessionUtils.getWithoutCommit(
            SemanticModelMetricMapper.class,
            mapper -> mapper.selectSemanticModelMetricsByModelIdForUpdate(modelId))
        .stream()
        .map(SemanticModelMetricPO::metricName)
        .collect(Collectors.toSet());
  }

  private static boolean hasAssociation(TableEntity source) {
    return !SemanticModelSourceService.getInstance()
        .listForSource(source.nameIdentifier(), source.type())
        .isEmpty();
  }

  private static SemanticModelSourceUpdate associations(TableEntity source) {
    return SemanticModelSourceUpdate.replace(
        List.of(new SemanticModelSource(source.name(), source.type(), source.id())));
  }

  private SemanticModelDefinition definitionWithMetric(TableEntity source, String metricName) {
    Namespace namespace = modelIdent.namespace();
    Expression expression =
        Expression.builder()
            .withDialects(
                new DialectExpression[] {
                  DialectExpression.builder()
                      .withDialect(Dialects.ANSI_SQL)
                      .withExpression("COUNT(*)")
                      .build()
                })
            .build();
    return SemanticModelDefinition.builder()
        .withDatasets(
            definition(
                    source.name(),
                    NameIdentifier.of(namespace.level(1), namespace.level(2), source.name()))
                .datasets())
        .withMetrics(
            new Metric[] {Metric.builder().withName(metricName).withExpression(expression).build()})
        .build();
  }

  private static int retainedSourceRangeCount(long modelId) throws Exception {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession();
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement(
                    "SELECT COUNT(*) FROM semantic_model_source_rel WHERE semantic_model_id = ? AND deleted_at = 0")) {
      statement.setLong(1, modelId);
      try (ResultSet result = statement.executeQuery()) {
        assertTrue(result.next());
        return result.getInt(1);
      }
    }
  }

  private List<Association> liveAssociations(long modelId) throws Exception {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession();
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement(
                    "SELECT id, dataset_name, source_type, source_id FROM semantic_model_source_rel"
                        + " WHERE semantic_model_id = ? AND deleted_at = 0 AND to_version = 0 ORDER BY id")) {
      statement.setLong(1, modelId);
      try (ResultSet result = statement.executeQuery()) {
        List<Association> rows = new ArrayList<>();
        while (result.next()) {
          rows.add(
              new Association(
                  result.getLong(1),
                  new SemanticModelSource(
                      result.getString(2),
                      Entity.EntityType.valueOf(result.getString(3)),
                      result.getLong(4))));
        }
        return rows;
      }
    }
  }

  @SuppressWarnings("UnusedVariable") // Error Prone does not recognize record component accessors.
  private record Association(long id, SemanticModelSource source) {}

  private static SemanticModelDefinition definition(String datasetName) {
    return definition(
        datasetName, NameIdentifier.of("source_catalog", "source_schema", datasetName));
  }

  private static SemanticModelDefinition definition(String datasetName, NameIdentifier source) {
    Dataset dataset =
        Dataset.builder()
            .withName(datasetName)
            .withSource(source)
            .withPrimaryKey(new String[0])
            .withUniqueKeys(new String[0][])
            .withCustomExtensions(new CustomExtension[0])
            .build();
    return SemanticModelDefinition.builder()
        .withDatasets(new Dataset[] {dataset})
        .withRelationships(new Relationship[0])
        .withMetrics((Metric[]) null)
        .withCustomExtensions(new CustomExtension[0])
        .build();
  }
}
