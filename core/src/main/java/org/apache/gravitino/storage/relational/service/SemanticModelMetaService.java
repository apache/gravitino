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

import static org.apache.gravitino.metrics.source.MetricsSource.GRAVITINO_RELATIONAL_STORE_METRIC_NAME;
import static org.apache.gravitino.semantic.SemanticModelRevisionSelector.ACTIVE;
import static org.apache.gravitino.semantic.SemanticModelRevisionSelector.LATEST;
import static org.apache.gravitino.storage.relational.po.SemanticModelPO.buildSemanticModelPO;
import static org.apache.gravitino.storage.relational.po.SemanticModelPO.fromSemanticModelPO;
import static org.apache.gravitino.storage.relational.po.SemanticModelPO.initializeSemanticModelPO;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.HasIdentifier;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelRevisionException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.meta.NamespacedEntityId;
import org.apache.gravitino.meta.SemanticModelEntity;
import org.apache.gravitino.metrics.Monitored;
import org.apache.gravitino.semantic.Metric;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelRevision;
import org.apache.gravitino.semantic.SemanticModelRevisionSelector;
import org.apache.gravitino.semantic.SemanticModelSource;
import org.apache.gravitino.semantic.SemanticModelSourceBindings;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.relational.EntityChangeLogWriter;
import org.apache.gravitino.storage.relational.mapper.OntologyMapper;
import org.apache.gravitino.storage.relational.mapper.SemanticModelMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SemanticModelMetricMapper;
import org.apache.gravitino.storage.relational.mapper.SemanticModelSourceMapper;
import org.apache.gravitino.storage.relational.mapper.SemanticModelVersionInfoMapper;
import org.apache.gravitino.storage.relational.po.GlossaryTermBindingPO;
import org.apache.gravitino.storage.relational.po.SemanticModelMetricPO;
import org.apache.gravitino.storage.relational.po.SemanticModelPO;
import org.apache.gravitino.storage.relational.po.SemanticModelVersionInfoPO;
import org.apache.gravitino.storage.relational.po.SemanticModelVersionInfoPO.PublicationStatus;
import org.apache.gravitino.storage.relational.po.cache.OperateType;
import org.apache.gravitino.storage.relational.utils.ExceptionUtils;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Provides relational persistence operations for Semantic Model metadata. */
public class SemanticModelMetaService {

  private static final Logger LOG = LoggerFactory.getLogger(SemanticModelMetaService.class);
  private static final int METRIC_INSERT_BATCH_SIZE = 1000;
  private static final int SOURCE_INSERT_BATCH_SIZE = 1000;
  private static final int PUBLICATION_STATE_BATCH_SIZE = 500;
  private static final SemanticModelMetaService INSTANCE = new SemanticModelMetaService();

  private final BasePOStorageOps<SemanticModelPO, SemanticModelMetaMapper> activeOps =
      opsFor(ACTIVE);
  private final BasePOStorageOps<SemanticModelPO, SemanticModelMetaMapper> latestOps =
      opsFor(LATEST);
  private final BasePOStorageOps<SemanticModelPO, SemanticModelMetaMapper> identityOps =
      opsFor(null);

  /** Returns the singleton Semantic Model metadata service. */
  public static SemanticModelMetaService getInstance() {
    return INSTANCE;
  }

  private SemanticModelMetaService() {}

  /**
   * Resolves a Semantic Model stable ID by schema ID and name.
   *
   * @param schemaId The parent schema ID.
   * @param semanticModelName The Semantic Model name.
   * @return The stable Semantic Model ID.
   * @throws NoSuchEntityException If the Semantic Model does not exist.
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getSemanticModelIdBySchemaIdAndName")
  public Long getSemanticModelIdBySchemaIdAndName(long schemaId, String semanticModelName) {
    Long id =
        SessionUtils.getWithoutCommit(
            SemanticModelMetaMapper.class,
            mapper -> mapper.selectSemanticModelIdBySchemaIdAndName(schemaId, semanticModelName));
    if (id == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.SEMANTIC_MODEL.name().toLowerCase(Locale.ROOT),
          semanticModelName);
    }
    return id;
  }

  /**
   * Lists current Semantic Models under a namespace.
   *
   * @param namespace The Semantic Model namespace.
   * @return The current Semantic Model entities.
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listSemanticModelsByNamespace")
  public List<SemanticModelEntity> listSemanticModelsByNamespace(Namespace namespace) {
    NamespaceUtil.checkSemanticModel(namespace);
    return listSemanticModelPOs(namespace, activeOps).stream()
        .filter(po -> po.getActiveVersion() > 0)
        .map(
            po -> {
              requireSnapshot(po, po.getActiveVersion(), "active");
              return fromSemanticModelPO(po, namespace);
            })
        .collect(Collectors.toList());
  }

  /**
   * Loads the current Semantic Model by identifier.
   *
   * @param identifier The Semantic Model identifier.
   * @return The current Semantic Model entity.
   * @throws NoSuchEntityException If the Semantic Model does not exist.
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getSemanticModelByIdentifier")
  public SemanticModelEntity getSemanticModelByIdentifier(NameIdentifier identifier) {
    return getSemanticModelByIdentifier(identifier, ACTIVE);
  }

  /** Loads the selected revision of an existing Semantic Model. */
  public SemanticModelEntity getSemanticModelByIdentifier(
      NameIdentifier identifier, SemanticModelRevisionSelector selector) {
    SemanticModelPO po =
        selectModel(
            identifier,
            selector == ACTIVE ? activeOps : selector == LATEST ? latestOps : opsFor(selector));
    if (selector == ACTIVE) {
      if (po.getActiveVersion() == 0) {
        throw missingModel(identifier);
      }
      requireSnapshot(po, po.getActiveVersion(), "active");
    } else if (selector == LATEST) {
      requireSnapshot(po, po.getCurrentVersion(), "latest");
    } else if (po.getSemanticModelVersionInfoPO() == null) {
      throw missingRevision(identifier, selector.getNumber(), po.getCurrentVersion());
    }
    return fromSemanticModelPO(po, identifier.namespace());
  }

  /**
   * Loads the published revision together with the source associations recorded for it.
   *
   * @param identifier The Semantic Model identifier.
   * @return The published model and its associations.
   * @throws NoSuchEntityException If the model does not exist or has no published revision.
   */
  public SemanticModelSourceBindings getPublishedSemanticModelSourceBindings(
      NameIdentifier identifier) {
    SemanticModelEntity model = getSemanticModelByIdentifier(identifier);
    // Associations are kept per revision, so a concurrent publication cannot change these rows.
    return new SemanticModelSourceBindings(
        model,
        SessionUtils.getWithoutCommit(
            SemanticModelSourceMapper.class,
            mapper -> mapper.listForModel(model.id(), model.revision())));
  }

  /**
   * Resolves a live Semantic Model ID from its identity row, including a model with only drafts.
   *
   * @param identifier The Semantic Model identifier.
   * @return The stable Semantic Model ID.
   * @throws NoSuchEntityException If the Semantic Model or its schema does not exist.
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getSemanticModelIdByIdentifier")
  public long getSemanticModelIdByIdentifier(NameIdentifier identifier) {
    return selectModel(identifier, identityOps).getSemanticModelId();
  }

  /** Checks for a live identity, including a model with only drafts. */
  public boolean semanticModelExists(NameIdentifier identifier) {
    try {
      selectModel(identifier, identityOps);
      return true;
    } catch (NoSuchEntityException e) {
      return false;
    }
  }

  /** Lists model identities under a schema for governance operations. */
  public List<NameIdentifier> listSemanticModelIdentifiers(Namespace namespace) {
    NamespaceUtil.checkSemanticModel(namespace);
    return listSemanticModelPOs(namespace, identityOps).stream()
        .map(po -> NameIdentifier.of(namespace, po.getSemanticModelName()))
        .toList();
  }

  /**
   * Returns whether each existing Semantic Model has a published (active) revision, looked up in
   * batches per schema without loading definition snapshots. Models that do not exist are omitted
   * from the returned map.
   *
   * @param identifiers the Semantic Model identifiers to check
   * @return map from existing model identifier to {@code true} if {@code active_version > 0}, or
   *     {@code false} if {@code active_version == 0}
   */
  public Map<NameIdentifier, Boolean> getSemanticModelPublishedStates(
      Collection<NameIdentifier> identifiers) {
    Map<NameIdentifier, Boolean> results = new LinkedHashMap<>();
    if (identifiers.isEmpty()) {
      return results;
    }
    Map<Namespace, List<NameIdentifier>> byNamespace = new LinkedHashMap<>();
    for (NameIdentifier identifier : identifiers) {
      NameIdentifierUtil.checkSemanticModel(identifier);
      byNamespace
          .computeIfAbsent(identifier.namespace(), ignored -> new ArrayList<>())
          .add(identifier);
    }
    String separator = HierarchicalSchemaUtil.schemaSeparator();
    for (Map.Entry<Namespace, List<NameIdentifier>> entry : byNamespace.entrySet()) {
      Namespace namespace = entry.getKey();
      String metalakeName = namespace.level(0);
      String catalogName = namespace.level(1);
      String physicalSchemaName =
          HierarchicalSchemaUtil.logicalToPhysical(namespace.level(2), separator);
      Map<String, List<NameIdentifier>> byName =
          entry.getValue().stream().collect(Collectors.groupingBy(NameIdentifier::name));
      List<String> names = new ArrayList<>(byName.keySet());
      for (List<String> batch : Lists.partition(names, PUBLICATION_STATE_BATCH_SIZE)) {
        List<SemanticModelPO> rows =
            SessionUtils.getWithoutCommit(
                SemanticModelMetaMapper.class,
                mapper ->
                    mapper.listActiveVersionsByFullQualifiedNames(
                        metalakeName, catalogName, physicalSchemaName, batch));
        for (SemanticModelPO row : rows) {
          boolean published = row.getActiveVersion() > 0;
          List<NameIdentifier> matched = byName.get(row.getSemanticModelName());
          if (matched != null) {
            for (NameIdentifier identifier : matched) {
              results.put(identifier, published);
            }
          }
        }
      }
    }
    return results;
  }

  /** Lists retained revision metadata newest first. */
  public SemanticModelRevision[] listSemanticModelRevisions(NameIdentifier identifier) {
    long modelId = selectModel(identifier, identityOps).getSemanticModelId();
    return SessionUtils.getWithoutCommit(
            SemanticModelVersionInfoMapper.class, mapper -> mapper.listRevisionInfo(modelId))
        .stream()
        .map(SemanticModelVersionInfoPO::revisionInfo)
        .toArray(SemanticModelRevision[]::new);
  }

  /**
   * Inserts or overwrites a Semantic Model, its snapshot, metric identities, and supplied source
   * associations atomically.
   *
   * @param semanticModelEntity The Semantic Model entity.
   * @param overwrite Whether to overwrite rows for the same stable ID or natural key.
   * @throws IOException If relational persistence fails.
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "insertSemanticModel")
  public void insertSemanticModel(SemanticModelEntity semanticModelEntity, boolean overwrite)
      throws IOException {
    NameIdentifierUtil.checkSemanticModel(semanticModelEntity.nameIdentifier());
    try {
      SemanticModelPO po =
          initializeSemanticModelPO(semanticModelEntity, SemanticModelPO.builder());
      AtomicReference<SemanticModelPO> persistedPO = new AtomicReference<>(po);
      AtomicReference<MetricChanges> changes = new AtomicReference<>();
      SchemaMetaService.getInstance()
          .doWithSchemaWriteLock(
              semanticModelEntity.nameIdentifier(),
              po.getSchemaId(),
              po.getCatalogId(),
              po.getMetalakeId(),
              () ->
                  SessionUtils.doWithoutCommit(
                      SemanticModelMetaMapper.class,
                      mapper -> {
                        SemanticModelPO storedPO =
                            overwrite
                                ? mapper.selectSemanticModelMetaBySchemaIdAndNameForUpdate(
                                    po.getSchemaId(), po.getSemanticModelName())
                                : null;
                        if (storedPO == null) {
                          // Keep missing-row imports strict. A losing concurrent insert must not
                          // overwrite a persisted identity with a different ID.
                          mapper.insertSemanticModelMeta(po);
                          return;
                        }

                        SemanticModelPO replacementPO = semanticModelForOverwrite(po, storedPO);
                        Integer updated = mapper.updateSemanticModelMeta(replacementPO, storedPO);
                        if (updated == null || updated != 1) {
                          throw semanticModelWriteFailure(
                              semanticModelEntity.nameIdentifier(), storedPO);
                        }
                        persistedPO.set(replacementPO);
                      }),
              () ->
                  changes.set(
                      reconcileForSave(persistedPO.get(), semanticModelEntity.definition())),
              () -> replaceSources(persistedPO.get(), semanticModelEntity),
              () ->
                  SessionUtils.doWithoutCommit(
                      SemanticModelVersionInfoMapper.class,
                      mapper ->
                          mapper.insertSemanticModelVersionInfo(
                              persistedPO.get().getSemanticModelVersionInfoPO())),
              () ->
                  finishMetricBindings(
                      persistedPO.get(),
                      semanticModelEntity,
                      changes.get(),
                      "OVERWRITE_SEMANTIC_MODEL"));
    } catch (RuntimeException re) {
      ExceptionUtils.checkSQLException(
          re, Entity.EntityType.SEMANTIC_MODEL, semanticModelEntity.nameIdentifier().toString());
      throw re;
    }
  }

  /**
   * Atomically creates a complete new snapshot and advances the current version pointer.
   *
   * @param identifier The current Semantic Model identifier.
   * @param updater The entity updater.
   * @param <E> The internal entity type accepted by the updater.
   * @return The updated Semantic Model entity.
   * @throws IOException If persistence fails.
   * @throws NoSuchEntityException If the Semantic Model is deleted or renamed during the update.
   * @throws OptimisticLockException If the internal transaction loses a concurrent update race.
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "updateSemanticModel")
  public <E extends Entity & HasIdentifier> SemanticModelEntity updateSemanticModel(
      NameIdentifier identifier, Function<E, E> updater) throws IOException {
    return updateSemanticModel(identifier, null, false, updater);
  }

  /**
   * Applies a snapshot update or an identity-only rename with an optional revision precondition.
   */
  public <E extends Entity & HasIdentifier> SemanticModelEntity updateSemanticModel(
      NameIdentifier identifier,
      @Nullable Integer expectedRevision,
      boolean rename,
      Function<E, E> updater)
      throws IOException {
    SemanticModelPO observed = getSemanticModelPOByIdentifier(identifier);
    checkExpectedRevision(identifier, observed, expectedRevision);
    SemanticModelEntity oldEntity = fromSemanticModelPO(observed, identifier.namespace());
    SemanticModelEntity newEntity = (SemanticModelEntity) updater.apply((E) oldEntity);
    Preconditions.checkArgument(
        oldEntity.id().equals(newEntity.id()), "Semantic Model ID cannot change");
    boolean moved = !oldEntity.namespace().equals(newEntity.namespace());
    Preconditions.checkArgument(
        !moved || rename,
        "Semantic Model namespace cannot change from %s to %s",
        oldEntity.namespace(),
        newEntity.namespace());
    Preconditions.checkArgument(
        !moved || isSameCatalog(oldEntity.namespace(), newEntity.namespace()),
        "Semantic Model cannot move from %s to %s across catalogs",
        oldEntity.namespace(),
        newEntity.namespace());
    Long targetSchemaId =
        moved
            ? EntityIdService.getEntityId(
                NameIdentifier.of(newEntity.namespace().levels()), Entity.EntityType.SCHEMA)
            : observed.getSchemaId();

    try {
      return SessionUtils.doWithCommitAndFetchResult(
          SemanticModelMetaMapper.class,
          mapper -> {
            if (moved) {
              lockParentsForMove(identifier, newEntity.nameIdentifier(), observed, targetSchemaId);
            } else {
              lockParent(identifier, observed);
            }
            if (rename || moved || !oldEntity.name().equals(newEntity.name())) {
              Preconditions.checkArgument(
                  Objects.equals(oldEntity.comment(), newEntity.comment())
                      && oldEntity.properties().equals(newEntity.properties())
                      && oldEntity.definition().equals(newEntity.definition())
                      && !newEntity.sourceUpdate().replacesSources(),
                  "Rename must be the only Semantic Model change");
              return rename(
                  mapper, identifier, observed, newEntity, targetSchemaId, expectedRevision);
            }
            SemanticModelPO next = updateSemanticModelPO(observed, newEntity);
            if (mapper.updateSemanticModelMeta(next, observed) != 1) {
              throw semanticModelWriteFailure(identifier, observed);
            }
            var changes = reconcileForSave(next, newEntity.definition());
            replaceSources(next, newEntity);
            SessionUtils.doWithoutCommit(
                SemanticModelVersionInfoMapper.class,
                versions ->
                    versions.insertSemanticModelVersionInfo(next.getSemanticModelVersionInfoPO()));
            finishMetricBindings(next, newEntity, changes, "ALTER_SEMANTIC_MODEL");
            return fromSemanticModelPO(next, identifier.namespace());
          });
    } catch (RuntimeException e) {
      ExceptionUtils.checkSQLException(
          e, Entity.EntityType.SEMANTIC_MODEL, newEntity.nameIdentifier().toString());
      throw e;
    }
  }

  /** Publishes the requested revision if it is still latest, returning the published snapshot. */
  public SemanticModelEntity publishRevision(
      NameIdentifier identifier, int revision, String principal) {
    Preconditions.checkArgument(
        principal != null && !principal.isBlank(), "Publisher must not be blank");
    return publishObservedRevision(
        identifier, selectModel(identifier, identityOps), revision, principal);
  }

  /**
   * Publishes a revision of the observed Semantic Model.
   *
   * <p>Package-private access lets concurrency tests submit an observed identity through the same
   * name and schema guard as public publication.
   */
  SemanticModelEntity publishObservedRevision(
      NameIdentifier identifier, SemanticModelPO observed, int revision, String principal) {
    SemanticModelRevisionSelector selector = SemanticModelRevisionSelector.numbered(revision);
    return SessionUtils.doWithCommitAndFetchResult(
        SemanticModelMetaMapper.class,
        mapper -> {
          lockParent(identifier, observed);
          SemanticModelPO current =
              mapper.selectSemanticModelMetaByIdForUpdate(observed.getSemanticModelId());
          // The path was resolved before the row lock, so a rename or move in between leaves it
          // stale.
          if (current == null
              || !Objects.equals(current.getSchemaId(), observed.getSchemaId())
              || !Objects.equals(current.getSemanticModelName(), observed.getSemanticModelName())) {
            throw missingModel(identifier);
          }
          SemanticModelPO selected =
              mapper.selectSemanticModelMetaById(current.getSemanticModelId(), selector);
          SemanticModelVersionInfoPO snapshot = selected.getSemanticModelVersionInfoPO();
          if (snapshot == null) {
            throw missingRevision(identifier, revision, current.getCurrentVersion());
          }
          checkExpectedRevision(identifier, current, revision);
          if (snapshot.publicationStatus() != PublicationStatus.DRAFT) {
            return fromSemanticModelPO(selected, identifier.namespace());
          }

          long publishedAt = System.currentTimeMillis();
          int published =
              SessionUtils.getWithoutCommit(
                  SemanticModelVersionInfoMapper.class,
                  versions ->
                      versions.publishRevision(
                          current.getSemanticModelId(), revision, principal, publishedAt));
          Preconditions.checkState(
              published == 1,
              "Failed to record publication of Semantic Model %s revision %s",
              identifier,
              revision);
          if (mapper.activateRevision(current.getSemanticModelId(), revision) != 1) {
            throw ExceptionUtils.concurrentModification(
                Entity.EntityType.SEMANTIC_MODEL, identifier);
          }
          SemanticModelPO activated =
              mapper.selectSemanticModelMetaById(current.getSemanticModelId(), selector);
          SemanticModelEntity result = fromSemanticModelPO(activated, identifier.namespace());
          var changes = reconcileForSave(activated, result.definition());
          finishMetricBindings(activated, result, changes, "PUBLISH_SEMANTIC_MODEL");
          return result;
        });
  }

  /**
   * Soft-deletes a Semantic Model, its metric identities, source associations, and version
   * snapshots.
   *
   * @param identifier The Semantic Model identifier.
   * @return {@code true} when an active identity was deleted.
   * @throws NoSuchEntityException If the Semantic Model is already deleted or renamed.
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteSemanticModel")
  public boolean deleteSemanticModel(NameIdentifier identifier) {
    SemanticModelPO semanticModelPO = selectModel(identifier, identityOps);
    deleteObservedSemanticModel(identifier, semanticModelPO);
    return true;
  }

  /**
   * Permanently deletes retired source associations, metric identities, and deleted models and
   * snapshots older than a timeline.
   *
   * @param legacyTimeline The exclusive deletion timeline in epoch milliseconds.
   * @param limit The maximum rows to delete from each table.
   * @return The total number of deleted rows.
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteSemanticModelMetasByLegacyTimeline")
  public int deleteSemanticModelMetasByLegacyTimeline(Long legacyTimeline, int limit) {
    int sourceDeletedCount =
        SessionUtils.doWithCommitAndFetchResult(
            SemanticModelSourceMapper.class,
            mapper -> mapper.deleteByLegacyTimeline(legacyTimeline, limit));
    int metricDeletedCount =
        SessionUtils.doWithCommitAndFetchResult(
            SemanticModelMetricMapper.class,
            mapper -> mapper.deleteSemanticModelMetricsByLegacyTimeline(legacyTimeline, limit));
    int versionDeletedCount =
        SessionUtils.doWithCommitAndFetchResult(
            SemanticModelVersionInfoMapper.class,
            mapper -> mapper.deleteSemanticModelVersionsByLegacyTimeline(legacyTimeline, limit));
    int metaDeletedCount =
        SessionUtils.doWithCommitAndFetchResult(
            SemanticModelMetaMapper.class,
            mapper -> mapper.deleteSemanticModelMetasByLegacyTimeline(legacyTimeline, limit));
    return sourceDeletedCount + metricDeletedCount + versionDeletedCount + metaDeletedCount;
  }

  /**
   * Soft-deletes old Semantic Model snapshots beyond the configured retention count.
   *
   * @param versionRetentionCount The number of latest versions to retain per Semantic Model.
   * @param limit The maximum versions to delete for each Semantic Model.
   * @return The number of snapshots soft-deleted.
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteSemanticModelVersionsByRetentionCount")
  public int deleteSemanticModelVersionsByRetentionCount(Long versionRetentionCount, int limit) {
    List<SemanticModelVersionInfoPO> currentVersions =
        SessionUtils.getWithoutCommit(
            SemanticModelVersionInfoMapper.class,
            mapper -> mapper.selectSemanticModelVersionsByRetentionCount(versionRetentionCount));

    int totalDeletedCount = 0;
    for (SemanticModelVersionInfoPO candidate : currentVersions) {
      int deletedCount =
          SessionUtils.doWithCommitAndFetchResult(
              SemanticModelMetaMapper.class,
              mapper -> {
                SemanticModelPO model =
                    mapper.selectSemanticModelMetaByIdForUpdate(candidate.semanticModelId());
                if (model == null) {
                  return 0;
                }
                long cutoff = model.getCurrentVersion() - versionRetentionCount;
                int count =
                    SessionUtils.getWithoutCommit(
                        SemanticModelVersionInfoMapper.class,
                        snapshots ->
                            snapshots.softDeleteSemanticModelVersionsByRetentionLine(
                                model.getSemanticModelId(),
                                cutoff,
                                model.getActiveVersion(),
                                limit));
                SessionUtils.doWithoutCommit(
                    SemanticModelSourceMapper.class,
                    sources -> sources.softDeleteUnreferencedRanges(model.getSemanticModelId()));
                return count;
              });
      totalDeletedCount += deletedCount;
      LOG.debug(
          "Soft-deleted {} revisions for Semantic Model {}",
          deletedCount,
          candidate.semanticModelId());
    }
    return totalDeletedCount;
  }

  /** Returns the persistent-object operations used by this service. */
  public BasePOStorageOps<SemanticModelPO, SemanticModelMetaMapper> ops() {
    return activeOps;
  }

  /**
   * Deletes the observed Semantic Model and its snapshots in one transaction.
   *
   * <p>Package-private access lets concurrency tests submit an observed identity through the same
   * name guard as public deletion.
   */
  void deleteObservedSemanticModel(
      NameIdentifier identifier, SemanticModelPO observedSemanticModelPO) {
    Long semanticModelId = observedSemanticModelPO.getSemanticModelId();
    String metalakeName = identifier.namespace().level(0);
    NameIdentifier semanticModelIdent =
        NameIdentifierUtil.ofSemanticModel(
            metalakeName,
            identifier.namespace().level(1),
            identifier.namespace().level(2),
            observedSemanticModelPO.getSemanticModelName());
    // Orphaned owner, tag, and securable-object relations are cleaned up by
    // OrphanedMetadataObjectRelationService during garbage collection.
    AtomicReference<List<GlossaryTermBindingPO>> modelBindings = new AtomicReference<>(List.of());
    SessionUtils.doMultipleWithCommit(
        () ->
            OccWriteSupport.deleteWithVersion(
                () ->
                    SessionUtils.getWithoutCommit(
                        SemanticModelMetaMapper.class,
                        mapper ->
                            mapper.softDeleteSemanticModelMetasBySemanticModelId(
                                semanticModelId,
                                observedSemanticModelPO.getSemanticModelName(),
                                observedSemanticModelPO.getSchemaId())),
                () -> semanticModelWriteFailure(identifier, observedSemanticModelPO)),
        () ->
            SessionUtils.doWithoutCommit(
                SemanticModelVersionInfoMapper.class,
                mapper -> mapper.softDeleteSemanticModelVersionsBySemanticModelId(semanticModelId)),
        () ->
            // Collect live metric bindings before soft-deleting metric rows without locking
            // glossary_term_meta yet; term locks are acquired last to preserve endpoint -> term
            // lock order.
            modelBindings.set(
                GlossaryTermBindingService.getInstance()
                    .collectSemanticModelBindings(
                        observedSemanticModelPO.getMetalakeId(),
                        semanticModelId,
                        "DROP_SEMANTIC_MODEL")),
        () ->
            SessionUtils.doWithoutCommit(
                SemanticModelMetricMapper.class,
                mapper -> mapper.softDeleteSemanticModelMetricsBySemanticModelId(semanticModelId)),
        () ->
            SessionUtils.doWithoutCommit(
                SemanticModelSourceMapper.class,
                mapper -> mapper.softDeleteByModelId(semanticModelId)),
        () -> OntologyMetaService.getInstance().cascadeModel(semanticModelId),
        () -> {
          List<GlossaryTermBindingPO> live = modelBindings.get();
          if (!live.isEmpty()) {
            GlossaryTermBindingService bindingService = GlossaryTermBindingService.getInstance();
            bindingService.retireCollectedBindings(
                observedSemanticModelPO.getMetalakeId(),
                live,
                bindingService.semanticModelBindingMetadata(
                    semanticModelId, observedSemanticModelPO.getSemanticModelName(), live),
                "DROP_SEMANTIC_MODEL");
          }
        },
        () ->
            EntityChangeLogWriter.append(
                semanticModelIdent, Entity.EntityType.SEMANTIC_MODEL, OperateType.DROP));
  }

  private void replaceSources(SemanticModelPO po, SemanticModelEntity entity) {
    if (!entity.sourceUpdate().replacesSources()) {
      return;
    }
    entity.sourceUpdate().validate(entity.definition());
    SessionUtils.doWithoutCommit(
        SemanticModelSourceMapper.class,
        mapper -> {
          mapper.closeSourceRanges(po.getSemanticModelId(), po.getCurrentVersion());
          List<SemanticModelSource> sources = entity.sourceUpdate().sources();
          for (int start = 0; start < sources.size(); start += SOURCE_INSERT_BATCH_SIZE) {
            mapper.insertSources(
                po.getMetalakeId(),
                po.getSemanticModelId(),
                po.getCurrentVersion(),
                sources.subList(start, Math.min(start + SOURCE_INSERT_BATCH_SIZE, sources.size())));
          }
        });
  }

  @SuppressWarnings("UnusedVariable") // Error Prone treats private record components as unused.
  private record MetricChanges(Map<Long, String> retired, Map<Long, String[]> selections) {}

  private static MetricChanges reconcileForSave(
      SemanticModelPO model, SemanticModelDefinition definition) {
    Set<String> names = new LinkedHashSet<>();
    Map<String, String[]> selections = new LinkedHashMap<>();
    Metric[] metrics = definition.metrics();
    if (metrics != null) {
      for (Metric metric : metrics) {
        Preconditions.checkArgument(
            names.add(metric.name()), "Duplicate metric name: %s", metric.name());
        String[] terms = metric.glossaryTerms();
        if (terms != null) {
          selections.put(metric.name(), terms);
        }
      }
    }
    if (model.getActiveVersion() == 0) {
      SemanticModelPO active =
          SessionUtils.getWithoutCommit(
              SemanticModelMetaMapper.class,
              mapper -> mapper.selectSemanticModelMetaById(model.getSemanticModelId(), ACTIVE));
      if (active.getActiveVersion() > 0) {
        requireSnapshot(active, active.getActiveVersion(), "active");
        String activeMetrics = active.getSemanticModelVersionInfoPO().metrics();
        if (activeMetrics != null) {
          names.addAll(SemanticModelMetricService.decodeMetricNames(activeMetrics));
        }
      }
    }
    return reconcileMetricIdentities(model, names, selections);
  }

  // Run after identity reconciliation and source writes, while the model is still locked.
  private static void finishMetricBindings(
      SemanticModelPO model, SemanticModelEntity entity, MetricChanges changes, String operation) {
    Map<Long, String> retired = changes.retired();
    if (!changes.selections().isEmpty()) {
      NamespacedEntityId ids =
          new NamespacedEntityId(
              model.getSemanticModelId(),
              model.getMetalakeId(),
              model.getCatalogId(),
              model.getSchemaId());
      GravitinoEnv.getInstance()
          .glossaryManager()
          .reconcileMetricTerms(
              entity.nameIdentifier(),
              ids,
              changes.selections(),
              retired.keySet(),
              model.getActiveVersion() > 0);
    }
    if (!retired.isEmpty()) {
      GlossaryTermBindingService.getInstance()
          .cleanupMetricBindings(
              model.getMetalakeId(),
              model.getSemanticModelId(),
              model.getSemanticModelName(),
              retired,
              operation);
    }
  }

  private static MetricChanges reconcileMetricIdentities(
      SemanticModelPO model, Set<String> names, Map<String, String[]> selections) {
    Map<Long, String[]> selectedIds = new LinkedHashMap<>();
    // The caller has already inserted or version-checked the model in this transaction. A locking
    // read also observes the latest identities on backends using repeatable-read isolation.
    Map<Long, String> retiredMetrics = new LinkedHashMap<>();
    SessionUtils.doWithoutCommit(
        SemanticModelMetricMapper.class,
        mapper -> {
          Map<String, SemanticModelMetricPO> live =
              mapper
                  .selectSemanticModelMetricsByModelIdForUpdate(model.getSemanticModelId())
                  .stream()
                  .collect(
                      Collectors.toMap(SemanticModelMetricPO::metricName, Function.identity()));
          List<String> addedNames = new ArrayList<>();
          for (String name : names) {
            SemanticModelMetricPO existing = live.remove(name);
            if (existing == null) {
              addedNames.add(name);
            } else if (selections.containsKey(name)) {
              selectedIds.put(existing.metricId(), selections.get(name));
            }
          }
          if (!addedNames.isEmpty()) {
            IdGenerator generator = GravitinoEnv.getInstance().idGenerator();
            Preconditions.checkState(
                generator != null, "Metric identity ID generator is not initialized");
            List<SemanticModelMetricPO> addedMetrics = new ArrayList<>(addedNames.size());
            for (String name : addedNames) {
              long metricId = generator.nextId();
              // A fresh identity has no live bindings to clear. Creation assigns ownership
              // after persistence, so an empty selection must not require existing model access.
              String[] terms = selections.get(name);
              if (terms != null && terms.length > 0) {
                selectedIds.put(metricId, terms);
              }
              addedMetrics.add(
                  SemanticModelMetricPO.builder()
                      .withMetricId(metricId)
                      .withMetalakeId(model.getMetalakeId())
                      .withCatalogId(model.getCatalogId())
                      .withSchemaId(model.getSchemaId())
                      .withSemanticModelId(model.getSemanticModelId())
                      .withMetricName(name)
                      .withDeletedAt(0L)
                      .build());
            }
            Lists.partition(addedMetrics, METRIC_INSERT_BATCH_SIZE)
                .forEach(mapper::insertSemanticModelMetrics);
          }
          if (!live.isEmpty()) {
            for (SemanticModelMetricPO retired : live.values()) {
              retiredMetrics.put(retired.metricId(), retired.metricName());
            }
            mapper.softDeleteSemanticModelMetricsByIds(
                model.getSemanticModelId(), new ArrayList<>(retiredMetrics.keySet()));
          }
        });
    return new MetricChanges(retiredMetrics, selectedIds);
  }

  private SemanticModelPO updateSemanticModelPO(
      SemanticModelPO oldSemanticModelPO, SemanticModelEntity newEntity) {
    int previousVersion =
        Math.max(oldSemanticModelPO.getCurrentVersion(), oldSemanticModelPO.getLastVersion());
    Preconditions.checkState(
        previousVersion < Integer.MAX_VALUE,
        "Semantic Model %s has exhausted the version range",
        oldSemanticModelPO.getSemanticModelId());
    int newVersion = previousVersion + 1;
    SemanticModelPO.SemanticModelPOBuilder builder =
        SemanticModelPO.builder()
            .withMetalakeId(oldSemanticModelPO.getMetalakeId())
            .withCatalogId(oldSemanticModelPO.getCatalogId())
            .withSchemaId(oldSemanticModelPO.getSchemaId())
            .withCurrentVersion(newVersion)
            .withLastVersion(newVersion);
    return buildSemanticModelPO(newEntity, builder, newVersion);
  }

  private static SemanticModelPO semanticModelForOverwrite(
      SemanticModelPO source, SemanticModelPO persistedPO) {
    int previousVersion = Math.max(persistedPO.getCurrentVersion(), persistedPO.getLastVersion());
    Preconditions.checkState(
        previousVersion < Integer.MAX_VALUE,
        "Semantic Model %s has exhausted the version range",
        persistedPO.getSemanticModelId());
    int nextVersion = previousVersion + 1;
    return SemanticModelPO.builder()
        .withSemanticModelId(persistedPO.getSemanticModelId())
        .withSemanticModelName(source.getSemanticModelName())
        .withMetalakeId(persistedPO.getMetalakeId())
        .withCatalogId(persistedPO.getCatalogId())
        .withSchemaId(persistedPO.getSchemaId())
        .withAuditInfo(source.getAuditInfo())
        .withCurrentVersion(nextVersion)
        .withActiveVersion(source.getActiveVersion() == 0 ? 0 : nextVersion)
        .withLastVersion(nextVersion)
        .withDeletedAt(source.getDeletedAt())
        .withSemanticModelVersionInfoPO(
            versionInfoForOverwrite(
                source.getSemanticModelVersionInfoPO(), persistedPO, nextVersion))
        .build();
  }

  private static SemanticModelVersionInfoPO versionInfoForOverwrite(
      SemanticModelVersionInfoPO source, SemanticModelPO persistedPO, int nextVersion) {
    return source.toBuilder()
        .withMetalakeId(persistedPO.getMetalakeId())
        .withCatalogId(persistedPO.getCatalogId())
        .withSchemaId(persistedPO.getSchemaId())
        .withSemanticModelId(persistedPO.getSemanticModelId())
        .withVersion(nextVersion)
        .build();
  }

  SemanticModelPO getSemanticModelPOByIdentifier(NameIdentifier identifier) {
    SemanticModelPO po = selectModel(identifier, latestOps);
    requireSnapshot(po, po.getCurrentVersion(), "latest");
    return po;
  }

  private SemanticModelEntity rename(
      SemanticModelMetaMapper mapper,
      NameIdentifier identifier,
      SemanticModelPO observed,
      SemanticModelEntity renamed,
      Long targetSchemaId,
      @Nullable Integer expectedRevision) {
    String audit;
    try {
      audit = JsonUtils.anyFieldMapper().writeValueAsString(renamed.auditInfo());
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize Semantic Model identity audit", e);
    }
    boolean moved = !observed.getSchemaId().equals(targetSchemaId);
    if (mapper.renameSemanticModel(
            observed, renamed.name(), moved ? targetSchemaId : null, audit, expectedRevision)
        != 1) {
      throw semanticModelWriteFailure(identifier, observed);
    }
    if (moved) {
      moveDependentsToSchema(observed.getSemanticModelId(), targetSchemaId);
    }
    if (moved || !observed.getSemanticModelName().equals(renamed.name())) {
      EntityChangeLogWriter.append(identifier, Entity.EntityType.SEMANTIC_MODEL, OperateType.ALTER);
    }
    SemanticModelPO latest =
        mapper.selectSemanticModelMetaById(observed.getSemanticModelId(), LATEST);
    requireSnapshot(latest, latest.getCurrentVersion(), "latest");
    return fromSemanticModelPO(latest, renamed.namespace());
  }

  /**
   * Re-parents rows that denormalize the model's schema ID, so schema cascades and schema-scoped
   * reads follow the moved model. Retired rows keep their old schema ID; only garbage collection
   * reads them, and it does so by deletion time.
   */
  private static void moveDependentsToSchema(long modelId, long targetSchemaId) {
    SessionUtils.doWithoutCommit(
        SemanticModelVersionInfoMapper.class,
        versions -> versions.moveSemanticModelVersionsToSchema(modelId, targetSchemaId));
    SessionUtils.doWithoutCommit(
        SemanticModelMetricMapper.class,
        metrics -> metrics.moveSemanticModelMetricsToSchema(modelId, targetSchemaId));
    SessionUtils.doWithoutCommit(
        OntologyMapper.class,
        mappings -> {
          mappings.moveMappingVersionsToSchema(modelId, targetSchemaId);
          mappings.moveMappingsToSchema(modelId, targetSchemaId);
        });
  }

  private static boolean isSameCatalog(Namespace source, Namespace target) {
    return source.level(0).equals(target.level(0)) && source.level(1).equals(target.level(1));
  }

  private static void checkExpectedRevision(
      NameIdentifier identifier, SemanticModelPO model, @Nullable Integer expectedRevision) {
    if (expectedRevision != null && !expectedRevision.equals(model.getCurrentVersion())) {
      throw new OptimisticLockException(
          "Semantic Model %s is at revision %s, expected %s",
          identifier, model.getCurrentVersion(), expectedRevision);
    }
  }

  private static void lockParent(NameIdentifier identifier, SemanticModelPO observed) {
    SchemaMetaService.getInstance()
        .lockSchemaForEntityWrite(
            identifier, observed.getSchemaId(), observed.getCatalogId(), observed.getMetalakeId());
  }

  /**
   * Locks both schemas of a cross-schema move. The shared catalog lock comes first so a cascade
   * schema delete, which locks the catalog exclusively before its schemas, cannot deadlock with the
   * move.
   */
  private static void lockParentsForMove(
      NameIdentifier source, NameIdentifier target, SemanticModelPO observed, Long targetSchemaId) {
    SchemaMetaService schemas = SchemaMetaService.getInstance();
    schemas.lockCatalogForEntityWrite(source, observed.getCatalogId(), observed.getMetalakeId());
    lockParent(source, observed);
    schemas.lockSchemaForEntityWrite(
        target, targetSchemaId, observed.getCatalogId(), observed.getMetalakeId());
  }

  private static void requireSnapshot(SemanticModelPO po, int revision, String pointer) {
    Preconditions.checkState(
        po.getSemanticModelVersionInfoPO() != null,
        "Missing %s snapshot %s for Semantic Model %s",
        pointer,
        revision,
        po.getSemanticModelId());
  }

  private static NoSuchEntityException missingModel(NameIdentifier identifier) {
    return new NoSuchEntityException(
        NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
        Entity.EntityType.SEMANTIC_MODEL.name().toLowerCase(Locale.ROOT),
        identifier.name());
  }

  private static NoSuchSemanticModelRevisionException missingRevision(
      NameIdentifier identifier, int revision, int latest) {
    return revision <= latest
        ? new NoSuchSemanticModelRevisionException(
            "Revision %s of Semantic Model %s was removed by version retention",
            revision, identifier)
        : new NoSuchSemanticModelRevisionException(
            "Revision %s of Semantic Model %s does not exist", revision, identifier);
  }

  private SemanticModelPO selectModel(
      NameIdentifier identifier, BasePOStorageOps<SemanticModelPO, SemanticModelMetaMapper> ops) {
    NameIdentifierUtil.checkSemanticModel(identifier);
    SemanticModelPO po =
        SessionUtils.getWithoutCommit(
            SemanticModelMetaMapper.class,
            mapper ->
                POStorageReadRouting.getPO(
                    mapper, identifier, ops, Entity.EntityType.SEMANTIC_MODEL));
    if (po == null) {
      throw missingModel(identifier);
    }
    return po;
  }

  private static BasePOStorageOps<SemanticModelPO, SemanticModelMetaMapper> opsFor(
      @Nullable SemanticModelRevisionSelector selector) {
    return new HierarchicalConversionPOStorageOps<>(new SemanticModelPOStorageOps(selector));
  }

  private RuntimeException semanticModelWriteFailure(
      NameIdentifier identifier, SemanticModelPO observedSemanticModelPO) {
    return OccWriteSupport.writeFailure(
        identifier,
        Entity.EntityType.SEMANTIC_MODEL,
        () ->
            SessionUtils.getWithoutCommit(
                SemanticModelMetaMapper.class,
                mapper ->
                    mapper.selectSemanticModelMetaByIdForUpdate(
                        observedSemanticModelPO.getSemanticModelId())),
        null,
        current ->
            Objects.equals(
                    current.getSemanticModelName(), observedSemanticModelPO.getSemanticModelName())
                && Objects.equals(current.getSchemaId(), observedSemanticModelPO.getSchemaId())
                && Objects.equals(current.getCatalogId(), observedSemanticModelPO.getCatalogId())
                && Objects.equals(
                    current.getMetalakeId(), observedSemanticModelPO.getMetalakeId()));
  }

  private List<SemanticModelPO> listSemanticModelPOs(
      Namespace namespace, BasePOStorageOps<SemanticModelPO, SemanticModelMetaMapper> ops) {
    return SessionUtils.getWithoutCommit(
        SemanticModelMetaMapper.class,
        mapper ->
            POStorageReadRouting.listPOs(mapper, namespace, ops, Entity.EntityType.SEMANTIC_MODEL));
  }
}
