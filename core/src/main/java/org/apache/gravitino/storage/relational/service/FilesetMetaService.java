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

import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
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
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.FilesetLocation;
import org.apache.gravitino.meta.NamespacedEntityId;
import org.apache.gravitino.metrics.Monitored;
import org.apache.gravitino.storage.relational.mapper.FilesetMetaMapper;
import org.apache.gravitino.storage.relational.mapper.FilesetVersionMapper;
import org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SecurableObjectMapper;
import org.apache.gravitino.storage.relational.mapper.StatisticMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetadataObjectRelMapper;
import org.apache.gravitino.storage.relational.po.FilesetLocationPO;
import org.apache.gravitino.storage.relational.po.FilesetMaxVersionPO;
import org.apache.gravitino.storage.relational.po.FilesetPO;
import org.apache.gravitino.storage.relational.utils.ExceptionUtils;
import org.apache.gravitino.storage.relational.utils.POConverters;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.storage.relational.utils.SqlLikePattern;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.StorageLocationPath;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The service class for fileset metadata and version info. It provides the basic database
 * operations for fileset and version info.
 */
public class FilesetMetaService {
  private static final FilesetMetaService INSTANCE = new FilesetMetaService();

  private static final Logger LOG = LoggerFactory.getLogger(FilesetMetaService.class);

  public static FilesetMetaService getInstance() {
    return INSTANCE;
  }

  private FilesetMetaService() {}

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getFilesetPOBySchemaIdAndName")
  public FilesetPO getFilesetPOBySchemaIdAndName(Long schemaId, String filesetName) {
    FilesetPO filesetPO =
        SessionUtils.getWithoutCommit(
            FilesetMetaMapper.class,
            mapper -> mapper.selectFilesetMetaBySchemaIdAndName(schemaId, filesetName));

    if (filesetPO == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.FILESET.name().toLowerCase(),
          filesetName);
    }
    return filesetPO;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getFilesetIdBySchemaIdAndName")
  public Long getFilesetIdBySchemaIdAndName(Long schemaId, String filesetName) {
    Long filesetId =
        SessionUtils.getWithoutCommit(
            FilesetMetaMapper.class,
            mapper -> mapper.selectFilesetIdBySchemaIdAndName(schemaId, filesetName));

    if (filesetId == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.FILESET.name().toLowerCase(),
          filesetName);
    }
    return filesetId;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getFilesetByIdentifier")
  public FilesetEntity getFilesetByIdentifier(NameIdentifier identifier) {
    FilesetPO filesetPO = getFilesetPOByIdentifier(identifier);
    return POConverters.fromFilesetPO(filesetPO, identifier.namespace());
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listFilesetsByNamespace")
  public List<FilesetEntity> listFilesetsByNamespace(Namespace namespace) {
    NamespaceUtil.checkFileset(namespace);

    List<FilesetPO> filesetPOs = listFilesetPOs(namespace);
    return POConverters.fromFilesetPOs(filesetPOs, namespace);
  }

  private List<FilesetPO> listFilesetPOs(Namespace namespace) {
    return filesetListFetcher().apply(namespace);
  }

  private List<FilesetPO> listFilesetPOsBySchemaId(Namespace namespace) {
    Long schemaId =
        EntityIdService.getEntityId(
            NameIdentifier.of(namespace.levels()), Entity.EntityType.SCHEMA);
    return SessionUtils.getWithoutCommit(
        FilesetMetaMapper.class, mapper -> mapper.listFilesetPOsBySchemaId(schemaId));
  }

  private List<FilesetPO> listFilesetPOsByFullQualifiedName(Namespace namespace) {
    String[] namespaceLevels = namespace.levels();
    List<FilesetPO> filesetPOs =
        SessionUtils.getWithoutCommit(
            FilesetMetaMapper.class,
            mapper ->
                mapper.listFilesetPOsByFullQualifiedName(
                    namespaceLevels[0], namespaceLevels[1], namespaceLevels[2]));
    if (filesetPOs.isEmpty() || filesetPOs.get(0).getSchemaId() == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.SCHEMA.name().toLowerCase(),
          namespaceLevels[2]);
    }
    return filesetPOs.stream().filter(po -> po.getFilesetId() != null).collect(Collectors.toList());
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "insertFileset")
  public void insertFileset(FilesetEntity filesetEntity, boolean overwrite) throws IOException {
    try {
      NameIdentifierUtil.checkFileset(filesetEntity.nameIdentifier());

      FilesetPO.Builder builder = FilesetPO.builder();
      fillFilesetPOBuilderParentEntityId(builder, filesetEntity.namespace());

      FilesetPO po = POConverters.initializeFilesetPOWithVersion(filesetEntity, builder);
      AtomicReference<FilesetPO> persistedPO = new AtomicReference<>(po);

      // The schema lock, metadata row, and every storage-location version row share one
      // transaction. A failure in any later step restores all earlier writes.
      SchemaMetaService.getInstance()
          .doWithSchemaWriteLock(
              filesetEntity.nameIdentifier(),
              po.getSchemaId(),
              po.getCatalogId(),
              po.getMetalakeId(),
              () ->
                  SessionUtils.doWithoutCommit(
                      FilesetMetaMapper.class,
                      mapper -> {
                        FilesetPO storedPO =
                            overwrite
                                ? mapper.selectFilesetMetaBySchemaIdAndNameForUpdate(
                                    po.getSchemaId(), po.getFilesetName())
                                : null;
                        if (storedPO == null) {
                          mapper.insertFilesetMeta(po);
                          return;
                        }

                        // Resolve the natural-key overwrite before building its snapshot so the
                        // metadata row and identifier property both keep the stored ID.
                        FilesetEntity replacement =
                            filesetWithPersistedId(filesetEntity, storedPO.getFilesetId());
                        Long maxStoredVersion =
                            SessionUtils.getWithoutCommit(
                                FilesetVersionMapper.class,
                                versionMapper ->
                                    versionMapper.selectMaxFilesetVersion(storedPO.getFilesetId()));
                        // storedPO carries no snapshot rows, so an overwrite always allocates a
                        // new version and writes its snapshot.
                        FilesetPO replacementPO =
                            POConverters.updateFilesetPOWithVersion(
                                storedPO, replacement, maxStoredVersion);
                        Integer updated = mapper.updateFilesetMeta(replacementPO, storedPO);
                        Preconditions.checkState(
                            updated != null && updated == 1,
                            "The overwritten fileset %s in schema %s changed while its row was held",
                            po.getFilesetName(),
                            po.getSchemaId());
                        persistedPO.set(replacementPO);
                      }),
              () ->
                  SessionUtils.doWithoutCommit(
                      FilesetVersionMapper.class,
                      mapper ->
                          mapper.insertFilesetVersions(persistedPO.get().getFilesetVersionPOs())));
    } catch (RuntimeException re) {
      ExceptionUtils.checkSQLException(
          re, Entity.EntityType.FILESET, filesetEntity.nameIdentifier().toString());
      throw re;
    }
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "updateFileset")
  public <E extends Entity & HasIdentifier> FilesetEntity updateFileset(
      NameIdentifier identifier, Function<E, E> updater) throws IOException {
    FilesetPO oldFilesetPO = getFilesetPOByIdentifier(identifier);
    FilesetEntity oldFilesetEntity =
        POConverters.fromFilesetPO(oldFilesetPO, identifier.namespace());
    FilesetEntity newEntity = (FilesetEntity) updater.apply((E) oldFilesetEntity);
    Preconditions.checkArgument(
        Objects.equals(oldFilesetEntity.id(), newEntity.id()),
        "The updated fileset entity id: %s should be same with the fileset entity id before: %s",
        newEntity.id(),
        oldFilesetEntity.id());

    try {
      SchemaMetaService.getInstance()
          .doWithSchemaWriteLock(
              identifier,
              oldFilesetPO.getSchemaId(),
              oldFilesetPO.getCatalogId(),
              oldFilesetPO.getMetalakeId(),
              () -> updateFilesetInTransaction(identifier, newEntity, oldFilesetPO));
      return newEntity;
    } catch (RuntimeException re) {
      ExceptionUtils.checkSQLException(
          re, Entity.EntityType.FILESET, newEntity.nameIdentifier().toString());
      throw re;
    }
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteFileset")
  public boolean deleteFileset(NameIdentifier identifier) {
    deleteFilesetAndGet(identifier);
    return true;
  }

  /**
   * Deletes a fileset and returns the exact entity snapshot protected by the delete CAS.
   *
   * <p>Callers that also remove managed storage use this snapshot rather than a separate earlier
   * read. Otherwise an alter between the two reads could make metadata deletion succeed for new
   * locations while physical cleanup still deletes the old locations.
   *
   * @param identifier the fileset identifier
   * @return the fileset snapshot that was deleted
   */
  public FilesetEntity deleteFilesetAndGet(NameIdentifier identifier) {
    FilesetPO filesetPO = getFilesetPOByIdentifier(identifier);
    FilesetEntity deletedFileset = POConverters.fromFilesetPO(filesetPO, identifier.namespace());

    // Delete the root row first and only if it still has the version we read. A stale drop stops
    // before it can remove versions, tags, policies, or any other related data.
    SessionUtils.doMultipleWithCommit(
        () -> deleteFilesetWithVersion(identifier, filesetPO),
        () -> deleteFilesetDependents(filesetPO));

    return deletedFileset;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteFilesetAndVersionMetasByLegacyTimeline")
  public int deleteFilesetAndVersionMetasByLegacyTimeline(Long legacyTimeline, int limit) {
    int filesetDeletedCount =
        SessionUtils.doWithCommitAndFetchResult(
            FilesetMetaMapper.class,
            mapper -> {
              return mapper.deleteFilesetMetasByLegacyTimeline(legacyTimeline, limit);
            });
    int filesetVersionDeletedCount =
        SessionUtils.doWithCommitAndFetchResult(
            FilesetVersionMapper.class,
            mapper -> {
              return mapper.deleteFilesetVersionsByLegacyTimeline(legacyTimeline, limit);
            });
    return filesetDeletedCount + filesetVersionDeletedCount;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteFilesetVersionsByRetentionCount")
  public int deleteFilesetVersionsByRetentionCount(Long versionRetentionCount, int limit) {
    // get the current version of all filesets.
    List<FilesetMaxVersionPO> filesetCurVersions =
        SessionUtils.getWithoutCommit(
            FilesetVersionMapper.class,
            mapper -> mapper.selectFilesetVersionsByRetentionCount(versionRetentionCount));

    // soft delete old versions that are older than or equal to (currentVersion -
    // versionRetentionCount).
    int totalDeletedCount = 0;
    for (FilesetMaxVersionPO filesetCurVersion : filesetCurVersions) {
      long versionRetentionLine = filesetCurVersion.getVersion() - versionRetentionCount;
      int deletedCount =
          SessionUtils.doWithCommitAndFetchResult(
              FilesetVersionMapper.class,
              mapper ->
                  mapper.softDeleteFilesetVersionsByRetentionLine(
                      filesetCurVersion.getFilesetId(), versionRetentionLine, limit));
      totalDeletedCount += deletedCount;

      // log the deletion by current fileset version.
      LOG.info(
          "Soft delete filesetVersions count: {} which versions are older than or equal to"
              + " versionRetentionLine: {}, the current filesetId and version is: <{}, {}>.",
          deletedCount,
          versionRetentionLine,
          filesetCurVersion.getFilesetId(),
          filesetCurVersion.getVersion());
    }
    return totalDeletedCount;
  }

  // For the path /a/b these match what is below it or equal to it (".../a/b", ".../a/b/...") and
  // what is above it (".../a", ".../a/"). Only the path is matched, the spellings of the scheme and
  // authority are left to StorageLocationPath.
  private static List<String> overlapPatterns(List<StorageLocationPath> paths) {
    Set<String> patterns = new LinkedHashSet<>();
    for (StorageLocationPath path : paths) {
      List<String> segments = path.segments();
      if (segments.isEmpty()) {
        patterns.add("%");
        continue;
      }
      StringBuilder prefix = new StringBuilder("%");
      for (int i = 0; i < segments.size(); i++) {
        prefix.append('/').append(SqlLikePattern.escapeLiteral(segments.get(i)));
        patterns.add(prefix.toString());
        patterns.add(prefix + (i == segments.size() - 1 ? "/%" : "/"));
      }
    }
    return new ArrayList<>(patterns);
  }

  private List<FilesetLocation> toFilesetLocations(
      String metalake, List<FilesetLocationPO> locationPOs) {
    return locationPOs.stream()
        .map(
            po ->
                new FilesetLocation(
                    po.getRowId(),
                    po.getFilesetId(),
                    NameIdentifier.of(
                        metalake, po.getCatalogName(), po.getSchemaName(), po.getFilesetName()),
                    Fileset.Type.valueOf(po.getType()),
                    po.getStorageLocation()))
        .collect(Collectors.toList());
  }

  private FilesetPO getFilesetPOByIdentifier(NameIdentifier identifier) {
    NameIdentifierUtil.checkFileset(identifier);

    return filesetPOFetcher().apply(identifier);
  }

  private FilesetPO getFilesetPOBySchemaId(NameIdentifier identifier) {
    Long schemaId =
        EntityIdService.getEntityId(
            NameIdentifier.of(identifier.namespace().levels()), Entity.EntityType.SCHEMA);
    return getFilesetPOBySchemaIdAndName(schemaId, identifier.name());
  }

  private FilesetPO getFilesetPOByFullQualifiedName(NameIdentifier identifier) {
    String[] namespaceLevels = identifier.namespace().levels();
    FilesetPO filesetPO =
        getFilesetByFullQualifiedName(
            namespaceLevels[0], namespaceLevels[1], namespaceLevels[2], identifier.name());

    if (filesetPO.getSchemaId() == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.SCHEMA.name().toLowerCase(),
          namespaceLevels[2]);
    }

    if (filesetPO.getFilesetId() == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.FILESET.name().toLowerCase(),
          identifier.name());
    }

    return filesetPO;
  }

  private Function<Namespace, List<FilesetPO>> filesetListFetcher() {
    return GravitinoEnv.getInstance().cacheEnabled()
        ? this::listFilesetPOsBySchemaId
        : this::listFilesetPOsByFullQualifiedName;
  }

  private Function<NameIdentifier, FilesetPO> filesetPOFetcher() {
    return GravitinoEnv.getInstance().cacheEnabled()
        ? this::getFilesetPOBySchemaId
        : this::getFilesetPOByFullQualifiedName;
  }

  private void fillFilesetPOBuilderParentEntityId(FilesetPO.Builder builder, Namespace namespace) {
    NamespaceUtil.checkFileset(namespace);
    NamespacedEntityId namespacedEntityId =
        EntityIdService.getEntityIds(
            NameIdentifier.of(namespace.levels()), Entity.EntityType.SCHEMA);
    builder.withMetalakeId(namespacedEntityId.namespaceIds()[0]);
    builder.withCatalogId(namespacedEntityId.namespaceIds()[1]);
    builder.withSchemaId(namespacedEntityId.entityId());
  }

  private FilesetPO getFilesetByFullQualifiedName(
      String metalakeName, String catalogName, String schemaName, String filesetName) {
    FilesetPO filesetPO =
        SessionUtils.getWithoutCommit(
            FilesetMetaMapper.class,
            mapper ->
                mapper.selectFilesetByFullQualifiedName(
                    metalakeName, catalogName, schemaName, filesetName));
    if (filesetPO == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.FILESET.name().toLowerCase(),
          filesetName);
    }

    return filesetPO;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "batchGetFilesetByIdentifier")
  public List<FilesetEntity> batchGetFilesetByIdentifier(List<NameIdentifier> identifiers) {
    NameIdentifier firstIdent = identifiers.get(0);
    NameIdentifier schemaIdent = NameIdentifierUtil.getSchemaIdentifier(firstIdent);
    List<String> filesetNames =
        identifiers.stream().map(NameIdentifier::name).collect(Collectors.toList());

    return SessionUtils.doWithCommitAndFetchResult(
        FilesetMetaMapper.class,
        mapper -> {
          List<FilesetPO> filesetPOs =
              mapper.batchSelectFilesetByIdentifier(
                  schemaIdent.namespace().level(0),
                  schemaIdent.namespace().level(1),
                  schemaIdent.name(),
                  filesetNames);
          return POConverters.fromFilesetPOs(filesetPOs, firstIdent.namespace());
        });
  }

  /**
   * Returns one page of the storage locations of the current fileset versions in a metalake.
   *
   * @param metalake the metalake name
   * @param catalog the catalog to restrict to, or {@code null} for the whole metalake
   * @param schema the schema of that catalog to restrict to, or {@code null}
   * @param afterRowId only rows with a greater ID are returned
   * @param limit the maximum number of rows
   * @return the locations in ascending row ID order
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listFilesetLocations")
  public List<FilesetLocation> listFilesetLocations(
      String metalake,
      @Nullable String catalog,
      @Nullable String schema,
      long afterRowId,
      int limit) {
    List<FilesetLocationPO> locationPOs =
        SessionUtils.getWithoutCommit(
            FilesetMetaMapper.class,
            mapper -> mapper.listFilesetLocations(metalake, catalog, schema, afterRowId, limit));
    return toFilesetLocations(metalake, locationPOs);
  }

  /**
   * Returns the storage locations in a metalake whose path may overlap one of the given paths. The
   * result contains every overlapping location and possibly others.
   *
   * @param metalake the metalake name
   * @param paths the paths to look for
   * @return the candidate locations
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listFilesetLocationsByPath")
  public List<FilesetLocation> listFilesetLocationsByPath(
      String metalake, List<StorageLocationPath> paths) {
    if (paths.isEmpty()) {
      return Collections.emptyList();
    }
    List<String> patterns = overlapPatterns(paths);
    List<FilesetLocationPO> locationPOs =
        SessionUtils.getWithoutCommit(
            FilesetMetaMapper.class,
            mapper -> mapper.listFilesetLocationsByPath(metalake, patterns));
    return toFilesetLocations(metalake, locationPOs);
  }

  /**
   * Returns the greatest row ID of any stored fileset location.
   *
   * @return the greatest row ID, or 0 if no location is stored
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getMaxFilesetLocationRowId")
  public long getMaxFilesetLocationRowId() {
    return SessionUtils.getWithoutCommit(
        FilesetMetaMapper.class, mapper -> mapper.selectMaxFilesetLocationRowId());
  }

  /**
   * Soft-deletes the observed fileset metadata row without starting a transaction.
   *
   * <p>The caller must run this method in the same transaction as dependent cleanup. Package access
   * also lets concurrency tests submit a deliberately stale snapshot without duplicating the
   * production CAS logic.
   *
   * @param identifier the fileset identity observed by the caller
   * @param observedFilesetPO the fileset row and OCC version observed by the caller
   */
  void deleteFilesetWithVersion(NameIdentifier identifier, FilesetPO observedFilesetPO) {
    OccWriteSupport.deleteWithVersion(
        () ->
            SessionUtils.getWithoutCommit(
                FilesetMetaMapper.class,
                mapper ->
                    mapper.softDeleteFilesetMetasByFilesetId(
                        observedFilesetPO.getFilesetId(), observedFilesetPO.getOccVersion())),
        () -> filesetWriteFailure(identifier, observedFilesetPO));
  }

  private void updateFilesetInTransaction(
      NameIdentifier identifier, FilesetEntity newEntity, FilesetPO oldFilesetPO) {
    FilesetPO newFilesetPO = POConverters.updateFilesetPOWithVersion(oldFilesetPO, newEntity, null);
    if (tryUpdateFileset(newFilesetPO, oldFilesetPO)) {
      return;
    }

    // The snapshot check is in the statement only when the alter allocates a version, so an alter
    // that allocates none can have failed for one reason: it lost the OCC race. Its observed
    // version is fixed, so retrying would repeat the same comparison and fail again.
    if (newFilesetPO.getCurrentVersion().equals(oldFilesetPO.getCurrentVersion())) {
      throw filesetWriteFailure(identifier, oldFilesetPO);
    }

    // The metadata CAS also rejects a version that already has an active stored snapshot. Only
    // that uncommon legacy case needs the MAX(version) round trip; normal alters finish above.
    Long maxStoredVersion =
        SessionUtils.getWithoutCommit(
            FilesetVersionMapper.class,
            mapper -> mapper.selectMaxFilesetVersion(oldFilesetPO.getFilesetId()));
    if (maxStoredVersion != null
        && maxStoredVersion >= newFilesetPO.getCurrentVersion()
        && tryUpdateFileset(
            POConverters.updateFilesetPOWithVersion(oldFilesetPO, newEntity, maxStoredVersion),
            oldFilesetPO)) {
      return;
    }

    throw filesetWriteFailure(identifier, oldFilesetPO);
  }

  private boolean tryUpdateFileset(FilesetPO newFilesetPO, FilesetPO oldFilesetPO) {
    Integer updateCount =
        SessionUtils.getWithoutCommit(
            FilesetMetaMapper.class,
            mapper -> mapper.updateFilesetMeta(newFilesetPO, oldFilesetPO));
    boolean updated = updateCount != null && updateCount > 0;
    if (updated && !newFilesetPO.getFilesetVersionPOs().isEmpty()) {
      // The metadata row now points to this complete snapshot. The caller's schema transaction
      // ensures a failed version insert also restores the metadata version.
      //
      // An alter that changed nothing the version table stores allocates no snapshot and leaves
      // current_version alone, so the row keeps pointing at the snapshot it already had.
      SessionUtils.doWithoutCommit(
          FilesetVersionMapper.class,
          mapper -> mapper.insertFilesetVersions(newFilesetPO.getFilesetVersionPOs()));
    }
    return updated;
  }

  private FilesetEntity filesetWithPersistedId(FilesetEntity filesetEntity, Long persistedId) {
    Map<String, String> properties = filesetEntity.properties();
    if (properties != null && properties.containsKey(StringIdentifier.ID_KEY)) {
      properties = new HashMap<>(properties);
      properties.put(StringIdentifier.ID_KEY, StringIdentifier.fromId(persistedId).toString());
    }

    return FilesetEntity.builder()
        .withId(persistedId)
        .withName(filesetEntity.name())
        .withNamespace(filesetEntity.namespace())
        .withComment(filesetEntity.comment())
        .withFilesetType(filesetEntity.filesetType())
        .withStorageLocations(filesetEntity.storageLocations())
        .withProperties(properties)
        .withAuditInfo(filesetEntity.auditInfo())
        .build();
  }

  private void deleteFilesetDependents(FilesetPO filesetPO) {
    Long filesetId = filesetPO.getFilesetId();
    // The fileset row has already passed its version check. All cleanup below uses the same
    // transaction, so either the root and every related row are deleted together, or none are.
    SessionUtils.doWithoutCommit(
        FilesetVersionMapper.class,
        mapper -> mapper.softDeleteFilesetVersionsByFilesetId(filesetId));
    SessionUtils.doWithoutCommit(
        OwnerMetaMapper.class,
        mapper ->
            mapper.softDeleteOwnerRelByMetadataObjectIdAndType(
                filesetId, MetadataObject.Type.FILESET.name()));
    SessionUtils.doWithoutCommit(
        SecurableObjectMapper.class,
        mapper ->
            mapper.softDeleteObjectRelsByMetadataObject(
                filesetId, MetadataObject.Type.FILESET.name()));
    SessionUtils.doWithoutCommit(
        TagMetadataObjectRelMapper.class,
        mapper ->
            mapper.softDeleteTagMetadataObjectRelsByMetadataObject(
                filesetId, MetadataObject.Type.FILESET.name()));
    SessionUtils.doWithoutCommit(
        StatisticMetaMapper.class, mapper -> mapper.softDeleteStatisticsByEntityId(filesetId));
    GlossaryTermBindingService.getInstance()
        .cleanupObjectBindings(
            filesetPO.getMetalakeId(),
            GlossaryTermBindingService.TargetType.FILESET,
            filesetId,
            filesetPO.getFilesetName(),
            "DROP_FILESET");
  }

  private RuntimeException filesetWriteFailure(
      NameIdentifier identifier, FilesetPO observedFilesetPO) {
    // The failed CAS has already serialized with an in-flight writer. A non-locking natural-key
    // lookup is enough to distinguish a disappeared name from one that still names either the
    // modified fileset or a replacement, without holding another row lock on the failure path.
    return OccWriteSupport.writeFailure(
        identifier,
        Entity.EntityType.FILESET,
        () ->
            SessionUtils.getWithoutCommit(
                FilesetMetaMapper.class,
                mapper ->
                    mapper.selectFilesetIdBySchemaIdAndName(
                        observedFilesetPO.getSchemaId(), observedFilesetPO.getFilesetName())),
        null,
        null);
  }
}
