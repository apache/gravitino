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

import static org.apache.gravitino.file.Fileset.LOCATION_NAME_UNKNOWN;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.cache.NoOpsCache;
import org.apache.gravitino.catalog.FilesetLocationOverlapChecker;
import org.apache.gravitino.catalog.FilesetLocationOverlapException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.integration.test.util.GravitinoITUtils;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.FilesetLocation;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.RelationalEntityStore;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.mapper.FilesetMetaMapper;
import org.apache.gravitino.storage.relational.mapper.FilesetVersionMapper;
import org.apache.gravitino.storage.relational.po.FilesetPO;
import org.apache.gravitino.storage.relational.po.FilesetVersionPO;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.StorageLocationPath;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.Mockito;

public class TestFilesetMetaService extends TestJDBCBackend {
  private final String metalakeName = GravitinoITUtils.genRandomName("tst_metalake");
  private final String catalogName = GravitinoITUtils.genRandomName("tst_fs_catalog");
  private final String schemaName = GravitinoITUtils.genRandomName("tst_fs_schema");

  @BeforeEach
  public void prepare() throws IOException, IllegalAccessException {
    Config config = Mockito.mock(Config.class);
    Mockito.when(config.get(Configs.CACHE_ENABLED)).thenReturn(false);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", config, true);
    createAndInsertMakeLake(metalakeName);
    createAndInsertCatalog(metalakeName, catalogName);
    createAndInsertSchema(metalakeName, catalogName, schemaName);
  }

  @TestTemplate
  public void testInsertAlreadyExistsException() throws IOException {
    FilesetEntity fileset =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            "fileset",
            AUDIT_INFO);
    FilesetEntity filesetCopy =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            "fileset",
            AUDIT_INFO);
    backend.insert(fileset, false);
    assertThrows(EntityAlreadyExistsException.class, () -> backend.insert(filesetCopy, false));
  }

  @TestTemplate
  public void testUpdateAlreadyExistsException() throws IOException {
    FilesetEntity fileset =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            "fileset",
            AUDIT_INFO);
    FilesetEntity filesetCopy =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            "fileset1",
            AUDIT_INFO);
    backend.insert(fileset, false);
    backend.insert(filesetCopy, false);
    assertThrows(
        EntityAlreadyExistsException.class,
        () ->
            backend.update(
                filesetCopy.nameIdentifier(),
                Entity.EntityType.FILESET,
                e ->
                    createFilesetEntity(
                        filesetCopy.id(), filesetCopy.namespace(), "fileset", AUDIT_INFO)));
  }

  @TestTemplate
  public void testMetaLifeCycleFromCreationToDeletion() throws IOException {
    FilesetEntity fileset =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            "fileset",
            AUDIT_INFO);
    backend.insert(fileset, false);

    // update fileset properties and version
    FilesetEntity filesetV2 =
        createFilesetEntity(
            fileset.id(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            "fileset",
            AUDIT_INFO);
    filesetV2.properties().put("version", "2");
    backend.update(fileset.nameIdentifier(), Entity.EntityType.FILESET, e -> filesetV2);

    String anotherMetalakeName = GravitinoITUtils.genRandomName("another-metalake");
    String anotherCatalogName = GravitinoITUtils.genRandomName("another-catalog");
    String anotherSchemaName = GravitinoITUtils.genRandomName("another-schema");
    createAndInsertMakeLake(anotherMetalakeName);
    createAndInsertCatalog(anotherMetalakeName, anotherCatalogName);
    createAndInsertSchema(anotherMetalakeName, anotherCatalogName, anotherSchemaName);

    FilesetEntity anotherFileset =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(anotherMetalakeName, anotherCatalogName, anotherSchemaName),
            "anotherFileset",
            AUDIT_INFO);
    backend.insert(anotherFileset, false);

    FilesetEntity anotherFilesetV2 =
        createFilesetEntity(
            anotherFileset.id(),
            NamespaceUtil.ofFileset(anotherMetalakeName, anotherCatalogName, anotherSchemaName),
            "anotherFileset",
            AUDIT_INFO);
    anotherFilesetV2.properties().put("version", "2");
    backend.update(
        anotherFileset.nameIdentifier(), Entity.EntityType.FILESET, e -> anotherFilesetV2);

    FilesetEntity anotherFilesetV3 =
        createFilesetEntity(
            anotherFileset.id(),
            NamespaceUtil.ofFileset(anotherMetalakeName, anotherCatalogName, anotherSchemaName),
            "anotherFileset",
            AUDIT_INFO);
    anotherFilesetV3.properties().put("version", "3");
    backend.update(
        anotherFileset.nameIdentifier(), Entity.EntityType.FILESET, e -> anotherFilesetV3);

    List<FilesetEntity> filesets =
        backend.list(fileset.namespace(), Entity.EntityType.FILESET, true);
    assertFalse(filesets.contains(fileset));
    assertTrue(filesets.contains(filesetV2));
    assertEquals("2", filesets.get(filesets.indexOf(filesetV2)).properties().get("version"));

    // meta data soft delete
    backend.delete(NameIdentifierUtil.ofMetalake(metalakeName), Entity.EntityType.METALAKE, true);
    assertFalse(backend.exists(fileset.nameIdentifier(), Entity.EntityType.FILESET));
    assertTrue(backend.exists(anotherFileset.nameIdentifier(), Entity.EntityType.FILESET));

    // check legacy record after soft delete
    assertTrue(legacyRecordExistsInDB(fileset.id(), Entity.EntityType.FILESET));
    assertEquals(2, listFilesetVersions(fileset.id()).size());
    assertEquals(3, listFilesetVersions(anotherFileset.id()).size());

    // meta data hard delete
    for (Entity.EntityType entityType : Entity.EntityType.values()) {
      backend.hardDeleteLegacyData(entityType, Instant.now().toEpochMilli() + 1000);
    }
    assertFalse(legacyRecordExistsInDB(fileset.id(), Entity.EntityType.FILESET));
    assertEquals(0, listFilesetVersions(fileset.id()).size());
    Map<Integer, Long> anotherFilesetVersionsAfterHardDelete =
        listFilesetVersions(anotherFileset.id());
    assertTrue(anotherFilesetVersionsAfterHardDelete.containsKey(3));
    assertEquals(0L, anotherFilesetVersionsAfterHardDelete.get(3));

    // soft delete for old version fileset
    for (Entity.EntityType entityType : Entity.EntityType.values()) {
      backend.deleteOldVersionData(entityType, 1);
    }
    Map<Integer, Long> versionDeletedMap = listFilesetVersions(anotherFileset.id());
    assertTrue(versionDeletedMap.containsKey(3));
    assertEquals(0L, versionDeletedMap.get(3));
    assertEquals(1, versionDeletedMap.values().stream().filter(value -> value == 0L).count());

    // hard delete for old version fileset
    backend.hardDeleteLegacyData(Entity.EntityType.FILESET, Instant.now().toEpochMilli() + 1000);
    Map<Integer, Long> finalFilesetVersions = listFilesetVersions(anotherFileset.id());
    assertTrue(finalFilesetVersions.containsKey(3));
    assertEquals(0L, finalFilesetVersions.get(3));
    assertEquals(1, finalFilesetVersions.values().stream().filter(value -> value == 0L).count());
  }

  @TestTemplate
  public void testFilesetMultipleLocations() {
    // test create
    String filesetName = GravitinoITUtils.genRandomName("multiple_location_fileset");
    NameIdentifier filesetIdent =
        NameIdentifier.of(metalakeName, catalogName, schemaName, filesetName);
    String locationName = "location1";
    Map<String, String> locations =
        ImmutableMap.of(LOCATION_NAME_UNKNOWN, "/tmp", locationName, "/tmp2");
    Namespace filesetNs = NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName);
    FilesetEntity filesetEntity =
        FilesetEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(filesetName)
            .withNamespace(filesetNs)
            .withFilesetType(Fileset.Type.MANAGED)
            .withStorageLocations(locations)
            .withComment("")
            .withProperties(null)
            .withAuditInfo(AUDIT_INFO)
            .build();
    Assertions.assertDoesNotThrow(
        () -> FilesetMetaService.getInstance().insertFileset(filesetEntity, true));

    // test load
    FilesetEntity loadedFilesetEntity =
        FilesetMetaService.getInstance().getFilesetByIdentifier(filesetIdent);
    Assertions.assertEquals(filesetEntity, loadedFilesetEntity);

    // test update
    Map<String, String> newProps = ImmutableMap.of("k1", "v1", "k2", "v2");
    FilesetEntity updatedFilesetEntity =
        FilesetEntity.builder()
            .withId(loadedFilesetEntity.id())
            .withName(loadedFilesetEntity.name())
            .withNamespace(loadedFilesetEntity.namespace())
            .withFilesetType(loadedFilesetEntity.filesetType())
            .withStorageLocations(loadedFilesetEntity.storageLocations())
            .withComment(loadedFilesetEntity.comment())
            .withProperties(newProps)
            .withAuditInfo(
                AuditInfo.builder().withCreator("creator2").withCreateTime(Instant.now()).build())
            .build();
    Assertions.assertDoesNotThrow(
        () ->
            FilesetMetaService.getInstance()
                .updateFileset(filesetIdent, e -> updatedFilesetEntity));
    FilesetEntity updatedLoadedFilesetEntity =
        FilesetMetaService.getInstance().getFilesetByIdentifier(filesetIdent);
    Assertions.assertEquals(updatedFilesetEntity, updatedLoadedFilesetEntity);

    // test list
    String filesetName2 = GravitinoITUtils.genRandomName("multiple_location_fileset2");
    NameIdentifier filesetIdent2 =
        NameIdentifier.of(metalakeName, catalogName, schemaName, filesetName2);
    FilesetEntity filesetEntity2 =
        FilesetEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(filesetName2)
            .withNamespace(filesetNs)
            .withFilesetType(Fileset.Type.MANAGED)
            .withStorageLocations(locations)
            .withComment("")
            .withProperties(null)
            .withAuditInfo(AUDIT_INFO)
            .build();
    Assertions.assertDoesNotThrow(
        () -> FilesetMetaService.getInstance().insertFileset(filesetEntity2, true));
    int count = FilesetMetaService.getInstance().listFilesetsByNamespace(filesetNs).size();
    Assertions.assertEquals(2, count);

    // test delete
    Assertions.assertDoesNotThrow(
        () -> FilesetMetaService.getInstance().deleteFileset(filesetIdent2));
    Assertions.assertThrows(
        NoSuchEntityException.class,
        () -> FilesetMetaService.getInstance().getFilesetByIdentifier(filesetIdent2));
    List<Pair<Integer, String>> versionInfos = listFilesetInvalidVersions(filesetEntity2.id());
    Assertions.assertEquals(2, versionInfos.size());
    Assertions.assertEquals(1, versionInfos.get(0).getLeft());
    Set<String> locationNames =
        versionInfos.stream().map(Pair::getRight).collect(Collectors.toSet());
    Assertions.assertTrue(locationNames.contains(LOCATION_NAME_UNKNOWN));
    Assertions.assertTrue(locationNames.contains(locationName));
  }

  @TestTemplate
  public void testDeleteFilesetVersionsByRetentionCount() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_fileset");
    FilesetEntity filesetEntity =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp");
    FilesetMetaService.getInstance().insertFileset(filesetEntity, true);
    assertNotNull(
        FilesetMetaService.getInstance()
            .getFilesetByIdentifier(
                NameIdentifier.of(metalakeName, catalogName, schemaName, filesetName)));
    FilesetMetaService.getInstance()
        .updateFileset(
            NameIdentifier.of(metalakeName, catalogName, schemaName, filesetName),
            e -> {
              AuditInfo auditInfo1 =
                  AuditInfo.builder().withCreator("creator5").withCreateTime(Instant.now()).build();
              return createFilesetEntity(
                  filesetEntity.id(),
                  Namespace.of(metalakeName, catalogName, schemaName),
                  "filesetChanged",
                  auditInfo1,
                  "/tmp1");
            });
    Map<Integer, Long> versionDeletedMap = listFilesetVersions(filesetEntity.id());
    assertEquals(2, versionDeletedMap.size());
    assertVersionActive(versionDeletedMap, 1);
    assertVersionActive(versionDeletedMap, 2);

    FilesetMetaService.getInstance().deleteFilesetVersionsByRetentionCount(1L, 100);
    versionDeletedMap = listFilesetVersions(filesetEntity.id());
    assertEquals(2, versionDeletedMap.size());
    assertVersionSoftDeleted(versionDeletedMap, 1);
    assertVersionActive(versionDeletedMap, 2);
  }

  private List<Pair<Integer, String>> listFilesetInvalidVersions(Long filesetId) {
    List<Pair<Integer, String>> deletedVersions = Lists.newArrayList();
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement();
        ResultSet rs =
            statement.executeQuery(
                String.format(
                    "SELECT version, storage_location_name FROM fileset_version_info WHERE fileset_id = %d and deleted_at > 0",
                    filesetId))) {
      while (rs.next()) {
        deletedVersions.add(Pair.of(rs.getInt("version"), rs.getString("storage_location_name")));
      }
    } catch (SQLException e) {
      throw new RuntimeException("SQL execution failed", e);
    }
    return deletedVersions;
  }

  private void assertVersionActive(Map<Integer, Long> versionDeletedMap, int version) {
    assertTrue(versionDeletedMap.containsKey(version));
    assertEquals(0L, versionDeletedMap.get(version));
  }

  private void assertVersionSoftDeleted(Map<Integer, Long> versionDeletedMap, int version) {
    assertTrue(versionDeletedMap.containsKey(version));
    assertTrue(versionDeletedMap.get(version) > 0L);
  }

  private FilesetEntity createFilesetEntity(
      Long id, Namespace namespace, String name, AuditInfo auditInfo, String location) {
    return FilesetEntity.builder()
        .withId(id)
        .withName(name)
        .withNamespace(namespace)
        .withFilesetType(Fileset.Type.MANAGED)
        .withStorageLocations(ImmutableMap.of(LOCATION_NAME_UNKNOWN, location))
        .withComment("")
        .withProperties(null)
        .withAuditInfo(auditInfo)
        .build();
  }

  @TestTemplate
  public void testAlterWritesASnapshotOnlyWhenStoredContentChanges() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_snapshot_cost");
    NameIdentifier filesetIdent =
        NameIdentifier.of(metalakeName, catalogName, schemaName, filesetName);
    // Two storage locations, because a snapshot costs one row per location: that multiplier is
    // what made a no-op alter expensive.
    FilesetEntity fileset =
        FilesetEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(filesetName)
            .withNamespace(NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName))
            .withFilesetType(Fileset.Type.MANAGED)
            .withStorageLocations(ImmutableMap.of("first", "/tmp-a", "second", "/tmp-b"))
            .withComment("comment-v1")
            .withProperties(ImmutableMap.of("k", "v1"))
            .withAuditInfo(AUDIT_INFO)
            .build();
    FilesetMetaService.getInstance().insertFileset(fileset, false);
    FilesetPO initialPO = getFilesetPO(fileset.id());
    assertEquals(1, listFilesetVersions(fileset.id()).size());
    assertEquals(2, countFilesetVersionRows(fileset.id()));

    // A rename touches nothing fileset_version_info stores.
    String renamed = filesetName + "_renamed";
    FilesetMetaService.getInstance()
        .updateFileset(
            filesetIdent,
            entity -> {
              FilesetEntity current = (FilesetEntity) entity;
              return FilesetEntity.builder()
                  .withId(current.id())
                  .withName(renamed)
                  .withNamespace(current.namespace())
                  .withFilesetType(current.filesetType())
                  .withStorageLocations(current.storageLocations())
                  .withComment(current.comment())
                  .withProperties(current.properties())
                  .withAuditInfo(current.auditInfo())
                  .build();
            });

    FilesetPO afterRename = getFilesetPO(fileset.id());
    assertEquals(renamed, afterRename.getFilesetName());
    assertEquals(initialPO.getOccVersion() + 1, afterRename.getOccVersion().longValue());
    assertEquals(initialPO.getCurrentVersion(), afterRename.getCurrentVersion());
    assertEquals(initialPO.getLastVersion(), afterRename.getLastVersion());
    assertEquals(1, listFilesetVersions(fileset.id()).size());
    assertEquals(2, countFilesetVersionRows(fileset.id()));

    // A second rename still writes no snapshot, while every write advances the OCC token.
    String renamedAgain = renamed + "_again";
    FilesetMetaService.getInstance()
        .updateFileset(
            NameIdentifier.of(metalakeName, catalogName, schemaName, renamed),
            entity -> {
              FilesetEntity current = (FilesetEntity) entity;
              return FilesetEntity.builder()
                  .withId(current.id())
                  .withName(renamedAgain)
                  .withNamespace(current.namespace())
                  .withFilesetType(current.filesetType())
                  .withStorageLocations(current.storageLocations())
                  .withComment(current.comment())
                  .withProperties(current.properties())
                  .withAuditInfo(current.auditInfo())
                  .build();
            });
    FilesetPO afterSecondRename = getFilesetPO(fileset.id());
    assertEquals(afterRename.getOccVersion() + 1, afterSecondRename.getOccVersion().longValue());
    assertEquals(afterRename.getCurrentVersion(), afterSecondRename.getCurrentVersion());
    assertEquals(afterRename.getLastVersion(), afterSecondRename.getLastVersion());
    assertEquals(1, listFilesetVersions(fileset.id()).size());
    assertEquals(2, countFilesetVersionRows(fileset.id()));

    // Changing the comment does change stored content, so it allocates a snapshot per location.
    NameIdentifier renamedIdent =
        NameIdentifier.of(metalakeName, catalogName, schemaName, renamedAgain);
    FilesetMetaService.getInstance()
        .updateFileset(
            renamedIdent,
            entity -> {
              FilesetEntity current = (FilesetEntity) entity;
              return FilesetEntity.builder()
                  .withId(current.id())
                  .withName(current.name())
                  .withNamespace(current.namespace())
                  .withFilesetType(current.filesetType())
                  .withStorageLocations(current.storageLocations())
                  .withComment("comment-v2")
                  .withProperties(current.properties())
                  .withAuditInfo(current.auditInfo())
                  .build();
            });

    FilesetPO afterComment = getFilesetPO(fileset.id());
    assertEquals(afterSecondRename.getOccVersion() + 1, afterComment.getOccVersion().longValue());
    assertEquals(
        afterSecondRename.getCurrentVersion() + 1, afterComment.getCurrentVersion().longValue());
    assertEquals(afterComment.getCurrentVersion(), afterComment.getLastVersion());
    assertEquals(2, listFilesetVersions(fileset.id()).size());
    assertEquals(4, countFilesetVersionRows(fileset.id()));

    // Whatever the mix of alters, the row still resolves to exactly one active snapshot.
    FilesetEntity readBack = FilesetMetaService.getInstance().getFilesetByIdentifier(renamedIdent);
    assertEquals("comment-v2", readBack.comment());
    assertEquals("/tmp-a", readBack.storageLocations().get("first"));
    assertEquals("/tmp-b", readBack.storageLocations().get("second"));
  }

  @TestTemplate
  public void testRenameWithReorderedPropertiesWritesNoSnapshot() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_reordered_props");
    NameIdentifier filesetIdent =
        NameIdentifier.of(metalakeName, catalogName, schemaName, filesetName);
    // FilesetCatalogOperations copies the stored properties into a HashMap before an alter. For
    // these keys the HashMap iterates in a different order than the stored one.
    Map<String, String> properties =
        ImmutableMap.of("team", "data", "retention", "7d", "gravitino.identifier", "id");
    Map<String, String> reordered = new HashMap<>(properties);
    assertNotEquals(
        JsonUtils.anyFieldMapper().writeValueAsString(properties),
        JsonUtils.anyFieldMapper().writeValueAsString(reordered),
        "The test needs keys whose HashMap order differs from the stored order");

    FilesetEntity fileset =
        FilesetEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(filesetName)
            .withNamespace(NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName))
            .withFilesetType(Fileset.Type.MANAGED)
            .withStorageLocations(ImmutableMap.of("first", "/tmp-a", "second", "/tmp-b"))
            .withComment("comment")
            .withProperties(properties)
            .withAuditInfo(AUDIT_INFO)
            .build();
    FilesetMetaService.getInstance().insertFileset(fileset, false);
    FilesetPO initialPO = getFilesetPO(fileset.id());

    String renamed = filesetName + "_renamed";
    FilesetMetaService.getInstance()
        .updateFileset(
            filesetIdent,
            entity -> {
              FilesetEntity current = (FilesetEntity) entity;
              return FilesetEntity.builder()
                  .withId(current.id())
                  .withName(renamed)
                  .withNamespace(current.namespace())
                  .withFilesetType(current.filesetType())
                  .withStorageLocations(current.storageLocations())
                  .withComment(current.comment())
                  .withProperties(new HashMap<>(current.properties()))
                  .withAuditInfo(current.auditInfo())
                  .build();
            });

    FilesetPO afterRename = getFilesetPO(fileset.id());
    assertEquals(renamed, afterRename.getFilesetName());
    assertEquals(initialPO.getOccVersion() + 1, afterRename.getOccVersion().longValue());
    assertEquals(initialPO.getCurrentVersion(), afterRename.getCurrentVersion());
    assertEquals(1, listFilesetVersions(fileset.id()).size());
    assertEquals(2, countFilesetVersionRows(fileset.id()));
    assertEquals(
        properties,
        FilesetMetaService.getInstance()
            .getFilesetByIdentifier(
                NameIdentifier.of(metalakeName, catalogName, schemaName, renamed))
            .properties());
  }

  @TestTemplate
  public void testAlterReportsOptimisticLockConflictAndKeepsWinnerVersion() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_conflict");
    NameIdentifier filesetIdent =
        NameIdentifier.of(metalakeName, catalogName, schemaName, filesetName);
    FilesetEntity filesetEntity =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp");
    FilesetMetaService.getInstance().insertFileset(filesetEntity, true);
    FilesetPO initialPO = getFilesetPO(filesetEntity.id());

    AuditInfo conflictingAuditInfo =
        AuditInfo.builder()
            .withCreator("conflicting-updater")
            .withCreateTime(Instant.now())
            .build();
    FilesetEntity updatedFilesetEntity =
        FilesetEntity.builder()
            .withId(filesetEntity.id())
            .withName(filesetEntity.name())
            .withNamespace(filesetEntity.namespace())
            .withFilesetType(filesetEntity.filesetType())
            .withStorageLocations(ImmutableMap.of(LOCATION_NAME_UNKNOWN, "/tmp-v2"))
            .withComment("comment-v2")
            .withProperties(ImmutableMap.of("version", "2"))
            .withAuditInfo(
                AuditInfo.builder()
                    .withCreator("expected-updater")
                    .withCreateTime(Instant.now())
                    .build())
            .build();

    Assertions.assertThrows(
        OptimisticLockException.class,
        () ->
            FilesetMetaService.getInstance()
                .updateFileset(
                    filesetIdent,
                    e -> {
                      // Commit another alter after the outer call has read its snapshot. The
                      // outer write must then lose the occ_version comparison.
                      updateFilesetUnchecked(
                          filesetIdent,
                          entity ->
                              createFilesetEntity(
                                  entity.id(),
                                  entity.namespace(),
                                  entity.name(),
                                  conflictingAuditInfo,
                                  "/tmp"));
                      return updatedFilesetEntity;
                    }));

    FilesetEntity persistedEntity =
        FilesetMetaService.getInstance().getFilesetByIdentifier(filesetIdent);
    Assertions.assertEquals(conflictingAuditInfo, persistedEntity.auditInfo());
    Assertions.assertEquals("", persistedEntity.comment());
    Assertions.assertNull(persistedEntity.properties());
    Assertions.assertEquals("/tmp", persistedEntity.storageLocations().get(LOCATION_NAME_UNKNOWN));
    Assertions.assertNotEquals(updatedFilesetEntity, persistedEntity);
    FilesetPO currentPO = getFilesetPO(filesetEntity.id());
    // The alter that won changed only the audit info, which fileset_version_info does not store,
    // so it advanced the OCC token alone and the row still points at its original snapshot.
    Assertions.assertEquals(initialPO.getOccVersion() + 1, currentPO.getOccVersion().longValue());
    Assertions.assertEquals(initialPO.getCurrentVersion(), currentPO.getCurrentVersion());
    Assertions.assertEquals(currentPO.getCurrentVersion(), currentPO.getLastVersion());
    Assertions.assertEquals(1, listFilesetVersions(filesetEntity.id()).size());
  }

  @TestTemplate
  public void testOverwriteAdvancesVersionAndRejectsStaleAlter() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_overwrite_occ");
    FilesetEntity original =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp-original");
    FilesetMetaService.getInstance().insertFileset(original, false);
    FilesetPO beforeOverwrite = getFilesetPO(original.id());
    FilesetEntity replacement =
        copyFileset(
            original,
            original.id(),
            original.name(),
            "overwrite winner",
            "/tmp-overwrite",
            original.auditInfo());

    assertThrows(
        OptimisticLockException.class,
        () ->
            FilesetMetaService.getInstance()
                .updateFileset(
                    original.nameIdentifier(),
                    entity -> {
                      insertFilesetUnchecked(replacement, true);
                      FilesetEntity current = (FilesetEntity) entity;
                      return copyFileset(
                          current,
                          current.id(),
                          current.name(),
                          "stale alter",
                          "/tmp-stale",
                          current.auditInfo());
                    }));

    FilesetEntity winner =
        FilesetMetaService.getInstance().getFilesetByIdentifier(original.nameIdentifier());
    FilesetPO afterOverwrite = getFilesetPO(original.id());
    Assertions.assertEquals("overwrite winner", winner.comment());
    Assertions.assertEquals("/tmp-overwrite", winner.storageLocations().get(LOCATION_NAME_UNKNOWN));
    Assertions.assertEquals(
        beforeOverwrite.getCurrentVersion() + 1, afterOverwrite.getCurrentVersion().longValue());
    Assertions.assertEquals(afterOverwrite.getCurrentVersion(), afterOverwrite.getLastVersion());
  }

  @TestTemplate
  public void testNaturalKeyOverwriteUsesPersistedFilesetId() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_natural_key_overwrite");
    FilesetEntity original =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp-original");
    FilesetMetaService.getInstance().insertFileset(original, false);
    FilesetPO beforeOverwrite = getFilesetPO(original.id());
    Map<String, String> replacementLocations =
        ImmutableMap.of(LOCATION_NAME_UNKNOWN, "/tmp-replacement", "archive", "/tmp-archive");
    FilesetEntity replacement =
        FilesetEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(original.name())
            .withNamespace(original.namespace())
            .withFilesetType(original.filesetType())
            .withStorageLocations(replacementLocations)
            .withComment("replacement")
            .withProperties(original.properties())
            .withAuditInfo(original.auditInfo())
            .build();

    FilesetMetaService.getInstance().insertFileset(replacement, true);

    FilesetEntity stored =
        FilesetMetaService.getInstance().getFilesetByIdentifier(original.nameIdentifier());
    FilesetPO afterOverwrite = getFilesetPO(original.id());
    Assertions.assertEquals(original.id(), stored.id());
    Assertions.assertEquals("replacement", stored.comment());
    Assertions.assertEquals(replacementLocations, stored.storageLocations());
    Assertions.assertEquals(
        beforeOverwrite.getCurrentVersion() + 1, afterOverwrite.getCurrentVersion().longValue());
  }

  @TestTemplate
  public void testAlterReportsNoSuchWhenRenamedConcurrently() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_rename_conflict");
    FilesetEntity original =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp");
    FilesetMetaService.getInstance().insertFileset(original, false);
    String renamedName = filesetName + "_winner";
    NameIdentifier renamedIdentifier = NameIdentifier.of(original.namespace(), renamedName);

    assertThrows(
        NoSuchEntityException.class,
        () ->
            FilesetMetaService.getInstance()
                .updateFileset(
                    original.nameIdentifier(),
                    entity -> {
                      updateFilesetUnchecked(
                          original.nameIdentifier(),
                          current ->
                              copyFileset(
                                  current,
                                  current.id(),
                                  renamedName,
                                  "rename winner",
                                  "/tmp",
                                  current.auditInfo()));
                      FilesetEntity current = (FilesetEntity) entity;
                      return copyFileset(
                          current,
                          current.id(),
                          current.name(),
                          "stale alter",
                          "/tmp",
                          current.auditInfo());
                    }));

    assertThrows(
        NoSuchEntityException.class,
        () -> FilesetMetaService.getInstance().getFilesetByIdentifier(original.nameIdentifier()));
    Assertions.assertEquals(
        "rename winner",
        FilesetMetaService.getInstance().getFilesetByIdentifier(renamedIdentifier).comment());
  }

  @TestTemplate
  public void testDeleteRejectsStaleVersionAndKeepsVersions() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_stale_delete");
    FilesetEntity original =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp-v1");
    FilesetMetaService.getInstance().insertFileset(original, false);
    FilesetPO stalePO = getFilesetPO(original.id());

    FilesetMetaService.getInstance()
        .updateFileset(
            original.nameIdentifier(),
            entity -> {
              FilesetEntity current = (FilesetEntity) entity;
              return copyFileset(
                  current,
                  current.id(),
                  current.name(),
                  "winning alter",
                  "/tmp-v2",
                  current.auditInfo());
            });

    assertThrows(
        OptimisticLockException.class,
        () ->
            SessionUtils.doMultipleWithCommit(
                () ->
                    FilesetMetaService.getInstance()
                        .deleteFilesetWithVersion(original.nameIdentifier(), stalePO)));

    FilesetEntity current =
        FilesetMetaService.getInstance().getFilesetByIdentifier(original.nameIdentifier());
    Assertions.assertEquals("winning alter", current.comment());
    Assertions.assertEquals("/tmp-v2", current.storageLocations().get(LOCATION_NAME_UNKNOWN));
    Map<Integer, Long> versions = listFilesetVersions(original.id());
    Assertions.assertEquals(2, versions.size());
    assertVersionActive(versions, 1);
    assertVersionActive(versions, 2);
  }

  /** Verifies that an audit-only winner fences a stale audit-only update without a new snapshot. */
  @TestTemplate
  public void testMetadataOnlyAlterRejectsAStaleUpdate() throws IOException {
    FilesetEntity fileset =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            GravitinoITUtils.genRandomName("tst_fs_metadata_conflict"),
            AUDIT_INFO,
            "/tmp");
    FilesetMetaService service = FilesetMetaService.getInstance();
    service.insertFileset(fileset, false);
    FilesetPO initialPO = getFilesetPO(fileset.id());
    AuditInfo winningAudit =
        AuditInfo.builder().withCreator("winning-updater").withCreateTime(Instant.now()).build();
    AuditInfo staleAudit =
        AuditInfo.builder().withCreator("stale-updater").withCreateTime(Instant.now()).build();

    assertThrows(
        OptimisticLockException.class,
        () ->
            updateFilesetUnchecked(
                fileset.nameIdentifier(),
                current -> {
                  // Commit the winner after the outer update reads, before its CAS executes.
                  updateFilesetUnchecked(
                      current.nameIdentifier(),
                      winner ->
                          copyFileset(
                              winner,
                              winner.id(),
                              winner.name(),
                              winner.comment(),
                              "/tmp",
                              winningAudit));
                  return copyFileset(
                      current, current.id(), current.name(), current.comment(), "/tmp", staleAudit);
                }));

    FilesetEntity stored = service.getFilesetByIdentifier(fileset.nameIdentifier());
    assertEquals(winningAudit, stored.auditInfo());
    assertEquals(fileset.comment(), stored.comment());
    FilesetPO afterConflict = getFilesetPO(fileset.id());
    assertEquals(initialPO.getOccVersion() + 1, afterConflict.getOccVersion().longValue());
    assertEquals(initialPO.getCurrentVersion(), afterConflict.getCurrentVersion());
    assertEquals(initialPO.getLastVersion(), afterConflict.getLastVersion());
    assertEquals(1, countFilesetVersionRows(fileset.id()));
  }

  @TestTemplate
  public void testDeleteRejectsAStaleVersionAfterAMetadataOnlyAlter() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_stale_delete");
    FilesetEntity fileset =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp");
    FilesetMetaService.getInstance().insertFileset(fileset, false);
    FilesetPO stalePO = getFilesetPO(fileset.id());

    // An audit-only alter advances occ_version and deliberately leaves current_version alone. A
    // drop still guarded by current_version would not notice it and would delete a fileset the
    // caller never observed in its current state.
    AuditInfo laterAudit =
        AuditInfo.builder().withCreator("later-updater").withCreateTime(Instant.now()).build();
    updateFilesetUnchecked(
        fileset.nameIdentifier(),
        entity ->
            createFilesetEntity(
                entity.id(), entity.namespace(), entity.name(), laterAudit, "/tmp"));

    FilesetPO afterAlter = getFilesetPO(fileset.id());
    Assertions.assertEquals(stalePO.getCurrentVersion(), afterAlter.getCurrentVersion());
    Assertions.assertEquals(stalePO.getOccVersion() + 1, afterAlter.getOccVersion().longValue());

    Assertions.assertThrows(
        OptimisticLockException.class,
        () ->
            SessionUtils.doMultipleWithCommit(
                () ->
                    FilesetMetaService.getInstance()
                        .deleteFilesetWithVersion(fileset.nameIdentifier(), stalePO)));

    // The stale drop stopped before removing anything.
    Assertions.assertEquals(
        laterAudit.creator(),
        FilesetMetaService.getInstance()
            .getFilesetByIdentifier(fileset.nameIdentifier())
            .auditInfo()
            .creator());
  }

  @TestTemplate
  public void testDeleteReportsNoSuchWhenDeletedConcurrently() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_double_delete");
    FilesetEntity fileset =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp");
    FilesetMetaService.getInstance().insertFileset(fileset, false);
    FilesetPO stalePO = getFilesetPO(fileset.id());

    FilesetMetaService.getInstance().deleteFileset(fileset.nameIdentifier());

    assertThrows(
        NoSuchEntityException.class,
        () ->
            SessionUtils.doMultipleWithCommit(
                () ->
                    FilesetMetaService.getInstance()
                        .deleteFilesetWithVersion(fileset.nameIdentifier(), stalePO)));
  }

  @TestTemplate
  public void testDeleteAndGetReturnsSnapshotProtectedByDeleteCas() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_delete_snapshot");
    FilesetEntity original =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp-v1");
    FilesetMetaService.getInstance().insertFileset(original, false);
    FilesetEntity updated =
        FilesetMetaService.getInstance()
            .updateFileset(
                original.nameIdentifier(),
                entity -> {
                  FilesetEntity current = (FilesetEntity) entity;
                  return copyFileset(
                      current,
                      current.id(),
                      current.name(),
                      "snapshot selected by delete",
                      "/tmp-v2",
                      current.auditInfo());
                });

    FilesetEntity deleted =
        FilesetMetaService.getInstance().deleteFilesetAndGet(original.nameIdentifier());

    Assertions.assertEquals(updated, deleted);
    assertThrows(
        NoSuchEntityException.class,
        () -> FilesetMetaService.getInstance().getFilesetByIdentifier(original.nameIdentifier()));
    Map<Integer, Long> versions = listFilesetVersions(original.id());
    assertVersionSoftDeleted(versions, 1);
    assertVersionSoftDeleted(versions, 2);
  }

  @TestTemplate
  public void testUpdateRollsBackMetadataWhenVersionInsertFails() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_update_rollback");
    FilesetEntity original =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp-v1");
    FilesetMetaService.getInstance().insertFileset(original, false);
    FilesetPO initialPO = getFilesetPO(original.id());
    // fileset_meta carries no storage location, so an over-long storage location name passes the
    // metadata update and only fails once the version snapshot is written. The comment can't be
    // used for this since the entity validation rejects an over-long comment before any write.
    String tooLongLocationName = StringUtils.repeat("l", 300);

    // The value-too-long error of every backend is converted to an IllegalArgumentException
    // without the database error as its cause.
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                FilesetMetaService.getInstance()
                    .updateFileset(
                        original.nameIdentifier(),
                        entity -> {
                          FilesetEntity current = (FilesetEntity) entity;
                          FilesetEntity updated =
                              FilesetEntity.builder()
                                  .withId(current.id())
                                  .withName(current.name())
                                  .withNamespace(current.namespace())
                                  .withFilesetType(current.filesetType())
                                  .withStorageLocations(ImmutableMap.of("valid", "/tmp-v2"))
                                  .withComment("new comment")
                                  .withProperties(current.properties())
                                  .withAuditInfo(current.auditInfo())
                                  .build();
                          // The entity validation rejects the over-long name, so it is set
                          // afterwards to exercise the database error.
                          try {
                            FieldUtils.writeField(
                                updated,
                                "storageLocations",
                                ImmutableMap.of(tooLongLocationName, "/tmp-v2"),
                                true);
                          } catch (IllegalAccessException e) {
                            throw new IllegalStateException(e);
                          }
                          return updated;
                        }));
    Assertions.assertEquals(
        "The fileset entity has a value that exceeds the maximum length of its column.",
        exception.getMessage());
    Assertions.assertNull(exception.getCause());

    FilesetEntity current =
        FilesetMetaService.getInstance().getFilesetByIdentifier(original.nameIdentifier());
    FilesetPO currentPO = getFilesetPO(original.id());
    Assertions.assertEquals(original.comment(), current.comment());
    Assertions.assertEquals(
        original.storageLocations().get(LOCATION_NAME_UNKNOWN),
        current.storageLocations().get(LOCATION_NAME_UNKNOWN));
    Assertions.assertEquals(initialPO.getCurrentVersion(), currentPO.getCurrentVersion());
    Assertions.assertEquals(initialPO.getLastVersion(), currentPO.getLastVersion());
  }

  @TestTemplate
  public void testAlterSkipsVersionsAlreadyStored() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_stale_version");
    FilesetEntity original =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp-v1");
    FilesetMetaService.getInstance().insertFileset(original, false);
    FilesetPO initialPO = getFilesetPO(original.id());

    // A fileset written before the version reset was fixed owns snapshots above the version its
    // metadata row records. The next alter has to start above those, not on top of them.
    FilesetVersionPO staleVersion =
        FilesetVersionPO.builder()
            .withMetalakeId(initialPO.getMetalakeId())
            .withCatalogId(initialPO.getCatalogId())
            .withSchemaId(initialPO.getSchemaId())
            .withFilesetId(initialPO.getFilesetId())
            .withVersion(initialPO.getCurrentVersion() + 1)
            .withFilesetComment("left behind by an older release")
            // Use a different location name from the new snapshot. The legacy row therefore would
            // not cause a unique-key collision; the metadata CAS itself must detect it.
            .withLocationName("legacy-location")
            .withStorageLocation("/tmp-stale")
            .withDeletedAt(0L)
            .build();
    SessionUtils.doWithCommit(
        FilesetVersionMapper.class, mapper -> mapper.insertFilesetVersions(List.of(staleVersion)));

    FilesetEntity altered =
        FilesetMetaService.getInstance()
            .updateFileset(
                original.nameIdentifier(),
                entity -> {
                  FilesetEntity current = (FilesetEntity) entity;
                  return copyFileset(
                      current,
                      current.id(),
                      current.name(),
                      "altered past the stale version",
                      "/tmp-v2",
                      current.auditInfo());
                });

    Assertions.assertEquals("altered past the stale version", altered.comment());
    FilesetPO afterAlter = getFilesetPO(original.id());
    Assertions.assertEquals(
        staleVersion.getVersion() + 1, afterAlter.getCurrentVersion().longValue());
    FilesetEntity reloaded =
        FilesetMetaService.getInstance().getFilesetByIdentifier(original.nameIdentifier());
    Assertions.assertEquals("altered past the stale version", reloaded.comment());
    Assertions.assertEquals("/tmp-v2", reloaded.storageLocations().get(LOCATION_NAME_UNKNOWN));
  }

  @TestTemplate
  public void testOverwriteSkipsVersionsAlreadyStored() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_overwrite_stale_version");
    FilesetEntity original =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp-v1");
    FilesetMetaService.getInstance().insertFileset(original, false);
    FilesetPO initialPO = getFilesetPO(original.id());

    // The same legacy shape the alter path already handles: a snapshot above the version the
    // metadata row records. The overwrite derives its version from that row, so it has to be
    // lifted above the snapshot instead of rewriting it.
    FilesetVersionPO staleVersion =
        FilesetVersionPO.builder()
            .withMetalakeId(initialPO.getMetalakeId())
            .withCatalogId(initialPO.getCatalogId())
            .withSchemaId(initialPO.getSchemaId())
            .withFilesetId(initialPO.getFilesetId())
            .withVersion(initialPO.getCurrentVersion() + 1)
            .withFilesetComment("left behind by an older release")
            .withLocationName(LOCATION_NAME_UNKNOWN)
            .withStorageLocation("/tmp-stale")
            .withDeletedAt(0L)
            .build();
    SessionUtils.doWithCommit(
        FilesetVersionMapper.class, mapper -> mapper.insertFilesetVersions(List.of(staleVersion)));

    FilesetEntity replacement =
        copyFileset(
            original,
            original.id(),
            original.name(),
            "overwritten past the stale version",
            "/tmp-v2",
            original.auditInfo());
    FilesetMetaService.getInstance().insertFileset(replacement, true);

    FilesetPO afterOverwrite = getFilesetPO(original.id());
    Assertions.assertEquals(
        staleVersion.getVersion() + 1, afterOverwrite.getCurrentVersion().longValue());
    FilesetEntity stored =
        FilesetMetaService.getInstance().getFilesetByIdentifier(original.nameIdentifier());
    Assertions.assertEquals("overwritten past the stale version", stored.comment());
    Assertions.assertEquals("/tmp-v2", stored.storageLocations().get(LOCATION_NAME_UNKNOWN));
    // The snapshot that was left behind is untouched at its own version.
    Assertions.assertEquals(
        "/tmp-stale",
        storageLocationOfVersion(initialPO.getFilesetId(), staleVersion.getVersion()));
  }

  @TestTemplate
  public void testNaturalKeyOverwriteRewritesIdentifierProperty() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_overwrite_identifier");
    FilesetEntity original =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp-original");
    FilesetMetaService.getInstance().insertFileset(original, false);

    long replacementId = RandomIdGenerator.INSTANCE.nextId();
    FilesetEntity replacement =
        FilesetEntity.builder()
            .withId(replacementId)
            .withName(original.name())
            .withNamespace(original.namespace())
            .withFilesetType(original.filesetType())
            .withStorageLocations(ImmutableMap.of(LOCATION_NAME_UNKNOWN, "/tmp-replacement"))
            .withComment("replacement")
            .withProperties(
                ImmutableMap.of(
                    StringIdentifier.ID_KEY, StringIdentifier.fromId(replacementId).toString()))
            .withAuditInfo(original.auditInfo())
            .build();

    FilesetMetaService.getInstance().insertFileset(replacement, true);

    // The overwrite keeps the fileset ID the database already had, so the identifier property has
    // to name that ID as well instead of the one the rejected snapshot was built with.
    FilesetEntity stored =
        FilesetMetaService.getInstance().getFilesetByIdentifier(original.nameIdentifier());
    Assertions.assertEquals(original.id(), stored.id());
    Assertions.assertEquals(
        StringIdentifier.fromId(original.id()).toString(),
        stored.properties().get(StringIdentifier.ID_KEY));
  }

  @TestTemplate
  public void testDeleteAndGetRefusesAPreCommitActionItCannotHonor() {
    // Only the fileset path runs the action while the delete can still be rolled back. Any other
    // entity type would run it after the commit, which is the opposite of what callers rely on, so
    // it has to say so instead of doing it anyway.
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () ->
            backend.deleteAndGet(
                NameIdentifier.of(metalakeName, catalogName, schemaName),
                Entity.EntityType.SCHEMA,
                SchemaEntity.class,
                ignored -> {
                  throw new IllegalStateException("not reached");
                }));
  }

  @TestTemplate
  public void testAlterReportsConflictWhenTheNameWasTakenOver() throws IOException {
    String filesetName = GravitinoITUtils.genRandomName("tst_fs_name_taken_over");
    FilesetEntity original =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofFileset(metalakeName, catalogName, schemaName),
            filesetName,
            AUDIT_INFO,
            "/tmp-original");
    FilesetMetaService.getInstance().insertFileset(original, false);

    // The fileset this alter resolved is renamed away and a different one takes over its name. The
    // name still resolves, so the loser is told to retry rather than that the name is gone.
    assertThrows(
        OptimisticLockException.class,
        () ->
            FilesetMetaService.getInstance()
                .updateFileset(
                    original.nameIdentifier(),
                    entity -> {
                      updateFilesetUnchecked(
                          original.nameIdentifier(),
                          current ->
                              copyFileset(
                                  current,
                                  current.id(),
                                  filesetName + "_moved",
                                  "rename winner",
                                  "/tmp-moved",
                                  current.auditInfo()));
                      insertFilesetUnchecked(
                          createFilesetEntity(
                              RandomIdGenerator.INSTANCE.nextId(),
                              original.namespace(),
                              filesetName,
                              AUDIT_INFO,
                              "/tmp-taken-over"),
                          false);
                      FilesetEntity current = (FilesetEntity) entity;
                      return copyFileset(
                          current,
                          current.id(),
                          current.name(),
                          "stale alter",
                          "/tmp-loser",
                          current.auditInfo());
                    }));
  }

  private String storageLocationOfVersion(Long filesetId, Long version) {
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement();
        ResultSet rs =
            statement.executeQuery(
                String.format(
                    "SELECT storage_location FROM fileset_version_info"
                        + " WHERE fileset_id = %d AND version = %d AND deleted_at = 0",
                    filesetId, version))) {
      return rs.next() ? rs.getString("storage_location") : null;
    } catch (SQLException e) {
      throw new RuntimeException("SQL execution failed", e);
    }
  }

  private FilesetPO getFilesetPO(Long filesetId) {
    return SessionUtils.getWithoutCommit(
        FilesetMetaMapper.class, mapper -> mapper.selectFilesetMetaById(filesetId));
  }

  @TestTemplate
  public void testListFilesetLocationsReadsCurrentLiveFilesetsOfTheMetalake() throws IOException {
    FilesetEntity kept = insertFileset(metalakeName, catalogName, schemaName, "kept", "/kept");
    FilesetEntity moved = insertFileset(metalakeName, catalogName, schemaName, "moved", "/old");
    insertFileset(metalakeName, catalogName, schemaName, "dropped", "/dropped");
    updateFilesetUnchecked(
        moved.nameIdentifier(),
        current ->
            copyFileset(
                current, current.id(), current.name(), "moved", "/new", current.auditInfo()));
    FilesetMetaService.getInstance()
        .deleteFileset(
            NameIdentifierUtil.ofFileset(metalakeName, catalogName, schemaName, "dropped"));

    createAndInsertSchema(metalakeName, catalogName, "other_schema");
    insertFileset(metalakeName, catalogName, "other_schema", "in_schema", "/in_schema");
    createAndInsertCatalog(metalakeName, "other_catalog");
    createAndInsertSchema(metalakeName, "other_catalog", schemaName);
    insertFileset(metalakeName, "other_catalog", schemaName, "in_catalog", "/in_catalog");
    String otherMetalake = GravitinoITUtils.genRandomName("tst_other_metalake");
    createAndInsertMakeLake(otherMetalake);
    createAndInsertCatalog(otherMetalake, catalogName);
    createAndInsertSchema(otherMetalake, catalogName, schemaName);
    insertFileset(otherMetalake, catalogName, schemaName, "elsewhere", "/kept");

    Assertions.assertEquals(
        Set.of("/kept", "/new", "/in_schema", "/in_catalog"),
        locations(listAllFilesetLocations(null, null, 100)));
    Assertions.assertEquals(
        locations(listAllFilesetLocations(null, null, 100)),
        locations(listAllFilesetLocations(null, null, 1)));
    Assertions.assertEquals(
        Set.of("/kept", "/new", "/in_schema"),
        locations(listAllFilesetLocations(catalogName, null, 100)));
    Assertions.assertEquals(
        Set.of("/kept", "/new"), locations(listAllFilesetLocations(catalogName, schemaName, 100)));

    List<FilesetLocation> candidates =
        backend.listFilesetLocationsByPath(
            metalakeName, List.of(StorageLocationPath.of("/kept/child")));
    Assertions.assertEquals(Set.of("/kept"), locations(candidates));
    Assertions.assertEquals(kept.nameIdentifier(), candidates.get(0).filesetIdent());
    Assertions.assertEquals(kept.id(), candidates.get(0).filesetId());
    Assertions.assertEquals(Fileset.Type.MANAGED, candidates.get(0).filesetType());
  }

  @TestTemplate
  public void testGetMaxFilesetLocationRowId() throws IOException {
    insertFileset(metalakeName, catalogName, schemaName, "before", "/before");
    long maxRowId = backend.getMaxFilesetLocationRowId();

    Assertions.assertEquals(
        List.of(), backend.listFilesetLocations(metalakeName, null, null, maxRowId, 100));
    insertFileset(metalakeName, catalogName, schemaName, "after", "/after");
    Assertions.assertEquals(
        Set.of("/after"),
        locations(backend.listFilesetLocations(metalakeName, null, null, maxRowId, 100)));
    Assertions.assertTrue(backend.getMaxFilesetLocationRowId() > maxRowId);
  }

  @TestTemplate
  public void testListFilesetLocationsByPathFindsEveryOverlap() throws IOException {
    List<String> stored =
        new ArrayList<>(
            List.of(
                "s3://bucket",
                "s3a://Bucket/",
                "S3N://bucket/a",
                "s3://bucket/a/",
                "s3a://bucket/a/b/c",
                "s3://bucket/ab",
                "s3://other/a",
                "s3://bucket//a//b",
                "s3://bucket/a/./b",
                "s3://bucket/x/../a/b",
                "s3://bucket/a/b//",
                "s3://bucket/a/.",
                "s3://bucket/a_b",
                "s3://bucket/aXb",
                "s3://bucket/a%b",
                "s3://bucket/a!b",
                "s3://bucket/a\\b",
                "s3://bucket/a b/c",
                "s3://bucket/A",
                "abfs://c@acct.dfs.core.windows.net/a",
                "wasbs://c@Acct.blob.core.windows.net/a/b",
                "abfss://d@acct.dfs.core.windows.net/a",
                "file:/",
                "file:///",
                "file:/data/a",
                "file:///data/a/b",
                "file://localhost/data",
                "file://localhost",
                "hdfs://nn/data",
                "hdfs://NN:8020/data/a",
                "hdfs://nn:9000/data",
                "hdfs:///data/a",
                "hdfs://nn:8020",
                "gs://bucket/a",
                "/data",
                "/data/a/",
                "/",
                "data/a",
                "s3:bucket/a",
                "my_fs://bucket/a",
                "c:/data/a"));
    String[] prefixes = {"s3://bucket", "s3a://BUCKET", "file:", "hdfs://nn:8020", ""};
    String[] segments = {"a", "ab", "a_", "a%", "b", ".", "..", "", "!"};
    Random random = new Random(16002);
    for (int i = 0; i < 100; i++) {
      StringBuilder location = new StringBuilder(prefixes[random.nextInt(prefixes.length)]);
      for (int depth = random.nextInt(4); depth >= 0; depth--) {
        location.append('/').append(segments[random.nextInt(segments.length)]);
      }
      stored.add(location.toString());
    }
    for (int i = 0; i < stored.size(); i++) {
      insertFileset(metalakeName, catalogName, schemaName, "fs" + i, stored.get(i));
    }

    List<FilesetLocation> all = listAllFilesetLocations(null, null, 50);
    Assertions.assertEquals(stored.size(), all.size());
    for (String target : stored) {
      StorageLocationPath path = StorageLocationPath.of(target);
      Assertions.assertEquals(
          overlapping(all, path),
          overlapping(backend.listFilesetLocationsByPath(metalakeName, List.of(path)), path),
          target);
    }

    // The filter in SQL narrows the candidates, it does not return every location.
    Set<String> candidates =
        locations(
            backend.listFilesetLocationsByPath(
                metalakeName, List.of(StorageLocationPath.of("s3://bucket/a_b"))));
    Assertions.assertTrue(candidates.contains("s3://bucket/a_b"));
    Assertions.assertFalse(candidates.contains("s3://bucket/aXb"));
    Assertions.assertFalse(candidates.contains("s3://bucket/ab"));
    Assertions.assertFalse(candidates.contains("gs://bucket/a"));
  }

  @TestTemplate
  public void testOverlappingCreatesInDifferentSchemasWaitForEachOther() throws Exception {
    EntityStore store = prepareRacingSchemas();
    FilesetEntity first = filesetAt(schemaName, "first", Fileset.Type.MANAGED, "s3://b/data");
    FilesetEntity second = filesetAt("s2", "second", Fileset.Type.MANAGED, "s3://b/data/inner");

    raceUnderMetalakeLock(
        afterCheck -> createUnlessOverlapping(store, first, afterCheck),
        afterCheck -> createUnlessOverlapping(store, second, afterCheck));

    assertTrue(backend.exists(first.nameIdentifier(), Entity.EntityType.FILESET));
    assertFalse(backend.exists(second.nameIdentifier(), Entity.EntityType.FILESET));
  }

  @TestTemplate
  public void testCreateWaitsForAConversionOfAnOverlappingFileset() throws Exception {
    EntityStore store = prepareRacingSchemas();
    FilesetEntity converted =
        filesetAt(schemaName, "converted", Fileset.Type.EXTERNAL, "s3://b/data");
    backend.insert(converted, false);
    FilesetEntity created = filesetAt("s2", "created", Fileset.Type.EXTERNAL, "s3://b/data/inner");

    raceUnderMetalakeLock(
        afterCheck -> convertUnlessOverlapping(store, converted, afterCheck),
        afterCheck -> createUnlessOverlapping(store, created, afterCheck));

    assertEquals(Fileset.Type.MANAGED, loadFileset(converted).filesetType());
    assertFalse(backend.exists(created.nameIdentifier(), Entity.EntityType.FILESET));
  }

  @TestTemplate
  public void testConversionWaitsForACreateOfAnOverlappingFileset() throws Exception {
    EntityStore store = prepareRacingSchemas();
    FilesetEntity converted =
        filesetAt(schemaName, "converted", Fileset.Type.EXTERNAL, "s3://b/data");
    backend.insert(converted, false);
    FilesetEntity created = filesetAt("s2", "created", Fileset.Type.EXTERNAL, "s3://b/data/inner");

    raceUnderMetalakeLock(
        afterCheck -> createUnlessOverlapping(store, created, afterCheck),
        afterCheck -> convertUnlessOverlapping(store, converted, afterCheck));

    assertTrue(backend.exists(created.nameIdentifier(), Entity.EntityType.FILESET));
    assertEquals(Fileset.Type.EXTERNAL, loadFileset(converted).filesetType());
  }

  @TestTemplate
  public void testExactlyOneOfManyConcurrentOverlappingCreatesSucceeds() throws Exception {
    EntityStore store = prepareRacingSchemas();
    int writers = 4;
    ExecutorService executor = Executors.newFixedThreadPool(writers);
    try {
      for (int round = 0; round < 10; round++) {
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> creates = new ArrayList<>();
        for (int writer = 0; writer < writers; writer++) {
          FilesetEntity fileset =
              filesetAt(
                  writer % 2 == 0 ? schemaName : "s2",
                  "f" + round + "_" + writer,
                  Fileset.Type.MANAGED,
                  "s3://b/round" + round);
          creates.add(
              executor.submit(
                  () -> {
                    start.await();
                    createUnlessOverlapping(store, fileset, () -> {});
                    return null;
                  }));
        }
        start.countDown();

        int succeeded = 0;
        for (Future<?> create : creates) {
          try {
            create.get(30, TimeUnit.SECONDS);
            succeeded++;
          } catch (ExecutionException e) {
            // A deadlock or a lock wait timeout would surface as another exception.
            assertInstanceOf(FilesetLocationOverlapException.class, e.getCause());
          }
        }
        assertEquals(1, succeeded, "round " + round);
      }
    } finally {
      executor.shutdownNow();
    }
  }

  /** A write that runs a callback after it checked the locations and before it stores them. */
  private interface CheckedWrite {
    void run(Runnable afterCheck) throws IOException;
  }

  private EntityStore prepareRacingSchemas() throws Exception {
    createAndInsertSchema(metalakeName, catalogName, "s2");
    Config config = new Config(false) {};
    RelationalEntityStore store = new RelationalEntityStore();
    FieldUtils.writeField(store, "backend", backend, true);
    FieldUtils.writeField(store, "cache", new NoOpsCache(config), true);
    return store;
  }

  private FilesetEntity filesetAt(String schema, String name, Fileset.Type type, String location) {
    return FilesetEntity.builder()
        .withId(RandomIdGenerator.INSTANCE.nextId())
        .withName(name)
        .withNamespace(NamespaceUtil.ofFileset(metalakeName, catalogName, schema))
        .withFilesetType(type)
        .withStorageLocations(ImmutableMap.of(LOCATION_NAME_UNKNOWN, location))
        .withAuditInfo(AUDIT_INFO)
        .build();
  }

  private FilesetEntity loadFileset(FilesetEntity fileset) throws IOException {
    return backend.get(fileset.nameIdentifier(), Entity.EntityType.FILESET);
  }

  private void createUnlessOverlapping(
      EntityStore store, FilesetEntity fileset, Runnable afterCheck) throws IOException {
    new FilesetLocationOverlapChecker(store)
        .writeIfNotOverlapping(
            fileset.nameIdentifier(),
            fileset.id(),
            fileset.filesetType(),
            fileset.storageLocations().values(),
            () -> {
              afterCheck.run();
              store.put(fileset, false);
              return null;
            });
  }

  private void convertUnlessOverlapping(
      EntityStore store, FilesetEntity fileset, Runnable afterCheck) throws IOException {
    store.executeWithMetalakeLock(
        metalakeName,
        () ->
            store.update(
                fileset.nameIdentifier(),
                FilesetEntity.class,
                Entity.EntityType.FILESET,
                existing -> {
                  try {
                    new FilesetLocationOverlapChecker(store)
                        .checkNewLocations(
                            existing.nameIdentifier(),
                            existing.id(),
                            Fileset.Type.MANAGED,
                            existing.storageLocations().values());
                  } catch (IOException e) {
                    throw new UncheckedIOException(e);
                  }
                  afterCheck.run();
                  return FilesetEntity.builder()
                      .withId(existing.id())
                      .withName(existing.name())
                      .withNamespace(existing.namespace())
                      .withFilesetType(Fileset.Type.MANAGED)
                      .withStorageLocations(existing.storageLocations())
                      .withProperties(existing.properties())
                      .withAuditInfo(existing.auditInfo())
                      .build();
                }));
  }

  // Holds the first write between its check and its write, and expects the second one, which
  // overlaps it, to wait and then to be rejected.
  private void raceUnderMetalakeLock(CheckedWrite first, CheckedWrite second) throws Exception {
    CountDownLatch checked = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> winner =
          executor.submit(
              () -> {
                first.run(
                    () -> {
                      checked.countDown();
                      awaitUninterruptibly(release);
                    });
                return null;
              });
      assertTrue(checked.await(30, TimeUnit.SECONDS));
      Future<?> loser =
          executor.submit(
              () -> {
                second.run(() -> {});
                return null;
              });
      assertThrows(TimeoutException.class, () -> loser.get(300, TimeUnit.MILLISECONDS));
      release.countDown();

      winner.get(30, TimeUnit.SECONDS);
      ExecutionException rejection =
          assertThrows(ExecutionException.class, () -> loser.get(30, TimeUnit.SECONDS));
      assertInstanceOf(FilesetLocationOverlapException.class, rejection.getCause());
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  private static void awaitUninterruptibly(CountDownLatch latch) {
    try {
      assertTrue(latch.await(30, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private FilesetEntity insertFileset(
      String metalake, String catalog, String schema, String name, String location)
      throws IOException {
    FilesetEntity fileset =
        copyFileset(
            createFilesetEntity(
                RandomIdGenerator.INSTANCE.nextId(),
                NamespaceUtil.ofFileset(metalake, catalog, schema),
                name,
                AUDIT_INFO),
            RandomIdGenerator.INSTANCE.nextId(),
            name,
            "comment",
            location,
            AUDIT_INFO);
    backend.insert(fileset, false);
    return fileset;
  }

  private List<FilesetLocation> listAllFilesetLocations(String catalog, String schema, int pageSize)
      throws IOException {
    List<FilesetLocation> all = new ArrayList<>();
    long afterRowId = 0;
    List<FilesetLocation> page;
    do {
      page = backend.listFilesetLocations(metalakeName, catalog, schema, afterRowId, pageSize);
      all.addAll(page);
      afterRowId = page.isEmpty() ? afterRowId : page.get(page.size() - 1).rowId();
    } while (page.size() == pageSize);
    return all;
  }

  private static Set<String> locations(List<FilesetLocation> filesetLocations) {
    return filesetLocations.stream().map(FilesetLocation::location).collect(Collectors.toSet());
  }

  private static Set<Long> overlapping(
      List<FilesetLocation> filesetLocations, StorageLocationPath path) {
    return filesetLocations.stream()
        .filter(candidate -> path.overlaps(StorageLocationPath.of(candidate.location())))
        .map(FilesetLocation::filesetId)
        .collect(Collectors.toSet());
  }

  private FilesetEntity copyFileset(
      FilesetEntity source,
      Long id,
      String name,
      String comment,
      String location,
      AuditInfo auditInfo) {
    return FilesetEntity.builder()
        .withId(id)
        .withName(name)
        .withNamespace(source.namespace())
        .withFilesetType(source.filesetType())
        .withStorageLocations(ImmutableMap.of(LOCATION_NAME_UNKNOWN, location))
        .withComment(comment)
        .withProperties(source.properties())
        .withAuditInfo(auditInfo)
        .build();
  }

  private void updateFilesetUnchecked(
      NameIdentifier identifier, Function<FilesetEntity, FilesetEntity> updater) {
    try {
      FilesetMetaService.getInstance().updateFileset(identifier, updater);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private void insertFilesetUnchecked(FilesetEntity fileset, boolean overwrite) {
    try {
      FilesetMetaService.getInstance().insertFileset(fileset, overwrite);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }
}
