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
import com.google.common.collect.Lists;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.meta.GroupEntity;
import org.apache.gravitino.meta.UserEntity;
import org.apache.gravitino.metrics.Monitored;
import org.apache.gravitino.storage.relational.mapper.GroupMetaMapper;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper;
import org.apache.gravitino.storage.relational.mapper.OwnerMetaSQLProviderFactory;
import org.apache.gravitino.storage.relational.mapper.UserMetaMapper;
import org.apache.gravitino.storage.relational.po.GroupOwnerRelPO;
import org.apache.gravitino.storage.relational.po.GroupPO;
import org.apache.gravitino.storage.relational.po.OwnerRelForDeletion;
import org.apache.gravitino.storage.relational.po.OwnerRelPO;
import org.apache.gravitino.storage.relational.po.UserOwnerRelPO;
import org.apache.gravitino.storage.relational.po.UserPO;
import org.apache.gravitino.storage.relational.po.auth.OwnerInfo;
import org.apache.gravitino.storage.relational.session.SqlSessions;
import org.apache.gravitino.storage.relational.utils.POConverters;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.NameIdentifierUtil;

/** This class is an utilization class to retrieve owner relation. */
public class OwnerMetaService {

  private static final int OWNER_BATCH_SIZE = 500;
  private static final OwnerMetaService INSTANCE = new OwnerMetaService();

  private OwnerMetaService() {}

  public static OwnerMetaService getInstance() {
    return INSTANCE;
  }

  @Monitored(metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME, baseMetricName = "getOwner")
  public Optional<Entity> getOwner(NameIdentifier identifier, Entity.EntityType type) {
    if (type == Entity.EntityType.KNOWLEDGE_BASE_ARTICLE) {
      return SqlSessions.hasActiveSession()
          ? getArticleOwner(identifier)
          : SqlSessions.readSnapshot(() -> getArticleOwner(identifier));
    }

    Long entityId = EntityIdService.getEntityId(identifier, type);

    UserPO userPO =
        SessionUtils.getWithoutCommit(
            OwnerMetaMapper.class,
            mapper -> mapper.selectUserOwnerMetaByMetadataObjectIdAndType(entityId, type.name()));

    if (userPO != null) {
      return Optional.of(
          POConverters.fromUserPO(
              userPO,
              Collections.emptyList(),
              AuthorizationUtils.ofUserNamespace(NameIdentifierUtil.getMetalake(identifier))));
    }

    GroupPO groupPO =
        SessionUtils.getWithoutCommit(
            OwnerMetaMapper.class,
            mapper -> mapper.selectGroupOwnerMetaByMetadataObjectIdAndType(entityId, type.name()));

    if (groupPO != null) {
      return Optional.of(
          POConverters.fromGroupPO(
              groupPO,
              Collections.emptyList(),
              AuthorizationUtils.ofGroupNamespace(NameIdentifierUtil.getMetalake(identifier))));
    }

    return Optional.empty();
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "batchGetOwner")
  public List<RelationalEntity<?>> batchGetOwner(
      List<NameIdentifier> identifiers, Entity.EntityType type) {
    if (CollectionUtils.isEmpty(identifiers)) {
      return new ArrayList<>();
    }
    String metalake = NameIdentifierUtil.getMetalake(identifiers.get(0));
    for (NameIdentifier identifier : identifiers) {
      Preconditions.checkArgument(
          Objects.equals(NameIdentifierUtil.getMetalake(identifier), metalake),
          "identifiers should in one metalake");
    }
    Map<Long, NameIdentifier> nameIdentifierMap = new HashMap<>();
    for (NameIdentifier identifier : identifiers) {
      long id = EntityIdService.getEntityId(identifier, type);
      nameIdentifierMap.put(id, identifier);
    }
    return listOwnersByObjectIds(metalake, nameIdentifierMap, type);
  }

  /**
   * Loads user and group owners for live objects of one type in a metalake. The caller must resolve
   * each ID and its identifier in the same snapshot. Objects without an owner are omitted.
   */
  public List<RelationalEntity<?>> listOwnersByObjectIds(
      String metalake, Map<Long, NameIdentifier> nameIdentifierMap, Entity.EntityType type) {
    List<RelationalEntity<?>> result = new ArrayList<>();
    for (List<Long> ids :
        Lists.partition(List.copyOf(nameIdentifierMap.keySet()), OWNER_BATCH_SIZE)) {
      collectOwnersByObjectIds(metalake, nameIdentifierMap, type, ids, result);
    }
    return result;
  }

  @Monitored(metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME, baseMetricName = "setOwner")
  public void setOwner(
      NameIdentifier entity,
      Entity.EntityType entityType,
      NameIdentifier owner,
      Entity.EntityType ownerType) {
    String metalake = NameIdentifierUtil.getMetalake(entity);
    long metalakeId = MetalakeMetaService.getInstance().getMetalakeIdByName(metalake);

    Long entityId = EntityIdService.getEntityId(entity, entityType);
    Long ownerId = EntityIdService.getEntityId(owner, ownerType);

    OwnerRelPO ownerRelPO =
        POConverters.initializeOwnerRelPOsWithVersion(
            metalakeId, ownerType.name(), ownerId, entityType.name(), entityId);
    String metadataObjectType =
        NameIdentifierUtil.toMetadataObjectForRead(entity, entityType).type().name();
    assignOwner(
        metalake,
        metalakeId,
        owner,
        ownerType,
        ownerId,
        List.of(entityId),
        entityType,
        () ->
            retireOwners(
                List.of(new OwnerRelForDeletion(entityId, metadataObjectType)),
                mapper ->
                    mapper.softDeleteOwnerRelByMetadataObjectIdAndType(
                        entityId, metadataObjectType)),
        () ->
            SessionUtils.doWithoutCommit(
                OwnerMetaMapper.class, mapper -> mapper.insertOwnerRel(ownerRelPO)));
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "batchSetOwner")
  public void batchSetOwners(
      List<NameIdentifier> ownedObjects,
      Entity.EntityType ownedObjectType,
      NameIdentifier ownerIdent,
      Entity.EntityType ownerType) {
    if (CollectionUtils.isEmpty(ownedObjects)) {
      return;
    }

    String metalake = NameIdentifierUtil.getMetalake(ownedObjects.get(0));
    for (NameIdentifier entity : ownedObjects) {
      Preconditions.checkArgument(
          Objects.equals(NameIdentifierUtil.getMetalake(entity), metalake),
          "All owned objects must be in the same metalake");
    }

    long metalakeId = MetalakeMetaService.getInstance().getMetalakeIdByName(metalake);
    Long ownerId = EntityIdService.getEntityId(ownerIdent, ownerType);

    // Resolve every object first and write in stable id order, so two batches that overlap take
    // the same row locks in the same order and cannot deadlock each other.
    List<Long> entityIds = new ArrayList<>(ownedObjects.size());
    for (NameIdentifier entity : ownedObjects) {
      entityIds.add(EntityIdService.getEntityId(entity, ownedObjectType));
    }
    entityIds.sort(Comparator.naturalOrder());
    String metadataObjectType =
        NameIdentifierUtil.toMetadataObjectForRead(ownedObjects.get(0), ownedObjectType)
            .type()
            .name();

    List<OwnerRelForDeletion> deletions = new ArrayList<>(entityIds.size());
    List<OwnerRelPO> ownerRelPOs = new ArrayList<>(entityIds.size());
    for (Long entityId : entityIds) {
      deletions.add(new OwnerRelForDeletion(entityId, metadataObjectType));
      ownerRelPOs.add(
          POConverters.initializeOwnerRelPOsWithVersion(
              metalakeId, ownerType.name(), ownerId, ownedObjectType.name(), entityId));
    }

    assignOwner(
        metalake,
        metalakeId,
        ownerIdent,
        ownerType,
        ownerId,
        entityIds,
        ownedObjectType,
        () ->
            retireOwners(
                deletions, mapper -> mapper.batchSoftDeleteOwnerRelByMetadataObjects(deletions)),
        () ->
            SessionUtils.doWithoutCommit(
                OwnerMetaMapper.class, mapper -> mapper.batchInsertOwnerRels(ownerRelPOs)));
  }

  private Optional<Entity> getArticleOwner(NameIdentifier identifier) {
    Entity.EntityType type = Entity.EntityType.KNOWLEDGE_BASE_ARTICLE;
    long articleId = EntityIdService.getEntityId(identifier, type);
    OwnerInfo assignment =
        SessionUtils.getWithoutCommit(
            OwnerMetaMapper.class,
            mapper -> mapper.selectOwnerByMetadataObjectIdAndType(articleId, type.name()));
    if (assignment == null) {
      return Optional.empty();
    }
    String metalake = NameIdentifierUtil.getMetalake(identifier);
    long ownerId = assignment.getOwnerId();
    return switch (Owner.Type.valueOf(assignment.getOwnerType())) {
      case USER ->
          Optional.ofNullable(
                  SessionUtils.getWithoutCommit(
                      UserMetaMapper.class, m -> m.selectUserMetaById(ownerId)))
              .map(
                  user ->
                      POConverters.fromUserPO(
                          user,
                          Collections.emptyList(),
                          AuthorizationUtils.ofUserNamespace(metalake)));
      case GROUP ->
          Optional.ofNullable(
                  SessionUtils.getWithoutCommit(
                      GroupMetaMapper.class, m -> m.selectGroupMetaById(ownerId)))
              .map(
                  group ->
                      POConverters.fromGroupPO(
                          group,
                          Collections.emptyList(),
                          AuthorizationUtils.ofGroupNamespace(metalake)));
    };
  }

  private void collectOwnersByObjectIds(
      String metalake,
      Map<Long, NameIdentifier> nameIdentifierMap,
      Entity.EntityType type,
      List<Long> entityIds,
      List<RelationalEntity<?>> result) {
    // Get user owners
    List<UserOwnerRelPO> userPOList =
        SessionUtils.getWithoutCommit(
            OwnerMetaMapper.class,
            mapper ->
                mapper.batchSelectUserOwnerMetaByMetadataObjectIdAndType(entityIds, type.name()));
    if (CollectionUtils.isNotEmpty(userPOList)) {
      userPOList.forEach(
          userPO -> {
            UserEntity userEntity =
                POConverters.fromUserPO(
                    userPO, Collections.emptyList(), AuthorizationUtils.ofUserNamespace(metalake));
            result.add(
                new RelationalEntity<>(
                    SupportsRelationOperations.Type.OWNER_REL,
                    nameIdentifierMap.get(userPO.getMetadataObjectId()),
                    type,
                    userEntity));
          });
    }

    // Get group owners
    List<GroupOwnerRelPO> groupPOList =
        SessionUtils.getWithoutCommit(
            OwnerMetaMapper.class,
            mapper ->
                mapper.batchSelectGroupOwnerMetaByMetadataObjectIdAndType(entityIds, type.name()));
    if (CollectionUtils.isNotEmpty(groupPOList)) {
      groupPOList.forEach(
          groupPO -> {
            GroupEntity groupEntity =
                POConverters.fromGroupPO(
                    groupPO,
                    Collections.emptyList(),
                    AuthorizationUtils.ofGroupNamespace(metalake));
            result.add(
                new RelationalEntity<>(
                    SupportsRelationOperations.Type.OWNER_REL,
                    nameIdentifierMap.get(groupPO.getMetadataObjectId()),
                    type,
                    groupEntity));
          });
    }
  }

  /**
   * Serializes assignments on the owned object's row, including the first assignment when no owner
   * relation exists. The metalake is locked first to fence cascade deletion; object rows are locked
   * in stable ID order; the principal is then fenced before owner relations change.
   */
  private void assignOwner(
      String metalake,
      long metalakeId,
      NameIdentifier owner,
      Entity.EntityType ownerType,
      long ownerId,
      List<Long> entityIds,
      Entity.EntityType ownedObjectType,
      Runnable retirePreviousOwners,
      Runnable insertOwners) {
    SessionUtils.doMultipleWithCommit(
        () ->
            lockMetalakeForOwnerWrite(
                metalake, metalakeId, ownedObjectType == Entity.EntityType.METALAKE),
        () -> lockOwnedObjectsForOwnerWrite(entityIds, ownedObjectType, metalakeId),
        () -> lockPrincipalForOwnerWrite(owner, ownerType, ownerId, metalakeId),
        retirePreviousOwners,
        insertOwners);
  }

  private void retireOwners(
      List<OwnerRelForDeletion> deletions, Consumer<OwnerMetaMapper> retireInOneStatement) {
    SessionUtils.doWithoutCommit(
        OwnerMetaMapper.class,
        mapper -> {
          if (OwnerMetaSQLProviderFactory.requiresRetiredAtLookup()) {
            mapper.retireOwnerRelsNotBefore(
                deletions, mapper.selectLatestOwnerRetiredAt(deletions) + 1);
          } else {
            retireInOneStatement.accept(mapper);
          }
        });
  }

  private void lockMetalakeForOwnerWrite(String metalake, long metalakeId, boolean exclusive) {
    OccWriteSupport.lockParentForChildWrite(
        metalake,
        Entity.EntityType.METALAKE,
        () ->
            SessionUtils.getWithoutCommit(
                MetalakeMetaMapper.class,
                mapper ->
                    exclusive
                        ? mapper.selectMetalakeMetaByIdForUpdate(metalakeId)
                        : mapper.selectMetalakeMetaByIdForShare(metalakeId)),
        null,
        current -> Objects.equals(current.getMetalakeName(), metalake));
  }

  private void lockOwnedObjectsForOwnerWrite(
      List<Long> entityIds, Entity.EntityType entityType, long metalakeId) {
    if (entityType == Entity.EntityType.METALAKE) {
      return;
    }
    for (Long entityId : entityIds) {
      OccWriteSupport.lockParentForChildWrite(
          String.valueOf(entityId),
          entityType,
          () ->
              SessionUtils.getWithoutCommit(
                  OwnerMetaMapper.class,
                  mapper ->
                      mapper.selectMetadataObjectIdForUpdate(entityId, metalakeId, entityType)),
          null,
          current -> Objects.equals(current, entityId));
    }
  }

  private void lockPrincipalForOwnerWrite(
      NameIdentifier owner, Entity.EntityType ownerType, long ownerId, long metalakeId) {
    switch (ownerType) {
      case USER:
        OccWriteSupport.lockParentForChildWrite(
            owner.name(),
            ownerType,
            () ->
                SessionUtils.getWithoutCommit(
                    UserMetaMapper.class, mapper -> mapper.selectUserMetaByIdForShare(ownerId)),
            null,
            current ->
                Objects.equals(current.getMetalakeId(), metalakeId)
                    && Objects.equals(current.getUserName(), owner.name()));
        return;
      case GROUP:
        OccWriteSupport.lockParentForChildWrite(
            owner.name(),
            ownerType,
            () ->
                SessionUtils.getWithoutCommit(
                    GroupMetaMapper.class, mapper -> mapper.selectGroupMetaByIdForShare(ownerId)),
            null,
            current ->
                Objects.equals(current.getMetalakeId(), metalakeId)
                    && Objects.equals(current.getGroupName(), owner.name()));
        return;
      default:
        throw new IllegalArgumentException("Unsupported owner type: " + ownerType);
    }
  }
}
