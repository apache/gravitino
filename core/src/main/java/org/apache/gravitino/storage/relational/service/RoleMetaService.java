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
 * Unless required by applicable law or agreed in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.storage.relational.service;

import static org.apache.gravitino.metrics.source.MetricsSource.GRAVITINO_RELATIONAL_STORE_METRIC_NAME;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.ConcurrentModificationException;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.HasIdentifier;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.exceptions.IllegalRoleException;
import org.apache.gravitino.exceptions.InUseException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchRoleException;
import org.apache.gravitino.meta.NamespacedEntityId;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.meta.UserEntity;
import org.apache.gravitino.metrics.Monitored;
import org.apache.gravitino.storage.relational.mapper.GroupRoleRelMapper;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper;
import org.apache.gravitino.storage.relational.mapper.PolicyRoleRelMapper;
import org.apache.gravitino.storage.relational.mapper.RoleMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SecurableObjectMapper;
import org.apache.gravitino.storage.relational.mapper.UserRoleRelMapper;
import org.apache.gravitino.storage.relational.po.MetalakePO;
import org.apache.gravitino.storage.relational.po.RolePO;
import org.apache.gravitino.storage.relational.po.SecurableObjectPO;
import org.apache.gravitino.storage.relational.utils.ExceptionUtils;
import org.apache.gravitino.storage.relational.utils.POConverters;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The service class for role metadata. It provides the basic database operations for role. */
public class RoleMetaService {
  private static final Logger LOG = LoggerFactory.getLogger(RoleMetaService.class);
  private static final RoleMetaService INSTANCE = new RoleMetaService();

  public static RoleMetaService getInstance() {
    return INSTANCE;
  }

  private RoleMetaService() {}

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getRoleIdByMetalakeIdAndName")
  public Long getRoleIdByMetalakeIdAndName(Long metalakeId, String roleName) {
    Long roleId =
        SessionUtils.getWithoutCommit(
            RoleMetaMapper.class,
            mapper -> mapper.selectRoleIdByMetalakeIdAndName(metalakeId, roleName));

    if (roleId == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.ROLE.name().toLowerCase(),
          roleName);
    }
    return roleId;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listRolesByUserId")
  public List<RolePO> listRolesByUserId(Long userId) {
    return SessionUtils.getWithoutCommit(
        RoleMetaMapper.class, mapper -> mapper.listRolesByUserId(userId));
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listRolesByUserIdent")
  public List<RoleEntity> listRolesByUserIdent(NameIdentifier userIdent) {
    UserEntity user = UserMetaService.getInstance().getUserByIdentifier(userIdent);
    String metalake = NameIdentifierUtil.getMetalake(userIdent);
    List<RolePO> rolePOs = listRolesByUserId(user.id());
    return rolePOs.stream()
        .map(
            po ->
                POConverters.fromRolePO(
                    po, Collections.emptyList(), AuthorizationUtils.ofRoleNamespace(metalake)))
        .collect(Collectors.toList());
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listRolesByMetadataObject")
  public List<RoleEntity> listRolesByMetadataObject(
      NameIdentifier metadataObjectIdent, Entity.EntityType metadataObjectType, boolean allFields) {
    String metalake = NameIdentifierUtil.getMetalake(metadataObjectIdent);
    MetadataObject metadataObject =
        NameIdentifierUtil.toMetadataObjectForRead(metadataObjectIdent, metadataObjectType);
    long metadataObjectId = EntityIdService.getEntityId(metadataObjectIdent, metadataObjectType);
    List<RolePO> rolePOs =
        allFields
            ? SessionUtils.getWithoutCommitFresh(
                RoleMetaMapper.class,
                mapper ->
                    mapper.listRolesWithPrivilegesByMetadataObjectIdAndType(
                        metadataObjectId, metadataObject.type().name()))
            : SessionUtils.getWithoutCommit(
                RoleMetaMapper.class,
                mapper ->
                    mapper.listRolesByMetadataObjectIdAndType(
                        metadataObjectId, metadataObject.type().name()));
    return rolePOs.stream()
        .map(
            po -> {
              if (allFields) {
                return POConverters.fromRolePO(
                    po, listSecurableObjects(po), AuthorizationUtils.ofRoleNamespace(metalake));
              } else {
                return POConverters.fromRolePO(
                    po, Collections.emptyList(), AuthorizationUtils.ofRoleNamespace(metalake));
              }
            })
        .collect(Collectors.toList());
  }

  /**
   * Lists roles with direct privileges on the requested resource only.
   *
   * @param identifier the resource identifier
   * @param entityType the storage entity type
   * @return roles containing only the requested resource's privilege entry
   */
  public List<RoleEntity> listRolesWithResourcePrivileges(
      NameIdentifier identifier, Entity.EntityType entityType) {
    MetadataObject object = NameIdentifierUtil.toMetadataObjectForRead(identifier, entityType);
    long objectId = EntityIdService.getEntityId(identifier, entityType);
    List<RolePO> roles =
        SessionUtils.getWithoutCommitFresh(
            RoleMetaMapper.class,
            mapper -> mapper.listRolesWithResourcePrivileges(objectId, object.type().name()));
    Namespace namespace =
        AuthorizationUtils.ofRoleNamespace(NameIdentifierUtil.getMetalake(identifier));
    return roles.stream()
        .map(
            role ->
                POConverters.fromRolePO(
                    role,
                    role.requireSecurableObjectPOs().stream()
                        .map(
                            po ->
                                POConverters.fromSecurableObjectPO(
                                    object.fullName(), po, object.type()))
                        .collect(Collectors.toList()),
                    namespace))
        .collect(Collectors.toList());
  }

  /**
   * Applies resource-scoped privilege transformations and commits all changed relations together.
   *
   * @param resource the affected resource
   * @param type the resource type
   * @param changes per-role transformations
   * @return errors keyed by role name
   */
  public Map<String, Exception> updateResourcePrivileges(
      NameIdentifier resource,
      Entity.EntityType type,
      Map<String, Function<RoleEntity, RoleEntity>> changes) {
    Map<String, Exception> failures = new LinkedHashMap<>();
    if (changes.isEmpty()) {
      return failures;
    }
    String metalake = NameIdentifierUtil.getMetalake(resource);
    NamespacedEntityId identity = EntityIdService.getEntityIds(resource, type);
    long metalakeId =
        EntityIdService.getEntityId(NameIdentifier.of(metalake), Entity.EntityType.METALAKE);
    MetadataObject object = NameIdentifierUtil.toMetadataObjectForRead(resource, type);
    List<String> names = Lists.newArrayList(changes.keySet());
    List<RolePO> snapshots =
        SessionUtils.getWithoutCommitFresh(
            RoleMetaMapper.class, mapper -> mapper.listRolePrivilegeSnapshots(metalakeId, names));
    Map<String, RolePO> byName =
        snapshots.stream().collect(Collectors.toMap(RolePO::getRoleName, role -> role));
    List<RolePO> updated = Lists.newArrayList();
    List<SecurableObjectPO> added = Lists.newArrayList();
    List<SecurableObjectPO> removed = Lists.newArrayList();
    for (String name : names) {
      try {
        RolePO snapshot = byName.get(name);
        if (snapshot == null) {
          throw new NoSuchRoleException("Role %s does not exist in metalake %s", name, metalake);
        }
        RoleEntity before =
            POConverters.fromRolePO(
                snapshot,
                listSecurableObjects(snapshot),
                AuthorizationUtils.ofRoleNamespace(metalake));
        RoleEntity after = changes.get(name).apply(before);
        if (after.equals(before)) {
          continue;
        }
        RolePO write = POConverters.updateRolePOWithVersion(snapshot, after);
        after.securableObjects().stream()
            .filter(
                grant ->
                    grant.type() == object.type() && grant.fullName().equals(object.fullName()))
            .findFirst()
            .ifPresent(
                grant ->
                    added.add(
                        POConverters.initializeSecurablePOBuilderWithVersion(
                                before.id(), grant, getType(grant))
                            .withMetadataObjectId(identity.entityId())
                            .build()));
        snapshot.requireSecurableObjectPOs().stream()
            .filter(
                grant ->
                    Objects.equals(grant.getMetadataObjectId(), identity.entityId())
                        && grant.getType().equals(object.type().name()))
            .forEach(removed::add);
        updated.add(
            RolePO.builder()
                .withRoleId(snapshot.getRoleId())
                .withCurrentVersion(snapshot.getCurrentVersion())
                .withAuditInfo(write.getAuditInfo())
                .withRoleName(name)
                .withMetalakeId(metalakeId)
                .withLastVersion(snapshot.getLastVersion())
                .withDeletedAt(snapshot.getDeletedAt())
                .build());
      } catch (Exception e) {
        failures.put(name, e);
      }
    }
    try {
      writeResourcePrivilegeBatch(resource, type, identity, updated, removed, added);
    } catch (ConcurrentModificationException conflict) {
      for (RolePO role : updated) {
        failures.put(
            role.getRoleName(),
            new ConcurrentModificationException(
                "Privilege batch rolled back because a role version changed; reread and retry",
                conflict));
      }
    }
    return failures;
  }

  /**
   * Writes prepared privilege changes for a single resource in one transaction. The supplied role
   * snapshots carry the observed versions and updated audit information.
   *
   * @param resource the affected resource
   * @param resourceType the storage type of the resource
   * @param observedResource the resource identity observed when preparing the changes
   * @param roles the changed roles, excluding no-op items
   * @param removed the obsolete privilege relations
   * @param added the replacement or new privilege relations
   */
  void writeResourcePrivilegeBatch(
      NameIdentifier resource,
      Entity.EntityType resourceType,
      NamespacedEntityId observedResource,
      List<RolePO> roles,
      List<SecurableObjectPO> removed,
      List<SecurableObjectPO> added) {
    if (roles.isEmpty()) {
      return;
    }
    String metalake = NameIdentifierUtil.getMetalake(resource);
    long metalakeId =
        EntityIdService.getEntityId(NameIdentifier.of(metalake), Entity.EntityType.METALAKE);
    SessionUtils.doMultipleWithCommit(
        () ->
            LiveEndpointService.lockLiveEndpoint(
                NameIdentifier.of(metalake),
                Entity.EntityType.METALAKE,
                new NamespacedEntityId(metalakeId)),
        () -> {
          int updated =
              SessionUtils.getWithoutCommit(
                  RoleMetaMapper.class, mapper -> mapper.batchCompareAndSetPrivileges(roles));
          if (updated != roles.size()) {
            throw new ConcurrentModificationException(
                "A role changed while preparing the resource privilege batch");
          }
        },
        new EndpointLock(resource, resourceType, observedResource),
        () -> {
          if (!removed.isEmpty()) {
            SessionUtils.doWithoutCommit(
                SecurableObjectMapper.class,
                mapper -> mapper.batchSoftDeleteSecurableObjects(removed));
          }
          if (!added.isEmpty()) {
            SessionUtils.doWithoutCommit(
                SecurableObjectMapper.class, mapper -> mapper.batchInsertSecurableObjects(added));
          }
        });
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listRolesByGroupId")
  public List<RolePO> listRolesByGroupId(Long groupId) {
    return SessionUtils.getWithoutCommit(
        RoleMetaMapper.class, mapper -> mapper.listRolesByGroupId(groupId));
  }

  @Monitored(metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME, baseMetricName = "insertRole")
  public void insertRole(RoleEntity roleEntity, boolean overwritten) throws IOException {
    try {
      AuthorizationUtils.checkRole(roleEntity.nameIdentifier());

      String metalake = NameIdentifierUtil.getMetalake(roleEntity.nameIdentifier());
      MetalakePO metalakePO = MetalakeMetaService.getInstance().requireMetalakeByName(metalake);

      RolePO.Builder builder = RolePO.builder().withMetalakeId(metalakePO.getMetalakeId());
      RolePO rolePO = POConverters.initializeRolePOWithVersion(roleEntity, builder);
      List<SecurableObjectPO> securableObjectPOs = Lists.newArrayList();
      List<EndpointLock> endpointLocks = Lists.newArrayList();
      for (SecurableObject object : roleEntity.securableObjects()) {
        SecurableObjectPO.Builder objectBuilder =
            POConverters.initializeSecurablePOBuilderWithVersion(
                roleEntity.id(), object, getType(object));
        NameIdentifier identifier = MetadataObjectUtil.toEntityIdent(metalake, object);
        Entity.EntityType entityType = MetadataObjectUtil.toEntityType(object.type());
        NamespacedEntityId observed = EntityIdService.getEntityIds(identifier, entityType);
        objectBuilder.withMetadataObjectId(observed.entityId());
        endpointLocks.add(new EndpointLock(identifier, entityType, observed));
        securableObjectPOs.add(objectBuilder.build());
      }
      Collections.sort(endpointLocks);

      // The role row is written before its securable objects. Concurrent overwrites then contend
      // on the role row first and replace the child rows only after they are serialized. The role
      // and its securable objects therefore change atomically, with the last overwrite winning.
      SessionUtils.doMultipleWithCommit(
          () -> lockMetalakeForRoleCreate(metalakePO),
          () ->
              SessionUtils.doWithoutCommit(
                  RoleMetaMapper.class,
                  mapper -> {
                    if (overwritten) {
                      mapper.insertRoleMetaOnDuplicateKeyUpdate(rolePO);
                    } else {
                      mapper.insertRoleMeta(rolePO);
                    }
                  }),
          () -> endpointLocks.forEach(Runnable::run),
          () ->
              SessionUtils.doWithoutCommit(
                  SecurableObjectMapper.class,
                  mapper -> {
                    if (overwritten) {
                      mapper.softDeleteSecurableObjectsByRoleId(rolePO.getRoleId());
                    }
                    if (!securableObjectPOs.isEmpty()) {
                      mapper.batchInsertSecurableObjects(securableObjectPOs);
                    }
                  }));

    } catch (RuntimeException re) {
      ExceptionUtils.checkSQLException(
          re, Entity.EntityType.ROLE, roleEntity.nameIdentifier().toString());
      throw re;
    }
  }

  @Monitored(metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME, baseMetricName = "updateRole")
  public <E extends Entity & HasIdentifier> RoleEntity updateRole(
      NameIdentifier identifier, Function<E, E> updater) throws IOException {
    AuthorizationUtils.checkRole(identifier);

    try {
      String metalake = NameIdentifierUtil.getMetalake(identifier);
      Long metalakeId = MetalakeMetaService.getInstance().getMetalakeIdByName(metalake);

      RolePO rolePO = getRolePOByMetalakeIdAndName(metalakeId, identifier.name(), true);
      RoleEntity oldRoleEntity =
          POConverters.fromRolePO(
              rolePO, listSecurableObjects(rolePO), AuthorizationUtils.ofRoleNamespace(metalake));

      RoleEntity newRoleEntity = (RoleEntity) updater.apply((E) oldRoleEntity);

      Preconditions.checkArgument(
          Objects.equals(oldRoleEntity.id(), newRoleEntity.id()),
          "The updated role entity id: %s should be same with the role entity id before: %s",
          newRoleEntity.id(),
          oldRoleEntity.id());

      Set<SecurableObject> oldObjects = new HashSet<>(oldRoleEntity.securableObjects());
      Set<SecurableObject> newObjects = new HashSet<>(newRoleEntity.securableObjects());
      Set<SecurableObject> insertObjects = Sets.difference(newObjects, oldObjects);
      Set<SecurableObject> deleteObjects = Sets.difference(oldObjects, newObjects);

      // Every update runs the compare-and-set, including one that leaves the securable objects
      // untouched. The short-circuit that used to return early here would skip the version check,
      // so a caller whose snapshot was already stale would be told the update succeeded. It also
      // has to run because a metadata-only change, such as the audit info, still has to be written.
      List<SecurableObjectPO> deleteSecurableObjectPOs =
          toSecurableObjectPOs(deleteObjects, oldRoleEntity, metalake);

      List<SecurableObjectPO> insertSecurableObjectPOs = Lists.newArrayList();
      List<EndpointLock> endpointLocks = Lists.newArrayList();
      for (SecurableObject object : insertObjects) {
        NameIdentifier objectIdentifier = MetadataObjectUtil.toEntityIdent(metalake, object);
        Entity.EntityType objectType = MetadataObjectUtil.toEntityType(object.type());
        NamespacedEntityId observed;
        try {
          observed = EntityIdService.getEntityIds(objectIdentifier, objectType);
        } catch (NoSuchEntityException nse) {
          throw new NoSuchMetadataObjectException(
              nse, "Metadata object %s type %s doesn't exist", object.fullName(), object.type());
        }
        insertSecurableObjectPOs.add(
            POConverters.initializeSecurablePOBuilderWithVersion(
                    oldRoleEntity.id(), object, getType(object))
                .withMetadataObjectId(observed.entityId())
                .build());
        endpointLocks.add(new EndpointLock(objectIdentifier, objectType, observed));
      }
      Collections.sort(endpointLocks);

      SessionUtils.doMultipleWithCommit(
          () ->
              LiveEndpointService.lockLiveEndpoint(
                  NameIdentifier.of(metalake),
                  Entity.EntityType.METALAKE,
                  new NamespacedEntityId(metalakeId)),
          () -> {
            int updated =
                SessionUtils.getWithoutCommit(
                    RoleMetaMapper.class,
                    mapper ->
                        mapper.updateRoleMeta(
                            POConverters.updateRolePOWithVersion(rolePO, newRoleEntity), rolePO));
            if (updated == 0) {
              throw roleWriteFailure(identifier, rolePO);
            }
          },
          // Target deletion locks the endpoint before cleaning its privilege relations. Fence
          // every added endpoint before touching old relations to keep the same lock order when
          // replacing the privileges on an existing endpoint.
          () -> endpointLocks.forEach(Runnable::run),
          () -> {
            if (deleteSecurableObjectPOs.isEmpty()) {
              return;
            }

            SessionUtils.doWithoutCommit(
                SecurableObjectMapper.class,
                mapper -> mapper.batchSoftDeleteSecurableObjects(deleteSecurableObjectPOs));
          },
          () -> {
            if (insertSecurableObjectPOs.isEmpty()) {
              return;
            }

            SessionUtils.doWithoutCommit(
                SecurableObjectMapper.class,
                mapper -> mapper.batchInsertSecurableObjects(insertSecurableObjectPOs));
          },
          () ->
              SessionUtils.doWithoutCommit(
                  RoleMetaMapper.class, mapper -> mapper.touchRoleUpdatedAt(rolePO.getRoleId())));

      return newRoleEntity;
    } catch (RuntimeException re) {
      ExceptionUtils.checkSQLException(re, Entity.EntityType.ROLE, identifier.toString());
      throw re;
    }
  }

  /**
   * Fences newly referenced roles until the surrounding membership transaction commits.
   *
   * <p>Existing and removed memberships do not need role locks: deletion can clean existing rows,
   * and a revoke cannot leave a new relation behind. Only lock the added IDs to keep the number of
   * locking reads proportional to the grant, not the principal's full set of roles.
   *
   * <p>Call after writing the principal row and before modifying any membership rows. This keeps
   * the principal-before-role order used by metalake cascades. The caller must also fence the
   * metalake before the principal write. Shared locks permit independent grants of the same role
   * while excluding its deletion; H2 uses exclusive locks instead. Roles are locked by stable ID in
   * ascending order, never re-resolved by a reusable name.
   *
   * @throws IllegalStateException if called outside a transaction
   */
  void lockRolesForMembership(Long metalakeId, Collection<Long> roleIds) {
    Preconditions.checkState(
        SessionUtils.isInTransaction(), "Role membership locks require an active transaction");
    for (Long roleId : new TreeSet<>(roleIds)) {
      RolePO role =
          SessionUtils.getWithoutCommit(
              RoleMetaMapper.class, mapper -> mapper.selectRoleMetaByIdForShare(roleId));
      if (role == null || !Objects.equals(role.getMetalakeId(), metalakeId)) {
        // PermissionManager maps a missing role to IllegalRoleException. A generic missing-entity
        // exception would incorrectly report the principal as missing instead.
        throw new NoSuchRoleException(
            "Role with ID %s does not exist in metalake with ID %s", roleId, metalakeId);
      }
    }
  }

  /**
   * Requires every role an access control policy names to exist, and holds those roles until the
   * surrounding policy write commits.
   *
   * <p>A role cannot be deleted while a policy names it, so a policy cannot name a missing role
   * either. Each name is resolved to its live role, whose row is then locked in share mode and read
   * again. Role deletion locks the same row exclusively before it looks for references, so the two
   * serialize. If the policy write locks first, the deletion waits and then sees the committed
   * reference. If the deletion locks first, the row is gone once it commits and the policy write
   * fails. Shared locks let policies naming the same role be written at the same time; H2 uses
   * exclusive locks instead.
   *
   * <p>Call after locking the metalake and before writing the policy row. Policy writes, role
   * deletion and metalake deletion then all lock in the order metalake, role, policy. Roles are
   * locked in ascending ID order.
   *
   * @param metalakeId the ID of the policy's metalake
   * @param policy the policy being written, used only in the error
   * @param roleNames the role names the policy content names
   * @throws IllegalRoleException if a named role does not exist in the metalake
   * @throws IllegalStateException if called outside a transaction
   */
  void lockRolesNamedByPolicy(
      Long metalakeId, NameIdentifier policy, Collection<String> roleNames) {
    Preconditions.checkState(
        SessionUtils.isInTransaction(), "Policy role locks require an active transaction");
    // A name lookup earlier in the caller's transaction may still be in MyBatis's session cache.
    SessionUtils.clearSessionCache();
    Map<Long, RolePO> resolved = new TreeMap<>();
    for (String roleName : roleNames) {
      RolePO role =
          SessionUtils.getWithoutCommit(
              RoleMetaMapper.class,
              mapper -> mapper.selectRoleMetaByMetalakeIdAndName(metalakeId, roleName));
      // MySQL's collation ignores trailing spaces, so "analyst " finds the role "analyst". The
      // policy keeps the name as written and matches roles by exact name, so require an exact one.
      if (role == null || !roleName.equals(role.getRoleName())) {
        throw missingPolicyRole(policy, roleName);
      }
      resolved.putIfAbsent(role.getRoleId(), role);
    }

    for (RolePO role : resolved.values()) {
      RolePO locked =
          SessionUtils.getWithoutCommit(
              RoleMetaMapper.class, mapper -> mapper.selectRoleMetaByIdForShare(role.getRoleId()));
      if (locked == null || !isSameRole(locked, role)) {
        throw missingPolicyRole(policy, role.getRoleName());
      }
    }
  }

  private static IllegalRoleException missingPolicyRole(NameIdentifier policy, String roleName) {
    return new IllegalRoleException(
        "Policy %s names role %s, which does not exist in metalake %s",
        policy.name(), roleName, policy.namespace().level(0));
  }

  private List<SecurableObjectPO> toSecurableObjectPOs(
      Set<SecurableObject> deleteObjects, RoleEntity oldRoleEntity, String metalake) {
    List<SecurableObjectPO> securableObjectPOs = Lists.newArrayList();
    for (SecurableObject object : deleteObjects) {
      SecurableObjectPO.Builder objectBuilder =
          POConverters.initializeSecurablePOBuilderWithVersion(
              oldRoleEntity.id(), object, getType(object));
      NameIdentifier nameIdentifier = MetadataObjectUtil.toEntityIdent(metalake, object);
      Entity.EntityType entityType = MetadataObjectUtil.toEntityType(object.type());

      try {
        objectBuilder.withMetadataObjectId(EntityIdService.getEntityId(nameIdentifier, entityType));
      } catch (NoSuchEntityException nse) {
        throw new NoSuchMetadataObjectException(
            nse, "Metadata object %s type %s doesn't exist", object.fullName(), object.type());
      }
      securableObjectPOs.add(objectBuilder.build());
    }
    return securableObjectPOs;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getRoleByIdentifier")
  public RoleEntity getRoleByIdentifier(NameIdentifier identifier) {
    AuthorizationUtils.checkRole(identifier);

    Long metalakeId =
        MetalakeMetaService.getInstance().getMetalakeIdByName(identifier.namespace().level(0));
    RolePO rolePO = getRolePOByMetalakeIdAndName(metalakeId, identifier.name(), true);

    RoleEntity.Builder builder = POConverters.roleBuilderFromPO(rolePO, identifier.namespace());
    List<SecurableObject> grants = listSecurableObjects(rolePO, builder);
    return builder.withSecurableObjects(grants).build();
  }

  @Monitored(metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME, baseMetricName = "deleteRole")
  public boolean deleteRole(NameIdentifier identifier) {
    AuthorizationUtils.checkRole(identifier);

    Long metalakeId =
        MetalakeMetaService.getInstance().getMetalakeIdByName(identifier.namespace().level(0));
    RolePO rolePO = getRolePOByMetalakeIdAndName(metalakeId, identifier.name());

    deleteRoleWithVersion(identifier, rolePO);
    return true;
  }

  /**
   * Deletes a role and returns it, securable objects included, as it was before the deletion. Run
   * inside a caller's transaction, the role stays locked until that transaction ends, so the caller
   * can act on the deleted role before committing.
   *
   * @param identifier the role identifier
   * @return the deleted role
   * @throws InUseException if an access control policy names the role
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteRoleAndGet")
  public RoleEntity deleteRoleAndGet(NameIdentifier identifier) {
    AuthorizationUtils.checkRole(identifier);

    Long metalakeId =
        MetalakeMetaService.getInstance().getMetalakeIdByName(identifier.namespace().level(0));
    RolePO rolePO = getRolePOByMetalakeIdAndName(metalakeId, identifier.name(), true);
    RoleEntity role =
        POConverters.fromRolePO(rolePO, listSecurableObjects(rolePO), identifier.namespace());

    deleteRoleWithVersion(identifier, rolePO);
    return role;
  }

  /**
   * Deletes the role whose version matches {@code observedRolePO}, together with its role and owner
   * relations. Package-private so tests can hand in a deliberately stale PO; callers outside this
   * class go through {@link #deleteRole(NameIdentifier)}, which reads the row first.
   *
   * @param identifier the role being deleted, used only to build the error
   * @param observedRolePO the role row the caller observed, carrying the version to match
   * @throws InUseException if an access control policy names the role
   */
  void deleteRoleWithVersion(NameIdentifier identifier, RolePO observedRolePO) {
    Long roleId = observedRolePO.getRoleId();
    SessionUtils.doMultipleWithCommit(
        () -> lockUnreferencedRole(identifier, observedRolePO),
        () ->
            OccWriteSupport.deleteWithVersion(
                () ->
                    SessionUtils.getWithoutCommit(
                        RoleMetaMapper.class,
                        mapper ->
                            mapper.softDeleteRoleMetaByRoleId(
                                roleId, observedRolePO.getCurrentVersion())),
                () -> roleWriteFailure(identifier, observedRolePO)),
        () ->
            SessionUtils.doWithoutCommit(
                UserRoleRelMapper.class, mapper -> mapper.softDeleteUserRoleRelByRoleId(roleId)),
        () ->
            SessionUtils.doWithoutCommit(
                GroupRoleRelMapper.class, mapper -> mapper.softDeleteGroupRoleRelByRoleId(roleId)),
        () ->
            SessionUtils.doWithoutCommit(
                SecurableObjectMapper.class,
                mapper -> mapper.softDeleteSecurableObjectsByRoleId(roleId)),
        () ->
            SessionUtils.doWithoutCommit(
                OwnerMetaMapper.class,
                mapper ->
                    mapper.softDeleteOwnerRelByMetadataObjectIdAndType(
                        roleId, MetadataObject.Type.ROLE.name())));
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listRolesByNamespace")
  public List<RoleEntity> listRolesByNamespace(Namespace namespace) {
    AuthorizationUtils.checkRoleNamespace(namespace);
    String metalakeName = namespace.level(0);

    List<RolePO> rolePOs =
        SessionUtils.getWithoutCommit(
            RoleMetaMapper.class, mapper -> mapper.listRolePOsByMetalake(metalakeName));

    return rolePOs.stream()
        .map(
            po ->
                POConverters.fromRolePO(
                    po, Collections.emptyList(), AuthorizationUtils.ofRoleNamespace(metalakeName)))
        .collect(Collectors.toList());
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteRoleMetasByLegacyTimeline")
  public int deleteRoleMetasByLegacyTimeline(long legacyTimeline, int limit) {
    int[] roleDeletedCount = new int[] {0};
    int[] userRoleRelDeletedCount = new int[] {0};
    int[] groupRoleRelDeletedCount = new int[] {0};
    int[] securableObjectsCount = new int[] {0};

    SessionUtils.doMultipleWithCommit(
        () ->
            roleDeletedCount[0] =
                SessionUtils.getWithoutCommit(
                    RoleMetaMapper.class,
                    mapper -> mapper.deleteRoleMetasByLegacyTimeline(legacyTimeline, limit)),
        () ->
            userRoleRelDeletedCount[0] =
                SessionUtils.getWithoutCommit(
                    UserRoleRelMapper.class,
                    mapper -> mapper.deleteUserRoleRelMetasByLegacyTimeline(legacyTimeline, limit)),
        () ->
            groupRoleRelDeletedCount[0] =
                SessionUtils.getWithoutCommit(
                    GroupRoleRelMapper.class,
                    mapper ->
                        mapper.deleteGroupRoleRelMetasByLegacyTimeline(legacyTimeline, limit)),
        () ->
            securableObjectsCount[0] =
                SessionUtils.getWithoutCommit(
                    SecurableObjectMapper.class,
                    mapper ->
                        mapper.deleteSecurableObjectsByLegacyTimeline(legacyTimeline, limit)));

    return roleDeletedCount[0]
        + userRoleRelDeletedCount[0]
        + groupRoleRelDeletedCount[0]
        + securableObjectsCount[0];
  }

  private static List<SecurableObject> listSecurableObjects(RolePO po) {
    return listSecurableObjects(po, null);
  }

  private static List<SecurableObject> listSecurableObjects(
      RolePO po, @Nullable RoleEntity.Builder builder) {
    // Full role conversions must use privileges from the same statement as the role metadata.
    List<SecurableObjectPO> securableObjectPOs = po.requireSecurableObjectPOs();
    List<SecurableObject> securableObjects = Lists.newArrayList();

    securableObjectPOs.stream()
        .collect(Collectors.groupingBy(SecurableObjectPO::getType))
        .forEach(
            (type, objects) -> {
              List<Long> objectIds =
                  objects.stream()
                      .map(SecurableObjectPO::getMetadataObjectId)
                      .collect(Collectors.toList());

              MetadataObject.Type objectType = getType(type);
              boolean resolveTables = builder != null && objectType == MetadataObject.Type.TABLE;
              Map<Long, String> objectIdAndNameMap;
              if (resolveTables) {
                // The name-based lookup normally scopes the table to the role's metalake.
                // Check that boundary in the batch before reusing any grant ID.
                objectIdAndNameMap =
                    MetadataObjectService.getTableObjectsFullName(objectIds, po.getMetalakeId());
              } else {
                Function<List<Long>, Map<Long, String>> getter =
                    MetadataObjectService.TYPE_TO_FULLNAME_FUNCTION_MAP.get(objectType);
                Preconditions.checkArgument(
                    getter != null, "Unsupported metadata object type: %s", type);
                objectIdAndNameMap = getter.apply(objectIds);
              }

              for (SecurableObjectPO securableObjectPO : objects) {
                String fullName = objectIdAndNameMap.get(securableObjectPO.getMetadataObjectId());
                if (fullName != null) {
                  SecurableObject grant =
                      POConverters.fromSecurableObjectPO(fullName, securableObjectPO, objectType);
                  securableObjects.add(grant);
                  if (resolveTables) {
                    builder.withResolvedTableId(grant, securableObjectPO.getMetadataObjectId());
                  }
                } else {
                  LOG.warn(
                      "The securable object {} {} may be deleted",
                      securableObjectPO.getMetadataObjectId(),
                      securableObjectPO.getType());
                }
              }
            });
    return securableObjects;
  }

  private static RolePO getRolePOByMetalakeIdAndName(Long metalakeId, String roleName) {
    return getRolePOByMetalakeIdAndName(metalakeId, roleName, false);
  }

  private static RolePO getRolePOByMetalakeIdAndName(
      Long metalakeId, String roleName, boolean withPrivileges) {
    RolePO rolePO =
        withPrivileges
            ? SessionUtils.getWithoutCommitFresh(
                RoleMetaMapper.class,
                mapper -> mapper.selectRoleWithPrivilegesByMetalakeIdAndName(metalakeId, roleName))
            : SessionUtils.getWithoutCommit(
                RoleMetaMapper.class,
                mapper -> mapper.selectRoleMetaByMetalakeIdAndName(metalakeId, roleName));

    if (rolePO == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.ROLE.name().toLowerCase(),
          roleName);
    }
    return rolePO;
  }

  /**
   * Holds the parent metalake row for the rest of the transaction, so the role cannot be created
   * under a metalake that is going away.
   *
   * <p>The lock is shared, not exclusive: many roles can be created under the same metalake at the
   * same time. Dropping a metalake takes an exclusive lock on this row, so a drop and a create
   * cannot overlap. Whoever gets the row first wins, and the loser either sees the metalake gone or
   * inserts under a metalake that is still there.
   *
   * <p>The name is compared again because the ID alone cannot tell a rename apart: the caller
   * looked the metalake up by name, so a renamed row means the name in the request no longer
   * exists.
   *
   * <p>The metalake's version is deliberately not compared, matching {@code CatalogMetaService}.
   * Holding the row is what makes the create safe. An unrelated metalake edit that commits in
   * between bumps the version without making this create wrong, so comparing it would reject the
   * create for no reason.
   */
  private void lockMetalakeForRoleCreate(MetalakePO observedMetalakePO) {
    OccWriteSupport.lockParentForChildWrite(
        observedMetalakePO.getMetalakeName(),
        Entity.EntityType.METALAKE,
        () ->
            SessionUtils.getWithoutCommit(
                MetalakeMetaMapper.class,
                mapper ->
                    mapper.selectMetalakeMetaByIdForShare(observedMetalakePO.getMetalakeId())),
        null,
        current -> Objects.equals(current.getMetalakeName(), observedMetalakePO.getMetalakeName()));
  }

  private RuntimeException roleWriteFailure(NameIdentifier identifier, RolePO observedRolePO) {
    // Sessions run at READ_COMMITTED, so a plain read would already see the latest committed row.
    // The locking read additionally waits for a writer that is still in flight, so a rename or
    // delete that has not committed yet is classified as not-found instead of as a stale-version
    // conflict. The lock is taken on the error path of a transaction that is about to roll back.
    return OccWriteSupport.writeFailure(
        identifier,
        Entity.EntityType.ROLE,
        () ->
            SessionUtils.getWithoutCommit(
                RoleMetaMapper.class,
                mapper -> mapper.selectRoleMetaByIdForUpdate(observedRolePO.getRoleId())),
        null,
        current -> isSameRole(current, observedRolePO));
  }

  /**
   * Locks the role for deletion and refuses the deletion while an access control policy names it.
   *
   * <p>The metalake row is locked in share mode first. That keeps the metalake name the reference
   * lookup uses from changing until commit, and keeps the metalake, role, policy lock order. The
   * role row is then locked exclusively, which waits for any policy write holding it (see {@link
   * #lockRolesNamedByPolicy}), so the references read afterwards include what that write committed.
   * The policies are not named in the error, since the caller may not be allowed to see them.
   */
  private void lockUnreferencedRole(NameIdentifier identifier, RolePO observedRolePO) {
    String metalake = identifier.namespace().level(0);
    LiveEndpointService.lockLiveEndpoint(
        NameIdentifier.of(metalake),
        Entity.EntityType.METALAKE,
        new NamespacedEntityId(observedRolePO.getMetalakeId()));

    RolePO locked =
        SessionUtils.getWithoutCommit(
            RoleMetaMapper.class,
            mapper -> mapper.selectRoleMetaByIdForUpdate(observedRolePO.getRoleId()));
    if (locked == null || !isSameRole(locked, observedRolePO)) {
      throw roleWriteFailure(identifier, observedRolePO);
    }

    // Read the references only now, past the lock, and from the database rather than the cache.
    SessionUtils.clearSessionCache();
    boolean referenced =
        !SessionUtils.getWithoutCommit(
                PolicyRoleRelMapper.class,
                mapper -> mapper.listByRoleName(metalake, locked.getRoleName()))
            .isEmpty();
    if (referenced) {
      throw new InUseException(AuthorizationUtils.ROLE_IN_USE_MSG, identifier.name(), metalake);
    }
  }

  private static boolean isSameRole(RolePO current, RolePO observed) {
    return Objects.equals(current.getRoleName(), observed.getRoleName())
        && Objects.equals(current.getMetalakeId(), observed.getMetalakeId());
  }

  private static MetadataObject.Type getType(String type) {
    return MetadataObject.Type.valueOf(type);
  }

  private static String getType(SecurableObject securableObject) {
    return securableObject.type().name();
  }

  @VisibleForTesting
  static final class EndpointLock implements Runnable, Comparable<EndpointLock> {
    private static final Comparator<EndpointLock> ORDER =
        Comparator.comparingInt((EndpointLock lock) -> lockOrder(lock.type))
            .thenComparingLong(lock -> lock.observed.entityId());

    private final NameIdentifier identifier;
    private final Entity.EntityType type;
    private final NamespacedEntityId observed;

    EndpointLock(NameIdentifier identifier, Entity.EntityType type, NamespacedEntityId observed) {
      this.identifier = identifier;
      this.type = type;
      this.observed = observed;
    }

    @Override
    public void run() {
      LiveEndpointService.lockLiveEndpoint(identifier, type, observed);
    }

    @Override
    public int compareTo(EndpointLock other) {
      return ORDER.compare(this, other);
    }

    @Override
    public String toString() {
      // A failed ordering assertion is about which endpoint sits where, so print that rather
      // than an identity hash.
      return type + "(" + observed.entityId() + ")";
    }

    private static int lockOrder(Entity.EntityType type) {
      // Relation writers take ordinary metadata endpoints before tags and policies, and
      // PolicyTagRelService locks tags before policies.
      if (type == Entity.EntityType.TAG) {
        return Integer.MAX_VALUE - 1;
      }
      if (type == Entity.EntityType.POLICY) {
        return Integer.MAX_VALUE;
      }
      return type.ordinal();
    }
  }
}
