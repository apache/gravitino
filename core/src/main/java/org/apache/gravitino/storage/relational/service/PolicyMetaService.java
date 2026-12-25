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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.gravitino.AssociationCheck;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.HasIdentifier;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.meta.NamespacedEntityId;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.metrics.Monitored;
import org.apache.gravitino.policy.HiddenPolicyTag;
import org.apache.gravitino.policy.hook.PolicyLifecycleHook;
import org.apache.gravitino.policy.hook.PolicyLifecycleHooks;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.relational.EntityChangeLogWriter;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper;
import org.apache.gravitino.storage.relational.mapper.PolicyMetaMapper;
import org.apache.gravitino.storage.relational.mapper.PolicyRoleRelMapper;
import org.apache.gravitino.storage.relational.mapper.PolicyTagRelMapper;
import org.apache.gravitino.storage.relational.mapper.PolicyVersionMapper;
import org.apache.gravitino.storage.relational.mapper.SecurableObjectMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetadataObjectRelMapper;
import org.apache.gravitino.storage.relational.po.MetalakePO;
import org.apache.gravitino.storage.relational.po.PolicyMaxVersionPO;
import org.apache.gravitino.storage.relational.po.PolicyPO;
import org.apache.gravitino.storage.relational.po.PolicyRoleRelPO;
import org.apache.gravitino.storage.relational.po.PolicyTagRelPO;
import org.apache.gravitino.storage.relational.po.TagPO;
import org.apache.gravitino.storage.relational.po.cache.OperateType;
import org.apache.gravitino.storage.relational.utils.ExceptionUtils;
import org.apache.gravitino.storage.relational.utils.POConverters;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PolicyMetaService {
  private static final PolicyMetaService INSTANCE = new PolicyMetaService();
  private static final Logger LOG = LoggerFactory.getLogger(PolicyMetaService.class);

  public static PolicyMetaService getInstance() {
    return INSTANCE;
  }

  private PolicyMetaService() {}

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listPoliciesByNamespace")
  public List<PolicyEntity> listPoliciesByNamespace(Namespace namespace) {
    String metalakeName = namespace.level(0);
    List<PolicyPO> policyPOs =
        SessionUtils.getWithoutCommit(
            PolicyMetaMapper.class, mapper -> mapper.listPolicyPOsByMetalake(metalakeName));
    return policyPOs.stream()
        .map(policyPO -> POConverters.fromPolicyPO(policyPO, namespace))
        .collect(Collectors.toList());
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getPolicyByIdentifier")
  public PolicyEntity getPolicyByIdentifier(NameIdentifier ident) {
    String metalakeName = ident.namespace().level(0);
    PolicyPO policyPO = getPolicyPOByMetalakeAndName(metalakeName, ident.name());
    return POConverters.fromPolicyPO(policyPO, ident.namespace());
  }

  /**
   * Loads one active policy by id, including its current version and metalake name.
   *
   * <p>The lookup is a single join across policy, metalake, and the current policy version.
   *
   * @param policyId policy id
   * @return the policy, or {@code null} when the policy or its metalake is not active
   */
  @Nullable
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getPolicyById")
  public PolicyEntity getPolicyById(long policyId) {
    PolicyPO policyPO =
        SessionUtils.getWithoutCommit(
            PolicyMetaMapper.class, mapper -> mapper.selectPolicyMetaByPolicyId(policyId));
    if (policyPO == null || policyPO.getMetalakeName() == null) {
      return null;
    }
    return POConverters.fromPolicyPO(policyPO, NamespaceUtil.ofPolicy(policyPO.getMetalakeName()));
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "insertPolicy")
  public void insertPolicy(PolicyEntity policyEntity, boolean overwritten) throws IOException {
    Namespace ns = policyEntity.namespace();
    String metalakeName = ns.level(0);

    try {
      MetalakePO metalakePO = MetalakeMetaService.getInstance().requireMetalakeByName(metalakeName);

      PolicyPO.Builder builder = PolicyPO.builder().withMetalakeId(metalakePO.getMetalakeId());
      PolicyPO policyPO = POConverters.initializePolicyPOWithVersion(policyEntity, builder);

      SessionUtils.doMultipleWithCommit(
          () -> lockMetalakeForPolicyCreate(metalakePO),
          () -> lockNamedRoles(metalakePO.getMetalakeId(), policyEntity),
          () -> insertPolicyWithoutCommit(policyEntity, policyPO, overwritten));
    } catch (UncheckedIOException e) {
      throw e.getCause();
    } catch (RuntimeException e) {
      try {
        ExceptionUtils.checkSQLException(
            e, Entity.EntityType.POLICY, policyEntity.nameIdentifier().toString());
      } catch (EntityAlreadyExistsException duplicate) {
        if (overwritten) {
          // A missing-row locking read does not fence a concurrent insert at READ_COMMITTED.
          // Propagate the conflict so the whole transaction is rolled back before retrying.
          throw ExceptionUtils.concurrentModification(
              Entity.EntityType.POLICY, policyEntity.nameIdentifier());
        }
        throw duplicate;
      }
      throw e;
    }
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "updatePolicy")
  public <E extends Entity & HasIdentifier> PolicyEntity updatePolicy(
      NameIdentifier ident, Function<E, E> updater) throws IOException {
    String metalakeName = ident.namespace().level(0);

    PolicyPO oldPolicyPO = getPolicyPOByMetalakeAndName(metalakeName, ident.name());
    PolicyEntity oldPolicyEntity = POConverters.fromPolicyPO(oldPolicyPO, ident.namespace());
    PolicyEntity updatedPolicyEntity = (PolicyEntity) updater.apply((E) oldPolicyEntity);
    // Returning the original snapshot signals a no-op. Preserve its version and skip write hooks.
    if (oldPolicyEntity.equals(updatedPolicyEntity)) {
      return oldPolicyEntity;
    }
    Preconditions.checkArgument(
        Objects.equals(oldPolicyEntity.id(), updatedPolicyEntity.id()),
        "The updated policy entity id: %s must have the same id as the old entity id %s",
        updatedPolicyEntity.id(),
        oldPolicyEntity.id());

    try {
      PolicyPO newPolicyPO =
          POConverters.updatePolicyPOWithVersion(oldPolicyPO, updatedPolicyEntity);
      SessionUtils.doMultipleWithCommit(
          () -> lockForUpdate(metalakeName, oldPolicyPO.getMetalakeId(), updatedPolicyEntity),
          () -> beforeUpdate(updatedPolicyEntity),
          () -> updatePolicyRootWithVersion(ident, oldPolicyPO, newPolicyPO),
          () -> insertPolicyVersionIfAllocated(oldPolicyPO, newPolicyPO),
          () -> updateRoleRelationsWithoutCommit(newPolicyPO.getPolicyId(), updatedPolicyEntity),
          () -> afterUpdate(updatedPolicyEntity),
          () -> EntityChangeLogWriter.append(ident, Entity.EntityType.POLICY, OperateType.ALTER));
    } catch (RuntimeException re) {
      ExceptionUtils.checkSQLException(
          re, Entity.EntityType.POLICY, updatedPolicyEntity.nameIdentifier().toString());
      throw re;
    }

    return updatedPolicyEntity;
  }

  /** Deletes an unassociated policy. */
  public boolean deletePolicy(NameIdentifier ident) {
    return deletePolicy(ident, AssociationCheck.RESTRICT);
  }

  /** Checks associations while holding the row lock before deleting the policy. */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deletePolicy")
  public boolean deletePolicy(NameIdentifier ident, AssociationCheck check) {
    PolicyPO policyPO;
    try {
      policyPO = getPolicyPOByMetalakeAndName(ident.namespace().level(0), ident.name());
    } catch (NoSuchEntityException e) {
      return false;
    }
    return deletePolicy(ident, policyPO, check);
  }

  /**
   * Deletes the policy the caller observed. The delete is a compare-and-set on the observed
   * version, so a policy that changed since it was read is rejected instead of being removed, and
   * the version snapshots and dependent relations are cleaned up in the same transaction as the
   * policy row itself. If another transaction deletes or renames the observed policy first, this
   * method returns {@code false}, preserving the idempotent delete contract.
   *
   * <p>The observed row is a parameter so that a test can hand in a stale one; production callers
   * use {@link #deletePolicy(NameIdentifier)}, which reads it first.
   */
  @VisibleForTesting
  boolean deletePolicy(NameIdentifier ident, PolicyPO policyPO) {
    return deletePolicy(ident, policyPO, AssociationCheck.RESTRICT);
  }

  private boolean deletePolicy(NameIdentifier ident, PolicyPO policyPO, AssociationCheck check) {
    long policyId = policyPO.getPolicyId();

    try {
      SessionUtils.doMultipleWithCommit(
          () -> {
            PolicyPO locked =
                lockPolicies(Collections.singletonList(policyPO)).get(policyPO.getPolicyId());
            if (!Objects.equals(locked.getOccVersion(), policyPO.getOccVersion())) {
              throw policyWriteFailure(ident, policyPO);
            }
            SessionUtils.clearSessionCache();
            List<PolicyTagRelPO> bindings =
                SessionUtils.getWithoutCommit(
                    PolicyTagRelMapper.class,
                    mapper ->
                        mapper.listByPolicyNames(
                            ident.namespace().level(0), Collections.singletonList(ident.name())));
            List<TagPO> assigned =
                SessionUtils.getWithoutCommit(
                    TagMetadataObjectRelMapper.class,
                    mapper ->
                        mapper.listTagPOsByMetadataObjectIdAndType(
                            policyId, MetadataObject.Type.POLICY.name()));
            check.check(
                Stream.concat(
                        bindings.stream().map(PolicyTagRelPO::getTagName),
                        assigned.stream().map(TagPO::getTagName))
                    .filter(name -> !HiddenPolicyTag.name(policyId).equals(name))
                    .distinct()
                    .collect(Collectors.toList()),
                Collections.emptyList());
          },
          () -> beforeRemove(policyId),
          () -> deletePolicyWithVersion(ident, policyPO),
          () -> deleteHiddenTagWithoutCommit(policyPO, ident.namespace().level(0)),
          () ->
              SessionUtils.doWithoutCommit(
                  PolicyVersionMapper.class,
                  mapper -> mapper.softDeletePolicyVersionsByPolicyId(policyId)),
          () ->
              SessionUtils.doWithoutCommit(
                  PolicyTagRelMapper.class, mapper -> mapper.softDeleteByPolicyId(policyId)),
          () ->
              SessionUtils.doWithoutCommit(
                  PolicyRoleRelMapper.class, mapper -> mapper.softDeleteByPolicyId(policyId)),
          () ->
              SessionUtils.doWithoutCommit(
                  TagMetadataObjectRelMapper.class,
                  mapper ->
                      mapper.softDeleteTagMetadataObjectRelsByMetadataObject(
                          policyId, MetadataObject.Type.POLICY.name())),
          () ->
              SessionUtils.doWithoutCommit(
                  OwnerMetaMapper.class,
                  mapper ->
                      mapper.softDeleteOwnerRelByMetadataObjectIdAndType(
                          policyId, MetadataObject.Type.POLICY.name())),
          () ->
              SessionUtils.doWithoutCommit(
                  SecurableObjectMapper.class,
                  mapper ->
                      mapper.softDeleteObjectRelsByMetadataObject(
                          policyId, MetadataObject.Type.POLICY.name())),
          () -> afterRemove(policyId));
      return true;
    } catch (NoSuchEntityException e) {
      return false;
    }
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deletePolicyAndVersionMetasByLegacyTimeline")
  public int deletePolicyAndVersionMetasByLegacyTimeline(Long legacyTimeline, int limit) {
    int policyDeletedCount =
        SessionUtils.doWithCommitAndFetchResult(
            PolicyMetaMapper.class,
            mapper -> mapper.deletePolicyMetasByLegacyTimeline(legacyTimeline, limit));

    int policyVersionDeletedCount =
        SessionUtils.doWithCommitAndFetchResult(
            PolicyVersionMapper.class,
            mapper -> mapper.deletePolicyVersionsByLegacyTimeline(legacyTimeline, limit));

    int roleRelationDeletedCount =
        SessionUtils.doWithCommitAndFetchResult(
            PolicyRoleRelMapper.class,
            mapper -> mapper.deleteByLegacyTimeline(legacyTimeline, limit));

    return policyDeletedCount + policyVersionDeletedCount + roleRelationDeletedCount;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deletePolicyVersionsByRetentionCount")
  public int deletePolicyVersionsByRetentionCount(Long versionRetentionCount, int limit) {
    // get the current version of all policies.
    List<PolicyMaxVersionPO> policyMaxVersions =
        SessionUtils.getWithoutCommit(
            PolicyVersionMapper.class,
            mapper -> mapper.selectPolicyVersionsByRetentionCount(versionRetentionCount));

    // soft delete old versions that are smaller than or equal to (maxVersion -
    // versionRetentionCount).
    int totalDeletedCount = 0;
    for (PolicyMaxVersionPO policyMaxVersion : policyMaxVersions) {
      long versionRetentionLine = policyMaxVersion.getVersion() - versionRetentionCount;
      int deletedCount =
          SessionUtils.doWithCommitAndFetchResult(
              PolicyVersionMapper.class,
              mapper ->
                  mapper.softDeletePolicyVersionsByRetentionLine(
                      policyMaxVersion.getPolicyId(), versionRetentionLine, limit));
      totalDeletedCount += deletedCount;

      // log the deletion by max policy version.
      LOG.info(
          "Soft delete policyVersions count: {} which versions are smaller than or equal to"
              + " versionRetentionLine: {}, the current policyId and maxVersion is: <{}, {}>.",
          deletedCount,
          versionRetentionLine,
          policyMaxVersion.getPolicyId(),
          policyMaxVersion.getVersion());
    }
    return totalDeletedCount;
  }

  /**
   * Get policy id by policy name
   *
   * @param metalakeId metalake id
   * @param policyName policy name
   * @return policy id
   */
  public long getPolicyIdByPolicyName(long metalakeId, String policyName) {
    PolicyPO policyPO =
        SessionUtils.getWithoutCommit(
            PolicyMetaMapper.class,
            mapper -> mapper.selectPolicyMetaByMetalakeIdAndName(metalakeId, policyName));
    if (policyPO == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.POLICY.name().toLowerCase(),
          policyName);
    }
    return policyPO.getPolicyId();
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "batchGetPolicyByIdentifier")
  public List<PolicyEntity> batchGetPolicyByIdentifier(List<NameIdentifier> identifiers) {
    NameIdentifier firstIdent = identifiers.get(0);
    String metalakeName = firstIdent.namespace().level(0);
    List<String> policyNames =
        identifiers.stream().map(NameIdentifier::name).collect(Collectors.toList());

    return SessionUtils.doWithCommitAndFetchResult(
        PolicyMetaMapper.class,
        mapper -> {
          List<PolicyPO> policyPOs =
              mapper.batchSelectPolicyByIdentifier(metalakeName, policyNames);
          return POConverters.fromPolicyPOs(policyPOs, firstIdent.namespace());
        });
  }

  /**
   * Holds the parent metalake row for the rest of the transaction, so a policy cannot be created
   * under a metalake that is going away.
   *
   * <p>The lock is shared, not exclusive: many policies can be created under the same metalake at
   * the same time, while dropping the metalake takes an exclusive lock on this row, so a drop and a
   * create cannot overlap.
   *
   * <p>The name is compared again because the ID alone cannot tell a rename apart: the caller
   * looked the metalake up by name, so a renamed row means the name in the request no longer
   * exists. The metalake version is deliberately not compared, matching {@code CatalogMetaService}:
   * holding the row is what makes the create safe, and an unrelated metalake edit that commits in
   * between would otherwise reject the create for no reason.
   */
  private void lockMetalakeForPolicyCreate(MetalakePO observedMetalakePO) {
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

  /**
   * Takes the locks an update needs before it writes the policy row: the metalake row in share
   * mode, then the roles the updated content names, the order role and metalake deletion use. An
   * update that names no roles takes neither, so it doesn't wait on edits to other policies in the
   * metalake; H2 takes the share lock exclusively.
   */
  private void lockForUpdate(String metalakeName, Long metalakeId, PolicyEntity policyEntity) {
    if (POConverters.policyRoleNames(policyEntity).isEmpty()) {
      return;
    }
    LiveEndpointService.lockLiveEndpoint(
        NameIdentifier.of(metalakeName),
        Entity.EntityType.METALAKE,
        new NamespacedEntityId(metalakeId));
    lockNamedRoles(metalakeId, policyEntity);
  }

  /**
   * Requires the roles the policy content names to exist, and holds them until commit so none can
   * be deleted while this write is in flight. Runs after the metalake lock and before the policy
   * row is written; see {@link RoleMetaService#lockRolesNamedByPolicy}.
   */
  private void lockNamedRoles(Long metalakeId, PolicyEntity policyEntity) {
    Set<String> roleNames = POConverters.policyRoleNames(policyEntity);
    if (roleNames.isEmpty()) {
      return;
    }
    RoleMetaService.getInstance()
        .lockRolesNamedByPolicy(metalakeId, policyEntity.nameIdentifier(), roleNames);
  }

  /**
   * Writes the policy row, its content snapshot, and the role references derived from that content.
   */
  private void insertPolicyWithoutCommit(
      PolicyEntity policyEntity, PolicyPO initializedPolicyPO, boolean overwritten) {
    long policyId = writePolicyRowWithoutCommit(policyEntity, initializedPolicyPO, overwritten);
    updateRoleRelationsWithoutCommit(policyId, policyEntity);
  }

  /**
   * Writes the policy row and its content snapshot, returns the ID the row ended up with, and fires
   * the matching lifecycle hooks around the DML.
   *
   * <p>A plain create (or an overwrite that finds no row) uses persist hooks. An overwrite that
   * replaces an existing row uses update hooks and passes the entity as stored — including the
   * retained policy id when the caller supplied a different id for the same name.
   *
   * <p>An overwrite is not an upsert any more: the existing row is located and locked first, and
   * the replacement is written as the next version of that row, so the snapshot history survives
   * the overwrite instead of being reset. When no row is there to replace, the overwrite inserts
   * like a plain create. If another create wins the unique key after the locking lookup misses, the
   * caller receives a retryable optimistic-lock failure after the transaction is rolled back.
   *
   * <p>An overwrite no longer revives a soft-deleted row that happens to carry the same policy ID.
   * Such a row keeps the primary key, so the insert is rejected as an already-existing policy,
   * which is the honest answer: the snapshots and relations of the deleted policy are gone with it.
   */
  private long writePolicyRowWithoutCommit(
      PolicyEntity policyEntity, PolicyPO initializedPolicyPO, boolean overwritten) {
    if (!overwritten) {
      beforePersist(policyEntity);
      insertNewPolicyWithoutCommit(initializedPolicyPO);
      createHiddenTagWithoutCommit(policyEntity, initializedPolicyPO);
      afterPersist(policyEntity);
      return initializedPolicyPO.getPolicyId();
    }

    PolicyPO existingPolicyPO = findAndLockPolicyForOverwrite(initializedPolicyPO);
    if (existingPolicyPO == null) {
      if (SessionUtils.getWithoutCommit(
              PolicyMetaMapper.class,
              mapper -> mapper.countDeletedPolicyMetasById(initializedPolicyPO.getPolicyId()))
          > 0) {
        throw new EntityAlreadyExistsException(
            "The policy ID %s is reserved by a deleted policy; use a new ID",
            initializedPolicyPO.getPolicyId());
      }
      beforePersist(policyEntity);
      insertNewPolicyWithoutCommit(initializedPolicyPO);
      createHiddenTagWithoutCommit(policyEntity, initializedPolicyPO);
      afterPersist(policyEntity);
      return initializedPolicyPO.getPolicyId();
    }

    PolicyPO replacementPolicyPO =
        POConverters.updatePolicyPOWithVersion(existingPolicyPO, initializedPolicyPO);
    PolicyEntity storedPolicy =
        POConverters.fromPolicyPO(replacementPolicyPO, policyEntity.namespace());
    NameIdentifier observedIdentifier =
        NameIdentifier.of(policyEntity.namespace(), existingPolicyPO.getPolicyName());
    beforeUpdate(storedPolicy);
    updatePolicyRootWithVersion(observedIdentifier, existingPolicyPO, replacementPolicyPO);
    insertPolicyVersionIfAllocated(existingPolicyPO, replacementPolicyPO);
    afterUpdate(storedPolicy);
    return replacementPolicyPO.getPolicyId();
  }

  /**
   * Brings the role references derived from a policy's content in line with that content.
   *
   * <p>The references are written only here and never by a caller, so {@code content} stays the one
   * authority on which roles a policy names.
   *
   * <p>Only the difference is written: a reference the content still names keeps its row, so a
   * policy edit that leaves {@code applicableRoles} alone writes no reference rows at all.
   *
   * <p>A reference the content drops is deleted rather than soft-deleted, so no edit leaves a
   * tombstone behind. Removing a role, naming it again, and removing it once more therefore cannot
   * collide on the table's uniqueness over (policy, role, deleted_at), which the two removals would
   * otherwise share whenever they read the same millisecond from the database clock.
   */
  private void updateRoleRelationsWithoutCommit(long policyId, PolicyEntity policyEntity) {
    List<PolicyRoleRelPO> desired = POConverters.initializePolicyRoleRelPOs(policyId, policyEntity);
    List<PolicyRoleRelPO> current =
        SessionUtils.getWithoutCommit(
            PolicyRoleRelMapper.class, mapper -> mapper.listByPolicyId(policyId));

    Set<String> desiredRoles =
        desired.stream().map(PolicyRoleRelPO::getRoleName).collect(Collectors.toSet());
    Set<String> currentRoles =
        current.stream().map(PolicyRoleRelPO::getRoleName).collect(Collectors.toSet());

    for (PolicyRoleRelPO superseded : current) {
      if (desiredRoles.contains(superseded.getRoleName())) {
        continue;
      }
      // A zero-row delete means the reference is already gone, which is the intended end state.
      SessionUtils.doWithoutCommit(
          PolicyRoleRelMapper.class, mapper -> mapper.deleteByIdAndVersion(superseded));
    }

    for (PolicyRoleRelPO added : desired) {
      if (currentRoles.contains(added.getRoleName())) {
        continue;
      }
      try {
        SessionUtils.doWithoutCommit(PolicyRoleRelMapper.class, mapper -> mapper.insert(added));
      } catch (RuntimeException re) {
        // Only names the backend treats as equal can collide here, e.g. "analyst" and "analyst " on
        // MySQL. Report the role, not "policy already exists". The SQL error is logged, not set as
        // the cause: the caller's handler searches causes for a duplicate key and would report that
        // again.
        if (ExceptionUtils.isDuplicateKey(re)) {
          LOG.warn(
              "Failed to write the reference to role {} for policy {} (id {})",
              added.getRoleName(),
              policyEntity.nameIdentifier(),
              policyId,
              re);
          throw new IllegalArgumentException(
              String.format(
                  "The content of policy %s names the role %s more than once; on this backend"
                      + " those names identify the same role",
                  policyEntity.name(), added.getRoleName()));
        }
        throw re;
      }
    }
  }

  /**
   * Inserts the new content snapshot, unless the write allocated none.
   *
   * <p>A write that leaves comment, enabled and content untouched keeps {@code current_version}
   * where it is, and the row still points at the snapshot it already had. Inserting that snapshot
   * again would collide with the unique key over (policy_id, version, deleted_at).
   *
   * @param oldPolicyPO the row being replaced
   * @param newPolicyPO the replacement, carrying the snapshot it points at
   */
  private void insertPolicyVersionIfAllocated(PolicyPO oldPolicyPO, PolicyPO newPolicyPO) {
    if (newPolicyPO.getCurrentVersion().equals(oldPolicyPO.getCurrentVersion())) {
      return;
    }
    SessionUtils.doWithoutCommit(
        PolicyVersionMapper.class,
        mapper -> mapper.insertPolicyVersion(newPolicyPO.getPolicyVersionPO()));
  }

  private void createHiddenTagWithoutCommit(PolicyEntity policy, PolicyPO policyPO) {
    IdGenerator idGenerator = GravitinoEnv.getInstance().idGenerator();
    Preconditions.checkState(idGenerator != null, "Policy tag ID generator is not initialized");
    TagEntity tag = HiddenPolicyTag.create(policy, idGenerator.nextId());
    try {
      TagMetaService.getInstance().insertTag(tag, false);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    PolicyTagRelPO relation =
        PolicyTagRelPO.builder()
            .withPolicyId(policy.id())
            .withTagId(tag.id())
            .withSelector(null)
            .withAuditInfo(policyPO.getAuditInfo())
            .withCurrentVersion(1L)
            .withLastVersion(1L)
            .withDeletedAt(0L)
            .build();
    int inserted =
        SessionUtils.getWithoutCommit(
            PolicyTagRelMapper.class, mapper -> mapper.insertIfAbsent(relation));
    Preconditions.checkState(
        inserted == 1, "Failed to create the hidden tag relation for policy %s", policy.id());
  }

  private void insertNewPolicyWithoutCommit(PolicyPO policyPO) {
    SessionUtils.doWithoutCommit(
        PolicyMetaMapper.class, mapper -> mapper.insertPolicyMeta(policyPO));
    SessionUtils.doWithoutCommit(
        PolicyVersionMapper.class,
        mapper -> mapper.insertPolicyVersion(policyPO.getPolicyVersionPO()));
  }

  /**
   * Resolves and exclusively locks the row an overwrite replaces, or returns null when the name and
   * the ID are both free.
   *
   * <p>The name is the primary key of the search: an overwrite claims the row that currently holds
   * the target name, and the caller-supplied policy ID is dropped in that case so the row keeps the
   * stable ID its version snapshots and relation rows point at. A caller that supplies the ID of
   * one policy together with the name of another therefore replaces the content of the policy that
   * holds the name, not the one the ID identifies. This matches {@code
   * TagMetaService.findAndLockTagForOverwrite} and is only reachable through tests today: {@link
   * org.apache.gravitino.policy.PolicyManager} always writes with {@code overwritten = false}.
   *
   * <p>The lookup by ID is the fallback for a rename-by-overwrite, where the new name is free and
   * the row is found by its stable ID.
   */
  private PolicyPO findAndLockPolicyForOverwrite(PolicyPO initializedPolicyPO) {
    PolicyPO sameNamePolicyPO =
        SessionUtils.getWithoutCommit(
            PolicyMetaMapper.class,
            mapper ->
                mapper.selectPolicyMetaByMetalakeIdAndNameForUpdate(
                    initializedPolicyPO.getMetalakeId(), initializedPolicyPO.getPolicyName()));
    if (sameNamePolicyPO != null) {
      return sameNamePolicyPO;
    }

    PolicyPO sameIdPolicyPO =
        SessionUtils.getWithoutCommit(
            PolicyMetaMapper.class,
            mapper -> mapper.selectPolicyByPolicyIdForUpdate(initializedPolicyPO.getPolicyId()));
    if (sameIdPolicyPO != null
        && !Objects.equals(sameIdPolicyPO.getMetalakeId(), initializedPolicyPO.getMetalakeId())) {
      throw new EntityAlreadyExistsException(
          "The policy ID %s already belongs to a different metalake",
          initializedPolicyPO.getPolicyId());
    }
    return sameIdPolicyPO;
  }

  /**
   * Advances the policy row to the next version, keyed on the version the caller observed. A row
   * that moved on, was renamed away, or was deleted in between matches nothing, and the failure is
   * classified as a conflict or as a missing policy by {@link #policyWriteFailure}.
   */
  private void updatePolicyRootWithVersion(
      NameIdentifier identifier, PolicyPO oldPolicyPO, PolicyPO newPolicyPO) {
    OccWriteSupport.updateWithVersion(
        () -> {
          Integer updated =
              SessionUtils.getWithoutCommit(
                  PolicyMetaMapper.class,
                  mapper -> mapper.updatePolicyMeta(newPolicyPO, oldPolicyPO));
          return updated == null ? 0 : updated;
        },
        () -> policyWriteFailure(identifier, oldPolicyPO));
  }

  private void deleteHiddenTagWithoutCommit(PolicyPO policy, String metalake) {
    TagPO tag =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class,
            mapper ->
                mapper.selectTagMetaByMetalakeIdAndNameForUpdate(
                    policy.getMetalakeId(), HiddenPolicyTag.name(policy.getPolicyId())));
    if (tag == null) {
      return;
    }
    NameIdentifier tagIdentifier = NameIdentifierUtil.ofTag(metalake, tag.getTagName());
    Preconditions.checkState(
        TagMetaService.getInstance().deleteHiddenTag(tagIdentifier, tag, policy.getPolicyId()),
        "Failed to delete hidden tag %s for policy %s",
        tag.getTagName(),
        policy.getPolicyId());
    EntityChangeLogWriter.append(tagIdentifier, Entity.EntityType.TAG, OperateType.DROP);
  }

  private void deletePolicyWithVersion(NameIdentifier identifier, PolicyPO observedPolicyPO) {
    OccWriteSupport.deleteWithVersion(
        () ->
            SessionUtils.getWithoutCommit(
                PolicyMetaMapper.class,
                mapper ->
                    mapper.softDeletePolicyByIdAndVersion(
                        observedPolicyPO.getPolicyId(), observedPolicyPO.getOccVersion())),
        () -> policyWriteFailure(identifier, observedPolicyPO));
  }

  private RuntimeException policyWriteFailure(
      NameIdentifier identifier, PolicyPO observedPolicyPO) {
    return OccWriteSupport.writeFailure(
        identifier,
        Entity.EntityType.POLICY,
        () ->
            SessionUtils.getWithoutCommit(
                PolicyMetaMapper.class,
                mapper -> mapper.selectPolicyByPolicyIdForUpdate(observedPolicyPO.getPolicyId())),
        null,
        current ->
            Objects.equals(current.getPolicyName(), observedPolicyPO.getPolicyName())
                && Objects.equals(current.getMetalakeId(), observedPolicyPO.getMetalakeId()));
  }

  /**
   * Locks the given policy rows and returns them as they are now, keyed by policy ID.
   *
   * <p>The rows are locked by one statement that orders them by policy ID, so callers that touch
   * overlapping policies take the row locks in the same order and queue up instead of deadlocking,
   * and a change touching many policies still costs a single round trip.
   *
   * <p>A row that is gone, or whose name or metalake no longer matches what the caller resolved by
   * name, is reported as missing: the caller asked for a policy name, and that name no longer
   * points at this row.
   */
  static Map<Long, PolicyPO> lockPolicies(List<PolicyPO> observedPolicyPOs) {
    Map<Long, PolicyPO> observedById = new LinkedHashMap<>();
    observedPolicyPOs.forEach(policyPO -> observedById.put(policyPO.getPolicyId(), policyPO));
    if (observedById.isEmpty()) {
      return new LinkedHashMap<>();
    }

    List<PolicyPO> lockedRows =
        SessionUtils.getWithoutCommit(
            PolicyMetaMapper.class,
            mapper ->
                mapper.listPolicyPOsByPolicyIdsForUpdate(new ArrayList<>(observedById.keySet())));
    Map<Long, PolicyPO> lockedById = new LinkedHashMap<>();
    lockedRows.forEach(policyPO -> lockedById.put(policyPO.getPolicyId(), policyPO));

    Map<Long, PolicyPO> lockedPolicyPOs = new LinkedHashMap<>();
    for (PolicyPO observedPolicyPO : observedById.values()) {
      PolicyPO lockedPolicyPO =
          OccWriteSupport.lockParentForChildWrite(
              observedPolicyPO.getPolicyName(),
              Entity.EntityType.POLICY,
              () -> lockedById.get(observedPolicyPO.getPolicyId()),
              null,
              current ->
                  Objects.equals(current.getPolicyName(), observedPolicyPO.getPolicyName())
                      && Objects.equals(current.getMetalakeId(), observedPolicyPO.getMetalakeId()));
      lockedPolicyPOs.put(lockedPolicyPO.getPolicyId(), lockedPolicyPO);
    }
    return lockedPolicyPOs;
  }

  private PolicyPO getPolicyPOByMetalakeAndName(String metalakeName, String policyName) {
    PolicyPO policyPO =
        SessionUtils.getWithoutCommit(
            PolicyMetaMapper.class,
            mapper -> mapper.selectPolicyMetaByMetalakeAndName(metalakeName, policyName));

    if (policyPO == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.POLICY.name().toLowerCase(),
          policyName);
    }
    return policyPO;
  }

  private static void beforePersist(PolicyEntity policy) {
    PolicyLifecycleHook hook = PolicyLifecycleHooks.get();
    if (hook != null) {
      hook.beforePersist(policy);
    }
  }

  private static void afterPersist(PolicyEntity policy) {
    PolicyLifecycleHook hook = PolicyLifecycleHooks.get();
    if (hook != null) {
      hook.afterPersist(policy);
    }
  }

  private static void beforeUpdate(PolicyEntity policy) {
    PolicyLifecycleHook hook = PolicyLifecycleHooks.get();
    if (hook != null) {
      hook.beforeUpdate(policy);
    }
  }

  private static void afterUpdate(PolicyEntity policy) {
    PolicyLifecycleHook hook = PolicyLifecycleHooks.get();
    if (hook != null) {
      hook.afterUpdate(policy);
    }
  }

  private static void beforeRemove(long policyId) {
    PolicyLifecycleHook hook = PolicyLifecycleHooks.get();
    if (hook != null) {
      hook.beforeRemove(policyId);
    }
  }

  private static void afterRemove(long policyId) {
    PolicyLifecycleHook hook = PolicyLifecycleHooks.get();
    if (hook != null) {
      hook.afterRemove(policyId);
    }
  }
}
