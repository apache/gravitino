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

package org.apache.gravitino.policy;

import static org.apache.gravitino.metalake.MetalakeManager.checkMetalake;
import static org.apache.gravitino.tag.TagManager.SUPPORTED_METADATA_OBJECT_TYPES_FOR_TAGS;

import com.google.common.base.Preconditions;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.Audit;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.RelationEdgeTarget;
import org.apache.gravitino.RelationUpdate;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchPolicyException;
import org.apache.gravitino.exceptions.PolicyAlreadyExistsException;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.policy.sql.InputReference;
import org.apache.gravitino.policy.sql.PolicyAttributeAllowlists;
import org.apache.gravitino.policy.sql.RestrictedSqlExpressionParserFacade;
import org.apache.gravitino.policy.sql.SqlDefinition;
import org.apache.gravitino.policy.sql.SqlExpression;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.gravitino.utils.RenameUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PolicyManager implements PolicyDispatcher {

  private static final Logger LOG = LoggerFactory.getLogger(PolicyManager.class);
  private final IdGenerator idGenerator;
  private final EntityStore entityStore;
  private final ObjectPolicyResolver objectPolicyResolver;
  private final PolicyAttributeAllowlists attributeAllowlists;

  /** Creates a policy manager without configured attributes. */
  public PolicyManager(IdGenerator idGenerator, EntityStore entityStore) {
    this(idGenerator, entityStore, PolicyAttributeAllowlists.EMPTY);
  }

  /** Creates a policy manager with the configured read-restriction attribute allowlists. */
  public PolicyManager(
      IdGenerator idGenerator,
      EntityStore entityStore,
      PolicyAttributeAllowlists attributeAllowlists) {
    this.attributeAllowlists = attributeAllowlists;
    if (!(entityStore instanceof SupportsRelationOperations)) {
      String errorMsg =
          "PolicyManager cannot run with entity store that does not support policy operations, "
              + "please configure the entity store to use relational entity store and restart the Gravitino server";
      LOG.error(errorMsg);
      throw new RuntimeException(errorMsg);
    }

    this.idGenerator = idGenerator;
    this.entityStore = entityStore;
    this.objectPolicyResolver = new ObjectPolicyResolver(entityStore);
  }

  /**
   * Applies a policy to an object through its hidden tag using the entity store.
   *
   * <p>The hidden tag is created with the policy. This method loads that tag and submits an
   * idempotent object assignment. The relation operation validates the object endpoint and owns the
   * transaction.
   *
   * <p>This internal method is not exposed through the policy dispatcher or client APIs.
   *
   * @param metalake The policy and object's metalake.
   * @param policyName The policy name.
   * @param object The metadata object to associate.
   * @param auditInfo The audit information to preserve on newly created relations.
   * @return The policy's hidden tag ID.
   * @throws IOException If an entity or relation cannot be persisted.
   * @throws NoSuchEntityException If the policy, hidden tag or target object does not exist.
   * @throws IllegalArgumentException If auditInfo is null or the object type does not support tag
   *     assignments.
   */
  public long addPolicyToObject(
      String metalake, String policyName, MetadataObject object, Audit auditInfo)
      throws IOException {
    Preconditions.checkArgument(auditInfo != null, "Policy binding audit information is required");
    Preconditions.checkArgument(
        SUPPORTED_METADATA_OBJECT_TYPES_FOR_TAGS.contains(object.type()),
        "Unsupported policy binding object type: %s",
        object.type());
    checkMetalake(NameIdentifier.of(metalake), entityStore);

    NameIdentifier policyIdent = NameIdentifierUtil.ofPolicy(metalake, policyName);
    PolicyEntity policy =
        entityStore.get(policyIdent, Entity.EntityType.POLICY, PolicyEntity.class);
    NameIdentifier tagIdent = NameIdentifierUtil.ofTag(metalake, HiddenPolicyTag.name(policy.id()));
    TagEntity tag = entityStore.get(tagIdent, Entity.EntityType.TAG, TagEntity.class);
    entityStore
        .relationOperations()
        .updateEntityRelations(
            RelationUpdate.of(
                    SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                    MetadataObjectUtil.toEntityIdent(metalake, object),
                    MetadataObjectUtil.toEntityType(object),
                    new RelationEdgeTarget[] {
                      RelationEdgeTarget.of(tagIdent, Entity.EntityType.TAG, null)
                    },
                    null)
                .withAuditInfo(auditInfo));
    return tag.id();
  }

  @Override
  public String[] listPolicies(String metalake) {
    return Arrays.stream(listPolicyInfos(metalake)).map(PolicyEntity::name).toArray(String[]::new);
  }

  @Override
  public PolicyEntity[] listPolicyInfos(String metalake) {
    NameIdentifier metalakeIdent = NameIdentifierUtil.ofMetalake(metalake);
    checkMetalake(metalakeIdent, entityStore);
    try {
      return entityStore
          .list(NamespaceUtil.ofPolicy(metalake), PolicyEntity.class, Entity.EntityType.POLICY)
          .toArray(new PolicyEntity[0]);
    } catch (IOException ioe) {
      LOG.error("Failed to list policies under metalake {}", metalake, ioe);
      throw new RuntimeException(ioe);
    }
  }

  @Override
  public PolicyEntity getPolicy(String metalake, String policyName) throws NoSuchPolicyException {
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    try {
      return entityStore.get(
          NameIdentifierUtil.ofPolicy(metalake, policyName),
          Entity.EntityType.POLICY,
          PolicyEntity.class);
    } catch (NoSuchEntityException e) {
      throw new NoSuchPolicyException(
          "Policy with name %s under metalake %s does not exist", policyName, metalake);
    } catch (IOException ioe) {
      LOG.error("Failed to get policy {} under metalake {}", policyName, metalake, ioe);
      throw new RuntimeException(ioe);
    }
  }

  @Override
  public PolicyEntity createPolicy(
      String metalake,
      String policyName,
      Policy.BuiltInType type,
      String comment,
      boolean enabled,
      PolicyContent content)
      throws PolicyAlreadyExistsException {
    NameIdentifierUtil.checkMetadataObjectName(
        NameIdentifierUtil.ofPolicy(metalake, policyName), Entity.EntityType.POLICY);
    NameIdentifier metalakeIdent = NameIdentifierUtil.ofMetalake(metalake);
    checkMetalake(metalakeIdent, entityStore);
    content.validate();
    validateNoMaskedOptionPlaceholders(content);
    validateReadRestrictionContent(type, content);

    PolicyEntity policyEntity =
        PolicyEntity.builder()
            .withId(idGenerator.nextId())
            .withName(policyName)
            .withNamespace(NamespaceUtil.ofPolicy(metalake))
            .withComment(comment)
            .withPolicyType(type)
            .withEnabled(enabled)
            .withContent(content)
            .withAuditInfo(
                AuditInfo.builder()
                    .withCreator(PrincipalUtils.getCurrentPrincipal().getName())
                    .withCreateTime(Instant.now())
                    .build())
            .build();

    try {
      entityStore.put(policyEntity, false /* overwritten */);
      return policyEntity;
    } catch (EntityAlreadyExistsException e) {
      throw new PolicyAlreadyExistsException(
          "Policy with name %s under metalake %s already exists", policyName, metalake);
    } catch (IOException ioe) {
      LOG.error("Failed to create policy {} under metalake {}", policyName, metalake, ioe);
      throw new RuntimeException(ioe);
    }
  }

  @Override
  public PolicyEntity alterPolicy(String metalake, String policyName, PolicyChange... changes)
      throws NoSuchPolicyException, PolicyAlreadyExistsException {
    NameIdentifier metalakeIdent = NameIdentifierUtil.ofMetalake(metalake);
    checkMetalake(metalakeIdent, entityStore);
    try {
      return entityStore.update(
          NameIdentifierUtil.ofPolicy(metalake, policyName),
          PolicyEntity.class,
          Entity.EntityType.POLICY,
          policyEntity -> updatePolicyEntity(policyEntity, changes));
    } catch (NoSuchEntityException e) {
      throw new NoSuchPolicyException(
          "Policy with name %s under metalake %s does not exist", policyName, metalake);
    } catch (EntityAlreadyExistsException e) {
      String newName =
          RenameUtils.getLastRenameName(
              policyName,
              changes,
              PolicyChange.RenamePolicy.class,
              PolicyChange.RenamePolicy::getNewName);
      throw new PolicyAlreadyExistsException(
          e, "Policy with name %s under metalake %s already exists", newName, metalake);
    } catch (IOException ioe) {
      LOG.error("Failed to alter policy {} under metalake {}", policyName, metalake, ioe);
      throw new RuntimeException(ioe);
    }
  }

  @Override
  public void enablePolicy(String metalake, String policyName) throws NoSuchPolicyException {
    changePolicyEnabledState(metalake, policyName, true);
  }

  @Override
  public void disablePolicy(String metalake, String policyName) throws NoSuchPolicyException {
    changePolicyEnabledState(metalake, policyName, false);
  }

  @Override
  public boolean deletePolicy(String metalake, String policyName) {
    NameIdentifier metalakeIdent = NameIdentifierUtil.ofMetalake(metalake);
    checkMetalake(metalakeIdent, entityStore);
    try {
      return entityStore.delete(
          NameIdentifierUtil.ofPolicy(metalake, policyName), Entity.EntityType.POLICY);
    } catch (IOException ioe) {
      LOG.error("Failed to delete policy {} under metalake {}", policyName, metalake, ioe);
      throw new RuntimeException(ioe);
    }
  }

  @Override
  public RelationalEntity<?>[] listTagAssociationsForPolicy(String metalake, String policyName) {
    NameIdentifier policyIdentifier = NameIdentifierUtil.ofPolicy(metalake, policyName);
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    loadPolicyEntity(metalake, policyName);
    try {
      return entityStore
          .relationOperations()
          .batchListEntitiesByRelation(
              SupportsRelationOperations.Type.POLICY_TAG_REL,
              Collections.singletonList(policyIdentifier),
              Entity.EntityType.POLICY)
          .stream()
          .toArray(RelationalEntity<?>[]::new);
    } catch (IOException e) {
      LOG.error(
          "Failed to list tag associations for policy {} under metalake {}",
          policyName,
          metalake,
          e);
      throw new RuntimeException(e);
    }
  }

  @Override
  public PolicyEntity[] listPolicyInfosForMetadataObject(
      String metalake, MetadataObject metadataObject) {
    MetadataObjectUtil.checkTagLookupTarget(metadataObject);
    MetadataObjectUtil.checkMetadataObject(metalake, metadataObject);
    checkMetalake(NameIdentifier.of(metalake), entityStore);

    // Tag-derived policy reads are best-effort across the object and its ancestors.
    return objectPolicyResolver.resolve(metalake, metadataObject);
  }

  @Override
  public Map<MetadataObject, PolicyEntity[]> listPolicyInfosForMetadataObjects(
      String metalake, List<MetadataObject> metadataObjects) {
    Preconditions.checkArgument(metadataObjects != null, "Metadata objects cannot be null");
    if (metadataObjects.isEmpty()) {
      return new LinkedHashMap<>();
    }
    metadataObjects.forEach(MetadataObjectUtil::checkTagLookupTarget);
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    return objectPolicyResolver.resolve(metalake, metadataObjects);
  }

  @Override
  public Map<MetadataObject, ObjectPolicyResolver.ResolutionResult>
      resolvePoliciesForMetadataObjects(String metalake, List<MetadataObject> metadataObjects) {
    if (metadataObjects.isEmpty()) {
      return new LinkedHashMap<>();
    }
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    return objectPolicyResolver.resolveResults(metalake, metadataObjects);
  }

  private PolicyEntity loadPolicyEntity(String metalake, String policyName) {
    try {
      return entityStore.get(
          NameIdentifierUtil.ofPolicy(metalake, policyName),
          Entity.EntityType.POLICY,
          PolicyEntity.class);
    } catch (NoSuchEntityException e) {
      throw new NoSuchPolicyException(
          e, "Policy with name %s under metalake %s does not exist", policyName, metalake);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private void changePolicyEnabledState(
      String metalake, String policyName, boolean expectedEnabledState) {
    NameIdentifier metalakeIdent = NameIdentifierUtil.ofMetalake(metalake);
    checkMetalake(metalakeIdent, entityStore);

    try {
      entityStore.update(
          NameIdentifierUtil.ofPolicy(metalake, policyName),
          PolicyEntity.class,
          Entity.EntityType.POLICY,
          policyEntity -> {
            // Compare with the store's update snapshot. A peer may have changed the policy
            // since this node cached it.
            if (policyEntity.enabled() == expectedEnabledState) {
              return policyEntity;
            }
            PolicyEntity.Builder builder = newPolicyBuilder(policyEntity);
            builder.withEnabled(expectedEnabledState);
            // Enable/disable must not re-validate legacy stored content.
            return builder.buildSkippingContentValidation();
          });
    } catch (NoSuchEntityException e) {
      throw new NoSuchPolicyException(
          e, "Policy with name %s under metalake %s does not exist", policyName, metalake);
    } catch (IOException ioe) {
      LOG.error(
          "Failed to change policy {} enabled state under metalake {}", policyName, metalake, ioe);
      throw new RuntimeException(ioe);
    }
  }

  private PolicyEntity.Builder newPolicyBuilder(PolicyEntity policyEntity) {
    return PolicyEntity.builder()
        .withId(policyEntity.id())
        .withName(policyEntity.name())
        .withNamespace(policyEntity.namespace())
        .withComment(policyEntity.comment())
        .withPolicyType(policyEntity.policyType())
        .withEnabled(policyEntity.enabled())
        .withContent(policyEntity.content())
        .withAuditInfo(
            AuditInfo.builder()
                .withCreator(policyEntity.auditInfo().creator())
                .withCreateTime(policyEntity.auditInfo().createTime())
                .withLastModifier(PrincipalUtils.getCurrentPrincipal().getName())
                .withLastModifiedTime(Instant.now())
                .build());
  }

  @SuppressWarnings("deprecation")
  private PolicyEntity updatePolicyEntity(PolicyEntity policyEntity, PolicyChange... changes) {
    String newName = policyEntity.name();
    String newComment = policyEntity.comment();
    PolicyContent newContent = policyEntity.content();
    boolean contentUpdated = false;

    for (PolicyChange change : changes) {
      if (change instanceof PolicyChange.RenamePolicy) {
        newName = ((PolicyChange.RenamePolicy) change).getNewName();
        NameIdentifierUtil.checkMetadataObjectName(
            NameIdentifier.of(policyEntity.namespace(), newName), Entity.EntityType.POLICY);
      } else if (change instanceof PolicyChange.UpdatePolicyComment) {
        newComment = ((PolicyChange.UpdatePolicyComment) change).getNewComment();
      } else if (change instanceof PolicyChange.UpdateContent) {
        PolicyChange.UpdateContent updateContent = (PolicyChange.UpdateContent) change;
        Policy.BuiltInType policyType =
            Policy.BuiltInType.fromPolicyType(updateContent.getPolicyType());
        Preconditions.checkArgument(
            policyEntity.policyType() == policyType,
            "Policy type mismatch: expected %s but got %s",
            policyEntity.policyType(),
            updateContent.getPolicyType());

        if (policyType != Policy.BuiltInType.CUSTOM) {
          // cannot change the supported object types for built-in policies
          Preconditions.checkArgument(
              Sets.symmetricDifference(
                      policyEntity.content().supportedObjectTypes(),
                      updateContent.getContent().supportedObjectTypes())
                  .isEmpty(),
              "Policy content type mismatch: expected %s but got %s",
              policyEntity.content().supportedObjectTypes(),
              updateContent.getContent().supportedObjectTypes());
        }

        newContent = updateContent.getContent();
        contentUpdated = true;
        validateReadRestrictionContent(policyType, newContent);
      } else {
        throw new IllegalArgumentException("Unsupported policy change: " + change);
      }
    }

    // Rename/comment must not re-validate legacy stored content that would fail new checks.
    if (contentUpdated) {
      newContent.validate();
      validateNoMaskedOptionPlaceholders(newContent);
    }

    PolicyEntity.Builder builder = newPolicyBuilder(policyEntity);
    builder.withName(newName);
    builder.withComment(newComment);
    builder.withContent(newContent);

    return contentUpdated ? builder.build() : builder.buildSkippingContentValidation();
  }

  private static void validateNoMaskedOptionPlaceholders(PolicyContent content) {
    if (!(content instanceof ExecutablePolicyContent)) {
      return;
    }
    PolicyExecutionSpec spec = ((ExecutablePolicyContent) content).executionSpec();
    HiddenPropertyMaskUtils.validateNoMaskedPlaceholders(spec.jobOptions());
    HiddenPropertyMaskUtils.validateNoMaskedPlaceholders(spec.updaterOptions());
  }

  private void validateReadRestrictionContent(
      Policy.BuiltInType policyType, PolicyContent content) {
    if (policyType == Policy.BuiltInType.ROW_FILTER && content instanceof RowFilterContent) {
      SqlDefinition definition =
          RestrictedSqlExpressionParserFacade.parseRowFilter(
              ((RowFilterContent) content).expression());
      attributeAllowlists.validate(definition.body());
      Set<String> referenced = new HashSet<>();
      collectInputReferences(definition.body(), referenced);
      for (String parameter : definition.parameters().keySet()) {
        Preconditions.checkArgument(
            referenced.contains(parameter), "Unused row-filter parameter: %s", parameter);
      }
    } else if (policyType == Policy.BuiltInType.COLUMN_MASK
        && content instanceof ColumnMaskContent) {
      attributeAllowlists.validate(
          RestrictedSqlExpressionParserFacade.parseColumnMask(
                  ((ColumnMaskContent) content).expression())
              .body());
    }
  }

  private static void collectInputReferences(SqlExpression expression, Set<String> referenced) {
    if (expression instanceof InputReference) {
      referenced.add(((InputReference) expression).name());
    }
    expression.children().forEach(child -> collectInputReferences(child, referenced));
  }
}
