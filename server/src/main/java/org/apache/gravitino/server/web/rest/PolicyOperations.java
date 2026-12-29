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
package org.apache.gravitino.server.web.rest;

import static org.apache.gravitino.dto.util.DTOConverters.fromDTO;

import com.codahale.metrics.annotation.ResponseMetered;
import com.codahale.metrics.annotation.Timed;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nullable;
import javax.inject.Inject;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.DELETE;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.GET;
import javax.ws.rs.PATCH;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.Response;
import org.apache.gravitino.Entity;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.dto.policy.PolicyAssociationSelectorDTO;
import org.apache.gravitino.dto.policy.PolicyContentDTO;
import org.apache.gravitino.dto.policy.PolicyDTO;
import org.apache.gravitino.dto.requests.PolicyCreateRequest;
import org.apache.gravitino.dto.requests.PolicySetRequest;
import org.apache.gravitino.dto.requests.PolicyUpdateRequest;
import org.apache.gravitino.dto.requests.PolicyUpdatesRequest;
import org.apache.gravitino.dto.responses.BaseResponse;
import org.apache.gravitino.dto.responses.DropResponse;
import org.apache.gravitino.dto.responses.NameListResponse;
import org.apache.gravitino.dto.responses.PolicyListResponse;
import org.apache.gravitino.dto.responses.PolicyResponse;
import org.apache.gravitino.dto.responses.TagForPolicyAssociationListResponse;
import org.apache.gravitino.dto.tag.TagForPolicyAssociationDTO;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.json.PolicyAssociationSelectorSerde;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.metrics.MetricNames;
import org.apache.gravitino.policy.AllValuesSelector;
import org.apache.gravitino.policy.HiddenPolicyTag;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyChange;
import org.apache.gravitino.policy.PolicyDispatcher;
import org.apache.gravitino.secret.SecretPropertyUtils;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.AuthorizationMetadata;
import org.apache.gravitino.server.authorization.annotations.AuthorizationRequest;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.web.Utils;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Path("metalakes/{metalake}/policies")
public class PolicyOperations {

  private static final Logger LOG = LoggerFactory.getLogger(PolicyOperations.class);

  private final PolicyDispatcher policyDispatcher;

  @Context private HttpServletRequest httpRequest;

  @Inject
  public PolicyOperations(PolicyDispatcher policyDispatcher) {
    this.policyDispatcher = policyDispatcher;
  }

  @GET
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "list-policies." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "list-policies", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response listPolicies(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @QueryParam("details") @DefaultValue("false") boolean verbose) {
    LOG.info(
        "Received list policy {} request for metalake: {}", verbose ? "infos" : "names", metalake);

    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            if (verbose) {
              PolicyEntity[] policies = policyDispatcher.listPolicyInfos(metalake);
              PolicyDTO[] policyDTOs =
                  Arrays.stream(policies)
                      .map(p -> toDTO(p, Optional.empty()))
                      .toArray(PolicyDTO[]::new);
              policyDTOs =
                  MetadataAuthzHelper.filterByExpression(
                      metalake,
                      AuthorizationExpressionConstants.LOAD_POLICY_AUTHORIZATION_EXPRESSION,
                      Entity.EntityType.POLICY,
                      policyDTOs,
                      (policyDTO -> NameIdentifierUtil.ofPolicy(metalake, policyDTO.name())));
              LOG.info("List {} policies info under metalake: {}", policyDTOs.length, metalake);
              return Utils.ok(new PolicyListResponse(policyDTOs));

            } else {
              String[] policyNames = policyDispatcher.listPolicies(metalake);
              policyNames = policyNames == null ? new String[0] : policyNames;
              policyNames =
                  MetadataAuthzHelper.filterByExpression(
                      metalake,
                      AuthorizationExpressionConstants.LOAD_POLICY_AUTHORIZATION_EXPRESSION,
                      Entity.EntityType.POLICY,
                      policyNames,
                      (policyName -> NameIdentifierUtil.ofPolicy(metalake, policyName)));
              LOG.info("List {} policies under metalake: {}", policyNames.length, metalake);
              return Utils.ok(new NameListResponse(policyNames));
            }
          });
    } catch (Exception e) {
      return ExceptionHandlers.handlePolicyException(OperationType.LIST, "", metalake, e);
    }
  }

  @POST
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "create-policy." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "create-policy", absolute = true)
  @AuthorizationExpression(expression = "METALAKE::OWNER || METALAKE::CREATE_POLICY")
  public Response createPolicy(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @AuthorizationRequest(type = AuthorizationRequest.RequestType.CREATE_POLICY)
          PolicyCreateRequest request) {
    if (request == null) {
      LOG.warn("Received create policy request with null request body");
      return ExceptionHandlers.handlePolicyException(
          OperationType.CREATE,
          "",
          metalake,
          new IllegalArgumentException("Request body cannot be null"));
    }

    String policyName = request.getName();
    LOG.info("Received create policy request under metalake: {}", metalake);

    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            request.validate();
            NameIdentifierUtil.checkMetadataObjectName(
                NameIdentifierUtil.ofPolicy(metalake, request.getName()), Entity.EntityType.POLICY);
            PolicyEntity policy =
                policyDispatcher.createPolicy(
                    metalake,
                    request.getName(),
                    Policy.BuiltInType.fromPolicyType(request.getPolicyType()),
                    request.getComment(),
                    request.getEnabled(),
                    fromDTO(request.getPolicyContent()));

            LOG.info("Created policy: {} under metalake: {}", policy.name(), metalake);
            return Utils.ok(new PolicyResponse(toDTO(policy, Optional.empty())));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handlePolicyException(OperationType.CREATE, policyName, metalake, e);
    }
  }

  @GET
  @Path("{policy}")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "get-policy." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "get-policy", absolute = true)
  @AuthorizationExpression(
      expression = AuthorizationExpressionConstants.LOAD_POLICY_AUTHORIZATION_EXPRESSION)
  public Response getPolicy(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @PathParam("policy") @AuthorizationMetadata(type = Entity.EntityType.POLICY) String name) {
    LOG.info("Received get policy request for policy: {} under metalake: {}", name, metalake);

    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            PolicyEntity policy = policyDispatcher.getPolicy(metalake, name);
            LOG.info("Get policy: {} under metalake: {}", name, metalake);
            return Utils.ok(new PolicyResponse(toDTO(policy, Optional.empty())));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handlePolicyException(OperationType.GET, name, metalake, e);
    }
  }

  @PUT
  @Path("{policy}")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "alter-policy." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "alter-policy", absolute = true)
  @AuthorizationExpression(expression = "METALAKE::OWNER || POLICY::OWNER")
  public Response alterPolicy(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @PathParam("policy") @AuthorizationMetadata(type = Entity.EntityType.POLICY) String name,
      @AuthorizationRequest(type = AuthorizationRequest.RequestType.ALTER_POLICY)
          PolicyUpdatesRequest request) {
    LOG.info("Received alter policy request for policy: {} under metalake: {}", name, metalake);
    if (request == null) {
      return ExceptionHandlers.handlePolicyException(
          OperationType.ALTER,
          name,
          metalake,
          new IllegalArgumentException("Request body cannot be null"));
    }

    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            request.validate();
            PolicyChange[] changes =
                request.getUpdates().stream()
                    .map(PolicyUpdateRequest::policyChange)
                    .toArray(PolicyChange[]::new);
            for (PolicyChange change : changes) {
              if (change instanceof PolicyChange.RenamePolicy) {
                NameIdentifierUtil.checkMetadataObjectName(
                    NameIdentifierUtil.ofPolicy(
                        metalake, ((PolicyChange.RenamePolicy) change).getNewName()),
                    Entity.EntityType.POLICY);
              }
            }
            PolicyEntity policy = policyDispatcher.alterPolicy(metalake, name, changes);

            LOG.info("Altered policy: {} under metalake: {}", name, metalake);
            return Utils.ok(new PolicyResponse(toDTO(policy, Optional.empty())));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handlePolicyException(OperationType.ALTER, name, metalake, e);
    }
  }

  @PATCH
  @Path("{policy}")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "set-policy." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "set-policy", absolute = true)
  @AuthorizationExpression(expression = "METALAKE::OWNER || POLICY::OWNER")
  public Response setPolicy(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @PathParam("policy") @AuthorizationMetadata(type = Entity.EntityType.POLICY) String name,
      @AuthorizationRequest(type = AuthorizationRequest.RequestType.ALTER_POLICY)
          PolicySetRequest request) {
    if (request == null) {
      return ExceptionHandlers.handlePolicyException(
          OperationType.SET,
          name,
          metalake,
          new IllegalArgumentException("Request body cannot be null"));
    }

    LOG.info("Received set policy request for policy: {} under metalake: {}", name, metalake);
    OperationType op = request.isEnable() ? OperationType.ENABLE : OperationType.DISABLE;

    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            if (op == OperationType.ENABLE) {
              policyDispatcher.enablePolicy(metalake, name);
            } else {
              policyDispatcher.disablePolicy(metalake, name);
            }

            Response response = Utils.ok(new BaseResponse());
            LOG.info(
                "Successfully {} policy: {} under metalake: {}",
                request.isEnable() ? "enabled" : "disabled",
                name,
                metalake);
            return response;
          });
    } catch (Exception e) {
      return ExceptionHandlers.handlePolicyException(op, name, metalake, e);
    }
  }

  @DELETE
  @Path("{policy}")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "delete-policy." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "delete-policy", absolute = true)
  @AuthorizationExpression(expression = "METALAKE::OWNER || POLICY::OWNER")
  public Response deletePolicy(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @PathParam("policy") @AuthorizationMetadata(type = Entity.EntityType.POLICY) String name) {
    LOG.info("Received delete policy request for policy: {} under metalake: {}", name, metalake);

    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            boolean deleted = policyDispatcher.deletePolicy(metalake, name);
            if (!deleted) {
              LOG.warn("Cannot find to be deleted policy {} under metalake {}", name, metalake);
            } else {
              LOG.info("Deleted policy: {} under metalake: {}", name, metalake);
            }

            return Utils.ok(new DropResponse(deleted));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handlePolicyException(OperationType.DELETE, name, metalake, e);
    }
  }

  @GET
  @Path("{policy}/tags")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "list-tags-for-policy." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "list-tags-for-policy", absolute = true)
  @AuthorizationExpression(
      expression = AuthorizationExpressionConstants.LOAD_POLICY_AUTHORIZATION_EXPRESSION)
  public Response listTagsForPolicy(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @PathParam("policy") @AuthorizationMetadata(type = Entity.EntityType.POLICY)
          String policyName,
      @QueryParam("details") @DefaultValue("false") boolean verbose) {
    LOG.info(
        "Received list tag associations for policy: {} under metalake: {}", policyName, metalake);
    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            RelationalEntity<?>[] associations =
                policyDispatcher.listTagAssociationsForPolicy(metalake, policyName);
            associations =
                Arrays.stream(associations)
                    .filter(
                        relation -> !HiddenPolicyTag.isReservedName(relation.targetEntity().name()))
                    .toArray(RelationalEntity<?>[]::new);
            associations =
                MetadataAuthzHelper.filterByExpression(
                    metalake,
                    AuthorizationExpressionConstants.LOAD_TAG_AUTHORIZATION_EXPRESSION,
                    Entity.EntityType.TAG,
                    associations,
                    association ->
                        NameIdentifierUtil.ofTag(metalake, association.targetEntity().name()));
            if (!verbose) {
              String[] names =
                  Arrays.stream(associations)
                      .map(association -> association.targetEntity().name())
                      .toArray(String[]::new);
              return Utils.ok(new NameListResponse(names));
            }

            TagForPolicyAssociationDTO[] associationDTOs =
                Arrays.stream(associations)
                    .map(
                        association ->
                            new TagForPolicyAssociationDTO(
                                DTOConverters.toDTO(
                                    (TagEntity) association.targetEntity(), Optional.empty()),
                                toSelectorDTO(association)))
                    .toArray(TagForPolicyAssociationDTO[]::new);
            return Utils.ok(new TagForPolicyAssociationListResponse(associationDTOs));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handlePolicyException(OperationType.LIST, policyName, metalake, e);
    }
  }

  static PolicyDTO toDTO(PolicyEntity policy, Optional<Boolean> inherited) {
    String policyType = policy.policyType().policyType();
    PolicyDTO.Builder builder =
        PolicyDTO.builder()
            .withName(policy.name())
            .withComment(policy.comment())
            .withPolicyType(policyType)
            .withEnabled(policy.enabled())
            .withContent(maskPolicyContent(DTOConverters.toDTO(policy.content())))
            .withInherited(inherited)
            .withAudit(DTOConverters.toDTO(policy.auditInfo()));

    return builder.build();
  }

  static PolicyAssociationSelectorDTO toSelectorDTO(RelationalEntity<?> association) {
    return PolicyAssociationSelectorDTO.fromSelector(
        association
            .relationValue()
            .map(PolicyAssociationSelectorSerde::deserialize)
            .orElseGet(AllValuesSelector::get));
  }

  @Nullable
  private static PolicyContentDTO maskPolicyContent(@Nullable PolicyContentDTO content) {
    if (!(content instanceof PolicyContentDTO.ExecutionPeersDTO)) {
      return content;
    }
    PolicyContentDTO.ExecutionPeersDTO peers = (PolicyContentDTO.ExecutionPeersDTO) content;
    Map<String, String> jobOptions = maskOptionMap(peers.jobOptions());
    Map<String, String> updaterOptions = maskOptionMap(peers.updaterOptions());
    if (jobOptions.equals(peers.jobOptions()) && updaterOptions.equals(peers.updaterOptions())) {
      return content;
    }
    Map<String, String> maskedJobOptions = emptyToNull(jobOptions);
    Map<String, String> maskedUpdaterOptions = emptyToNull(updaterOptions);
    if (content instanceof PolicyContentDTO.IcebergCompactionContentDTO) {
      PolicyContentDTO.IcebergCompactionContentDTO compaction =
          (PolicyContentDTO.IcebergCompactionContentDTO) content;
      return PolicyContentDTO.IcebergCompactionContentDTO.builder()
          .withMinDataFileMse(compaction.minDataFileMse())
          .withMinDeleteFileNumber(compaction.minDeleteFileNumber())
          .withDataFileMseWeight(compaction.dataFileMseWeight())
          .withDeleteFileNumberWeight(compaction.deleteFileNumberWeight())
          .withMaxPartitionNum(compaction.maxPartitionNum())
          .withRewriteStrategy(compaction.rewriteStrategy())
          .withSortOrder(compaction.sortOrder())
          .withRewriteOptions(compaction.rewriteOptions())
          .withTimeTrigger(compaction.timeTrigger())
          .withCommitTrigger(compaction.commitTrigger())
          .withMinIntervalMs(compaction.minIntervalMs())
          .withJobOptions(maskedJobOptions)
          .withUpdaterOptions(maskedUpdaterOptions)
          .build();
    }
    if (content instanceof PolicyContentDTO.IcebergOrphanFileRemovalContentDTO) {
      PolicyContentDTO.IcebergOrphanFileRemovalContentDTO orphan =
          (PolicyContentDTO.IcebergOrphanFileRemovalContentDTO) content;
      return PolicyContentDTO.IcebergOrphanFileRemovalContentDTO.builder()
          .withOlderThanDays(orphan.olderThanDays())
          .withLocation(orphan.location())
          .withDryRun(orphan.dryRun())
          .withPrefixListing(orphan.prefixListing())
          .withTimeTrigger(orphan.timeTrigger())
          .withCommitTrigger(orphan.commitTrigger())
          .withMinIntervalMs(orphan.minIntervalMs())
          .withJobOptions(maskedJobOptions)
          .withUpdaterOptions(maskedUpdaterOptions)
          .build();
    }
    if (content instanceof PolicyContentDTO.IcebergSnapshotExpirationContentDTO) {
      PolicyContentDTO.IcebergSnapshotExpirationContentDTO expiration =
          (PolicyContentDTO.IcebergSnapshotExpirationContentDTO) content;
      return PolicyContentDTO.IcebergSnapshotExpirationContentDTO.builder()
          .withOlderThanDays(expiration.olderThanDays())
          .withRetainLast(expiration.retainLast())
          .withStreamResults(expiration.streamResults())
          .withTimeTrigger(expiration.timeTrigger())
          .withCommitTrigger(expiration.commitTrigger())
          .withMinIntervalMs(expiration.minIntervalMs())
          .withJobOptions(maskedJobOptions)
          .withUpdaterOptions(maskedUpdaterOptions)
          .build();
    }
    if (content instanceof PolicyContentDTO.IcebergRewriteManifestsContentDTO) {
      PolicyContentDTO.IcebergRewriteManifestsContentDTO rewrite =
          (PolicyContentDTO.IcebergRewriteManifestsContentDTO) content;
      return PolicyContentDTO.IcebergRewriteManifestsContentDTO.builder()
          .withManifestCountThreshold(rewrite.manifestCountThreshold())
          .withSpecId(rewrite.specId())
          .withUseCaching(rewrite.useCaching())
          .withTimeTrigger(rewrite.timeTrigger())
          .withCommitTrigger(rewrite.commitTrigger())
          .withMinIntervalMs(rewrite.minIntervalMs())
          .withJobOptions(maskedJobOptions)
          .withUpdaterOptions(maskedUpdaterOptions)
          .build();
    }
    throw new IllegalStateException(
        "Unsupported executable policy content type: " + content.getClass().getName());
  }

  private static Map<String, String> maskOptionMap(Map<String, String> options) {
    if (options == null || options.isEmpty()) {
      return options == null ? Collections.emptyMap() : options;
    }
    Map<String, String> masked = new LinkedHashMap<>();
    boolean changed = false;
    for (Map.Entry<String, String> entry : options.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (SecretPropertyUtils.isSensitivePropertyKey(key)
          || SecretPropertyUtils.isSecretProperty(key, value)) {
        masked.put(key, HiddenPropertyMaskUtils.MASKED_VALUE);
        changed = true;
      } else {
        masked.put(key, value);
      }
    }
    return changed ? Collections.unmodifiableMap(masked) : options;
  }

  @Nullable
  private static Map<String, String> emptyToNull(Map<String, String> options) {
    return options == null || options.isEmpty() ? null : options;
  }
}
