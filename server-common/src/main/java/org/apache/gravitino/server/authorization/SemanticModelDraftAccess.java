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
package org.apache.gravitino.server.authorization;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;
import java.security.Principal;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.function.Supplier;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.semantic.SemanticModelDraftVisibilityPolicy;
import org.apache.gravitino.storage.relational.service.SemanticModelMetaService;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Evaluates Semantic Model publication state and draft visibility policy for {@code
 * CAN_ACCESS_METADATA} and revision endpoints. Batch callers preload states into {@link
 * AuthorizationRequestContext} so large listings avoid per-object queries.
 */
public final class SemanticModelDraftAccess {

  private static final Logger LOG = LoggerFactory.getLogger(SemanticModelDraftAccess.class);
  private static final Supplier<SemanticModelDraftVisibilityPolicy> DEFAULT_POLICY_SUPPLIER =
      Suppliers.memoize(SemanticModelDraftAccess::loadDraftVisibilityPolicy);

  /** Shared stateless instance bound into OGNL evaluation contexts. */
  public static final SemanticModelDraftAccess INSTANCE = new SemanticModelDraftAccess();

  private static volatile SemanticModelDraftVisibilityPolicy policyOverride;

  private SemanticModelDraftAccess() {}

  /**
   * Returns whether the given Semantic Model is published ({@code active_version > 0}) or does not
   * exist. Only models that exist with {@code active_version == 0} (or whose lookup failed) return
   * {@code false}.
   *
   * @param metalake the containing metalake
   * @param object the Semantic Model metadata object
   * @param context the current authorization request context
   * @return {@code true} if the model is published or missing, {@code false} if it is an
   *     unpublished draft or its lookup failed
   */
  public boolean isPublishedOrMissing(
      String metalake, MetadataObject object, AuthorizationRequestContext context) {
    if (object == null || object.type() != MetadataObject.Type.SEMANTIC_MODEL) {
      return false;
    }
    NameIdentifier identifier;
    try {
      identifier = normalizeIdentifier(metalake, object);
    } catch (NotFoundException e) {
      LOG.debug(
          "Catalog not found while normalizing Semantic Model {} in metalake {}; keeping read "
              + "check result",
          object.fullName(),
          metalake,
          e);
      return true;
    } catch (RuntimeException e) {
      LOG.warn(
          "Failed to normalize Semantic Model {} in metalake {}; hiding it from the caller",
          object.fullName(),
          metalake,
          e);
      return false;
    }

    Optional<Boolean> state =
        context.computeSemanticModelPublishedIfAbsent(
            identifier,
            id -> {
              try {
                Map<NameIdentifier, Boolean> states =
                    SemanticModelMetaService.getInstance()
                        .getSemanticModelPublishedStates(List.of(id));
                return Optional.ofNullable(states.get(id));
              } catch (RuntimeException e) {
                LOG.warn(
                    "Failed to look up publication state for Semantic Model {}; hiding it from "
                        + "the caller",
                    id,
                    e);
                return Optional.of(false);
              }
            });
    return state.orElse(true);
  }

  /**
   * Returns whether the configured {@link SemanticModelDraftVisibilityPolicy} allows the caller to
   * view drafts of the given Semantic Model metadata object.
   *
   * @param principal the caller principal
   * @param metalake the containing metalake
   * @param object the Semantic Model metadata object
   * @return {@code true} if the policy allows draft access, {@code false} otherwise
   */
  public boolean canViewDraft(Principal principal, String metalake, MetadataObject object) {
    if (object == null || object.type() != MetadataObject.Type.SEMANTIC_MODEL) {
      return false;
    }
    NameIdentifier identifier;
    try {
      identifier = normalizeIdentifier(metalake, object);
    } catch (RuntimeException e) {
      LOG.warn(
          "Failed to normalize Semantic Model {} in metalake {} for draft visibility check",
          object.fullName(),
          metalake,
          e);
      return false;
    }
    return draftVisibilityPolicy().canViewDraft(principal, identifier);
  }

  /**
   * Returns whether the configured {@link SemanticModelDraftVisibilityPolicy} allows the caller to
   * view drafts of the given Semantic Model identifier.
   *
   * @param principal the caller principal
   * @param semanticModel the Semantic Model identifier
   * @return {@code true} if the policy allows draft access, {@code false} otherwise
   */
  public boolean canViewDraft(Principal principal, NameIdentifier semanticModel) {
    if (semanticModel == null) {
      return false;
    }
    String metalake = NameIdentifierUtil.getMetalake(semanticModel);
    MetadataObject object =
        NameIdentifierUtil.toMetadataObjectForRead(semanticModel, Entity.EntityType.SEMANTIC_MODEL);
    return canViewDraft(principal, metalake, object);
  }

  static NameIdentifier normalizeIdentifier(String metalake, MetadataObject object) {
    MetadataObject normalized = MetadataIdConverter.normalizeMetadataObject(object, metalake);
    return MetadataObjectUtil.toEntityIdent(metalake, normalized);
  }

  private static SemanticModelDraftVisibilityPolicy draftVisibilityPolicy() {
    SemanticModelDraftVisibilityPolicy override = policyOverride;
    return override != null ? override : DEFAULT_POLICY_SUPPLIER.get();
  }

  @VisibleForTesting
  static void setDraftVisibilityPolicyForTesting(SemanticModelDraftVisibilityPolicy policy) {
    policyOverride = policy;
  }

  private static SemanticModelDraftVisibilityPolicy loadDraftVisibilityPolicy() {
    Iterator<SemanticModelDraftVisibilityPolicy> policies =
        ServiceLoader.load(SemanticModelDraftVisibilityPolicy.class).iterator();
    if (!policies.hasNext()) {
      return (principal, ident) -> false;
    }
    SemanticModelDraftVisibilityPolicy policy = policies.next();
    Preconditions.checkState(
        !policies.hasNext(), "Multiple Semantic Model draft visibility policies are registered");
    LOG.info("Loaded Semantic Model draft visibility policy {}", policy.getClass().getName());
    return policy;
  }
}
