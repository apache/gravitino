/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *  http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.gravitino.authorization;

import java.io.Closeable;
import java.security.Principal;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.utils.NameIdentifierUtil;

/**
 * Used for metadata authorization.
 *
 * <p>When evaluating glossary privileges or ownership on a domain, an implementation that stores
 * grants by ID must use the domain ID supplied by {@link
 * AuthorizationRequestContext#observedTargetId(String, MetadataObject)} when present. The operation
 * reads a member domain and its parent by identity. Their names may subsequently change.
 */
public interface GravitinoAuthorizer extends Closeable {

  /**
   * After instantiating the GravitinoAuthorizer, execute the initialize method to perform a series
   * of initialization operations, such as loading privilege policies and so on.
   */
  void initialize();

  /**
   * Whether target privilege and ownership checks honor the identities supplied by {@link
   * AuthorizationRequestContext#targetIdResolver(String)}. Implementations that opt in must use
   * those identities for the target and its ancestors whenever a resolver is present, including
   * when a name has been reused. An authorizer granting unconditional access can also opt in.
   * Glossary Term and Article asset binding operations require this capability.
   *
   * @return whether this provider can authorize a resolved binding target
   */
  default boolean supportsResolvedTargetAuthorization() {
    return false;
  }

  /**
   * Perform authorization and return the authorization result. For metalake and domain glossary
   * privileges, expand allowed MANAGE_DEFINITIONS into CREATE_DEFINITION and VIEW_DEFINITION, and
   * allowed CREATE_DEFINITION into VIEW_DEFINITION, before applying explicit denies to each
   * capability.
   *
   * @param principal the user principal
   * @param metalake the metalake
   * @param metadataObject the metadataObject.
   * @param privilege for example, CREATE_CATALOG, CREATE_TABLE, etc.
   * @param requestContext authorization request context
   * @return authorization result.
   */
  boolean authorize(
      Principal principal,
      String metalake,
      MetadataObject metadataObject,
      Privilege.Name privilege,
      AuthorizationRequestContext requestContext);

  /**
   * Reports whether this authorizer evaluates tag-based grants.
   *
   * @return whether tag-based authorization is enabled
   */
  default boolean isTagAuthorizationEnabled() {
    return false;
  }

  /**
   * Finds tag-policy evidence for the original target of a privilege check.
   *
   * @param principal the caller
   * @param metalake the containing metalake
   * @param target the original target, not an ancestor from the RBAC walk
   * @param privilege the requested privilege
   * @param requestContext the request's shared context
   * @return the matching policy, or empty when tag access does not apply
   * @throws RuntimeException if tag-policy evaluation fails
   */
  default Optional<PolicyEntity> matchTagPolicy(
      Principal principal,
      String metalake,
      MetadataObject target,
      Privilege.Name privilege,
      AuthorizationRequestContext requestContext) {
    return Optional.empty();
  }

  /**
   * Checks domain visibility for generic metadata access expressions. Implementations evaluate the
   * current parent and status; the default fails closed.
   *
   * @param principal The caller.
   * @param metalake The metalake name.
   * @param object The metadata object.
   * @param requestContext The request context.
   * @return Whether the object can be read.
   */
  default boolean canAccessDomain(
      Principal principal,
      String metalake,
      MetadataObject object,
      AuthorizationRequestContext requestContext) {
    return false;
  }

  /**
   * Returns whether the caller may read this glossary term through a generic metadata endpoint.
   * Implementations must check visibility against the observed term and its current owner, using
   * the caller's snapshot when present. A term that does not exist is not accessible, so callers
   * cannot tell a missing term from a hidden one. The default denies access.
   */
  default boolean canAccessGlossaryTerm(
      Principal principal,
      String metalake,
      MetadataObject object,
      AuthorizationRequestContext context) {
    return false;
  }

  /**
   * Checks Article visibility for generic metadata endpoints in the caller's read snapshot. Missing
   * and hidden Articles both deny access. The default denies access.
   */
  default boolean canAccessArticle(
      Principal principal,
      String metalake,
      MetadataObject object,
      AuthorizationRequestContext context) {
    return false;
  }

  /**
   * Checks whether the caller or one of their groups owns the stable Article ID in the caller's
   * transaction. The default denies ownership.
   */
  default boolean isArticleOwner(
      Principal principal, String metalake, long articleId, AuthorizationRequestContext context) {
    return false;
  }

  /** Stable user and group IDs whose direct Article ownership the caller can exercise. */
  record ArticleOwnerIds(@Nullable Long userId, Set<Long> groupIds) {
    /** An ownership scope that grants no access to drafts. */
    public static final ArticleOwnerIds NONE = new ArticleOwnerIds(null, Set.of());

    /** Creates an immutable ownership scope. */
    public ArticleOwnerIds {
      groupIds = Set.copyOf(groupIds);
    }
  }

  /**
   * Resolves the direct owner identities used to filter readable drafts before list pagination. IDs
   * must identify the same user and groups as {@link #isArticleOwner} for this request. Providers
   * that do not supply identities grant no ownership-based access through Article lists.
   */
  default ArticleOwnerIds articleOwnerIds(
      Principal principal, String metalake, AuthorizationRequestContext context) {
    return ArticleOwnerIds.NONE;
  }

  /**
   * Filters Article IDs using the same ownership rules as {@link #isArticleOwner}. Providers may
   * batch the lookup in the caller's snapshot. The default delegates to the single-ID check.
   *
   * @param principal the caller
   * @param metalake the metalake containing the Articles
   * @param articleIds stable IDs of candidate Articles
   * @param context the current request context
   * @return the candidate IDs owned by the caller or their groups
   */
  default Set<Long> ownedArticleIds(
      Principal principal,
      String metalake,
      List<Long> articleIds,
      AuthorizationRequestContext context) {
    return articleIds.stream()
        .filter(id -> isArticleOwner(principal, metalake, id, context))
        .collect(Collectors.toSet());
  }

  boolean deny(
      Principal principal,
      String metalake,
      MetadataObject metadataObject,
      Privilege.Name privilege,
      AuthorizationRequestContext requestContext);

  /**
   * Determine whether the user is the Owner of a certain metadata object.
   *
   * @param principal the user principal
   * @param metalake the metalake
   * @param metadataObject the metadataObject.
   * @param requestContext authorization request context
   * @return authorization result.
   */
  boolean isOwner(
      Principal principal,
      String metalake,
      MetadataObject metadataObject,
      AuthorizationRequestContext requestContext);

  /**
   * Checks ownership of the observed live glossary term identity, including group owners. The
   * default grants no owner access. Implementations must read current ownership without shared
   * owner caches and must participate in the caller's transaction when one is active.
   */
  default boolean isGlossaryTermOwner(
      Principal principal, String metalake, long termId, AuthorizationRequestContext context) {
    return false;
  }

  /**
   * Determine whether the user is the service admin.
   *
   * @return authorization result
   */
  boolean isServiceAdmin();

  /**
   * Determine whether the user accessing is oneself, or whether the group being accessed contains
   * oneself.
   *
   * @param type user or group
   * @param nameIdentifier name of user or group
   * @param requestContext authorization request context; enables per-request dedup with other
   *     authorization calls in the same request
   * @return authorization result
   */
  boolean isSelf(
      Entity.EntityType type,
      NameIdentifier nameIdentifier,
      AuthorizationRequestContext requestContext);

  /**
   * Determine whether the user is the metalake user.
   *
   * @param metalake metalake
   * @param requestContext authorization request context; enables per-request dedup with other
   *     authorizer calls (e.g. {@code authorize}/{@code isOwner}) that look up the same user.
   * @return authorization result
   */
  boolean isMetalakeUser(String metalake, AuthorizationRequestContext requestContext);

  /**
   * Determines whether the given principal may have any {@code DENY} policy, for any of the given
   * privileges, at any scope (metalake, catalog, schema or the object itself) within the metalake.
   *
   * <p>This supports list-authorization short-circuiting: when a privilege is granted at a parent
   * scope (metalake, catalog or schema), every child object is visible <em>unless</em> a {@code
   * DENY} overrides it at some scope. A {@code false} return therefore lets the caller skip
   * per-object authorization for the whole list and return every identifier; a {@code true} return
   * forces the caller to fall back to per-object authorization.
   *
   * <p>The query is scope-agnostic on purpose: a deny granted at a parent scope hides the whole
   * subtree, while a deny granted on a single object hides just that object. Both cases must
   * disable the short-circuit, so the privilege match is not restricted to a metadata type.
   *
   * <p>The default implementation conservatively returns {@code true} so that authorizers which
   * cannot answer the question never enable an unsafe short-circuit.
   *
   * @param principal the user principal
   * @param metalake the metalake
   * @param privileges the privileges whose denies would affect visibility
   * @param requestContext authorization request context
   * @return whether a deny for any of the given privileges may exist
   */
  default boolean hasDenyPolicy(
      Principal principal,
      String metalake,
      Set<Privilege.Name> privileges,
      AuthorizationRequestContext requestContext) {
    return true;
  }

  /**
   * Returns the declared active-role names that the given principal does not hold (directly or via
   * a group) in the metalake; empty when the caller holds all of them.
   *
   * <p>The default returns an empty set, so authorizers without role membership never reject role
   * assumption.
   *
   * @param principal the user principal
   * @param metalake the metalake
   * @param declaredRoleNames the active-role names the caller declared
   * @param requestContext authorization request context
   * @return the declared role names the caller does not hold; empty when all are held
   */
  default Set<String> findUnheldRoles(
      Principal principal,
      String metalake,
      Set<String> declaredRoleNames,
      AuthorizationRequestContext requestContext) {
    return Collections.emptySet();
  }

  /**
   * Determine whether the user can set owner
   *
   * @param metalake metalake
   * @param type metadata type
   * @param fullName metadata full name
   * @param requestContext authorization request context
   * @return authorization result
   */
  boolean hasSetOwnerPermission(
      String metalake, String type, String fullName, AuthorizationRequestContext requestContext);

  /**
   * Determine whether the user can grant or revoke privilege for metadata
   *
   * @param metalake metalake
   * @param type metadata type
   * @param fullName metadata full name
   * @param requestContext authorization request context
   * @return authorization result
   */
  boolean hasMetadataPrivilegePermission(
      String metalake, String type, String fullName, AuthorizationRequestContext requestContext);

  /**
   * When the permissions of a role change, it is necessary to notify the GravitinoAuthorizer in
   * order to clear the cache.
   *
   * @param roleId The role id;
   */
  void handleRolePrivilegeChange(Long roleId);

  /**
   * When the permissions of a role change, it is necessary to notify the GravitinoAuthorizer in
   * order to clear the cache.
   *
   * @param metalake The metalake name;
   * @param roleName The role name;
   */
  default void handleRolePrivilegeChange(String metalake, String roleName) {
    try {
      RoleEntity entity =
          GravitinoEnv.getInstance()
              .entityStore()
              .get(
                  NameIdentifierUtil.ofRole(metalake, roleName),
                  Entity.EntityType.ROLE,
                  RoleEntity.class);
      handleRolePrivilegeChange(entity.id());
    } catch (Exception e) {
      throw new RuntimeException("Cannot get role entity", e);
    }
  }

  /**
   * Called when the role assignments of a user change.
   *
   * @param metalake the metalake name
   * @param userName the user name
   */
  default void handleUserRoleRelChange(String metalake, String userName) {
    // default no-op for backward compatibility
  }

  /**
   * Called when the role assignments of a group change.
   *
   * @param metalake the metalake name
   * @param groupName the group name
   */
  default void handleGroupRoleRelChange(String metalake, String groupName) {
    // default no-op for backward compatibility
  }

  /**
   * This method is called to clear the owner relationship in jcasbin when the owner of the metadata
   * changes.
   *
   * @param metalake metalake;
   * @param oldOwnerId The old owner id; null when setting the first owner.
   * @param nameIdentifier The metadata name identifier;
   * @param type entity type
   */
  void handleMetadataOwnerChange(
      String metalake,
      @Nullable Long oldOwnerId,
      NameIdentifier nameIdentifier,
      Entity.EntityType type);

  /**
   * Notifies an owner change with the stable object ID observed during the mutation. Providers that
   * only implement the name-based hook receive the same notification as before.
   */
  default void handleMetadataOwnerChange(
      String metalake,
      @Nullable Long oldOwnerId,
      NameIdentifier nameIdentifier,
      Entity.EntityType type,
      long metadataId) {
    handleMetadataOwnerChange(metalake, oldOwnerId, nameIdentifier, type);
  }

  /**
   * Called when an entity name-to-id mapping may have changed because of a rename or drop.
   * Implementations evict the cache key for the given entity and all of its descendants.
   *
   * @param metalake the metalake name
   * @param nameIdentifier the entity name identifier
   * @param type the entity type
   */
  default void handleEntityNameIdMappingChange(
      String metalake, NameIdentifier nameIdentifier, Entity.EntityType type) {
    // default no-op for backward compatibility
  }
}
