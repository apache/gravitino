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

package org.apache.gravitino.authorization;

import com.google.common.base.Preconditions;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.auth.ActiveRoles;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.storage.relational.po.auth.GroupUpdatedAt;
import org.apache.gravitino.storage.relational.po.auth.OwnerInfo;
import org.apache.gravitino.storage.relational.po.auth.RoleUpdatedAt;
import org.apache.gravitino.storage.relational.po.auth.UserUpdatedAt;
import org.apache.gravitino.utils.PrincipalUtils;

/**
 * Per-HTTP-request scratchpad shared by {@link GravitinoAuthorizer} calls. A fresh instance is
 * created for each request by the authorization filter and threaded through {@code authorize},
 * {@code isOwner}, {@code isMetalakeUser} etc., so that:
 *
 * <ul>
 *   <li>repeated authorization decisions for the same {@code (principal, metalake, object,
 *       privilege)} short-circuit via {@link #allowAuthorizerCache} / {@link #denyAuthorizerCache};
 *   <li>user identity, name→id and metadataId→owner lookups are de-duplicated within the request
 *       (see the {@code computeXxxIfAbsent} helpers) so each underlying DB query runs at most once;
 *   <li>per-request role loading happens at most once via {@link #loadRole(Runnable)}.
 * </ul>
 *
 * <p>Instances must not outlive a request or be reused across principals, active-role selections or
 * metalakes. Entry authorization and list filtering of one read-only request may share an instance:
 * list workers receive it explicitly, which is why the internal maps are {@link ConcurrentHashMap}.
 * Role selection must be fixed before workers start, and a mutation must not reuse decisions made
 * before it.
 */
public class AuthorizationRequestContext {

  /** Used to cache the results of metadata authorization. */
  private final Map<AuthorizationKey, Boolean> allowAuthorizerCache = new ConcurrentHashMap<>();

  /** Used to cache the results of metadata authorization. */
  private final Map<AuthorizationKey, Boolean> denyAuthorizerCache = new ConcurrentHashMap<>();

  /** Used to determine whether the role has already been loaded. */
  private final AtomicBoolean hasLoadRole = new AtomicBoolean();

  /** Per-request user identity cache. Key: {@code metalake::userName}. */
  private final Map<String, Optional<UserUpdatedAt>> userInfoCache = new ConcurrentHashMap<>();

  /** Per-request group identity cache. Key: {@code metalake::groupName}. */
  private final Map<String, Optional<GroupUpdatedAt>> groupInfoCache = new ConcurrentHashMap<>();

  /** Per-request raw-name → canonical metadata object cache. */
  private final Map<String, MetadataObject> normalizedMetadataObjects = new ConcurrentHashMap<>();

  /** Serializes normalization per catalog and retains capability failures for this request. */
  private final Map<NameIdentifier, CatalogNormalizationState> catalogNormalizationStates =
      new ConcurrentHashMap<>();

  /** Per-request name→id cache. Deduplicates resolveMetadataId within a single request. */
  private final Map<String, Long> metadataIdCache = new ConcurrentHashMap<>();

  /** Per-request metadataId→owner cache. Deduplicates isOwner within a single request. */
  private final Map<Long, Optional<OwnerInfo>> ownerCache = new ConcurrentHashMap<>();

  /**
   * Per-request Semantic Model publication state cache. {@code Optional.of(true)} means published
   * ({@code active_version > 0}), {@code Optional.of(false)} means unpublished draft or failed
   * lookup, and {@code Optional.empty()} means the model does not exist.
   */
  private final Map<NameIdentifier, Optional<Boolean>> semanticModelPublishedStates =
      new ConcurrentHashMap<>();

  /** Matched policies and read failures are retained only for the exact target in this request. */
  private final Map<TagPolicyKey, CachedTagData<PolicyEntity>> tagPolicyCache =
      new ConcurrentHashMap<>();

  /** Direct assignments and read failures shared by targets with common ancestors. */
  private final Map<TagPolicyKey, CachedTagData<TagEntity>> directTagCache =
      new ConcurrentHashMap<>();

  /** Caches whether each metalake has an enabled access-control policy during this HTTP request. */
  private final Map<String, Boolean> enabledAccessPolicies = new ConcurrentHashMap<>();

  /** Caches policy-existence lookup failures by metalake during this HTTP request. */
  private final Map<String, RuntimeException> accessPolicyFailures = new ConcurrentHashMap<>();

  /**
   * Per-request roleId → {@link RoleUpdatedAt} map populated by the fat-JOIN prefetch on the
   * authorize hot path. When present, {@code versionCheckAndLoadRoles} can skip its dedicated
   * {@code batchGetRoleUpdatedAt} round trip.
   */
  private volatile Map<Long, RoleUpdatedAt> prefetchedRoleVersions;

  /** Completed auth-subject prefetch result, including a missing user, for this request only. */
  @Nullable private volatile Optional<UserUpdatedAt> authSubjectPrefetchResult;

  /** Failed prefetch attempts are shared by all workers of this request. */
  @Nullable private volatile RuntimeException authSubjectPrefetchFailure;

  private volatile String originalAuthorizationExpression;

  /**
   * Ids of the roles bound to the caller when this request loaded role policies. The authorizer
   * uses them to detect whether one of these roles lost its policies after the load.
   */
  private volatile List<Long> boundRoleIds = Collections.emptyList();

  /**
   * Authorizer-defined generation of the in-memory role policies this request last validated its
   * bound roles against. A role cleared after this generation must be reloaded before the request
   * evaluates it again.
   */
  private final AtomicLong rolePolicyGeneration = new AtomicLong();

  /** Roles whose entities could not be read during this request's initial role load. */
  private volatile Set<Long> unreadableRoleIds = Collections.emptySet();

  /**
   * The roles the caller has declared active for this request (role assumption). Read from the
   * current {@link UserPrincipal}; defaults to {@link ActiveRoles#all()} (no narrowing) when the
   * caller declared none.
   */
  private volatile ActiveRoles activeRoles = currentPrincipalActiveRoles();

  private final Map<String, Map<MetadataObject, Long>> observedTargetIds =
      new ConcurrentHashMap<>();
  @Nullable private final String resolvedMetalake;
  @Nullable private final Function<MetadataObject, Optional<Long>> targetIdResolver;

  /** Creates a context for ordinary name-based authorization. */
  public AuthorizationRequestContext() {
    resolvedMetalake = null;
    targetIdResolver = null;
  }

  /** Uses the operation's observed identities when authorizing targets in this metalake. */
  public AuthorizationRequestContext(
      String metalake, Function<MetadataObject, Optional<Long>> targetIdResolver) {
    this.resolvedMetalake = Preconditions.checkNotNull(metalake, "metalake");
    this.targetIdResolver = Preconditions.checkNotNull(targetIdResolver, "targetIdResolver");
  }

  /** Returns the operation's resolver for this metalake, or null for ordinary name resolution. */
  @Nullable
  public Function<MetadataObject, Optional<Long>> targetIdResolver(String metalake) {
    return metalake.equals(resolvedMetalake) ? targetIdResolver : null;
  }

  /**
   * Records an already loaded target for subsequent ownership and privilege checks in this request.
   */
  public void rememberTargetId(String metalake, MetadataObject target, long id) {
    observedTargetIds
        .computeIfAbsent(metalake, ignored -> new ConcurrentHashMap<>())
        .put(target, id);
  }

  /** Returns a target ID observed by the calling operation in this request, if present. */
  @Nullable
  public Long observedTargetId(String metalake, MetadataObject target) {
    Map<MetadataObject, Long> targets = observedTargetIds.get(metalake);
    return targets == null ? null : targets.get(target);
  }

  private static ActiveRoles currentPrincipalActiveRoles() {
    Principal principal = PrincipalUtils.getCurrentPrincipal();
    return principal instanceof UserPrincipal
        ? ((UserPrincipal) principal).getActiveRoles()
        : ActiveRoles.all();
  }

  /**
   * check allow
   *
   * @param principal principal
   * @param metalake metalake
   * @param metadataObject metadata object
   * @param privilege privilege
   * @param authorizer authorizer
   * @return authorization result
   */
  public boolean authorizeAllow(
      Principal principal,
      String metalake,
      MetadataObject metadataObject,
      Privilege.Name privilege,
      Function<AuthorizationKey, Boolean> authorizer) {
    AuthorizationKey context = new AuthorizationKey(principal, metalake, metadataObject, privilege);
    return allowAuthorizerCache.computeIfAbsent(context, authorizer);
  }

  /**
   * check deny
   *
   * @param principal principal
   * @param metalake metalake
   * @param metadataObject metadata object
   * @param privilege privilege
   * @param authorizer authorizer
   * @return authorization result
   */
  public boolean authorizeDeny(
      Principal principal,
      String metalake,
      MetadataObject metadataObject,
      Privilege.Name privilege,
      Function<AuthorizationKey, Boolean> authorizer) {
    AuthorizationKey context = new AuthorizationKey(principal, metalake, metadataObject, privilege);
    return denyAuthorizerCache.computeIfAbsent(context, authorizer);
  }

  /**
   * Runs {@code runnable} at most once per request. The double-checked guard plus {@code
   * synchronized(this)} prevents two concurrent authorize calls in the same request from both
   * triggering the (potentially expensive) role load.
   */
  public void loadRole(Runnable runnable) {
    if (hasLoadRole.get()) {
      return;
    }
    synchronized (this) {
      if (hasLoadRole.get()) {
        return;
      }
      try {
        runnable.run();
        hasLoadRole.set(true);
      } catch (Exception e) {
        throw new RuntimeException("Failed to load role: ", e);
      }
    }
  }

  /**
   * Runs auth-subject prefetch at most once for this request, sharing its result or failure.
   *
   * <p>The loader may populate the request's user, group and role-version caches before returning
   * the user identity, or {@link Optional#empty()} when the user is absent. Waiting workers reuse
   * the same outcome. A runtime failure is retained for the request so later checks cannot repeat
   * the failed query; a fresh request can try again. Fatal {@link Error}s are not cached.
   *
   * @param loader the non-null prefetch operation, which must return a non-null optional
   * @return the prefetched user identity, or empty when the user is absent
   * @throws RuntimeException if the loader failed, including on subsequent calls in this request
   */
  public Optional<UserUpdatedAt> computeAuthSubjectPrefetchIfAbsent(
      Supplier<Optional<UserUpdatedAt>> loader) {
    Objects.requireNonNull(loader, "Prefetch loader must not be null");
    RuntimeException failure = authSubjectPrefetchFailure;
    if (failure != null) {
      throw failure;
    }
    Optional<UserUpdatedAt> result = authSubjectPrefetchResult;
    if (result != null) {
      return result;
    }
    synchronized (this) {
      if (authSubjectPrefetchFailure != null) {
        throw authSubjectPrefetchFailure;
      }
      if (authSubjectPrefetchResult == null) {
        try {
          authSubjectPrefetchResult =
              Objects.requireNonNull(loader.get(), "Prefetch loader must not return null");
        } catch (RuntimeException e) {
          authSubjectPrefetchFailure = e;
          throw e;
        }
      }
      return authSubjectPrefetchResult;
    }
  }

  /**
   * Per-request {@link UserUpdatedAt} dedup. Loader may return {@link Optional#empty()} to cache
   * the "user not found" outcome and avoid repeated DB lookups within a single request.
   */
  public Optional<UserUpdatedAt> computeUserInfoIfAbsent(
      String key, Function<String, Optional<UserUpdatedAt>> loader) {
    return userInfoCache.computeIfAbsent(
        key, k -> Objects.requireNonNull(loader.apply(k), "User info loader must not return null"));
  }

  /**
   * Per-request {@link GroupUpdatedAt} dedup. Loader may return {@link Optional#empty()} to cache
   * the "group not found" outcome and avoid repeated DB lookups within a single request.
   */
  public Optional<GroupUpdatedAt> computeGroupInfoIfAbsent(
      String key, Function<String, Optional<GroupUpdatedAt>> loader) {
    return groupInfoCache.computeIfAbsent(
        key,
        k -> Objects.requireNonNull(loader.apply(k), "Group info loader must not return null"));
  }

  /**
   * Normalizes each raw metadata name at most once per request.
   *
   * <p>The key must include the metalake, object type and raw name. Successful results are a
   * request-local snapshot; failures are not cached, so a later lookup may retry. A fresh request
   * must resolve current catalog rules again. This map must not be shared across mutations.
   *
   * @param key the raw metadata object's cache key
   * @param loader the normalization function, which must return a non-null object or throw
   * @return the canonical metadata object
   */
  public MetadataObject computeNormalizedMetadataObjectIfAbsent(
      String key, Function<String, MetadataObject> loader) {
    return normalizedMetadataObjects.computeIfAbsent(
        key,
        k -> Objects.requireNonNull(loader.apply(k), "Normalization loader must not return null"));
  }

  /**
   * Normalizes a raw name while remembering normalization failures for its catalog in this request.
   *
   * <p>Catalog lookups are serialized so concurrent objects cannot retry a failed initialization.
   * Any failure except not found is remembered for the whole catalog, including one that only
   * concerns a single object, such as a physical table-name or stored-column read. Later objects in
   * the same catalog then fail in this request, which denies them. Missing catalogs are not
   * memoized; a fresh request retries every failure.
   *
   * @param key the raw metadata object's cache key
   * @param catalogIdentifier the containing catalog, including its metalake
   * @param loader the normalization function, which must return a non-null object or throw
   * @return the canonical metadata object
   * @throws RuntimeException if normalization failed for this catalog
   */
  public MetadataObject computeNormalizedMetadataObjectIfAbsent(
      String key, NameIdentifier catalogIdentifier, Function<String, MetadataObject> loader) {
    CatalogNormalizationState state =
        catalogNormalizationStates.computeIfAbsent(
            catalogIdentifier, ignored -> new CatalogNormalizationState());
    synchronized (state) {
      if (state.failure != null) {
        throw state.failure;
      }
      try {
        return computeNormalizedMetadataObjectIfAbsent(key, loader);
      } catch (NotFoundException e) {
        throw e;
      } catch (RuntimeException e) {
        state.failure = e;
        throw e;
      }
    }
  }

  /** Per-request name→id dedup. Loader must return a non-null id or throw. */
  public Long computeMetadataIdIfAbsent(String key, Function<String, Long> loader) {
    return metadataIdCache.computeIfAbsent(
        key,
        k -> Objects.requireNonNull(loader.apply(k), "Metadata id loader must not return null"));
  }

  /**
   * Per-request metadataId→owner dedup. Loader returns {@link Optional#empty()} when the object has
   * no owner; the absent result is cached as well.
   */
  public Optional<OwnerInfo> computeOwnerIfAbsent(
      Long metadataId, Function<Long, Optional<OwnerInfo>> loader) {
    return ownerCache.computeIfAbsent(
        metadataId,
        id -> Objects.requireNonNull(loader.apply(id), "Owner loader must not return null"));
  }

  /**
   * Stores batch-loaded Semantic Model publication states for this request.
   *
   * @param states map from normalized Semantic Model identifier to {@code Optional.of(true)} for
   *     published, {@code Optional.of(false)} for draft or lookup failure, or {@code
   *     Optional.empty()} for missing models
   */
  public void putSemanticModelPublishedStates(Map<NameIdentifier, Optional<Boolean>> states) {
    semanticModelPublishedStates.putAll(states);
  }

  /**
   * Returns the cached Semantic Model publication state, computing and caching it once per request
   * when not already preloaded.
   *
   * @param identifier the normalized Semantic Model identifier
   * @param loader the publication-state lookup
   * @return {@code Optional.of(true)} for published, {@code Optional.of(false)} for draft or lookup
   *     failure, or {@code Optional.empty()} when the model does not exist
   */
  public Optional<Boolean> computeSemanticModelPublishedIfAbsent(
      NameIdentifier identifier, Function<NameIdentifier, Optional<Boolean>> loader) {
    return semanticModelPublishedStates.computeIfAbsent(
        identifier,
        id -> Objects.requireNonNull(loader.apply(id), "Publication loader must not return null"));
  }

  /**
   * Resolves tag-policy data at most once per target, independently of principal and privilege.
   *
   * @param metalake the containing metalake
   * @param target the original canonical target, not an ancestor visited by the RBAC walk
   * @param loader the resolver, returning a complete non-null list or throwing
   * @return the immutable matched policies
   * @throws RuntimeException if resolution fails
   */
  public List<PolicyEntity> computeTagPoliciesIfAbsent(
      String metalake, MetadataObject target, Supplier<List<PolicyEntity>> loader) {
    return tagPolicyCache
        .computeIfAbsent(new TagPolicyKey(metalake, target), ignored -> new CachedTagData<>())
        .get(loader);
  }

  /**
   * Loads an object's direct tag assignments at most once across all targets in this request.
   *
   * @param metalake the containing metalake
   * @param object the canonical object whose direct assignments are requested
   * @param loader the reader, returning a complete non-null list or throwing
   * @return the immutable direct assignments
   * @throws RuntimeException if the read fails; the failure is retained for this request
   */
  public List<TagEntity> computeDirectTagsIfAbsent(
      String metalake, MetadataObject object, Supplier<List<TagEntity>> loader) {
    return directTagCache
        .computeIfAbsent(new TagPolicyKey(metalake, object), ignored -> new CachedTagData<>())
        .get(loader);
  }

  public String getOriginalAuthorizationExpression() {
    return originalAuthorizationExpression;
  }

  /**
   * Checks once per metalake and request whether any enabled access-control policy exists.
   *
   * <p>Privilege checks and list workers share the result, including {@code false}. A failed lookup
   * is rethrown on subsequent calls; it is never treated as an absence of policies. A new request
   * creates a new context and may retry the lookup.
   *
   * @param metalake the containing metalake
   * @param loader the current policy-existence query
   * @return whether the metalake contains an enabled access-control policy
   * @throws RuntimeException if the query failed, including on subsequent calls in this request
   */
  public synchronized boolean hasEnabledAccessPolicies(String metalake, Supplier<Boolean> loader) {
    if (accessPolicyFailures.containsKey(metalake)) {
      throw accessPolicyFailures.get(metalake);
    }
    try {
      return enabledAccessPolicies.computeIfAbsent(
          metalake, ignored -> Objects.requireNonNull(loader.get()));
    } catch (RuntimeException e) {
      accessPolicyFailures.put(metalake, e);
      throw e;
    }
  }

  public void setOriginalAuthorizationExpression(String originalAuthorizationExpression) {
    this.originalAuthorizationExpression = originalAuthorizationExpression;
  }

  /**
   * Returns the prefetched roleId → {@link RoleUpdatedAt} map, or {@code null} when the fat-JOIN
   * prefetch has not run for this request.
   *
   * @return the prefetched role-versions map or {@code null}
   */
  public Map<Long, RoleUpdatedAt> getPrefetchedRoleVersions() {
    return prefetchedRoleVersions;
  }

  /**
   * Sets the prefetched roleId → {@link RoleUpdatedAt} map; called once per request by the
   * authorize hot path after the fat-JOIN prefetch.
   *
   * @param prefetchedRoleVersions roleId → {@link RoleUpdatedAt} map
   */
  public void setPrefetchedRoleVersions(Map<Long, RoleUpdatedAt> prefetchedRoleVersions) {
    this.prefetchedRoleVersions = prefetchedRoleVersions;
  }

  /**
   * Returns the ids of the roles bound to the caller when this request loaded role policies.
   *
   * @return the bound role ids; empty when no role has been loaded yet
   */
  public List<Long> getBoundRoleIds() {
    return boundRoleIds;
  }

  /**
   * Records the ids of the roles bound to the caller by this request's role load.
   *
   * @param boundRoleIds the bound role ids; must not be {@code null}
   */
  public void setBoundRoleIds(List<Long> boundRoleIds) {
    this.boundRoleIds =
        Collections.unmodifiableList(
            new ArrayList<>(Objects.requireNonNull(boundRoleIds, "boundRoleIds must not be null")));
  }

  /**
   * Returns the role policy generation this request last validated its bound roles against.
   *
   * @return the role policy generation
   */
  public long getRolePolicyGeneration() {
    return rolePolicyGeneration.get();
  }

  /**
   * Advances the role policy generation this request validated its bound roles against. Concurrent
   * workers cannot move the recorded generation backwards.
   *
   * @param rolePolicyGeneration the role policy generation
   */
  public void setRolePolicyGeneration(long rolePolicyGeneration) {
    this.rolePolicyGeneration.accumulateAndGet(rolePolicyGeneration, Math::max);
  }

  /**
   * Returns the roles whose entities could not be read during the initial role load.
   *
   * @return the unreadable role ids; empty when all role entities were readable
   */
  public Set<Long> getUnreadableRoleIds() {
    return unreadableRoleIds;
  }

  /**
   * Records unreadable roles during the initial load so every check of this request fails closed.
   *
   * @param unreadableRoleIds the unreadable role ids; must not be {@code null}
   */
  public void setUnreadableRoleIds(Set<Long> unreadableRoleIds) {
    this.unreadableRoleIds =
        Collections.unmodifiableSet(
            new HashSet<>(
                Objects.requireNonNull(unreadableRoleIds, "unreadableRoleIds must not be null")));
  }

  /**
   * Returns the roles declared active for this request. Never {@code null}; defaults to {@link
   * ActiveRoles#all()}.
   *
   * @return the active-role declaration
   */
  public ActiveRoles getActiveRoles() {
    return activeRoles;
  }

  /**
   * Sets the roles declared active for this request. Narrowing is subtractive: only roles the
   * caller actually holds are ever consulted, regardless of what is declared here.
   *
   * @param activeRoles the active-role declaration; must not be {@code null}
   */
  public void setActiveRoles(ActiveRoles activeRoles) {
    this.activeRoles = Objects.requireNonNull(activeRoles, "activeRoles must not be null");
  }

  /**
   * Composite key for {@link #allowAuthorizerCache} / {@link #denyAuthorizerCache}. Immutable —
   * mutating any field after construction would silently corrupt the {@link
   * java.util.Objects#hashCode} used by the backing {@link ConcurrentHashMap}.
   */
  @Getter
  @AllArgsConstructor
  @EqualsAndHashCode
  public static class AuthorizationKey {
    private final Principal principal;
    private final String metalake;
    private final MetadataObject metadataObject;
    private final Privilege.Name privilege;
  }

  private static class CatalogNormalizationState {
    @Nullable private RuntimeException failure;
  }

  @AllArgsConstructor
  @EqualsAndHashCode
  private static class TagPolicyKey {
    private final String metalake;
    private final MetadataObject target;
  }

  private static class CachedTagData<T> {
    @Nullable private List<T> values;
    @Nullable private RuntimeException failure;

    private synchronized List<T> get(Supplier<List<T>> loader) {
      if (failure != null) {
        throw failure;
      }
      if (values == null) {
        try {
          values = List.copyOf(loader.get());
        } catch (RuntimeException e) {
          failure = e;
          throw e;
        }
      }
      return values;
    }
  }
}
