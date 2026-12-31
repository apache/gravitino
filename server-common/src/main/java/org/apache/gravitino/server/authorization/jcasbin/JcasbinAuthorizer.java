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

package org.apache.gravitino.server.authorization.jcasbin;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserGroup;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.auth.ActiveRoles;
import org.apache.gravitino.auth.AuthConstants;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.DomainAccess;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.TagPolicyMatcher;
import org.apache.gravitino.cache.CaffeineGravitinoCache;
import org.apache.gravitino.cache.GravitinoCache;
import org.apache.gravitino.exceptions.NoSuchDomainException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.glossary.GlossaryAccess;
import org.apache.gravitino.kb.ArticleAccess;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.policy.AccessControlContent;
import org.apache.gravitino.policy.ObjectPolicyResolver;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.server.authorization.DomainAuthzHelper;
import org.apache.gravitino.server.authorization.MetadataIdConverter;
import org.apache.gravitino.storage.relational.SupportsEntityChangeLog;
import org.apache.gravitino.storage.relational.mapper.GroupMetaMapper;
import org.apache.gravitino.storage.relational.mapper.RoleMetaMapper;
import org.apache.gravitino.storage.relational.mapper.UserMetaMapper;
import org.apache.gravitino.storage.relational.po.RolePO;
import org.apache.gravitino.storage.relational.po.auth.AuthPrefetchRow;
import org.apache.gravitino.storage.relational.po.auth.GroupUpdatedAt;
import org.apache.gravitino.storage.relational.po.auth.OwnerInfo;
import org.apache.gravitino.storage.relational.po.auth.RoleUpdatedAt;
import org.apache.gravitino.storage.relational.po.auth.UserUpdatedAt;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.casbin.jcasbin.main.Enforcer;
import org.casbin.jcasbin.main.SyncedEnforcer;
import org.casbin.jcasbin.model.Model;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The Jcasbin implementation of {@link GravitinoAuthorizer}.
 *
 * <h2>Cache architecture</h2>
 *
 * <p>Authorization decisions are read-mostly and run on the hot path, so this class layers three
 * cache families with different consistency models:
 *
 * <ol>
 *   <li><b>Per-request dedup</b> — fields on {@link AuthorizationRequestContext} (user info, group
 *       info, name→id, owner). A fresh context is created for every HTTP request; every underlying
 *       DB query runs at most once per request even when the same authorize/isOwner pair is
 *       evaluated repeatedly for a single authorization expression.
 *   <li><b>Version-validated shared caches</b> (strong consistency) — {@link #userRoleCache},
 *       {@link #groupRoleCache}, {@link #loadedRoles}. Each cached entry carries the {@code
 *       *_meta.updated_at} value it was loaded against; every read issues a lightweight version
 *       probe and discards the entry if the DB sentinel has advanced. No TTL is relied on for
 *       correctness — TTL eviction only bounds memory. User/group role snapshots and loaded role
 *       policies both use write-based TTLs through {@link CaffeineGravitinoCache} and {@link
 *       JcasbinLoadedRolesCache}, respectively.
 *   <li><b>Eventual-consistency caches</b> — {@link #metadataIdCache} and {@link #ownerRelCache}.
 *       The global entity change log poller dispatches {@code entity_change_log} batches to {@link
 *       #changePoller}, while {@link #changePoller} polls {@code owner_meta}. Other Gravitino nodes
 *       therefore observe ALTER/DROP and owner changes within one poll interval.
 * </ol>
 *
 * <p>The pollers are best-effort and intentionally cheap; see {@link JcasbinChangeListener} for the
 * contracts they rely on (most notably that {@code entity_change_log.full_name} is the pre-mutation
 * name).
 *
 * <p>JCasbin enforcer state ({@link #allowEnforcer}/{@link #denyEnforcer}) is kept in sync with
 * {@link #loadedRoles} via the removal listener inside {@link JcasbinLoadedRolesCache} — evicting a
 * role id also deletes that role's policies from both enforcers. A request that loaded the role
 * before such an eviction reloads it before its next check; see {@link
 * #evaluateWithLoadedRolePolicies}.
 *
 * <p>A role whose securable objects could not all be resolved is recorded in {@link
 * #incompleteRolePolicyIds} for as long as its partial rows are installed. {@link #hasDenyPolicy}
 * then reports a possible deny for any request holding that role: the deny enforcer's rows are
 * missing the unresolved objects, so they cannot prove that no DENY hides one of the listed
 * objects. This only disables the list short-circuit; per-object evaluation is unchanged, so an
 * unresolvable DENY still cannot hide an object it never resolved to.
 */
public class JcasbinAuthorizer implements GravitinoAuthorizer {

  private static final Logger LOG = LoggerFactory.getLogger(JcasbinAuthorizer.class);

  /**
   * Field index of {@code sub} (the role/user/group id) in a jcasbin {@code p} policy row. See the
   * {@code policy_definition} in {@code jcasbin_model.conf}: {@code p = sub, metadataType,
   * metadataId, act, eft}.
   */
  private static final int POLICY_SUBJECT_FIELD_INDEX = 0;

  /** Field index of {@code act} (the privilege) in a jcasbin {@code p} policy row. */
  private static final int POLICY_ACTION_FIELD_INDEX = 3;

  /**
   * How long to wait before retrying a role whose last policy load was incomplete, i.e. at least
   * one of its securable objects could not be resolved to a metadata id. Such a role is
   * deliberately not recorded in {@link #loadedRoles} (see {@link #versionCheckAndLoadRoles}), so
   * without this backoff every request carrying the role would re-read the role entity and re-probe
   * the missing object. A role can stay unresolvable indefinitely — for example when it still
   * references a dropped table — so the retry has to be throttled rather than left to the version
   * check, whose {@code role_meta.updated_at} sentinel never moves in that case.
   */
  private static final long PARTIAL_ROLE_LOAD_RETRY_MS = 10_000L;

  /**
   * How many times a single authorization check reloads each bound role after its policies were
   * cleared. Beyond this the check fails closed; see {@link #evaluateWithLoadedRolePolicies}.
   */
  private static final int MAX_ROLE_POLICY_RELOADS = 3;

  /** Bounds reload rounds per check even when a different role is evicted on every pass. */
  private static final int MAX_TOTAL_ROLE_POLICY_RELOAD_ROUNDS = 16;

  /**
   * Guards every access to the in-memory JCasbin enforcer state. Policy reload mutates that state
   * with a clear-then-add sequence, which must be atomic not only against other writers but also
   * against authorization reads; otherwise a concurrent {@code enforce()} can observe the temporary
   * empty policy set and deny a request that should be allowed.
   *
   * <p>Writers include {@link #invalidateRolePolicies}, {@link #replaceRolePolicies}, and the
   * {@link JcasbinLoadedRolesCache} removal listener. Readers include all {@code enforce()} and
   * policy-inspection calls. The lock only guards in-memory enforcer access: metadata ids are
   * resolved before write-lock acquisition (see {@link #resolveRolePolicies}), so no DB round-trip
   * runs inside the critical section.
   */
  private final ReentrantReadWriteLock rolePolicyLock = new ReentrantReadWriteLock();

  /**
   * Source of role policy generations. Advanced under the write lock of {@link #rolePolicyLock}
   * whenever a role's policies are cleared without being replaced in the same critical section.
   */
  private final AtomicLong rolePolicyGenerationCounter = new AtomicLong();

  /**
   * roleId -> generation of the most recent clear of that role's policies. A request records the
   * generation before it loads its roles; a bound role whose clear generation is newer has lost
   * policies the request relies on and must be reloaded before the request evaluates it again. The
   * map is bounded by {@link #maxRoleClearGenerations}; see {@link #prunedRoleClearGeneration} for
   * how pruned entries stay safe.
   */
  private final Map<Long, Long> roleClearGenerations = new ConcurrentHashMap<>();

  /**
   * Upper bound on {@link #roleClearGenerations} entries, set once to the role cache size in {@link
   * #initialize()} before use, and read under the write lock of {@link #rolePolicyLock}.
   */
  private long maxRoleClearGenerations;

  /**
   * The newest generation removed from {@link #roleClearGenerations} by pruning. A request whose
   * recorded generation is older can no longer prove that none of its roles was cleared, so it
   * reloads its roles once before the next check. Written under the write lock of {@link
   * #rolePolicyLock} and only ever increases.
   */
  private volatile long prunedRoleClearGeneration;

  /**
   * The role whose marker {@link #replaceRolePolicies} is removing, or {@code null}. Guarded by the
   * write lock of {@link #rolePolicyLock}. The synchronous removal callback clears that role's old
   * policies, but the replacement is installed in the same critical section, so no request can
   * observe the role without policies and the clear is not recorded as a generation.
   */
  @Nullable private Long roleBeingReplaced;

  /** Jcasbin enforcer is used for metadata authorization. */
  private Enforcer allowEnforcer;

  /** Jcasbin deny enforcer is used for metadata authorization. */
  private Enforcer denyEnforcer;

  /** allow internal authorizer */
  private InternalAuthorizer allowInternalAuthorizer;

  /** deny internal authorizer */
  private InternalAuthorizer denyInternalAuthorizer;

  // ---- Version-validated caches (strong consistency) ----

  /**
   * userRoleCache: per-(metalake, userName) -> CachedUserRoleRels. Version-validated per request
   * via user_meta.updated_at.
   */
  private GravitinoCache<String, CachedUserRoleRels> userRoleCache;

  /**
   * groupRoleCache: per-(metalake, groupName) -> CachedGroupRoleRels. Version-validated per request
   * via group_meta.updated_at.
   */
  private GravitinoCache<String, CachedGroupRoleRels> groupRoleCache;

  /**
   * loadedRoles: roleId -> updated_at. If the DB updated_at is newer, evict and reload policies.
   */
  private GravitinoCache<Long, Long> loadedRoles;

  /**
   * In-progress policy loads shared across requests. Versions and clear generations are part of the
   * key: an older load must not satisfy a request that observed newer privileges or a policy
   * invalidation. Entries are removed on completion, including failures; this is not another cache.
   */
  private final Map<RolePolicyLoadKey, CompletableFuture<Boolean>> rolePolicyLoads =
      new ConcurrentHashMap<>();

  /**
   * Highest observed role versions while calls are loading or waiting. A partial load has no
   * loadedRoles marker, so that cache alone cannot stop an older in-progress load from overwriting
   * it. References keep this floor alive until all such calls finish, independently of the partial
   * retry backoff. This is not a persistent version watermark: once these calls finish and any
   * partial-load backoff expires, a caller delayed before retention can still publish an older
   * probed version. A later request probing the newer version reloads it. Guarded by the write lock
   * of {@link #rolePolicyLock}; removed when idle.
   */
  private final Map<Long, RolePolicyLoadState> rolePolicyLoadStates = new HashMap<>();

  /**
   * partialRoleLoadBackoff: roleId -> marker present while a role whose last load was incomplete
   * must not be retried. Policy replacement writes this marker under {@link #rolePolicyLock}, so a
   * delayed loaded-role removal callback can also use its presence to recognize a newer partial
   * policy state. See {@link #PARTIAL_ROLE_LOAD_RETRY_MS}.
   */
  private GravitinoCache<Long, Boolean> partialRoleLoadBackoff;

  /**
   * Role ids (the same string form used as the {@code sub} field of a policy row) whose currently
   * installed policies are known to be incomplete, i.e. at least one securable object of the role
   * could not be resolved to a metadata id during its last load.
   *
   * <p>An entry means the role's rows in {@link #denyEnforcer} cannot prove the absence of a DENY:
   * the missing object may have carried one. {@link #hasDenyPolicy} therefore reports a possible
   * deny for any request holding such a role, disabling the list short-circuit. It does not make
   * the missing DENY itself effective; per-object evaluation is unchanged.
   *
   * <p>Unlike {@link #partialRoleLoadBackoff} — a retry throttle that expires on its own — an entry
   * is added and removed only together with the policy set it describes: added by {@link
   * #replaceRolePolicies} when a partial result is applied, and removed when a complete result
   * replaces it or when {@link #clearRolePoliciesWithoutLock} drops the role's rows. Guarded by
   * {@link #rolePolicyLock}; the lifetimes of the marker and of the partial policies therefore
   * always coincide.
   */
  private final Set<String> incompleteRolePolicyIds = new HashSet<>();

  // ---- Eventual consistency caches (poller-driven) ----

  /** Path-based metadata object key -> entity id. Evicted by entity change poller. */
  private GravitinoCache<String, Long> metadataIdCache;

  /** ownerRelCache: metadataObjectId -> Optional(owner). Evicted by owner change poller. */
  private GravitinoCache<Long, Optional<OwnerInfo>> ownerRelCache;

  /** Two-tier lookup facade for metadata-id / owner (per-request dedup + Caffeine + DB). */
  private JcasbinAuthorizationLookups lookups;

  /** Background HA invalidator for {@link #metadataIdCache} and {@link #ownerRelCache}. */
  private JcasbinChangeListener changePoller;

  /** Tag-policy resolver initialized at startup; null when tag authorization is disabled. */
  @Nullable private ObjectPolicyResolver objectPolicyResolver;

  /** {@inheritDoc} */
  @Override
  public boolean supportsResolvedTargetAuthorization() {
    return true;
  }

  @Override
  public void initialize() {
    long cacheExpirationSecs =
        GravitinoEnv.getInstance()
            .config()
            .get(Configs.GRAVITINO_AUTHORIZATION_CACHE_EXPIRATION_SECS);
    Long rolePolicyExpirationSecs =
        GravitinoEnv.getInstance()
            .config()
            .get(Configs.GRAVITINO_AUTHORIZATION_ROLE_POLICY_CACHE_EXPIRATION_SECS);
    long roleCacheSize =
        GravitinoEnv.getInstance().config().get(Configs.GRAVITINO_AUTHORIZATION_ROLE_CACHE_SIZE);
    long ownerCacheSize =
        GravitinoEnv.getInstance().config().get(Configs.GRAVITINO_AUTHORIZATION_OWNER_CACHE_SIZE);
    long metadataIdCacheSize =
        GravitinoEnv.getInstance()
            .config()
            .get(Configs.GRAVITINO_AUTHORIZATION_METADATA_ID_CACHE_SIZE);
    long pollIntervalSecs =
        GravitinoEnv.getInstance()
            .config()
            .get(Configs.GRAVITINO_AUTHORIZATION_CHANGE_POLL_INTERVAL_SECS);

    long ttlMs = TimeUnit.SECONDS.toMillis(cacheExpirationSecs);
    maxRoleClearGenerations = roleCacheSize;

    // Initialize enforcers before caches that reference them in removal listeners
    allowEnforcer = new SyncedEnforcer(getModel("/jcasbin_model.conf"), new GravitinoAdapter());
    allowInternalAuthorizer = new InternalAuthorizer(allowEnforcer, true, false);
    denyEnforcer = new SyncedEnforcer(getModel("/jcasbin_model.conf"), new GravitinoAdapter());
    denyInternalAuthorizer = new InternalAuthorizer(denyEnforcer, false, true);

    // Only complete policies have a version checked on each new request. Keep the shorter
    // partial-load retry and the membership, metadata and owner lifetimes independent.
    long rolePolicyTtlMs =
        rolePolicyExpirationSecs == null || rolePolicyExpirationSecs == 0
            ? ttlMs
            : TimeUnit.SECONDS.toMillis(rolePolicyExpirationSecs);
    // loadedRoles: roleId -> updated_at.
    // When evicted, we must clean up the corresponding JCasbin policies.
    loadedRoles =
        new JcasbinLoadedRolesCache(
            rolePolicyTtlMs, roleCacheSize, this::clearRolePoliciesOnCacheRemoval);
    partialRoleLoadBackoff =
        new CaffeineGravitinoCache<>(Math.min(PARTIAL_ROLE_LOAD_RETRY_MS, ttlMs), roleCacheSize);

    userRoleCache = new CaffeineGravitinoCache<>(ttlMs, roleCacheSize);
    groupRoleCache = new CaffeineGravitinoCache<>(ttlMs, roleCacheSize);
    // The change poller is the primary HA invalidation path. These write-based TTLs bound the
    // stale window if a poll cycle misses a change; access-based TTLs could keep hot stale entries
    // alive indefinitely.
    metadataIdCache = new CaffeineGravitinoCache<>(ttlMs, metadataIdCacheSize);
    ownerRelCache = new CaffeineGravitinoCache<>(ttlMs, ownerCacheSize);
    lookups = new JcasbinAuthorizationLookups(metadataIdCache, ownerRelCache);
    changePoller = new JcasbinChangeListener(metadataIdCache, ownerRelCache, pollIntervalSecs);
    EntityStore entityStore = GravitinoEnv.getInstance().entityStore();
    objectPolicyResolver =
        Boolean.TRUE.equals(
                GravitinoEnv.getInstance().config().get(Configs.ENABLE_TAG_BASED_AUTHORIZATION))
            ? new ObjectPolicyResolver(entityStore)
            : null;
    if (entityStore instanceof SupportsEntityChangeLog) {
      ((SupportsEntityChangeLog) entityStore).registerEntityChangeLogListener(changePoller);
    }
    changePoller.start();
  }

  private Model getModel(String modelFilePath) {
    Model model = new Model();
    try (InputStream modelStream = JcasbinAuthorizer.class.getResourceAsStream(modelFilePath)) {
      Preconditions.checkArgument(modelStream != null, "Jcasbin model file not found");
      String modelData = IOUtils.toString(modelStream, StandardCharsets.UTF_8);
      model.loadModelFromText(modelData);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return model;
  }

  // ---------------------------------------------------------------------------
  //  Authorize / deny / isOwner
  // ---------------------------------------------------------------------------

  @Override
  public boolean authorize(
      Principal principal,
      String metalake,
      MetadataObject metadataObject,
      Privilege.Name privilege,
      AuthorizationRequestContext requestContext) {
    boolean result =
        requestContext.authorizeAllow(
            principal,
            metalake,
            metadataObject,
            privilege,
            (authorizationKey) ->
                allowInternalAuthorizer.authorizeInternal(
                    authorizationKey.getPrincipal().getName(),
                    authorizationKey.getMetalake(),
                    authorizationKey.getMetadataObject(),
                    authorizationKey.getPrivilege().name(),
                    requestContext));
    LOG.debug(
        "Authorization expression: {},privilege {}, result {}\n, principal {},metalake {},metadata object {}",
        requestContext.getOriginalAuthorizationExpression(),
        privilege,
        result,
        principal,
        metalake,
        metadataObject);
    return result;
  }

  @Override
  public boolean canAccessArticle(
      Principal principal,
      String metalake,
      MetadataObject object,
      AuthorizationRequestContext context) {
    return ArticleAccess.canRead(this, principal, metalake, object, context);
  }

  @Override
  public boolean isArticleOwner(
      Principal principal, String metalake, long articleId, AuthorizationRequestContext context) {
    return ownerMatchesUserOrGroups(
        lookups.currentDefinitionOwner(articleId, MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE),
        principal,
        metalake,
        context);
  }

  @Override
  public ArticleOwnerIds articleOwnerIds(
      Principal principal, String metalake, AuthorizationRequestContext context) {
    Long userId =
        loadUserInfo(metalake, principal.getName(), context)
            .map(UserUpdatedAt::getUserId)
            .orElse(null);
    Set<Long> groupIds = new HashSet<>();
    for (String name : principalGroupNames(principal)) {
      loadGroupInfo(metalake, name, context)
          .map(GroupUpdatedAt::getGroupId)
          .ifPresent(groupIds::add);
    }
    return new ArticleOwnerIds(userId, groupIds);
  }

  @Override
  public Set<Long> ownedArticleIds(
      Principal principal,
      String metalake,
      List<Long> articleIds,
      AuthorizationRequestContext context) {
    // Subclasses may implement different ownership rules in their single-Article check.
    if (getClass() != JcasbinAuthorizer.class) {
      return GravitinoAuthorizer.super.ownedArticleIds(principal, metalake, articleIds, context);
    }
    return lookups
        .currentDefinitionOwners(articleIds, MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE)
        .entrySet()
        .stream()
        .filter(
            entry ->
                ownerMatchesUserOrGroups(
                    Optional.of(entry.getValue()), principal, metalake, context))
        .map(Map.Entry::getKey)
        .collect(Collectors.toSet());
  }

  @Override
  public boolean canAccessGlossaryTerm(
      Principal principal,
      String metalake,
      MetadataObject object,
      AuthorizationRequestContext context) {
    return GlossaryAccess.canRead(this, principal, metalake, object, context);
  }

  @Override
  public boolean canAccessDomain(
      Principal principal,
      String metalake,
      MetadataObject object,
      AuthorizationRequestContext requestContext) {
    if (object == null || object.type() != MetadataObject.Type.DOMAIN) {
      return false;
    }
    DomainEntity domain;
    try {
      domain =
          GravitinoEnv.getInstance()
              .internalDomainDispatcher()
              .getDomain(metalake, object.fullName());
    } catch (NoSuchDomainException e) {
      return false;
    }
    return DomainAuthzHelper.allowed(
        this,
        principal,
        metalake,
        DomainAuthzHelper.scopes(metalake, domain),
        DomainAccess.readPrivilege(domain),
        requestContext);
  }

  @Override
  public boolean deny(
      Principal principal,
      String metalake,
      MetadataObject metadataObject,
      Privilege.Name privilege,
      AuthorizationRequestContext requestContext) {
    boolean result =
        requestContext.authorizeDeny(
            principal,
            metalake,
            metadataObject,
            privilege,
            (authorizationKey) ->
                denyInternalAuthorizer.authorizeInternal(
                    authorizationKey.getPrincipal().getName(),
                    authorizationKey.getMetalake(),
                    authorizationKey.getMetadataObject(),
                    authorizationKey.getPrivilege().name(),
                    requestContext));
    LOG.debug(
        "Authorization expression: {},privilege {},deny result {}\n, principal {},metalake {},metadata object {}",
        requestContext.getOriginalAuthorizationExpression(),
        privilege,
        result,
        principal,
        metalake,
        metadataObject);
    return result;
  }

  /** {@inheritDoc} */
  @Override
  public boolean isTagAuthorizationEnabled() {
    return objectPolicyResolver != null;
  }

  /** {@inheritDoc} */
  @Override
  public Optional<PolicyEntity> matchTagPolicy(
      Principal principal,
      String metalake,
      MetadataObject target,
      Privilege.Name privilege,
      AuthorizationRequestContext requestContext) {
    if (objectPolicyResolver == null
        || !AccessControlContent.PERMITTED_PRIVILEGES.contains(privilege)
        || requestContext.getActiveRoles().isNone()) {
      return Optional.empty();
    }
    if (prefetchUserAndGroupInfo(
            metalake, principal.getName(), principalGroupNames(principal), requestContext)
        .isEmpty()) {
      return Optional.empty();
    }
    ActiveRoles activeRoles = requestContext.getActiveRoles();
    Set<String> roleNames =
        requestContext.getPrefetchedRoleVersions().values().stream()
            .map(RoleUpdatedAt::getRoleName)
            .filter(name -> activeRoles.isAll() || activeRoles.roleNames().contains(name))
            .collect(Collectors.toSet());
    if (roleNames.isEmpty()
        || !requestContext.hasEnabledAccessPolicies(
            metalake, () -> hasEnabledAccessPolicies(metalake))) {
      return Optional.empty();
    }
    String rawKey = JcasbinAuthorizationCacheKeys.metadataIdCacheKey(metalake, target);
    MetadataObject canonicalTarget;
    try {
      canonicalTarget =
          requestContext.computeNormalizedMetadataObjectIfAbsent(
              rawKey,
              NameIdentifierUtil.getCatalogIdentifier(
                  MetadataObjectUtil.toEntityIdent(metalake, target)),
              ignored -> MetadataIdConverter.normalizeMetadataObject(target, metalake));
    } catch (NotFoundException e) {
      return Optional.empty();
    }
    return TagPolicyMatcher.match(
        privilege,
        roleNames,
        objectPolicyResolver.resolve(metalake, canonicalTarget, requestContext));
  }

  @Override
  public boolean isOwner(
      Principal principal,
      String metalake,
      MetadataObject metadataObject,
      AuthorizationRequestContext requestContext) {
    boolean result = false;
    // The metadataObject is resolved from an OGNL variable (e.g. SCHEMA, CATALOG) bound from the
    // request context when the authorization expression is evaluated. It can be null when the
    // expression references a metadata-object type that is not present for the current request,
    // so we treat a missing object as "not the owner".
    if (metadataObject == null) {
      return false;
    }

    if (metadataObject.type() == MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE) {
      try {
        long id =
            KnowledgeBaseArticleMetaService.getInstance()
                .getIds(NameIdentifier.of(metalake, metadataObject.name()))
                .entityId();
        return isArticleOwner(principal, metalake, id, requestContext);
      } catch (NoSuchEntityException missing) {
        return false;
      }
    }
    if (metadataObject.type() == MetadataObject.Type.GLOSSARY_TERM) {
      return ownerMatchesUserOrGroups(
          lookups.currentGlossaryTermOwner(metalake, metadataObject.name()),
          principal,
          metalake,
          requestContext);
    }

    if (metadataObject.type() == MetadataObject.Type.SCHEMA) {
      // We support hierarchical schema, so a schema may have ancestor schemas. The principal is
      // treated as the owner if it owns the schema itself or any of its ancestor schemas, hence we
      // walk the whole inheritance chain here.
      for (MetadataObject scopeObject : buildSchemaInheritanceChain(metadataObject)) {
        if (isOwnerOfObject(scopeObject, principal, metalake, requestContext)) {
          result = true;
          break;
        }
      }
    } else {
      result = isOwnerOfObject(metadataObject, principal, metalake, requestContext);
    }

    LOG.debug(
        "Authorization expression: {},privilege {},owner result {}\n,principal {},metalake {},metadata object {}",
        requestContext.getOriginalAuthorizationExpression(),
        "OWNER",
        result,
        principal,
        metalake,
        metadataObject);
    return result;
  }

  /**
   * Resolves the owner of a single metadata object via the cache-backed lookups and checks whether
   * the given principal (directly or through one of its groups) is that owner. A missing object is
   * treated as "not the owner".
   */
  private boolean isOwnerOfObject(
      MetadataObject metadataObject,
      Principal principal,
      String metalake,
      AuthorizationRequestContext requestContext) {
    Optional<Long> metadataId =
        lookups.resolveTargetId(metadataObject, metalake, requestContext).metadataId();
    if (!metadataId.isPresent()) {
      return false;
    }
    Optional<OwnerInfo> owner =
        lookups.resolveOwnerId(metadataId.get(), metadataObject.type(), requestContext);
    return ownerMatchesUserOrGroups(owner, principal, metalake, requestContext);
  }

  @Override
  public boolean isGlossaryTermOwner(
      Principal principal, String metalake, long termId, AuthorizationRequestContext context) {
    return ownerMatchesUserOrGroups(
        lookups.currentDefinitionOwner(termId, MetadataObject.Type.GLOSSARY_TERM),
        principal,
        metalake,
        context);
  }

  @Override
  public boolean isServiceAdmin() {
    return GravitinoEnv.getInstance()
        .internalAccessControlDispatcher()
        .isServiceAdmin(PrincipalUtils.getCurrentUserName());
  }

  @Override
  public boolean isMetalakeUser(String metalake, AuthorizationRequestContext requestContext) {
    String currentUserName = PrincipalUtils.getCurrentUserName();
    if (StringUtils.isBlank(currentUserName)) {
      return false;
    }
    // Reuse the per-request UserUpdatedAt cache populated by authorize/isOwner. Presence of a
    // UserUpdatedAt entry for (metalake, user) already implies the user exists in that metalake,
    // so we avoid a second accessControlDispatcher().getUser() DB round-trip per request.
    return loadUserInfo(metalake, currentUserName, requestContext).isPresent();
  }

  @Override
  public boolean hasDenyPolicy(
      Principal principal,
      String metalake,
      Set<Privilege.Name> privileges,
      AuthorizationRequestContext requestContext) {
    Optional<UserUpdatedAt> userInfoOpt =
        loadUserInfo(metalake, principal.getName(), requestContext);
    if (!userInfoOpt.isPresent()) {
      // An unknown user holds no roles and therefore no deny policies.
      return false;
    }
    UserUpdatedAt userInfo = userInfoOpt.get();
    long userId = userInfo.getUserId();
    // Capture this request's direct + group-inherited roles for the in-memory policy scan.
    loadRolePrivilege(metalake, principal.getName(), userId, userInfo, requestContext);

    Set<String> privilegeNames = privileges.stream().map(Enum::name).collect(Collectors.toSet());
    // A missing answer means the user's roles kept losing their policies; report a deny so the
    // caller falls back to per-object checks instead of short-circuiting on incomplete policies.
    return evaluateWithLoadedRolePolicies(
            metalake,
            requestContext,
            () -> {
              // The request holds these roles (direct + group-inherited); inactive roles are
              // included because a DENY remains in effect regardless of active-role narrowing.
              Set<String> heldRoleIds = roleSubjects(requestContext, false);

              // A role whose securable objects could not all be resolved installs only the rows it
              // could resolve, so its deny rows may be missing. This method answers an existence
              // question — "can a DENY on these privileges hide one of the listed objects?" — and
              // missing rows can never prove the absence of a DENY, so a held role with incomplete
              // policies must be reported as possibly holding one. The caller then falls back to
              // per-object checks instead of the parent-scope short-circuit. Note that this only
              // disables that short-circuit: per-object evaluation is unchanged, so an unresolvable
              // DENY still cannot hide an object it never resolved to.
              for (String roleId : heldRoleIds) {
                if (incompleteRolePolicyIds.contains(roleId)) {
                  LOG.debug(
                      "Reporting a possible deny for user {} because role {} holds incomplete"
                          + " policies",
                      userId,
                      roleId);
                  return true;
                }
              }

              // This is an existence query, not a per-object check: it answers "does any deny on
              // these privileges exist for the user's roles, at any scope?" The standard enforce
              // path needs a concrete metadataId, so reusing it would mean iterating every listed
              // object and defeat the short-circuit. Filtering the deny enforcer's policies by role
              // keeps the scan bounded by the user's role/policy count, never by the number of
              // listed objects. The match is intentionally scope-agnostic (no metadataType filter):
              // a parent-scope deny hides the whole subtree and an object-scope deny hides one
              // object, and both must disable the short-circuit.
              for (String roleId : heldRoleIds) {
                // getFilteredNamedPolicy returns every "p" row (p = sub, metadataType, metadataId,
                // act, eft) whose field at POLICY_SUBJECT_FIELD_INDEX (sub) equals roleId, i.e. all
                // rules carried by this role. denyEnforcer is a dedicated enforcer that is only
                // ever loaded with privileges whose condition is DENY (see resolveRolePolicies), so
                // every row here represents a deny regardless of its stored eft string. Each
                // returned row is the list of those five fields, so we read field
                // POLICY_ACTION_FIELD_INDEX (act) to compare the denied privilege.
                for (List<String> policy :
                    denyEnforcer.getFilteredNamedPolicy("p", POLICY_SUBJECT_FIELD_INDEX, roleId)) {
                  if (policy.size() > POLICY_ACTION_FIELD_INDEX
                      && privilegeNames.contains(policy.get(POLICY_ACTION_FIELD_INDEX))) {
                    return true;
                  }
                }
              }
              return false;
            })
        .orElse(true);
  }

  @Override
  public boolean isSelf(
      Entity.EntityType type,
      NameIdentifier nameIdentifier,
      AuthorizationRequestContext requestContext) {
    String metalake = nameIdentifier.namespace().level(0);
    if (Entity.EntityType.USER == type) {
      String currentUserName = PrincipalUtils.getCurrentUserName();
      return Objects.equals(nameIdentifier.name(), currentUserName);
    } else if (Entity.EntityType.GROUP == type) {
      Principal currentPrincipal = PrincipalUtils.getCurrentPrincipal();
      if (!(currentPrincipal instanceof UserPrincipal)) {
        return false;
      }

      List<UserGroup> groups = ((UserPrincipal) currentPrincipal).getGroups();
      if (groups.isEmpty()) {
        return false;
      }

      boolean principalHasGroup =
          groups.stream()
              .map(UserGroup::getGroupName)
              .anyMatch(groupName -> Objects.equals(groupName, nameIdentifier.name()));
      return principalHasGroup;
    } else if (Entity.EntityType.ROLE == type) {
      String currentUserName = PrincipalUtils.getCurrentUserName();
      try {
        Optional<Long> roleId =
            MetadataIdConverter.getID(
                NameIdentifierUtil.toMetadataObject(nameIdentifier, type), metalake);
        if (!roleId.isPresent()) {
          return false;
        }
        long resolvedRoleId = roleId.get();

        Optional<UserUpdatedAt> userInfoOpt =
            loadUserInfo(metalake, currentUserName, requestContext);
        if (!userInfoOpt.isPresent()) {
          return false;
        }
        UserUpdatedAt userInfo = userInfoOpt.get();
        long userId = userInfo.getUserId();

        List<Long> directRoleIds = loadUserRoles(metalake, currentUserName, userId, userInfo);
        if (directRoleIds.contains(resolvedRoleId)) {
          return true;
        }

        for (String groupname : currentPrincipalGroupNames()) {
          List<Long> groupRoleIds = loadGroupRoles(metalake, groupname, requestContext);
          if (groupRoleIds.contains(resolvedRoleId)) {
            return true;
          }
        }
        return false;

      } catch (Exception e) {
        LOG.warn("Cannot get user ID or role ID", e);
        return false;
      }
    }
    throw new UnsupportedOperationException("Unsupported Entity Type.");
  }

  @Override
  public Set<String> findUnheldRoles(
      Principal principal,
      String metalake,
      Set<String> declaredRoleNames,
      AuthorizationRequestContext requestContext) {
    if (declaredRoleNames == null || declaredRoleNames.isEmpty()) {
      return new LinkedHashSet<>();
    }
    String username = principal.getName();
    Set<String> heldRoleNames;
    try {
      List<String> groupNames = principalGroupNames(principal);
      // Prime the role caches and versions that the downstream authorize() call will reuse.
      Optional<UserUpdatedAt> userInfoOpt =
          prefetchUserAndGroupInfo(metalake, username, groupNames, requestContext);
      if (!userInfoOpt.isPresent()) {
        // No user record => the caller holds no roles, so every declared role is unheld.
        return new LinkedHashSet<>(declaredRoleNames);
      }
      Map<Long, RoleUpdatedAt> roleVersions = requestContext.getPrefetchedRoleVersions();
      heldRoleNames =
          roleVersions.values().stream()
              .map(RoleUpdatedAt::getRoleName)
              .collect(Collectors.toSet());
    } catch (Exception e) {
      // Fail closed: if membership cannot be resolved, treat every declared role as unheld.
      LOG.warn(
          "Failed to resolve held roles for user {} in metalake {}; rejecting role assumption",
          username,
          metalake,
          e);
      return new LinkedHashSet<>(declaredRoleNames);
    }

    Set<String> unheldRoles = new LinkedHashSet<>();
    for (String roleName : declaredRoleNames) {
      if (!heldRoleNames.contains(roleName)) {
        unheldRoles.add(roleName);
      }
    }
    return unheldRoles;
  }

  @Override
  public boolean hasSetOwnerPermission(
      String metalake, String type, String fullName, AuthorizationRequestContext requestContext) {
    Principal currentPrincipal = PrincipalUtils.getCurrentPrincipal();
    MetadataObject.Type metadataType = MetadataObject.Type.valueOf(type.toUpperCase(Locale.ROOT));
    MetadataObject metalakeObject =
        MetadataObjects.of(ImmutableList.of(metalake), MetadataObject.Type.METALAKE);

    // metalake owner can set owner in metalake.
    if (isOwner(currentPrincipal, metalake, metalakeObject, requestContext)) {
      return true;
    }

    MetadataObject metadataObject = MetadataObjects.parse(fullName, metadataType);
    do {
      if (isOwner(currentPrincipal, metalake, metadataObject, requestContext)
          && hasParentUsagePermission(
              currentPrincipal, metalake, metadataObject, metalakeObject, requestContext)) {
        return true;
      }
    } while ((metadataObject = DomainAuthzHelper.parent(metalake, metadataObject)) != null);
    return false;
  }

  private boolean hasAuthorizeWithoutDeny(
      Principal principal,
      String metalake,
      List<MetadataObject> authorizeObjects,
      List<MetadataObject> denyObjects,
      Privilege.Name privilege,
      AuthorizationRequestContext requestContext) {
    return hasAuthorizeOnAny(principal, metalake, authorizeObjects, privilege, requestContext)
        && !hasDenyOnAny(principal, metalake, denyObjects, privilege, requestContext);
  }

  private boolean hasAuthorizeOnAny(
      Principal principal,
      String metalake,
      List<MetadataObject> metadataObjects,
      Privilege.Name privilege,
      AuthorizationRequestContext requestContext) {
    for (MetadataObject metadataObject : metadataObjects) {
      if (authorize(principal, metalake, metadataObject, privilege, requestContext)) {
        return true;
      }
    }
    return false;
  }

  private boolean hasDenyOnAny(
      Principal principal,
      String metalake,
      List<MetadataObject> metadataObjects,
      Privilege.Name privilege,
      AuthorizationRequestContext requestContext) {
    for (MetadataObject metadataObject : metadataObjects) {
      if (deny(principal, metalake, metadataObject, privilege, requestContext)) {
        return true;
      }
    }
    return false;
  }

  private boolean hasParentUsagePermission(
      Principal principal,
      String metalake,
      MetadataObject targetObject,
      MetadataObject metalakeObject,
      AuthorizationRequestContext requestContext) {
    MetadataObject parentObject = MetadataObjects.parent(targetObject);
    if (parentObject != null && parentObject.type() == MetadataObject.Type.CATALOG) {
      List<MetadataObject> useCatalogObjects = ImmutableList.of(parentObject, metalakeObject);
      return hasAuthorizeWithoutDeny(
          principal,
          metalake,
          useCatalogObjects,
          useCatalogObjects,
          Privilege.Name.USE_CATALOG,
          requestContext);
    }
    if (parentObject != null && parentObject.type() == MetadataObject.Type.SCHEMA) {
      MetadataObject catalogObject = MetadataObjects.parent(parentObject);
      List<MetadataObject> useSchemaObjects =
          ImmutableList.of(metalakeObject, catalogObject, parentObject);
      return hasAuthorizeWithoutDeny(
              principal,
              metalake,
              useSchemaObjects,
              useSchemaObjects,
              Privilege.Name.USE_SCHEMA,
              requestContext)
          && !hasDenyOnAny(
              principal,
              metalake,
              ImmutableList.of(catalogObject, metalakeObject),
              Privilege.Name.USE_CATALOG,
              requestContext);
    }
    return true;
  }

  @Override
  public boolean hasMetadataPrivilegePermission(
      String metalake, String type, String fullName, AuthorizationRequestContext requestContext) {
    Principal currentPrincipal = PrincipalUtils.getCurrentPrincipal();
    MetadataObject.Type metadataType;
    try {
      metadataType = MetadataObject.Type.valueOf(type.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Unknown metadata object type: " + type, e);
    }
    MetadataObject targetObject = MetadataObjects.parse(fullName, metadataType);
    MetadataObject metalakeObject =
        MetadataObjects.of(ImmutableList.of(metalake), MetadataObject.Type.METALAKE);
    List<MetadataObject> chain = new ArrayList<>();
    for (MetadataObject obj = targetObject;
        obj != null;
        obj = DomainAuthzHelper.parent(metalake, obj)) {
      chain.add(obj);
    }
    chain.add(metalakeObject);

    if (hasAuthorizeWithoutDeny(
            currentPrincipal, metalake, chain, chain, Privilege.Name.MANAGE_GRANTS, requestContext)
        && hasParentUsagePermission(
            currentPrincipal, metalake, targetObject, metalakeObject, requestContext)) {
      return true;
    }
    return hasSetOwnerPermission(metalake, type, fullName, requestContext);
  }

  // ---------------------------------------------------------------------------
  //  Cache invalidation hooks (called from service layer)
  // ---------------------------------------------------------------------------

  @Override
  public void handleRolePrivilegeChange(Long roleId) {
    invalidateRolePolicies(roleId, true);
  }

  @Override
  public void handleUserRoleRelChange(String metalake, String userName) {
    userRoleCache.invalidate(JcasbinAuthorizationCacheKeys.userRoleKey(metalake, userName));
  }

  @Override
  public void handleGroupRoleRelChange(String metalake, String groupName) {
    groupRoleCache.invalidate(JcasbinAuthorizationCacheKeys.groupRoleKey(metalake, groupName));
  }

  @Override
  public void handleMetadataOwnerChange(
      String metalake, Long oldOwnerId, NameIdentifier nameIdentifier, Entity.EntityType type) {
    MetadataObject metadataObject =
        NameIdentifierUtil.toMetadataObjectForRead(nameIdentifier, type);
    // Owner mutations may happen after drop/recreate with the same name. Invalidate the
    // name->id mapping as well to prevent using a stale metadataId from metadataIdCache.
    metadataIdCache.invalidate(
        JcasbinAuthorizationCacheKeys.metadataIdCacheKey(metalake, metadataObject));
    try {
      MetadataIdConverter.getID(metadataObject, metalake).ifPresent(ownerRelCache::invalidate);
    } catch (RuntimeException e) {
      LOG.warn("Failed to resolve metadata id for owner cache invalidation: {}", metadataObject, e);
    }
  }

  @Override
  public void handleMetadataOwnerChange(
      String metalake,
      Long oldOwnerId,
      NameIdentifier nameIdentifier,
      Entity.EntityType type,
      long metadataId) {
    MetadataObject object = NameIdentifierUtil.toMetadataObjectForRead(nameIdentifier, type);
    metadataIdCache.invalidate(JcasbinAuthorizationCacheKeys.metadataIdCacheKey(metalake, object));
    ownerRelCache.invalidate(metadataId);
  }

  @Override
  public void handleEntityNameIdMappingChange(
      String metalake, NameIdentifier nameIdentifier, Entity.EntityType type) {
    MetadataObject metadataObject =
        NameIdentifierUtil.toMetadataObjectForRead(nameIdentifier, type);
    String cacheKey = JcasbinAuthorizationCacheKeys.metadataIdCacheKey(metalake, metadataObject);
    if (JcasbinAuthorizationCacheKeys.hasNestedMetadataObjects(metadataObject.type())) {
      // Prefix invalidation removes the object and all nested objects under the same name path.
      metadataIdCache.invalidateByPrefix(cacheKey);
    } else {
      metadataIdCache.invalidate(cacheKey);
    }
  }

  @Override
  public void close() throws IOException {
    if (changePoller != null) {
      EntityStore entityStore = GravitinoEnv.getInstance().entityStore();
      if (entityStore instanceof SupportsEntityChangeLog) {
        ((SupportsEntityChangeLog) entityStore).unregisterEntityChangeLogListener(changePoller);
      }
      changePoller.close();
    }
    if (userRoleCache != null) {
      userRoleCache.close();
    }
    if (groupRoleCache != null) {
      groupRoleCache.close();
    }
    if (loadedRoles != null) {
      loadedRoles.close();
    }
    if (partialRoleLoadBackoff != null) {
      partialRoleLoadBackoff.close();
    }
    if (metadataIdCache != null) {
      metadataIdCache.close();
    }
    if (ownerRelCache != null) {
      ownerRelCache.close();
    }
  }

  /**
   * Builds the logical schema inheritance chain for a SCHEMA MetadataObject, ordered from the
   * outermost ancestor to the schema itself. For a schema object whose parent is {@code catalog}
   * and whose name is {@code "A:B:C"}, this returns MetadataObjects for parent {@code catalog} with
   * schema names {@code A}, {@code A:B}, and {@code A:B:C} in that order so that an ancestor-level
   * privilege grant short-circuits the authorization check before descending into more specific
   * scopes.
   *
   * <p>For flat (non-HierarchicalSchema) schemas the list contains only the original object.
   */
  private List<MetadataObject> buildSchemaInheritanceChain(MetadataObject schemaObject) {
    String separator = HierarchicalSchemaUtil.schemaSeparator();

    List<String> scopes = HierarchicalSchemaUtil.allScopes(schemaObject.name(), separator);
    List<MetadataObject> chain = new ArrayList<>(scopes.size());
    for (int i = scopes.size() - 1; i >= 0; i--) {
      chain.add(
          MetadataObjects.of(schemaObject.parent(), scopes.get(i), MetadataObject.Type.SCHEMA));
    }
    return ImmutableList.copyOf(chain);
  }

  // ---------------------------------------------------------------------------
  //  Internal authorizer
  // ---------------------------------------------------------------------------

  private class InternalAuthorizer {

    Enforcer enforcer;

    /**
     * When {@code true}, evaluation considers only the request's active roles instead of every role
     * the caller holds. Enabled for the allow authorizer so role assumption can drop allows; the
     * deny authorizer leaves it {@code false} so denies always apply. Denies always use the full
     * request role union.
     */
    private final boolean narrowByActiveRoles;

    /**
     * The fail-closed result returned when the caller's role policies cannot be kept loaded for the
     * duration of a check, or when the checked object's name cannot be normalized: {@code false}
     * for the allow authorizer and {@code true} for the deny authorizer, so an unstable policy
     * state can only reject a request.
     */
    private final boolean unstablePolicyResult;

    public InternalAuthorizer(
        Enforcer enforcer, boolean narrowByActiveRoles, boolean unstablePolicyResult) {
      this.enforcer = enforcer;
      this.narrowByActiveRoles = narrowByActiveRoles;
      this.unstablePolicyResult = unstablePolicyResult;
    }

    private boolean authorizeInternal(
        String username,
        String metalake,
        MetadataObject metadataObject,
        String privilege,
        AuthorizationRequestContext requestContext) {
      return loadPrivilegeAndAuthorize(
          username, metalake, metadataObject, privilege, requestContext);
    }

    private boolean loadPrivilegeAndAuthorize(
        String username,
        String metalake,
        MetadataObject metadataObject,
        String privilege,
        AuthorizationRequestContext requestContext) {
      // OWNER does not consult JCasbin policies — it short-circuits to the owner cache in
      // authorizeByJcasbin. Skip the fat prefetch and role-loading work when no non-OWNER
      // privilege has been evaluated yet in this request.
      boolean ownerOnly =
          AuthConstants.OWNER.equals(privilege)
              && requestContext.getPrefetchedRoleVersions() == null;

      long userId;
      UserUpdatedAt userInfo;
      try {
        Optional<UserUpdatedAt> userInfoOpt;
        if (ownerOnly || requestContext.getPrefetchedRoleVersions() != null) {
          userInfoOpt = loadUserInfo(metalake, username, requestContext);
        } else {
          userInfoOpt =
              prefetchUserAndGroupInfo(
                  metalake, username, currentPrincipalGroupNames(), requestContext);
        }
        if (!userInfoOpt.isPresent()) {
          LOG.debug("User {} not found in metalake {}", username, metalake);
          return false;
        }
        userInfo = userInfoOpt.get();
        userId = userInfo.getUserId();
      } catch (Exception e) {
        LOG.debug("Cannot get entity ID", e);
        return false;
      }

      if (!ownerOnly) {
        // Steps 1b→3: version-validated role loading (skipped for OWNER-only requests since
        // the enforcer is not consulted on the OWNER short-circuit).
        loadRolePrivilege(metalake, username, userId, userInfo, requestContext);
      }

      // For requests such as CREATE SCHEMA, the metadata object may be null. This method
      // performs object-scoped authorization, so without a metadata object it cannot evaluate
      // the request and must deny authorization here.
      if (metadataObject == null) {
        return false;
      }
      // For SCHEMA objects with hierarchical schema names (for example, parent=catalog and
      // name="A:B:C"), walk the logical parent chain from the outermost ancestor down to the
      // schema itself so that a privilege granted on an ancestor schema short-circuits the check
      // before descending into more specific scopes.
      if (metadataObject.type() == MetadataObject.Type.SCHEMA) {
        for (MetadataObject scopeObject : buildSchemaInheritanceChain(metadataObject)) {
          if (authorizeObject(userId, metalake, scopeObject, privilege, requestContext)) {
            return true;
          }
        }
        return false;
      }

      return authorizeObject(userId, metalake, metadataObject, privilege, requestContext);
    }

    /**
     * Resolves the metadata id for a single object via the cache-backed lookups and delegates to
     * {@link #authorizeByJcasbin}. A missing object is treated as "not authorized".
     */
    private boolean authorizeObject(
        long userId,
        String metalake,
        MetadataObject metadataObject,
        String privilege,
        AuthorizationRequestContext requestContext) {
      JcasbinAuthorizationLookups.MetadataIdResolution resolution =
          lookups.resolveTargetId(metadataObject, metalake, requestContext);
      if (resolution.normalizationFailed()) {
        // Failure to resolve a DENY scope must not let a parent ALLOW grant access, even when
        // the role's policies are already loaded. Missing entities retain their existing semantics.
        return unstablePolicyResult;
      }
      Optional<Long> metadataId = resolution.metadataId();
      if (!metadataId.isPresent()) {
        return false;
      }
      return authorizeByJcasbin(
          userId, metalake, metadataObject, metadataId.get(), privilege, requestContext);
    }

    private boolean authorizeByJcasbin(
        long userId,
        String metalake,
        MetadataObject metadataObject,
        Long metadataId,
        String privilege,
        AuthorizationRequestContext requestContext) {
      // Step 4: JCasbin enforce (pure in-memory) — except OWNER, which is resolved via the
      // owner cache rather than role policies.
      if (AuthConstants.OWNER.equals(privilege)) {
        // Cold-path: resolveOwnerId loads from DB when neither the per-request nor the shared
        // Caffeine cache has the entry, ensuring the first OWNER check doesn't spuriously deny.
        Optional<OwnerInfo> owner =
            lookups.resolveOwnerId(metadataId, metadataObject.type(), requestContext);
        return ownerMatchesUserOrGroups(
            owner, PrincipalUtils.getCurrentPrincipal(), metalake, requestContext);
      }

      String metadataType = String.valueOf(metadataObject.type());
      String metadataIdStr = String.valueOf(metadataId);

      // Evaluate the request's role union in one policy scan. Shared g(user, role)
      // rows cannot represent concurrent requests carrying different IdP group claims.
      boolean allowed =
          evaluateWithLoadedRolePolicies(
                  metalake,
                  requestContext,
                  () -> {
                    Set<String> subjects = roleSubjects(requestContext, narrowByActiveRoles);
                    if (subjects.isEmpty()) {
                      return false;
                    }
                    // Inactive roles still contribute DENY policies when ALLOW is narrowed.
                    if (narrowByActiveRoles
                        && !requestContext.getActiveRoles().isAll()
                        && denyEnforcer.enforce(
                            roleSubjects(requestContext, false),
                            metadataType,
                            metadataIdStr,
                            privilege)) {
                      return false;
                    }
                    return enforcer.enforce(subjects, metadataType, metadataIdStr, privilege);
                  })
              .orElse(unstablePolicyResult);

      if (narrowByActiveRoles && !allowed) {
        diagnoseDenial(userId, metadataType, metadataIdStr, privilege, requestContext);
      }
      return allowed;
    }
  }

  /** Builds subjects from this request only, without publishing derived shared state. */
  private static Set<String> roleSubjects(
      AuthorizationRequestContext requestContext, boolean activeOnly) {
    ActiveRoles activeRoles = requestContext.getActiveRoles();
    if (activeOnly && activeRoles.isNone()) {
      return Collections.emptySet();
    }
    Map<Long, RoleUpdatedAt> versions = requestContext.getPrefetchedRoleVersions();
    Set<String> subjects = new HashSet<>();
    for (Long roleId : requestContext.getBoundRoleIds()) {
      if (!activeOnly || activeRoles.isAll()) {
        subjects.add(String.valueOf(roleId));
      } else if (versions != null) {
        RoleUpdatedAt role = versions.get(roleId);
        if (role != null && activeRoles.roleNames().contains(role.getRoleName())) {
          subjects.add(String.valueOf(roleId));
        }
      }
    }
    return subjects;
  }

  // ---------------------------------------------------------------------------
  //  User info / ownership helpers
  // ---------------------------------------------------------------------------

  /**
   * Per-request {@link UserUpdatedAt} lookup. The underlying {@code user_meta} query is issued at
   * most once per (metalake, username) within a single request.
   */
  private Optional<UserUpdatedAt> loadUserInfo(
      String metalake, String username, AuthorizationRequestContext requestContext) {
    String cacheKey = JcasbinAuthorizationCacheKeys.userRoleKey(metalake, username);
    return requestContext.computeUserInfoIfAbsent(
        cacheKey,
        k ->
            Optional.ofNullable(
                SessionUtils.getWithoutCommit(
                    UserMetaMapper.class, m -> m.getUserUpdatedAt(metalake, username))));
  }

  /**
   * Fat-JOIN prefetch: collapses {@link #loadUserInfo}, per-group {@link #loadGroupInfo}, the
   * per-user/per-group role-list lookups inside {@link #loadUserRoles} / {@link #loadGroupRoles},
   * AND the role-version probe inside {@link #versionCheckAndLoadRoles} into a single SQL round
   * trip. After this returns, the following caches are primed and the rest of the authorize hot
   * path needs zero DB round trips when the cached role policies are still current:
   *
   * <ul>
   *   <li>{@code requestContext.userInfoCache} — user version sentinel.
   *   <li>{@code requestContext.groupInfoCache} — per-group version sentinel; absent groups are
   *       negative-cached so callers can short-circuit.
   *   <li>{@code userRoleCache} (process-wide) — refreshed with the user's current direct role ids
   *       at the just-read user version, so the next {@link #loadUserRoles} call observes a
   *       version-validated cache hit.
   *   <li>{@code groupRoleCache} (process-wide) — same idea per group.
   *   <li>{@code requestContext.prefetchedRoleVersions} — roleId → {@link RoleUpdatedAt} map
   *       consumed by {@link #versionCheckAndLoadRoles} to skip its dedicated probe.
   * </ul>
   *
   * <p>The fat prefetch runs at most once per request. Its success or runtime failure is shared by
   * parallel workers; a failed prefetch can be retried by a fresh request.
   */
  private Optional<UserUpdatedAt> prefetchUserAndGroupInfo(
      String metalake,
      String username,
      List<String> groupNames,
      AuthorizationRequestContext requestContext) {

    if (requestContext.getPrefetchedRoleVersions() != null) {
      return loadUserInfo(metalake, username, requestContext);
    }
    // Use the request's terminal result, including failures, so waiting list workers do not
    // serialize repeated failed queries. This shares the monitor used by role loading.
    return requestContext.computeAuthSubjectPrefetchIfAbsent(
        () -> prefetchUserAndGroupInfoOnce(metalake, username, groupNames, requestContext));
  }

  private Optional<UserUpdatedAt> prefetchUserAndGroupInfoOnce(
      String metalake,
      String username,
      List<String> groupNames,
      AuthorizationRequestContext requestContext) {
    String userKey = JcasbinAuthorizationCacheKeys.userRoleKey(metalake, username);
    if (requestContext.getPrefetchedRoleVersions() != null) {
      return loadUserInfo(metalake, username, requestContext);
    }

    // Single round-trip pulls the request user, its groups, and both direct + inherited role
    // bindings as one flat polymorphic list. See AuthPrefetchRow for the per-Kind field layout.
    List<AuthPrefetchRow> rows =
        SessionUtils.getWithoutCommit(
            UserMetaMapper.class,
            m -> m.batchGetAuthSubjectsForUser(metalake, username, groupNames));

    UserUpdatedAt foundUser = null;
    Map<String, GroupUpdatedAt> foundGroups = new HashMap<>();
    Map<Long, RoleUpdatedAt> roleVersions = new HashMap<>();
    LinkedHashSet<Long> userRoleIds = new LinkedHashSet<>();
    Map<Long, LinkedHashSet<Long>> groupRoleIdsByGroupId = new HashMap<>();

    // Pivot the flat row list into per-Kind buckets. Each branch reads exactly the fields the
    // class-level Javadoc of AuthPrefetchRow documents as meaningful for that Kind.
    for (AuthPrefetchRow row : rows) {
      switch (row.getSubjectType()) {
        case USER:
          // entityId = user_id, updatedAt = user_meta.updated_at. At most one row.
          foundUser = new UserUpdatedAt(row.getEntityId(), row.getUpdatedAt());
          break;
        case GROUP:
          // entityId = group_id, entityName = group_name, updatedAt = group_meta.updated_at.
          foundGroups.put(
              row.getEntityName(), new GroupUpdatedAt(row.getEntityId(), row.getUpdatedAt()));
          break;
        case USER_ROLE:
          // entityId = role_id, entityName = role_name, updatedAt = role_meta.updated_at.
          // bindingOwnerId is the user this role is bound to; not needed here because the user is
          // implicit (we already know `username`).
          userRoleIds.add(row.getEntityId());
          roleVersions.put(
              row.getEntityId(),
              new RoleUpdatedAt(row.getEntityId(), row.getEntityName(), row.getUpdatedAt()));
          break;
        case GROUP_ROLE:
          // entityId = role_id, entityName = role_name, updatedAt = role_meta.updated_at.
          // bindingOwnerId = owning group_id — used to bucket roles back to their group.
          Long parentGroupId = row.getBindingOwnerId();
          if (parentGroupId != null) {
            groupRoleIdsByGroupId
                .computeIfAbsent(parentGroupId, p -> new LinkedHashSet<>())
                .add(row.getEntityId());
          }
          roleVersions.put(
              row.getEntityId(),
              new RoleUpdatedAt(row.getEntityId(), row.getEntityName(), row.getUpdatedAt()));
          break;
        default:
          break;
      }
    }

    Optional<UserUpdatedAt> foundUserOpt = Optional.ofNullable(foundUser);
    requestContext.computeUserInfoIfAbsent(userKey, k -> foundUserOpt);

    for (String groupName : groupNames) {
      String groupKey = JcasbinAuthorizationCacheKeys.groupRoleKey(metalake, groupName);
      final Optional<GroupUpdatedAt> groupValue = Optional.ofNullable(foundGroups.get(groupName));
      requestContext.computeGroupInfoIfAbsent(groupKey, gk -> groupValue);
    }

    if (foundUser != null) {
      userRoleCache.put(
          JcasbinAuthorizationCacheKeys.userRoleKey(metalake, username),
          new CachedUserRoleRels(
              foundUser.getUserId(), foundUser.getUpdatedAt(), new ArrayList<>(userRoleIds)));
    }

    for (Map.Entry<String, GroupUpdatedAt> e : foundGroups.entrySet()) {
      String gname = e.getKey();
      GroupUpdatedAt ginfo = e.getValue();
      LinkedHashSet<Long> ridSet =
          groupRoleIdsByGroupId.getOrDefault(ginfo.getGroupId(), new LinkedHashSet<>());
      groupRoleCache.put(
          JcasbinAuthorizationCacheKeys.groupRoleKey(metalake, gname),
          new CachedGroupRoleRels(
              ginfo.getGroupId(), ginfo.getUpdatedAt(), new ArrayList<>(ridSet)));
    }

    requestContext.setPrefetchedRoleVersions(roleVersions);

    return foundUserOpt;
  }

  /**
   * Returns true when the cached owner type and ID match the given principal or one of the
   * principal's groups. The user id is resolved via the version-validated {@link #loadUserInfo}
   * cache so back-to-back ownership checks in the same request do not re-query {@code user_meta}.
   * Group ids are resolved via {@link #loadGroupInfo}, which deduplicates within the request via
   * {@code requestContext.groupInfoCache} and avoids loading full group entity objects.
   */
  private boolean ownerMatchesUserOrGroups(
      Optional<OwnerInfo> owner,
      Principal principal,
      String metalake,
      AuthorizationRequestContext requestContext) {
    if (!owner.isPresent()) {
      return false;
    }
    OwnerInfo ownerInfo = owner.get();
    if (Entity.EntityType.USER.name().equalsIgnoreCase(ownerInfo.getOwnerType())) {
      Optional<UserUpdatedAt> userInfo =
          loadUserInfo(metalake, principal.getName(), requestContext);
      return userInfo.isPresent() && userInfo.get().getUserId() == ownerInfo.getOwnerId();
    }
    if (!Entity.EntityType.GROUP.name().equalsIgnoreCase(ownerInfo.getOwnerType())) {
      return false;
    }
    for (String groupName : principalGroupNames(principal)) {
      Optional<GroupUpdatedAt> groupInfo = loadGroupInfo(metalake, groupName, requestContext);
      if (groupInfo.isPresent() && groupInfo.get().getGroupId() == ownerInfo.getOwnerId()) {
        return true;
      }
    }
    return false;
  }

  // ---------------------------------------------------------------------------
  //  4-step role loading with version validation
  // ---------------------------------------------------------------------------

  private void loadRolePrivilege(
      String metalake,
      String username,
      long userId,
      UserUpdatedAt userInfo,
      AuthorizationRequestContext requestContext) {
    requestContext.loadRole(
        () -> {
          // Read the generation before any role is loaded, so a clear that races with this load is
          // newer than the recorded generation and is caught by the first check that follows.
          long rolePolicyGeneration = rolePolicyGenerationCounter.get();

          // Step 1a: version-validated user-direct roles via cache.
          List<Long> userDirectRoleIds = loadUserRoles(metalake, username, userId, userInfo);

          // Step 1b: version-validated group-inherited roles via cache. Group membership comes
          // from the IdP-pushed UserPrincipal; for each group we load its roles via the same
          // version-validated path as users (group_meta.updated_at as the staleness sentinel).
          List<Long> groupInheritedRoleIds = new ArrayList<>();
          for (String groupname : currentPrincipalGroupNames()) {
            groupInheritedRoleIds.addAll(loadGroupRoles(metalake, groupname, requestContext));
          }

          // Deduplicate the request's role union without publishing user membership to shared
          // enforcers. Other requests may carry a different group set for the same stored user.
          Set<Long> roleUnion = new LinkedHashSet<>(userDirectRoleIds);
          roleUnion.addAll(groupInheritedRoleIds);
          List<Long> allRoleIds = new ArrayList<>(roleUnion);
          if (!allRoleIds.isEmpty()) {
            requestContext.setUnreadableRoleIds(
                versionCheckAndLoadRoles(metalake, allRoleIds, requestContext));
          }
          requestContext.setBoundRoleIds(allRoleIds);
          requestContext.setRolePolicyGeneration(rolePolicyGeneration);
        });
  }

  private List<Long> loadUserRoles(
      String metalake, String username, long userId, UserUpdatedAt userInfo) {
    String userCacheKey = JcasbinAuthorizationCacheKeys.userRoleKey(metalake, username);
    Optional<CachedUserRoleRels> cachedOpt = userRoleCache.getIfPresent(userCacheKey);

    if (cachedOpt.isPresent()
        && cachedOpt.get().getUserId() == userId
        && cachedOpt.get().getUpdatedAt() >= userInfo.getUpdatedAt()) {
      // Cache is still valid. The user id check prevents reusing roles after deleting and
      // recreating the same username with a new entity id.
      CachedUserRoleRels cached = cachedOpt.get();
      return cached.getRoleIds();
    }

    // Cache miss or stale — reload from DB
    List<RolePO> rolePOs =
        SessionUtils.getWithoutCommit(RoleMetaMapper.class, m -> m.listRolesByUserId(userId));
    List<Long> roleIds = rolePOs.stream().map(RolePO::getRoleId).collect(Collectors.toList());

    userRoleCache.put(
        userCacheKey, new CachedUserRoleRels(userId, userInfo.getUpdatedAt(), roleIds));
    return roleIds;
  }

  /**
   * Per-request {@link GroupUpdatedAt} lookup, mirroring {@link #loadUserInfo}. The {@code
   * group_meta} probe runs at most once per (metalake, groupname) within a single request.
   */
  private Optional<GroupUpdatedAt> loadGroupInfo(
      String metalake, String groupname, AuthorizationRequestContext requestContext) {
    String cacheKey = JcasbinAuthorizationCacheKeys.groupRoleKey(metalake, groupname);
    return requestContext.computeGroupInfoIfAbsent(
        cacheKey,
        k ->
            Optional.ofNullable(
                SessionUtils.getWithoutCommit(
                    GroupMetaMapper.class, m -> m.getGroupUpdatedAt(metalake, groupname))));
  }

  /**
   * Version-validated group-role load, mirroring {@link #loadUserRoles}. A cached snapshot is valid
   * only when it belongs to the current group id and is at least as fresh as {@code
   * group_meta.updated_at}; the group id check prevents reusing stale roles after a
   * delete-and-create of the same group name. The resulting role IDs are added only to the
   * request's role union. Groups missing from the DB return an empty list.
   */
  private List<Long> loadGroupRoles(
      String metalake, String groupname, AuthorizationRequestContext requestContext) {
    Optional<GroupUpdatedAt> groupInfoOpt = loadGroupInfo(metalake, groupname, requestContext);
    if (!groupInfoOpt.isPresent()) {
      return new ArrayList<>();
    }
    GroupUpdatedAt groupInfo = groupInfoOpt.get();
    long groupId = groupInfo.getGroupId();
    String groupCacheKey = JcasbinAuthorizationCacheKeys.groupRoleKey(metalake, groupname);
    Optional<CachedGroupRoleRels> cachedOpt = groupRoleCache.getIfPresent(groupCacheKey);

    if (cachedOpt.isPresent()) {
      CachedGroupRoleRels cached = cachedOpt.get();
      if (cached.getGroupId() == groupId && cached.getUpdatedAt() >= groupInfo.getUpdatedAt()) {
        return cached.getRoleIds();
      }
    }

    List<RolePO> rolePOs =
        SessionUtils.getWithoutCommit(RoleMetaMapper.class, m -> m.listRolesByGroupId(groupId));
    List<Long> roleIds = rolePOs.stream().map(RolePO::getRoleId).collect(Collectors.toList());

    groupRoleCache.put(
        groupCacheKey, new CachedGroupRoleRels(groupId, groupInfo.getUpdatedAt(), roleIds));
    return roleIds;
  }

  /**
   * Returns the current principal's group names as carried by the IdP-pushed {@link UserPrincipal}.
   * Returns an empty list when the principal is not a {@link UserPrincipal} (e.g. service tokens)
   * or has no groups.
   */
  private List<String> currentPrincipalGroupNames() {
    return principalGroupNames(PrincipalUtils.getCurrentPrincipal());
  }

  private List<String> principalGroupNames(Principal principal) {
    if (!(principal instanceof UserPrincipal)) {
      return new ArrayList<>();
    }
    List<UserGroup> groups = ((UserPrincipal) principal).getGroups();
    if (groups.isEmpty()) {
      return new ArrayList<>();
    }
    return groups.stream().map(UserGroup::getGroupName).collect(Collectors.toList());
  }

  /**
   * Reloads every role in {@code roleIds} whose loaded version is missing or older than the DB.
   *
   * @return ids of stale roles whose policies could not be read, were superseded by a newer
   *     observed version without a complete replacement, or were recreated under the same name
   *     after the version probe. A role that no longer exists is not included: having no policies
   *     is correct for it.
   */
  private Set<Long> versionCheckAndLoadRoles(
      String metalake, List<Long> roleIds, AuthorizationRequestContext requestContext) {
    List<Long> uniqueRoleIds = roleIds.stream().distinct().collect(Collectors.toList());

    Map<Long, RoleUpdatedAt> prefetched = requestContext.getPrefetchedRoleVersions();
    List<RoleUpdatedAt> roleVersions = new ArrayList<>(uniqueRoleIds.size());
    List<Long> missingRoleIds = new ArrayList<>();
    for (Long rid : uniqueRoleIds) {
      RoleUpdatedAt rv = prefetched == null ? null : prefetched.get(rid);
      if (rv != null) {
        roleVersions.add(rv);
      } else {
        missingRoleIds.add(rid);
      }
    }
    if (!missingRoleIds.isEmpty()) {
      roleVersions.addAll(
          SessionUtils.getWithoutCommit(
              RoleMetaMapper.class, m -> m.batchGetRoleUpdatedAt(missingRoleIds)));
    }

    // Any roleId asked about but not returned has been deleted in the DB; clear its policies so
    // a request-local reference to the deleted role cannot keep granting privileges.
    Set<Long> existingRoleIds = new HashSet<>(roleVersions.size());
    for (RoleUpdatedAt rv : roleVersions) {
      existingRoleIds.add(rv.getRoleId());
    }
    for (Long roleId : uniqueRoleIds) {
      if (!existingRoleIds.contains(roleId)) {
        invalidateRolePolicies(roleId);
      }
    }

    List<RoleUpdatedAt> staleRoleVersions = new ArrayList<>();
    for (RoleUpdatedAt rv : roleVersions) {
      if (needsRolePolicyLoad(rv)) {
        staleRoleVersions.add(rv);
      }
    }

    if (staleRoleVersions.isEmpty()) {
      return Collections.emptySet();
    }

    List<Long> leasedRoles = new ArrayList<>();
    try {
      return coalesceRolePolicyLoads(metalake, staleRoleVersions, requestContext, leasedRoles);
    } finally {
      releaseRolePolicyLoadStates(leasedRoles);
    }
  }

  private Set<Long> coalesceRolePolicyLoads(
      String metalake,
      List<RoleUpdatedAt> staleRoleVersions,
      AuthorizationRequestContext requestContext,
      List<Long> leasedRoles) {
    Map<RolePolicyLoadKey, CompletableFuture<Boolean>> requestLoads = new LinkedHashMap<>();
    List<RolePolicyLoadKey> ownedLoads = new ArrayList<>();
    try {
      for (RolePolicyLoadKey key : retainRolePolicyLoadStates(staleRoleVersions, leasedRoles)) {
        CompletableFuture<Boolean> result = new CompletableFuture<>();
        CompletableFuture<Boolean> existing = rolePolicyLoads.putIfAbsent(key, result);
        requestLoads.put(key, existing == null ? result : existing);
        if (existing == null) {
          ownedLoads.add(key);
        }
      }

      // Claim every role before doing I/O, and finish every load we own before waiting for another
      // request. Waiting first could deadlock requests owning opposite halves of a role batch.
      List<RolePolicyLoadKey> pendingLoads = new ArrayList<>();
      // Recheck after claiming: a request can observe a stale marker, be delayed, and become the
      // owner after the previous owner has already completed and removed its flight.
      for (RolePolicyLoadKey key : ownedLoads) {
        if (needsRolePolicyLoad(key.roleVersion)) {
          pendingLoads.add(key);
        } else {
          requestLoads.get(key).complete(true);
        }
      }
      loadRolePolicies(metalake, pendingLoads, requestContext, requestLoads);
    } catch (RuntimeException | Error e) {
      for (RolePolicyLoadKey key : ownedLoads) {
        requestLoads.get(key).completeExceptionally(e);
      }
      throw e;
    } finally {
      for (RolePolicyLoadKey key : ownedLoads) {
        rolePolicyLoads.remove(key, requestLoads.get(key));
      }
    }

    Set<Long> unreadableRoleIds = new HashSet<>();
    for (Map.Entry<RolePolicyLoadKey, CompletableFuture<Boolean>> load : requestLoads.entrySet()) {
      if (!awaitRolePolicyLoad(load.getKey(), load.getValue())) {
        unreadableRoleIds.add(load.getKey().roleVersion.getRoleId());
      }
    }
    return unreadableRoleIds;
  }

  /**
   * Captures the clear generation of every stale role and retains its version floor, all in one
   * critical section. The write lock is shared with every enforce() call, so it is taken once per
   * request rather than once per role. Pruning removes map entries before publishing its watermark
   * under the same lock, so a captured generation never observes the gap between the two.
   */
  private List<RolePolicyLoadKey> retainRolePolicyLoadStates(
      List<RoleUpdatedAt> staleRoleVersions, List<Long> leasedRoles) {
    List<RolePolicyLoadKey> keys = new ArrayList<>(staleRoleVersions.size());
    rolePolicyLock.writeLock().lock();
    try {
      for (RoleUpdatedAt rv : staleRoleVersions) {
        long roleId = rv.getRoleId();
        RolePolicyLoadKey key = new RolePolicyLoadKey(rv, roleClearGenerationWithoutLock(roleId));
        RolePolicyLoadState state = rolePolicyLoadStates.get(roleId);
        if (state == null) {
          rolePolicyLoadStates.put(roleId, new RolePolicyLoadState(rv.getUpdatedAt()));
        } else {
          state.highestVersion = Math.max(state.highestVersion, rv.getUpdatedAt());
          state.references++;
        }
        leasedRoles.add(roleId);
        keys.add(key);
      }
    } finally {
      rolePolicyLock.writeLock().unlock();
    }
    return keys;
  }

  private void releaseRolePolicyLoadStates(List<Long> leasedRoles) {
    rolePolicyLock.writeLock().lock();
    try {
      for (Long roleId : leasedRoles) {
        RolePolicyLoadState state = rolePolicyLoadStates.get(roleId);
        if (--state.references == 0) {
          rolePolicyLoadStates.remove(roleId);
        }
      }
    } finally {
      rolePolicyLock.writeLock().unlock();
    }
  }

  private boolean needsRolePolicyLoad(RoleUpdatedAt roleVersion) {
    Optional<Long> cachedUpdatedAt = loadedRoles.getIfPresent(roleVersion.getRoleId());
    if (cachedUpdatedAt.isPresent() && cachedUpdatedAt.get() >= roleVersion.getUpdatedAt()) {
      return false;
    }
    // Partially loaded policies stay usable during their existing retry backoff, even though
    // they deliberately have no loadedRoles marker.
    return cachedUpdatedAt.isPresent()
        || !partialRoleLoadBackoff.getIfPresent(roleVersion.getRoleId()).isPresent();
  }

  private boolean awaitRolePolicyLoad(RolePolicyLoadKey key, CompletableFuture<Boolean> result) {
    try {
      // There is no separate waiter timeout. This wait depends on the owner's completion,
      // including its DB pool maxWaitMillis and query execution time (and query timeouts, if set).
      // One stuck owner can delay every request waiting on its roles.
      return result.get();
    } catch (InterruptedException e) {
      // Interrupting a waiter must not cancel the load other requests still depend on.
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "Interrupted while waiting for role policy load " + key.roleVersion.getRoleId(), e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new IllegalStateException("Failed to load role policies", cause);
    }
  }

  private void loadRolePolicies(
      String metalake,
      List<RolePolicyLoadKey> pendingLoads,
      AuthorizationRequestContext requestContext,
      Map<RolePolicyLoadKey, CompletableFuture<Boolean>> requestLoads) {
    if (pendingLoads.isEmpty()) {
      return;
    }
    EntityStore entityStore = GravitinoEnv.getInstance().entityStore();
    List<NameIdentifier> roleIdents =
        pendingLoads.stream()
            .map(key -> NameIdentifierUtil.ofRole(metalake, key.roleVersion.getRoleName()))
            .collect(Collectors.toList());
    List<RoleEntity> roleEntities;
    try {
      roleEntities = entityStore.batchGet(roleIdents, Entity.EntityType.ROLE, RoleEntity.class);
    } catch (Exception e) {
      LOG.warn("Failed to batch load stale role policies for roles {}", roleIdents, e);
      roleEntities = Collections.emptyList();
    }
    Map<Long, RoleEntity> roleEntitiesById = new HashMap<>();
    if (roleEntities != null) {
      for (RoleEntity roleEntity : roleEntities) {
        if (roleEntity != null) {
          roleEntitiesById.put(roleEntity.id(), roleEntity);
        }
      }
    }

    for (RolePolicyLoadKey key : pendingLoads) {
      CompletableFuture<Boolean> result = requestLoads.get(key);
      try {
        result.complete(
            loadRolePolicy(
                entityStore,
                metalake,
                key,
                roleEntitiesById.get(key.roleVersion.getRoleId()),
                requestContext));
      } catch (RuntimeException | Error e) {
        // A failed role must not fail another role's waiters, including roles still to be loaded.
        // Settle each owned flight before the caller awaits results and propagates its failure.
        result.completeExceptionally(e);
      }
    }
  }

  private boolean loadRolePolicy(
      EntityStore entityStore,
      String metalake,
      RolePolicyLoadKey key,
      @Nullable RoleEntity roleEntity,
      AuthorizationRequestContext requestContext) {
    RoleUpdatedAt rv = key.roleVersion;
    long roleId = rv.getRoleId();
    // Stores may not support batchGet for ROLE, or may return only part of a batch. Every owned
    // role needs a concrete outcome so all its waiters receive the same read failure, if any.
    if (roleEntity == null) {
      try {
        roleEntity =
            entityStore.get(
                NameIdentifierUtil.ofRole(metalake, rv.getRoleName()),
                Entity.EntityType.ROLE,
                RoleEntity.class);
      } catch (NoSuchEntityException e) {
        LOG.debug("Role {} was dropped before its policies could be loaded", roleId, e);
        invalidateRolePolicies(roleId);
        return true;
      } catch (Exception e) {
        LOG.warn("Failed to load role policies for roleId {}", roleId, e);
        return false;
      }
    }
    if (roleEntity == null) {
      return false;
    }
    if (roleEntity.id() != roleId) {
      LOG.warn(
          "Role {} ({}) was read with id {}: it was dropped and recreated after its version was"
              + " probed, so its policies are not loaded and requests on it fail closed",
          roleId,
          rv.getRoleName(),
          roleEntity.id());
      return false;
    }

    // Resolve every securable object to a metadata id before touching the enforcers, so the
    // critical section below stays free of DB round-trips.
    // Shared loads reuse the owner's request context, including catalog normalization failures
    // remembered earlier in that request. A transient failure can therefore publish a partial load
    // for all waiters; unresolved DENY objects install catalog-level deny guards. Other requests
    // reuse that fail-closed state until PARTIAL_ROLE_LOAD_RETRY_MS expires (unless invalidated).
    // Keeping this context also preserves request-local lookup deduplication.
    Optional<ResolvedRolePolicies> resolution = resolveRolePolicies(roleEntity, requestContext);
    if (!resolution.isPresent()) {
      return false;
    }
    ResolvedRolePolicies resolved = resolution.get();

    RolePolicyPublication publication = replaceUnclearedRolePolicies(key, resolved);
    if (publication != RolePolicyPublication.APPLIED) {
      // A skipped publication can follow an invalidation. Keep the caller's pre-load request
      // generation so the bounded evaluation loop revalidates and reloads cleared policies.
      return publication != RolePolicyPublication.UNREADABLE;
    }

    if (!resolved.isComplete()) {
      LOG.warn(
          "Loaded role {} ({}) with {} of {} securable objects; unresolved objects: {}. "
              + "The role is not marked as loaded and will be retried in at most {} ms.",
          roleId,
          rv.getRoleName(),
          roleEntity.securableObjects().size() - resolved.getUnresolvedObjects().size(),
          roleEntity.securableObjects().size(),
          resolved.getUnresolvedObjects(),
          PARTIAL_ROLE_LOAD_RETRY_MS);
    }
    return true;
  }

  private long roleClearGenerationWithoutLock(long roleId) {
    return Math.max(roleClearGenerations.getOrDefault(roleId, 0L), prunedRoleClearGeneration);
  }

  private RolePolicyPublication replaceUnclearedRolePolicies(
      RolePolicyLoadKey key, ResolvedRolePolicies resolved) {
    rolePolicyLock.writeLock().lock();
    try {
      long roleId = key.roleVersion.getRoleId();
      if (roleClearGenerationWithoutLock(roleId) != key.clearGeneration) {
        return RolePolicyPublication.SKIPPED;
      }
      RolePolicyLoadState state = rolePolicyLoadStates.get(roleId);
      if (state.highestVersion > key.roleVersion.getUpdatedAt()) {
        Optional<Long> loadedVersion = loadedRoles.getIfPresent(roleId);
        if (!loadedVersion.isPresent() || loadedVersion.get() < state.highestVersion) {
          // A newer partial load (or failed read) may have no loaded marker. Do not overwrite it
          // with an old snapshot. Unlike an epoch change, this has no generation repair signal,
          // so explicitly fail this load and every waiter closed.
          LOG.warn(
              "Discarded the policies of role {} loaded at version {}, as version {} was observed"
                  + " concurrently without a complete load; failing closed",
              roleId,
              key.roleVersion.getUpdatedAt(),
              state.highestVersion);
          return RolePolicyPublication.UNREADABLE;
        }
        // A complete newer version already satisfies the request. Do not delegate an obsolete
        // candidate to replacement: expiry between two marker probes could otherwise admit it.
        return RolePolicyPublication.SKIPPED;
      }
      return replaceRolePolicies(
              key.roleVersion.getRoleId(), key.roleVersion.getUpdatedAt(), resolved)
          ? RolePolicyPublication.APPLIED
          : RolePolicyPublication.SKIPPED;
    } finally {
      rolePolicyLock.writeLock().unlock();
    }
  }

  private enum RolePolicyPublication {
    APPLIED,
    SKIPPED,
    UNREADABLE
  }

  private static final class RolePolicyLoadState {
    private long highestVersion;
    private int references = 1;

    private RolePolicyLoadState(long highestVersion) {
      this.highestVersion = highestVersion;
    }
  }

  private static final class RolePolicyLoadKey {
    private final RoleUpdatedAt roleVersion;
    private final long clearGeneration;

    private RolePolicyLoadKey(RoleUpdatedAt roleVersion, long clearGeneration) {
      // RoleUpdatedAt is a mutable mapper DTO; keep the map key stable even if its caller reuses
      // it.
      this.roleVersion =
          new RoleUpdatedAt(
              roleVersion.getRoleId(), roleVersion.getRoleName(), roleVersion.getUpdatedAt());
      this.clearGeneration = clearGeneration;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof RolePolicyLoadKey)) {
        return false;
      }
      RolePolicyLoadKey that = (RolePolicyLoadKey) other;
      return roleVersion.getRoleId() == that.roleVersion.getRoleId()
          && roleVersion.getUpdatedAt() == that.roleVersion.getUpdatedAt()
          && clearGeneration == that.clearGeneration;
    }

    @Override
    public int hashCode() {
      return Objects.hash(roleVersion.getRoleId(), roleVersion.getUpdatedAt(), clearGeneration);
    }
  }

  /**
   * Replaces a role's policies if no concurrent loader has already installed the same or a newer
   * role version.
   *
   * <p>Resolution happens outside {@link #rolePolicyLock}, so two requests can reach this method
   * with different results for the same role version. The version check must therefore be repeated
   * under the mutation lock. Otherwise, a late partial result can clear a complete result and leave
   * the complete loader's marker behind.
   *
   * @return {@code true} if {@code resolved} was applied, or {@code false} if a same-or-newer
   *     complete load was already present
   */
  private boolean replaceRolePolicies(
      long roleId, long dbUpdatedAt, ResolvedRolePolicies resolved) {
    rolePolicyLock.writeLock().lock();
    try {
      Optional<Long> latestLoadedAt = loadedRoles.getIfPresent(roleId);
      if (latestLoadedAt.isPresent() && latestLoadedAt.get() >= dbUpdatedAt) {
        partialRoleLoadBackoff.invalidate(roleId);
        return false;
      }

      // Refresh permission policies. If a marker exists, its synchronous removal callback clears
      // the old policies. With no marker, rows can still remain from a previous partial load and
      // must be cleared explicitly.
      roleBeingReplaced = roleId;
      try {
        loadedRoles.invalidate(roleId);
      } finally {
        roleBeingReplaced = null;
      }
      if (!latestLoadedAt.isPresent()) {
        clearRolePoliciesWithoutLock(roleId);
      }
      applyRolePolicies(resolved);

      // Only record the role as loaded when the enforcer actually received everything the role
      // grants. Marking a partially loaded role as loaded would pin it forever: role_meta's
      // updated_at does not change, so the version check above would skip the reload on every later
      // request and the missing privileges would never come back.
      if (resolved.isComplete()) {
        loadedRoles.put(roleId, dbUpdatedAt);
        partialRoleLoadBackoff.invalidate(roleId);
        // The installed rows are now the role's complete policy set, so the deny enforcer proves
        // the absence of a DENY on these privileges again. Defensive: a previous partial load
        // leaves no loadedRoles marker, so clearRolePoliciesWithoutLock above has normally removed
        // the entry already.
        incompleteRolePolicyIds.remove(String.valueOf(roleId));
      } else {
        partialRoleLoadBackoff.put(roleId, Boolean.TRUE);
        // The rows applied above omit every securable object that did not resolve; remember that
        // this role may be hiding a DENY so hasDenyPolicy cannot clear the list short-circuit.
        incompleteRolePolicyIds.add(String.valueOf(roleId));
      }
      return true;
    } finally {
      rolePolicyLock.writeLock().unlock();
    }
  }

  /** Clears a role's policies and removes its loaded marker as one serialized operation. */
  private void invalidateRolePolicies(long roleId) {
    invalidateRolePolicies(roleId, false);
  }

  private void invalidateRolePolicies(long roleId, boolean recordEmptyRoleChange) {
    rolePolicyLock.writeLock().lock();
    try {
      Long previousClearGeneration = roleClearGenerations.get(roleId);
      // An explicit invalidation is stronger than the retry throttle. Clear it under the same lock
      // before removing the loaded marker so the removal callback cannot mistake the old partial
      // state for a newer load and skip policy cleanup.
      partialRoleLoadBackoff.invalidate(roleId);
      boolean markerPresent = loadedRoles.getIfPresent(roleId).isPresent();
      loadedRoles.invalidate(roleId);
      if (!markerPresent) {
        // An incomplete load has policies but deliberately has no loadedRoles marker.
        clearRolePoliciesAndRecordGeneration(roleId);
      }
      // A privilege change can grant a previously empty role its first deny policy. Such a role
      // has no p-row to remove, but in-flight requests must still reload before their next check.
      if (recordEmptyRoleChange
          && Objects.equals(previousClearGeneration, roleClearGenerations.get(roleId))) {
        recordRoleClearGeneration(roleId);
      }
    } finally {
      rolePolicyLock.writeLock().unlock();
    }
  }

  /**
   * Handles a loaded-role cache removal after acquiring the policy mutation lock.
   *
   * <p>Caffeine removes the old marker before invoking its listener. While the listener waits for
   * this lock, a concurrent loader may install a new policy state: either a complete load with a
   * new loaded marker or a partial load with a retry-backoff marker. In either case this is a stale
   * removal event and must not clear the newly installed policies.
   */
  private void clearRolePoliciesOnCacheRemoval(long roleId) {
    rolePolicyLock.writeLock().lock();
    try {
      if (loadedRoles.getIfPresent(roleId).isPresent()
          || partialRoleLoadBackoff.getIfPresent(roleId).isPresent()) {
        LOG.debug(
            "Skip clearing policies for role {} because it was reloaded after cache removal",
            roleId);
        return;
      }
      if (Objects.equals(roleBeingReplaced, roleId)) {
        clearRolePoliciesWithoutLock(roleId);
      } else {
        clearRolePoliciesAndRecordGeneration(roleId);
      }
    } finally {
      rolePolicyLock.writeLock().unlock();
    }
  }

  private boolean clearRolePoliciesWithoutLock(long roleId) {
    String roleIdStr = String.valueOf(roleId);
    boolean allowRemoved = allowEnforcer.removeFilteredPolicy(0, roleIdStr);
    boolean denyRemoved = denyEnforcer.removeFilteredPolicy(0, roleIdStr);
    // The marker describes these rows, so it must go with them. Leaving it behind would keep the
    // list short-circuit disabled for every request holding this role even though nothing is
    // missing.
    incompleteRolePolicyIds.remove(roleIdStr);
    return allowRemoved || denyRemoved;
  }

  /**
   * Clears a role's policies that are not replaced in the same critical section, and records the
   * clear so that in-flight requests bound to the role reload it before their next check. Only a
   * clear that removed policies is recorded: clearing an already empty role changes nothing a
   * request could have observed, and recording it would make a deleted role look unstable forever.
   * Must be called under the write lock of {@link #rolePolicyLock}.
   */
  private void clearRolePoliciesAndRecordGeneration(long roleId) {
    if (clearRolePoliciesWithoutLock(roleId)) {
      recordRoleClearGeneration(roleId);
    }
  }

  /**
   * Records a new clear generation for a role, pruning the older half of the generations when the
   * map outgrows {@link #maxRoleClearGenerations}. Must be called under the write lock of {@link
   * #rolePolicyLock}, so that readers see the pruned entries and the raised {@link
   * #prunedRoleClearGeneration} together.
   */
  private void recordRoleClearGeneration(long roleId) {
    roleClearGenerations.put(roleId, rolePolicyGenerationCounter.incrementAndGet());
    if (roleClearGenerations.size() <= maxRoleClearGenerations) {
      return;
    }
    long[] generations =
        roleClearGenerations.values().stream().mapToLong(Long::longValue).sorted().toArray();
    long cutoff = generations[generations.length / 2];
    roleClearGenerations.values().removeIf(generation -> generation <= cutoff);
    prunedRoleClearGeneration = cutoff;
  }

  /**
   * Evaluates one authorization check after repairing role policies cleared since this request
   * loaded its roles.
   *
   * <p>A request loads its roles once, but each check releases {@link #rolePolicyLock} before the
   * next one starts. In between, a {@link #loadedRoles} TTL or size eviction, or a privilege change
   * on one of the roles, may clear policies while the request still holds the role id. A later
   * check would then evaluate without the role: it can deny what the role allows, or allow what the
   * role denies. So before each evaluation this method checks, under the read lock, whether a bound
   * role was cleared after the request's recorded generation. If so, it reloads the cleared roles
   * outside the lock, the same way a request's role load does, and checks again.
   *
   * <p>Earlier decisions keep their existing request-scoped results. Each new policy evaluation
   * runs inside one read-locked section without holding the lock across metadata or DB lookups.
   * Partial role-policy resolution keeps its existing per-object behavior; the deny-existence scan
   * only learns that such a role may hold a missing DENY through {@link #incompleteRolePolicyIds}
   * (see {@link #hasDenyPolicy}).
   *
   * @return the evaluation result, or empty when the request's roles kept being cleared or could
   *     not be reloaded; the caller must then fail closed
   */
  private Optional<Boolean> evaluateWithLoadedRolePolicies(
      String metalake, AuthorizationRequestContext requestContext, BooleanSupplier evaluation) {
    if (!requestContext.getUnreadableRoleIds().isEmpty()) {
      LOG.warn(
          "Roles {} could not be read, were superseded by a newer version, or were recreated"
              + " during the initial role load; failing closed",
          requestContext.getUnreadableRoleIds());
      return Optional.empty();
    }
    Map<Long, Integer> reloadsByRole = null;
    boolean historyPruned = false;
    for (int rounds = 0; ; rounds++) {
      List<Long> clearedRoles;
      rolePolicyLock.readLock().lock();
      try {
        if (requestContext.getRolePolicyGeneration() < prunedRoleClearGeneration) {
          // Missing history means any bound role could have been cleared.
          historyPruned = true;
          clearedRoles = requestContext.getBoundRoleIds();
        } else {
          clearedRoles = clearedBoundRoles(requestContext);
        }
        if (clearedRoles.isEmpty()) {
          return Optional.of(evaluation.getAsBoolean());
        }
      } finally {
        rolePolicyLock.readLock().unlock();
      }

      // Check after evaluation of stable policies so the last allowed round can succeed.
      if (rounds == MAX_TOTAL_ROLE_POLICY_RELOAD_ROUNDS) {
        LOG.warn(
            "Role policies did not stabilize after {} reload rounds in one authorization check "
                + "(bound roles: {}, used pruned clear history fallback: {}), failing closed",
            rounds,
            requestContext.getBoundRoleIds().size(),
            historyPruned);
        return Optional.empty();
      }

      // Different roles may expire in successive passes. Only count retries for roles
      // cleared since the previous pass, and allocate counters only on the reload path.
      if (reloadsByRole == null) {
        reloadsByRole = new HashMap<>();
      }
      for (Long roleId : clearedRoles) {
        if (reloadsByRole.merge(roleId, 1, Integer::sum) > MAX_ROLE_POLICY_RELOADS) {
          LOG.warn(
              "Role {} exhausted its {} policy reloads in one authorization check "
                  + "(bound roles: {}, used pruned clear history fallback: {}), failing closed",
              roleId,
              MAX_ROLE_POLICY_RELOADS,
              requestContext.getBoundRoleIds().size(),
              historyPruned);
          return Optional.empty();
        }
      }

      long rolePolicyGeneration = rolePolicyGenerationCounter.get();
      Set<Long> unreadableRoleIds;
      try {
        unreadableRoleIds =
            versionCheckAndLoadRoles(metalake, requestContext.getBoundRoleIds(), requestContext);
      } catch (RuntimeException e) {
        LOG.warn(
            "Failed to reload cleared role policies for roles {}; failing closed",
            requestContext.getBoundRoleIds(),
            e);
        return Optional.empty();
      }
      // A role whose entity could not be read, was superseded or was recreated under the same name
      // has lost its policies without a replacement. Its
      // missing rows prove neither the absence of a deny nor of an allow, so the check cannot be
      // evaluated. Partially loaded and dropped roles are evaluated as usual: their policy state is
      // the same one any request would see.
      if (!unreadableRoleIds.isEmpty()) {
        LOG.warn(
            "Roles {} could not be read, were superseded by a newer version, or were recreated"
                + " while reloading their cleared policies; failing closed",
            unreadableRoleIds);
        return Optional.empty();
      }
      requestContext.setRolePolicyGeneration(rolePolicyGeneration);
    }
  }

  /**
   * Returns the roles cleared after this request's recorded generation. Must be called under {@link
   * #rolePolicyLock}. This inspects generations only; probing the role cache under the read lock
   * could run an expiration callback that needs the write lock.
   */
  private List<Long> clearedBoundRoles(AuthorizationRequestContext requestContext) {
    long rolePolicyGeneration = requestContext.getRolePolicyGeneration();
    List<Long> boundRoleIds = requestContext.getBoundRoleIds();
    List<Long> clearedRoles = Collections.emptyList();
    for (Long roleId : boundRoleIds) {
      Long clearedAt = roleClearGenerations.get(roleId);
      if (clearedAt != null && clearedAt > rolePolicyGeneration) {
        if (clearedRoles.isEmpty()) {
          clearedRoles = new ArrayList<>();
        }
        clearedRoles.add(roleId);
      }
    }
    return clearedRoles;
  }

  // ---------------------------------------------------------------------------
  //  Policy loading from role entity
  // ---------------------------------------------------------------------------

  /**
   * Resolves a role's securable objects into concrete jcasbin {@code p} rows without touching the
   * enforcers. Every metadata-id lookup — the only part of policy loading that can hit the DB —
   * happens here, so the caller can apply the result while holding {@link #rolePolicyLock}.
   *
   * <p>A securable object that cannot be resolved to a metadata id is reported in {@link
   * ResolvedRolePolicies#getUnresolvedObjects()} rather than silently dropped. That normally means
   * the object has been dropped while the role still references it. Transient normalization
   * failures also leave the role incomplete, but require a conservative catalog-scoped guard for
   * DENY privileges. If that guard cannot be installed, returns empty so the caller marks the role
   * unreadable without publishing any of its policies. The caller records a loaded marker only when
   * all objects were resolved.
   */
  private Optional<ResolvedRolePolicies> resolveRolePolicies(
      RoleEntity roleEntity, AuthorizationRequestContext requestContext) {
    String metalake = NameIdentifierUtil.getMetalake(roleEntity.nameIdentifier());
    String roleIdStr = String.valueOf(roleEntity.id());
    List<SecurableObject> securableObjects = roleEntity.securableObjects();

    List<String[]> allowRows = new ArrayList<>();
    List<String[]> denyRows = new ArrayList<>();
    List<String> unresolvedObjects = new ArrayList<>();

    for (SecurableObject securableObject : securableObjects) {
      JcasbinAuthorizationLookups.MetadataIdResolution resolution =
          lookups.resolveMetadataIdResult(securableObject, metalake, requestContext);
      Optional<Long> metadataId = resolution.metadataId();
      if (!metadataId.isPresent()) {
        unresolvedObjects.add(securableObject.type().name() + ":" + securableObject.fullName());
        if (resolution.normalizationFailed()
            && !addUnresolvedDenyPolicies(
                securableObject, metalake, roleIdStr, requestContext, allowRows, denyRows)) {
          return Optional.empty();
        }
        continue;
      }
      addPolicyRows(
          roleIdStr,
          securableObject.type(),
          metadataId.get(),
          securableObject.privileges(),
          allowRows,
          denyRows);
    }
    return Optional.of(new ResolvedRolePolicies(allowRows, denyRows, unresolvedObjects));
  }

  private boolean addUnresolvedDenyPolicies(
      SecurableObject object,
      String metalake,
      String roleId,
      AuthorizationRequestContext requestContext,
      List<String[]> allowRows,
      List<String[]> denyRows) {
    List<Privilege> denies =
        object.privileges().stream()
            .filter(privilege -> privilege.condition() == Privilege.Condition.DENY)
            .collect(Collectors.toList());
    if (denies.isEmpty()) {
      return true;
    }
    // An unresolved child DENY must not disappear while an ancestor or another role grants
    // ALLOW. Conservatively deny the same privileges throughout its catalog until the existing
    // partial-role retry resolves the precise object again. Catalog IDs need no capability lookup,
    // and other catalogs remain usable. A missing entity alone does not broaden existing policies.
    MetadataObject catalog =
        NameIdentifierUtil.toMetadataObject(
            NameIdentifierUtil.getCatalogIdentifier(
                MetadataObjectUtil.toEntityIdent(metalake, object)),
            Entity.EntityType.CATALOG);
    Optional<Long> catalogId = lookups.resolveMetadataId(catalog, metalake, requestContext);
    if (!catalogId.isPresent()) {
      // Without a catalog ID even a catalog-scoped guard cannot be installed safely. A missing
      // catalog makes normalization report a missing object instead, so this is only reachable
      // when the catalog is dropped between the two lookups. Skipping the DENY could drop it for
      // a catalog recreated under the same name. Mark the role unreadable and publish none of
      // its policies; the next request retries.
      LOG.warn("Cannot resolve catalog for unresolved deny policy on {}", object.fullName());
      return false;
    }
    addPolicyRows(
        roleId, MetadataObject.Type.CATALOG, catalogId.get(), denies, allowRows, denyRows);
    return true;
  }

  private static void addPolicyRows(
      String roleId,
      MetadataObject.Type type,
      long metadataId,
      List<Privilege> privileges,
      List<String[]> allowRows,
      List<String[]> denyRows) {
    for (Privilege privilege : privileges) {
      String action =
          AuthorizationUtils.replaceLegacyPrivilegeName(privilege.name())
              .name()
              .toUpperCase(Locale.ROOT);
      if (privilege.condition() == Privilege.Condition.DENY) {
        denyRows.add(
            new String[] {
              roleId, type.name(), String.valueOf(metadataId), action, AuthConstants.ALLOW
            });
      }
      // Expand allowed definition grants before Casbin combines policies from all roles.
      // A deny on MANAGE must not discard the same grant's independent CREATE and VIEW allows.
      if ((type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.DOMAIN)
          && privilege.condition() == Privilege.Condition.ALLOW) {
        if (privilege.name() == Privilege.Name.MANAGE_DEFINITIONS) {
          allowRows.add(
              new String[] {
                roleId,
                type.name(),
                String.valueOf(metadataId),
                Privilege.Name.CREATE_DEFINITION.name(),
                AuthConstants.ALLOW
              });
        }
        if (privilege.name() == Privilege.Name.MANAGE_DEFINITIONS
            || privilege.name() == Privilege.Name.CREATE_DEFINITION) {
          allowRows.add(
              new String[] {
                roleId,
                type.name(),
                String.valueOf(metadataId),
                Privilege.Name.VIEW_DEFINITION.name(),
                AuthConstants.ALLOW
              });
        }
      }
      allowRows.add(
          new String[] {
            roleId,
            type.name(),
            String.valueOf(metadataId),
            action,
            privilege.condition().name().toLowerCase(Locale.ROOT)
          });
    }
  }

  /**
   * Writes pre-resolved policy rows into both enforcers. Must be called under {@link
   * #rolePolicyLock}.
   */
  private void applyRolePolicies(ResolvedRolePolicies resolved) {
    for (String[] row : resolved.getDenyRows()) {
      denyEnforcer.addPolicy(row);
    }
    for (String[] row : resolved.getAllowRows()) {
      allowEnforcer.addPolicy(row);
    }
  }

  /**
   * Reports the enforcer state behind a denied allow-check, so that a denial caused by missing
   * policies can be told apart from a denial the caller genuinely earned.
   *
   * <p>Escalates to {@code WARN} when it finds a role that {@link #loadedRoles} claims is loaded
   * but that carries no {@code p} row in the allow enforcer. That combination is the signature of a
   * lost policy load: the version check consults {@code loadedRoles} alone, so it would keep
   * skipping the reload for as long as the entry lives.
   *
   * <p>Gated on {@code DEBUG} because it scans the enforcer's policy set per bound role and denials
   * are an ordinary outcome on the request path. Enable {@code DEBUG} for this class on the node
   * under investigation; the diagnosis itself is then reported at {@code WARN}.
   */
  private void diagnoseDenial(
      long userId,
      String metadataType,
      String metadataIdStr,
      String privilege,
      AuthorizationRequestContext requestContext) {
    if (!LOG.isDebugEnabled()) {
      return;
    }
    try {
      String userIdStr = String.valueOf(userId);
      Map<String, Integer> rolePolicyCounts = new HashMap<>();
      rolePolicyLock.readLock().lock();
      try {
        Set<String> boundRoles = roleSubjects(requestContext, false);
        if (boundRoles.isEmpty()) {
          LOG.debug(
              "Denied [{}, {}, {}, {}]: no role is bound to this request",
              userIdStr,
              metadataType,
              metadataIdStr,
              privilege);
          return;
        }

        for (String roleIdStr : boundRoles) {
          int policyCount =
              allowEnforcer
                  .getFilteredNamedPolicy("p", POLICY_SUBJECT_FIELD_INDEX, roleIdStr)
                  .size();
          rolePolicyCounts.put(roleIdStr, policyCount);
        }
      } finally {
        rolePolicyLock.readLock().unlock();
      }

      List<String> rolesWithoutPolicies = new ArrayList<>();
      List<String> roleStates = new ArrayList<>(rolePolicyCounts.size());
      for (Map.Entry<String, Integer> roleState : rolePolicyCounts.entrySet()) {
        String roleIdStr = roleState.getKey();
        int policyCount = roleState.getValue();
        Optional<Long> loadedAt = loadedRoles.getIfPresent(Long.parseLong(roleIdStr));
        roleStates.add(
            roleIdStr
                + "{loadedAt="
                + (loadedAt.isPresent() ? loadedAt.get() : "absent")
                + ", allowPolicies="
                + policyCount
                + "}");
        if (loadedAt.isPresent() && policyCount == 0) {
          rolesWithoutPolicies.add(roleIdStr);
        }
      }

      if (rolesWithoutPolicies.isEmpty()) {
        LOG.debug(
            "Denied [{}, {}, {}, {}]: role state {}",
            userIdStr,
            metadataType,
            metadataIdStr,
            privilege,
            roleStates);
      } else {
        LOG.warn(
            "Denied [{}, {}, {}, {}] while roles {} are recorded as loaded but hold no allow "
                + "policy. This node's enforcer lost their policies; the version check cannot "
                + "detect it. Full role state: {}",
            userIdStr,
            metadataType,
            metadataIdStr,
            privilege,
            rolesWithoutPolicies,
            roleStates);
      }
    } catch (Exception e) {
      // A diagnostic must never change the outcome of an authorization check.
      LOG.debug("Failed to diagnose denial for user {}", userId, e);
    }
  }

  /**
   * Checks current policy contents without the entity cache so new requests see policy changes.
   *
   * <p>The caller caches the result or failure only within its authorization request context.
   *
   * @param metalake the metalake to inspect
   * @return whether an enabled access-control policy exists
   * @throws UncheckedIOException if policies cannot be read
   */
  private boolean hasEnabledAccessPolicies(String metalake) {
    try {
      return GravitinoEnv.getInstance()
          .entityStore()
          .list(
              NamespaceUtil.ofPolicy(metalake), PolicyEntity.class, Entity.EntityType.POLICY, true)
          .stream()
          .anyMatch(
              policy ->
                  policy.enabled() && policy.policyType() == Policy.BuiltInType.ACCESS_CONTROL);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to check access policies in " + metalake, e);
    }
  }
}
