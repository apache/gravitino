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

package org.apache.gravitino.glossary;

import com.google.common.base.Preconditions;
import com.google.common.base.Predicates;
import com.google.common.collect.Lists;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongUnaryOperator;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityFieldLimits;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.CapabilityHelpers;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchDomainException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.exceptions.NoSuchUserException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.TermAlreadyExistsException;
import org.apache.gravitino.exceptions.TermVersionConflictException;
import org.apache.gravitino.glossary.TermPublication.State;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.meta.GlossaryTermEntity;
import org.apache.gravitino.meta.GlossaryTermNames;
import org.apache.gravitino.meta.NamespacedEntityId;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.relational.RelationalEntityStoreIdResolver;
import org.apache.gravitino.storage.relational.mapper.DomainRelMapper;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermBindingMapper;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermRevisionMapper;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermRevisionMapper.Head;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermRevisionMapper.Revision;
import org.apache.gravitino.storage.relational.mapper.SemanticModelMetricMapper;
import org.apache.gravitino.storage.relational.mapper.TableColumnMapper;
import org.apache.gravitino.storage.relational.mapper.UserMetaMapper;
import org.apache.gravitino.storage.relational.po.DomainPO;
import org.apache.gravitino.storage.relational.po.GlossaryTermBindingPO;
import org.apache.gravitino.storage.relational.po.GlossaryTermRelPO;
import org.apache.gravitino.storage.relational.po.SemanticModelMetricPO;
import org.apache.gravitino.storage.relational.po.UserPO;
import org.apache.gravitino.storage.relational.service.DomainRelService;
import org.apache.gravitino.storage.relational.service.GlossaryTermBindingService;
import org.apache.gravitino.storage.relational.service.GlossaryTermBindingService.TargetType;
import org.apache.gravitino.storage.relational.service.GlossaryTermDomainService;
import org.apache.gravitino.storage.relational.service.GlossaryTermMetaService;
import org.apache.gravitino.storage.relational.service.GlossaryTermMetaService.ScopedTerm;
import org.apache.gravitino.storage.relational.service.GlossaryTermRelService;
import org.apache.gravitino.storage.relational.service.GlossaryTermRelService.RelationType;
import org.apache.gravitino.storage.relational.service.GlossaryTermRevisions;
import org.apache.gravitino.storage.relational.service.GlossaryTermRevisions.Snapshot;
import org.apache.gravitino.storage.relational.service.LiveEndpointService;
import org.apache.gravitino.storage.relational.service.MetadataObjectService;
import org.apache.gravitino.storage.relational.service.MetalakeMetaService;
import org.apache.gravitino.storage.relational.service.OwnerMetaService;
import org.apache.gravitino.storage.relational.service.UserMetaService;
import org.apache.gravitino.storage.relational.service.ViewMetaService;
import org.apache.gravitino.storage.relational.session.SqlSessions;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;

/** Manages live glossary definitions. Callers supply the metalake scope for every operation. */
public final class GlossaryManager {
  private static final GlossaryTermDomainService DOMAINS = GlossaryTermDomainService.getInstance();
  private static final GlossaryTermBindingService BINDINGS =
      GlossaryTermBindingService.getInstance();
  private static final int TARGET_ID_BATCH_SIZE = 500;
  private static final Predicate<GlossaryTermEntity> ALL_TERMS = Predicates.alwaysTrue();
  static final int MAX_HIERARCHY_DEPTH = 20;
  private final GlossaryTermRelService edges = GlossaryTermRelService.getInstance();
  private final Predicate<GlossaryTermEntity> readable;
  private final int depthLimit;
  private final GlossaryTermMetaService terms = GlossaryTermMetaService.getInstance();
  private final IdGenerator ids;
  private final boolean authorizationEnabled;
  private final TermChangeHandler handler;
  private final TermPublicationPolicy policy;

  /** Creates a manager using the server-owned policy for all definition writes. */
  public GlossaryManager(
      IdGenerator ids, boolean authorizationEnabled, TermPublicationPolicy policy) {
    this(
        ids,
        authorizationEnabled,
        (before, after, persist) -> persist.run(),
        ALL_TERMS,
        MAX_HIERARCHY_DEPTH,
        policy);
  }

  /** Creates a manager that applies effective changes immediately. */
  public GlossaryManager(IdGenerator ids, boolean authorizationEnabled) {
    this(ids, authorizationEnabled, (before, after, persist) -> persist.run());
  }

  GlossaryManager(IdGenerator ids, boolean authorizationEnabled, TermChangeHandler handler) {
    this(ids, authorizationEnabled, handler, ALL_TERMS, MAX_HIERARCHY_DEPTH);
  }

  GlossaryManager(
      IdGenerator ids,
      boolean authorizationEnabled,
      TermChangeHandler handler,
      Predicate<GlossaryTermEntity> readable,
      int depthLimit) {
    this(ids, authorizationEnabled, handler, readable, depthLimit, lake -> false);
  }

  GlossaryManager(
      IdGenerator ids,
      boolean authorizationEnabled,
      TermChangeHandler handler,
      Predicate<GlossaryTermEntity> readable,
      int depthLimit,
      TermPublicationPolicy policy) {
    this.policy = Objects.requireNonNull(policy);
    this.readable = readable;
    this.depthLimit = depthLimit;
    this.ids = ids;
    this.authorizationEnabled = authorizationEnabled;
    this.handler = handler;
  }

  /**
   * Applies an additional visibility filter to every term this manager reads or writes, including
   * the original and proposed definitions, the private view of a candidate, and the terms a write
   * references. A term the filter rejects is reported as missing. Filters compose: a term must pass
   * every filter added to this manager.
   */
  public GlossaryManager withTermVisibility(Predicate<GlossaryTermEntity> visibility) {
    return new GlossaryManager(
        ids, authorizationEnabled, handler, readable.and(visibility), depthLimit, policy);
  }

  record SnapshotTerms(long metalakeId, GlossaryAccess access, List<GlossaryTermEntity> terms) {}

  boolean isTermVisible(
      GlossaryTermEntity term, GlossaryAccess access, @Nullable GlossaryTerm.Status status) {
    return (status == null || status == term.status())
        && access.canRead(term)
        && readable.test(term);
  }

  boolean hasTermVisibilityFilter() {
    return readable != ALL_TERMS;
  }

  GlossaryBindingAccess bindingAccess(String metalake, long lake) {
    return GlossaryBindingAccess.forBindingList(metalake, authorizationEnabled, lake);
  }

  GlossaryAccess accessForMetalake(String metalake) {
    return GlossaryAccess.forRequest(metalake, authorizationEnabled);
  }

  /** Selects the edge kind and direction for a glossary relationship lookup. */
  public enum Direction {
    /** Follow child-to-parent edges. */
    BROADER(RelationType.BROADER, false),
    /** Follow parent-to-child edges. */
    NARROWER(RelationType.BROADER, true),
    /** Return direct related terms without transitive expansion. */
    RELATED(RelationType.RELATED, false),
    /** Follow whole-to-part edges. */
    CONTAINS(RelationType.CONTAINS, false),
    /** Find the wholes containing this part. */
    CONTAINED_BY(RelationType.CONTAINS, true),
    /** Find the designated successor. */
    REPLACED_BY(RelationType.REPLACED_BY, false),
    /** Find the predecessors designating this successor. */
    REPLACES(RelationType.REPLACED_BY, true);
    private final RelationType type;
    private final boolean reverse;

    Direction(RelationType type, boolean reverse) {
      this.type = type;
      this.reverse = reverse;
    }
  }

  /**
   * Lists visible neighbors; broader and narrower walks may optionally expand transitively. Both
   * visibility and the optional status filter apply before expanding each frontier.
   *
   * @throws NoSuchTermException if the root is missing, hidden, or excluded by the status filter
   * @throws IllegalArgumentException if a transitive walk outside the broader hierarchy is
   *     requested
   * @throws IllegalStateException if the calling thread already owns a SQL session
   */
  public List<GlossaryTermEntity> listRelations(
      String metalake,
      String name,
      Direction direction,
      boolean transitive,
      @Nullable GlossaryTerm.Status status) {
    Preconditions.checkNotNull(direction, "direction");
    Preconditions.checkArgument(
        !transitive || direction.type == RelationType.BROADER,
        "Only the broader hierarchy supports transitive lookup");
    return SqlSessions.readSnapshot(
        () -> listRelationsInSnapshot(metalake, name, direction, transitive, status).terms());
  }

  SnapshotTerms listRelationsInSnapshot(
      String metalake,
      String name,
      Direction direction,
      boolean transitive,
      @Nullable GlossaryTerm.Status status) {
    NameIdentifier ident = NameIdentifierUtil.ofGlossaryTerm(metalake, name);
    long lake = termReadMetalakeId(ident);
    GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
    GlossaryTermEntity root = loadRootForView(ident, lake, access);
    Predicate<GlossaryTermEntity> visible = term -> isTermVisible(term, access, status);
    if (!visible.test(root)) {
      throw missingRelationRoot(ident);
    }
    if (direction == Direction.REPLACED_BY && root.status() != GlossaryTerm.Status.DEPRECATED) {
      return new SnapshotTerms(lake, access, List.of());
    }
    List<GlossaryTermEntity> result = new ArrayList<>();
    Set<Long> seen = new HashSet<>(Set.of(root.id()));
    Set<Long> frontier = Set.of(root.id());
    for (; ; ) {
      Set<Long> next = new LinkedHashSet<>();
      List<GlossaryTermRelPO> links =
          edges.readEdges(lake, frontier, direction.type, direction.reverse);
      for (GlossaryTermRelPO link : links) {
        long id =
            direction.reverse
                    || (direction == Direction.RELATED && link.getToTermId().equals(root.id()))
                ? link.getFromTermId()
                : link.getToTermId();
        if (seen.add(id)) {
          next.add(id);
        }
      }
      frontier = new LinkedHashSet<>();
      for (GlossaryTermEntity term : terms.listTermsByIds(root.namespace(), lake, next)) {
        if (visible.test(term)
            && (direction != Direction.REPLACES
                || term.status() == GlossaryTerm.Status.DEPRECATED)) {
          result.add(term);
          if (direction != Direction.REPLACED_BY
              || term.status() == GlossaryTerm.Status.DEPRECATED) {
            frontier.add(term.id());
          }
        }
      }
      if (!transitive || frontier.isEmpty()) {
        break;
      }
    }
    return new SnapshotTerms(lake, access, visibleDomains(result, access));
  }

  /**
   * Lists the visible term definitions in the given metalake.
   *
   * @throws NoSuchMetalakeException if the metalake does not exist
   * @throws IllegalStateException if authorization is enabled and the caller already has a SQL
   *     session
   */
  public List<GlossaryTermEntity> listTerms(String metalake) {
    return listTerms(metalake, null);
  }

  /**
   * Lists the visible term definitions in the given metalake. With a domain, lists only the terms
   * of that domain and of its subdomains that the caller can see. A metalake-wide denial of
   * glossary view access returns an empty list before the domain filter is evaluated.
   *
   * @throws NoSuchMetalakeException if the metalake does not exist
   * @throws NoSuchDomainException if the domain does not exist or is a draft hidden from the caller
   * @throws ForbiddenException if the domain is published but the caller cannot use it
   * @throws IllegalStateException if authorization is enabled or a domain is given, and the caller
   *     already has a SQL session
   */
  public List<GlossaryTermEntity> listTerms(String metalake, @Nullable String domain) {
    if (!authorizationEnabled && domain == null) {
      List<GlossaryTermEntity> all = loadTerms(metalake);
      all.removeIf(term -> !readable.test(term));
      return all;
    }
    return SqlSessions.readSnapshot(
        () ->
            new GlossaryTermQuery(this, metalake, domain, null, null, Map.of()).definitions(true));
  }

  /**
   * Loads a definition by normalized name.
   *
   * @throws NoSuchTermException if the term is hidden or the term or its metalake does not exist
   * @throws IllegalStateException if authorization is enabled and the caller already has a SQL
   *     session
   */
  public GlossaryTermEntity getTerm(String metalake, String name) {
    NameIdentifier ident = NameIdentifierUtil.ofGlossaryTerm(metalake, name);
    if (!authorizationEnabled) {
      return requireVisible(ident, relationRoot(ident).term());
    }
    return SqlSessions.readSnapshot(() -> getTermInSnapshot(metalake, name, null).terms().get(0));
  }

  SnapshotTerms getTermInSnapshot(
      String metalake, String name, @Nullable GlossaryTerm.Status status) {
    NameIdentifier ident = NameIdentifierUtil.ofGlossaryTerm(metalake, name);
    long lake = termReadMetalakeId(ident);
    GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
    GlossaryTermEntity term = loadRootForView(ident, lake, access);
    if (!isTermVisible(term, access, status)) {
      throw missingRelationRoot(ident);
    }
    return new SnapshotTerms(lake, access, List.of(visibleDomains(term, access)));
  }

  /**
   * Creates a published definition or an unpublished candidate under the server policy. When
   * authorization is enabled the creator must be a registered user in the metalake. The definition
   * and creator ownership share a transaction. Callers that open an enclosing transaction must roll
   * it back if creation fails.
   *
   * @throws NoSuchMetalakeException if the metalake does not exist
   * @throws ForbiddenException if the caller lacks effective create access
   * @throws NoSuchTermException if the proposed term is hidden or a referenced term is missing or
   *     hidden
   * @throws IllegalArgumentException if the proposed relationships are invalid
   * @throws NoSuchEntityException if the required creator is missing
   * @throws TermAlreadyExistsException if the term name or source reference is already in use
   */
  public GlossaryTermEntity createTerm(String metalake, TermSpec spec) {
    Namespace ns = NamespaceUtil.ofGlossaryTerm(metalake);
    return terms.withHierarchyLock(
        ns,
        lake -> {
          GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
          if (spec == null || access.lakeViewDenied()) {
            access.requireCreate(List.of());
          }
          GlossaryTermEntity term = TermEdits.create(ids.nextId(), ns, spec);
          State state =
              resolvePublicationState(
                  policy.requiresApproval(metalake), spec.status().orElse(null));
          Preconditions.checkArgument(
              state == State.PUBLISHED || term.status() != GlossaryTerm.Status.DEPRECATED,
              "Omit status to submit a new term or specify DRAFT to save it.");
          List<TermRelations.Edit> edits = new ArrayList<>();
          for (String name : spec.broader()) {
            edits.add(new TermRelations.Edit(RelationType.BROADER, name, true));
          }
          for (String name : spec.related()) {
            edits.add(new TermRelations.Edit(RelationType.RELATED, name, true));
          }
          for (String name : spec.contains()) {
            edits.add(new TermRelations.Edit(RelationType.CONTAINS, name, true));
          }
          List<TermDomains.Edit> domainEdits = new ArrayList<>();
          for (String domain :
              spec.domains().length == 0 ? new String[] {Domain.GENERAL} : spec.domains()) {
            domainEdits.add(new TermDomains.Edit(domain, true));
          }
          return withRelationPlan(
              lake,
              term,
              edits,
              domainEdits,
              access,
              true,
              false,
              null,
              ignored -> {},
              (fresh, plan, lockedDomains) -> {
                TermDomains domains = lockedDomains.plan();
                GlossaryAccess lockedAccess = lockedDomains.access();
                GlossaryTermEntity created =
                    domains.changed() ? TermEdits.withDomains(term, domains.names()) : term;
                requireVisibleWrite(created.nameIdentifier(), created, null, state, false);
                if (state == State.PUBLISHED && spec.status().isPresent()) {
                  requireStatusAuthority(lockedAccess, created, spec.status().get());
                }
                terms.validateTermNameSynonymsAndSourceRef(created);
                checkTermNameReservation(lake, created);
                if (state == State.PUBLISHED) {
                  handler.handle(null, created, () -> persistNewTerm(metalake, created, plan));
                }
                Snapshot snapshot =
                    GlossaryTermRevisions.captureSnapshot(
                        lake,
                        created,
                        domains.ids(),
                        plan == null ? Set.of() : plan.broader(),
                        plan == null ? Set.of() : plan.related(),
                        plan == null ? Set.of() : plan.targets(RelationType.CONTAINS),
                        null);
                if (state != State.PUBLISHED) {
                  Long creatorId =
                      authorizationEnabled
                          ? UserMetaService.getInstance()
                              .getUserIdByMetalakeIdAndName(lake, created.auditInfo().creator())
                          : null;
                  if (authorizationEnabled)
                    lockCandidateCreator(lake, created.auditInfo().creator(), creatorId);
                  snapshot = snapshot.withCandidateReferenceNames(Map.of(), Set.of(), creatorId);
                }
                TermPublication result =
                    GlossaryTermRevisions.recordTermRevision(
                        lake,
                        snapshot,
                        0,
                        state,
                        state == State.PUBLISHED ? null : GlossaryTermNames.key(created.name()));
                return visibleDomains(
                    TermEdits.toPublicationView(created, created.domains(), result), lockedAccess);
              });
        });
  }

  /**
   * Applies all changes atomically to the current definition.
   *
   * @throws TermVersionConflictException if the unpublished candidate is already submitted
   * @throws ForbiddenException if the term is visible but the caller cannot edit it
   * @throws NoSuchTermException if the metalake is missing, or the term being edited or a
   *     referenced relation target is missing or hidden, or the proposed definition is hidden
   * @throws TermAlreadyExistsException if the new name or source reference is already in use
   * @throws IllegalArgumentException if the requested edits are invalid
   */
  public GlossaryTermEntity alterTerm(String metalake, String name, TermChange... changes) {
    return alter(metalake, name, false, null, changes);
  }

  /**
   * Applies all changes only if the locked identity and revision match the supplied token.
   *
   * @throws ForbiddenException if the term is visible but the caller cannot edit it
   * @throws NoSuchTermException if the metalake is missing, or the term being edited or a
   *     referenced relation target is missing or hidden, or the proposed definition is hidden
   * @throws TermVersionConflictException if the token is stale, the candidate is submitted, or the
   *     published base of the draft has changed
   * @throws TermAlreadyExistsException if the new name or source reference is already in use
   * @throws IllegalArgumentException if the supplied token or requested edits are invalid
   */
  public GlossaryTermEntity alterTerm(
      String metalake, String name, String expectedRevision, TermChange... changes) {
    return alter(metalake, name, true, expectedRevision, changes);
  }

  /**
   * Drops a visible term. Under deferred publication, an approved term must first be deprecated.
   * Missing and hidden terms both return false.
   *
   * @throws ForbiddenException if the term is visible but the caller lacks management access, or if
   *     the published term is approved and publication requires approval
   */
  public boolean dropTerm(String metalake, String name) {
    NameIdentifier ident = NameIdentifierUtil.ofGlossaryTerm(metalake, name);
    return terms.withHierarchyLock(
        ident.namespace(),
        lake -> {
          GlossaryTermEntity root;
          try {
            root = terms.get(ident);
          } catch (NoSuchEntityException e) {
            return dropUnpublishedTerm(ident, lake);
          }
          GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
          if (!access.canRead(root) || !readable.test(root)) {
            return false;
          }
          if (!access.canManage(root)) {
            throw new ForbiddenException("Deleting a glossary term requires MANAGE_DEFINITIONS");
          }
          if (policy.requiresApproval(metalake)) {
            requireDeletableStatus(root);
          }
          Map<Long, Set<RelationType>> affected = new LinkedHashMap<>();
          for (RelationType type : RelationType.values()) {
            for (long source : edges.neighbors(lake, root.id(), type, true)) {
              affected
                  .computeIfAbsent(source, ignored -> EnumSet.noneOf(RelationType.class))
                  .add(type);
            }
          }
          Set<Long> locks = new HashSet<>(affected.keySet());
          locks.add(root.id());
          return edges.withHierarchyLock(
              lake,
              locks,
              () -> {
                GlossaryAccess lockedAccess =
                    GlossaryAccess.forRequest(metalake, authorizationEnabled);
                lockAuthorityDomains(lake, root.id(), null, lockedAccess);
                GlossaryTermEntity locked = terms.get(ident);
                if (!lockedAccess.canRead(locked) || !readable.test(locked)) {
                  return false;
                }
                if (!lockedAccess.canManage(locked)) {
                  throw new ForbiddenException(
                      "Deleting a glossary term requires MANAGE_DEFINITIONS");
                }
                if (policy.requiresApproval(metalake)) {
                  requireDeletableStatus(locked);
                }
                handler.handle(
                    locked,
                    null,
                    () -> {
                      for (GlossaryTermEntity survivor :
                          terms.listTermsByIds(ident.namespace(), lake, affected.keySet())) {
                        GlossaryTermEntity after =
                            TermEdits.apply(survivor, new TermChange[0], true);
                        handler.handleRelationLoss(
                            survivor,
                            after,
                            locked,
                            affected.get(survivor.id()),
                            () -> {
                              GlossaryTermRevisions.loadOrCreateRevisionHead(lake, survivor.id());
                              for (RelationType type : affected.get(survivor.id())) {
                                edges.remove(lake, survivor.id(), locked.id(), type);
                              }
                              persistDefinition(survivor.nameIdentifier(), after);
                              GlossaryTermRevisions.recordTermRevision(
                                  lake,
                                  captureTermWithRelationships(lake, after, null, null),
                                  survivor.version(),
                                  State.PUBLISHED,
                                  null);
                            });
                      }
                      Preconditions.checkState(terms.delete(ident), "Locked term disappeared");
                    });
                return true;
              });
        },
        missing -> false);
  }

  /**
   * Binds and unbinds glossary terms on an Implemented-by metadata object atomically. A COLUMN
   * write always targets a table column. View outputs require an explicit view and name.
   *
   * <p>Locks the live endpoint chain first, then all requested term rows in ascending ID order.
   * Each term is authorized independently using the term-editor path (any status) or the
   * object-admin path (APPROVED only). Any failure rejects the entire request.
   *
   * @throws IllegalStateException if another SQL session is already active on this thread
   * @throws IllegalArgumentException if the target type is unsupported, a term name is blank, or an
   *     object-admin-only caller binds/unbinds a visible non-APPROVED term
   * @throws NoSuchMetadataObjectException if the target object does not exist
   * @throws NoSuchTermException if a requested term is missing or hidden from the caller
   * @throws ForbiddenException if the caller satisfies neither authorization path for a term or a
   *     binding would change while publication requires approval
   */
  public String[] associateTerms(
      String metalake,
      MetadataObject object,
      @Nullable String[] termsToAdd,
      @Nullable String[] termsToRemove) {
    Preconditions.checkArgument(object != null, "Bound object cannot be null");
    TargetType targetType = TargetType.fromMetadataObjectType(object.type());
    return associateTargetTerms(metalake, object, targetType, null, termsToAdd, termsToRemove);
  }

  String[] associateViewColumnTerms(
      String metalake,
      MetadataObject view,
      String column,
      @Nullable String[] termsToAdd,
      @Nullable String[] termsToRemove) {
    Preconditions.checkArgument(
        view != null && view.type() == MetadataObject.Type.VIEW, "Expected a view");
    Preconditions.checkArgument(StringUtils.isNotBlank(column), "View column name cannot be blank");
    return associateTargetTerms(
        metalake, view, TargetType.VIEW_COLUMN, column, termsToAdd, termsToRemove);
  }

  /**
   * Binds and unbinds glossary terms on a semantic-model metric atomically.
   *
   * <p>Resolves the metric name within the locked semantic model to its stable metric ID. Locks the
   * semantic-model endpoint chain first, then all requested term rows in ascending ID order.
   *
   * @throws IllegalStateException if another SQL session is already active on this thread
   * @throws IllegalArgumentException if the object is not a semantic model, the metric or a term
   *     name is blank, or an object-admin-only caller binds/unbinds a visible non-APPROVED term
   * @throws NoSuchMetadataObjectException if the semantic model or metric does not exist
   * @throws NoSuchTermException if a requested term is missing or hidden from the caller
   * @throws ForbiddenException if the caller satisfies neither authorization path for a term or a
   *     binding would change while publication requires approval
   */
  public String[] associateMetricTerms(
      String metalake,
      MetadataObject semanticModel,
      String metricName,
      @Nullable String[] termsToAdd,
      @Nullable String[] termsToRemove) {
    Preconditions.checkArgument(semanticModel != null, "Semantic model cannot be null");
    Preconditions.checkArgument(
        semanticModel.type() == MetadataObject.Type.SEMANTIC_MODEL,
        "A term can be used only by a metric of a semantic model, not by an object of type %s",
        semanticModel.type());
    Preconditions.checkArgument(StringUtils.isNotBlank(metricName), "Metric name cannot be blank");
    return associateTargetTerms(
        metalake, semanticModel, TargetType.METRIC, metricName, termsToAdd, termsToRemove);
  }

  /**
   * Lists the visible terms bound to an Implemented-by metadata object after authorizing target
   * read access.
   *
   * @throws IllegalArgumentException if the target object is null or unsupported
   * @throws ForbiddenException if the caller lacks read access to the target object
   * @throws NoSuchMetadataObjectException if the target object does not exist
   * @throws IllegalStateException if an SQL session is already active on the calling thread
   */
  public List<GlossaryTermEntity> listObjectTerms(
      String metalake, MetadataObject object, @Nullable GlossaryTerm.Status status) {
    Preconditions.checkArgument(object != null, "Bound object cannot be null");
    TargetType.fromMetadataObjectType(object.type());
    return readTargetTerms(metalake, object, null, false, true, status, BoundTerms::direct);
  }

  /**
   * Lists the visible terms bound to a semantic-model metric after authorizing semantic-model read
   * access and verifying metric existence.
   *
   * @throws IllegalArgumentException if the semantic model is null/wrong type or metric name is
   *     blank
   * @throws ForbiddenException if the caller lacks read access to the semantic model
   * @throws NoSuchMetadataObjectException if the semantic model or metric does not exist
   * @throws IllegalStateException if an SQL session is already active on the calling thread
   */
  public List<GlossaryTermEntity> listMetricTerms(
      String metalake,
      MetadataObject semanticModel,
      String metricName,
      @Nullable GlossaryTerm.Status status) {
    Preconditions.checkArgument(semanticModel != null, "Semantic model cannot be null");
    Preconditions.checkArgument(
        semanticModel.type() == MetadataObject.Type.SEMANTIC_MODEL,
        "Expected a SEMANTIC_MODEL object, got %s",
        semanticModel.type());
    Preconditions.checkArgument(StringUtils.isNotBlank(metricName), "Metric name cannot be blank");
    return readTargetTerms(
        metalake, semanticModel, metricName, false, true, status, BoundTerms::direct);
  }

  /**
   * Lists all matching bindings of a visible term in stable target order. The root status and
   * target permissions are evaluated in the same read snapshot.
   *
   * @throws IllegalArgumentException if a requested target type is unsupported
   * @throws ForbiddenException if the configured authorizer cannot evaluate resolved target IDs
   * @throws NoSuchTermException if the term is missing, hidden, or excluded by the status filter
   * @throws IllegalStateException if an SQL session is already active on the calling thread
   */
  public List<TermBinding> listTermBindings(
      String metalake,
      String termName,
      @Nullable TermBinding.Kind kind,
      @Nullable Set<MetadataObject.Type> types,
      @Nullable GlossaryTerm.Status status) {
    Set<TargetType> targetTypes = resolveBindingFilterTypes(kind, types);
    return SqlSessions.readSnapshot(
        () -> {
          NameIdentifier ident = NameIdentifierUtil.ofGlossaryTerm(metalake, termName);
          long lake = termReadMetalakeId(ident);
          GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
          GlossaryTermEntity root = loadRootForView(ident, lake, access);
          if (!isTermVisible(root, access, status)) {
            throw missingRelationRoot(ident);
          }
          GlossaryBindingAccess objectAccess = bindingAccess(metalake, lake);
          List<GlossaryTermBindingPO> rows = BINDINGS.listByTerm(lake, root.id(), targetTypes);
          List<TermBinding> visible = new ArrayList<>();
          for (List<GlossaryTermBindingPO> batch : Lists.partition(rows, TARGET_ID_BATCH_SIZE)) {
            for (ResolvedBinding resolved : resolveBindings(batch, objectAccess)) {
              TermBinding binding = resolved.binding();
              if (objectAccess.canReadTarget(binding.object())) {
                visible.add(binding);
              }
            }
          }
          return List.copyOf(visible);
        });
  }

  /**
   * Validates explicit metric selections in the model write transaction. Only activation replaces
   * live bindings. The caller holds the parent model and metric identity locks.
   *
   * @param model the model being saved or published
   * @param ids the locked model and ancestor identities
   * @param selections locked metric IDs mapped to their complete desired term names
   * @param retired metric IDs scheduled for cleanup in the same transaction
   * @param activate whether this snapshot becomes the active revision
   */
  public void reconcileMetricTerms(
      NameIdentifier model,
      NamespacedEntityId ids,
      Map<Long, String[]> selections,
      Set<Long> retired,
      boolean activate) {
    Preconditions.checkState(SqlSessions.hasActiveSession(), "Expected a model write transaction");
    String lake = NameIdentifierUtil.getMetalake(model);
    long lakeId = ids.namespaceIds()[0];
    MetadataObject object = NameIdentifierUtil.toMetadataObject(model, EntityType.SEMANTIC_MODEL);
    GlossaryBindingAccess scope =
        GlossaryBindingAccess.forResolvedTarget(lake, authorizationEnabled, object, ids);
    boolean canRead = scope.canReadTarget(object);
    boolean canAdmin = scope.canAdminTarget(object);
    if (!canRead && !canAdmin) {
      throw new ForbiddenException(
          "Caller lacks permission to modify bindings on %s", object.fullName());
    }

    // Group the diff by term so changing several metrics advances each term only once.
    Map<String, Set<Long>> requested = new LinkedHashMap<>();
    selections.forEach(
        (metricId, names) -> {
          for (String name : names) {
            GlossaryTermNames.validate(name);
            Preconditions.checkArgument(
                requested
                    .computeIfAbsent(GlossaryTermNames.key(name), ignored -> new HashSet<>())
                    .add(metricId),
                "Duplicate glossary term: %s",
                name);
          }
        });
    Map<String, Long> byName = terms.getIdsByKeys(lakeId, requested.keySet());
    Map<Long, Set<Long>> current = new HashMap<>();
    Set<Long> retiringTerms = new HashSet<>();
    Set<Long> targets = new HashSet<>(selections.keySet());
    targets.addAll(retired);
    for (GlossaryTermBindingPO row : BINDINGS.listByTargets(lakeId, TargetType.METRIC, targets)) {
      if (retired.contains(row.getTargetId())) {
        retiringTerms.add(row.getTermId());
      } else {
        current.computeIfAbsent(row.getTermId(), ignored -> new HashSet<>()).add(row.getTargetId());
      }
    }
    // Cleanup takes term locks too. Acquire the union in global order before changing any rows.
    Set<Long> affected = new TreeSet<>(byName.values());
    affected.addAll(current.keySet());
    Set<Long> all = new HashSet<>(affected);
    all.addAll(retiringTerms);
    Namespace ns = NamespaceUtil.ofGlossaryTerm(lake);
    GlossaryAccess access = accessForMetalake(lake);
    Map<Long, GlossaryTermEntity> locked =
        lockBindingTermDomains(ns, lakeId, terms.lockByIds(ns, lakeId, all), access);
    Map<Long, Set<Long>> desired = new HashMap<>();
    requested.forEach(
        (key, metricIds) -> {
          GlossaryTermEntity term = locked.get(byName.get(key));
          if (term == null
              || !key.equals(GlossaryTermNames.key(term.name()))
              || !isTermVisible(term, access, null)) {
            throw missingRelationRoot(NameIdentifierUtil.ofGlossaryTerm(lake, key));
          }
          desired.put(term.id(), metricIds);
        });
    // Requested terms must pass validation above. A term dropped since listByTargets has
    // already lost all its bindings in the drop transaction, so there is nothing left to remove.
    affected.retainAll(locked.keySet());
    // Authorize the entire change before writing. A draft or a no-op does not change
    // live bindings and must not consult the metalake publication policy.
    affected.removeIf(
        id -> current.getOrDefault(id, Set.of()).equals(desired.getOrDefault(id, Set.of())));
    for (long termId : affected) {
      GlossaryTermEntity term = locked.get(termId);
      // Requested terms were checked above. Also check terms being removed entirely.
      if (!desired.containsKey(termId) && !isTermVisible(term, access, null)) {
        throw new ForbiddenException("Cannot replace inaccessible metric bindings");
      }
      authorizeBinding(term, access, canRead, canAdmin);
    }
    if (!activate || affected.isEmpty()) {
      return;
    }
    if (policy.requiresApproval(lake)) {
      throw new ForbiddenException(
          "Changing bindings is disabled while publication requires approval");
    }
    for (long termId : affected) {
      GlossaryTermEntity term = locked.get(termId);
      Set<Long> before = current.getOrDefault(termId, Set.of());
      Set<Long> after = desired.getOrDefault(termId, Set.of());
      for (long metricId : before) {
        if (!after.contains(metricId)) {
          Preconditions.checkState(
              BINDINGS.remove(termId, TargetType.METRIC, metricId),
              "Missing locked metric binding");
        }
      }
      for (long metricId : after) {
        if (!before.contains(metricId)) {
          BINDINGS.add(lakeId, termId, TargetType.METRIC, metricId);
        }
      }
      // The retirement path advances and audits terms that also lost a removed metric.
      if (!retiringTerms.contains(termId)) {
        GlossaryTermEntity updated = TermEdits.apply(term, new TermChange[0], true);
        terms.advanceBindingRevision(lakeId, termId, term.version(), updated.auditInfo());
      }
    }
  }

  private Map<Long, GlossaryTermEntity> lockBindingTermDomains(
      Namespace ns, long lake, Map<Long, GlossaryTermEntity> locked, GlossaryAccess access) {
    if (locked.isEmpty() || !access.needsDomainScopes()) return locked;
    Set<Long> domainIds = DOMAINS.domainIdsForTerms(lake, locked.keySet());
    if (domainIds.isEmpty()) return locked;
    DOMAINS.lockDomains(lake, domainIds, Set.of(), ignored -> {});
    return reloadLockedTerms(ns, lake, locked.keySet());
  }

  private Map<Long, GlossaryTermEntity> reloadLockedTerms(Namespace ns, long lake, Set<Long> ids) {
    // A rename can change a member domain's name while the write waits for its row lock.
    return terms.listTermsByIds(ns, lake, ids).stream()
        .collect(Collectors.toMap(GlossaryTermEntity::id, Function.identity()));
  }

  private static void authorizeBinding(
      GlossaryTermEntity term,
      GlossaryAccess termAccess,
      boolean canReadObject,
      boolean canAdminObject) {
    // Visibility of a draft already required an edit check on this locked term.
    if (canReadObject && (term.status() == GlossaryTerm.Status.DRAFT || termAccess.canEdit(term))) {
      return;
    }
    if (canAdminObject) {
      if (term.status() != GlossaryTerm.Status.APPROVED) {
        throw new IllegalArgumentException(
            "Object administrators can bind or unbind only APPROVED glossary terms");
      }
      return;
    }
    throw new ForbiddenException(
        "Caller lacks permission to bind or unbind glossary term %s", term.name());
  }

  private String[] associateTargetTerms(
      String metalake,
      MetadataObject targetObject,
      TargetType targetType,
      @Nullable String childName,
      @Nullable String[] termsToAdd,
      @Nullable String[] termsToRemove) {
    Preconditions.checkState(
        !SqlSessions.hasActiveSession(), "Binding writes must own their transaction");
    List<String> addNames = normalizeTermNames(termsToAdd);
    List<String> removeNames = normalizeTermNames(termsToRemove);
    GlossaryBindingAccess preflight =
        GlossaryBindingAccess.forRequest(metalake, authorizationEnabled);
    if (!preflight.canReadTarget(targetObject) && !preflight.canAdminTarget(targetObject)) {
      throw new ForbiddenException(
          "Caller lacks permission to modify bindings on %s", targetObject.fullName());
    }
    // Keep the requested type on retries, even if a view has replaced a table of the same name.
    BindingEndpoint endpoint = prepareEndpoint(metalake, targetObject, targetType);
    return SessionUtils.doWithCommitAndFetchResult(
        GlossaryTermBindingMapper.class,
        ignoredMapper -> {
          try {
            LiveEndpointService.lockLiveEndpoint(endpoint.ident(), endpoint.type(), endpoint.ids());
          } catch (NoSuchEntityException e) {
            throw missingTarget(targetObject, e);
          }
          MetadataObject canonical =
              NameIdentifierUtil.toMetadataObject(endpoint.ident(), endpoint.type());
          GlossaryBindingAccess objectAccess =
              GlossaryBindingAccess.forResolvedTarget(
                  metalake, authorizationEnabled, canonical, endpoint.ids());
          boolean canReadObject = objectAccess.canReadTarget(canonical);
          boolean canAdminObject = objectAccess.canAdminTarget(canonical);
          if (!canReadObject && !canAdminObject) {
            throw new ForbiddenException(
                "Caller lacks permission to modify bindings on %s", targetObject.fullName());
          }
          long metalakeId = endpoint.ids().namespaceIds()[0];
          long targetId =
              resolveTargetId(endpoint.ids().entityId(), targetObject, targetType, childName);
          String output = viewColumnName(endpoint, targetType, targetObject, childName);
          GlossaryAccess termAccess = GlossaryAccess.forRequest(metalake, authorizationEnabled);

          Map<String, String> requestedOrder = new LinkedHashMap<>();
          Set<String> addKeys = new LinkedHashSet<>();
          for (String name : addNames) {
            String key = GlossaryTermNames.key(name);
            requestedOrder.putIfAbsent(key, name);
            addKeys.add(key);
          }
          Set<String> removeKeys = new LinkedHashSet<>();
          for (String name : removeNames) {
            String key = GlossaryTermNames.key(name);
            requestedOrder.putIfAbsent(key, name);
            removeKeys.add(key);
          }

          Namespace ns = NamespaceUtil.ofGlossaryTerm(metalake);
          if (!requestedOrder.isEmpty()) {
            Map<String, Long> idsByKey = terms.getIdsByKeys(metalakeId, requestedOrder.keySet());
            Map<Long, GlossaryTermEntity> lockedById =
                lockBindingTermDomains(
                    ns,
                    metalakeId,
                    terms.lockByIds(ns, metalakeId, Set.copyOf(idsByKey.values())),
                    termAccess);
            Map<String, GlossaryTermEntity> lockedByKey = new HashMap<>(lockedById.size());
            for (GlossaryTermEntity entity : lockedById.values()) {
              lockedByKey.put(GlossaryTermNames.key(entity.name()), entity);
            }

            // Authorize every requested term before writing anything.
            for (Map.Entry<String, String> entry : requestedOrder.entrySet()) {
              GlossaryTermEntity term = lockedByKey.get(entry.getKey());
              NameIdentifier termIdent =
                  NameIdentifierUtil.ofGlossaryTerm(metalake, entry.getValue());
              if (term == null || !termAccess.canRead(term) || !readable.test(term)) {
                throw missingRelationRoot(termIdent);
              }
              authorizeBinding(term, termAccess, canReadObject, canAdminObject);
            }

            // Cancel out terms appearing in both add and remove lists.
            Set<String> common = new HashSet<>(addKeys);
            common.retainAll(removeKeys);
            addKeys.removeAll(common);
            removeKeys.removeAll(common);

            Set<Long> currentlyBound =
                BINDINGS.listTermIds(metalakeId, targetType, targetId, output);
            Set<Long> toAddIds = new TreeSet<>();
            for (String key : addKeys) {
              long id = lockedByKey.get(key).id();
              if (!currentlyBound.contains(id)) {
                toAddIds.add(id);
              }
            }
            Set<Long> toRemoveIds = new TreeSet<>();
            for (String key : removeKeys) {
              long id = lockedByKey.get(key).id();
              if (currentlyBound.contains(id)) {
                toRemoveIds.add(id);
              }
            }

            Set<Long> changedIds = new TreeSet<>(toAddIds);
            changedIds.addAll(toRemoveIds);
            // Bindings follow the stable term ID. A definition candidate cannot stage a binding.
            if (!changedIds.isEmpty() && policy.requiresApproval(metalake)) {
              throw new ForbiddenException(
                  "Changing bindings is disabled while publication requires approval");
            }
            for (long termId : changedIds) {
              GlossaryTermEntity before = lockedById.get(termId);
              GlossaryTermEntity after = TermEdits.apply(before, new TermChange[0], true);
              boolean isAdd = toAddIds.contains(termId);
              handler.handle(
                  before,
                  after,
                  () -> {
                    if (isAdd) {
                      BINDINGS.add(metalakeId, termId, targetType, targetId, output);
                    } else {
                      Preconditions.checkState(
                          BINDINGS.remove(termId, targetType, targetId, output),
                          "Failed to remove binding for locked glossary term %s",
                          termId);
                    }
                    terms.advanceBindingRevision(
                        metalakeId, termId, before.version(), after.auditInfo());
                  });
            }
          }

          Set<Long> finalBoundIds = BINDINGS.listTermIds(metalakeId, targetType, targetId, output);
          if (finalBoundIds.isEmpty() || termAccess.lakeViewDenied()) {
            return new String[0];
          }
          return terms.listTermsByIds(ns, metalakeId, finalBoundIds).stream()
              .filter(term -> isTermVisible(term, termAccess, null))
              .map(GlossaryTermEntity::name)
              .sorted()
              .toArray(String[]::new);
        });
  }

  record BoundTerms(
      long lake,
      GlossaryAccess access,
      List<GlossaryTermEntity> direct,
      Map<String, List<GlossaryTermEntity>> children) {}

  <R> R readTargetTerms(
      String metalake,
      MetadataObject targetObject,
      @Nullable String childName,
      boolean children,
      boolean includeDomains,
      @Nullable GlossaryTerm.Status status,
      Function<BoundTerms, R> project) {
    TargetType requestedType = requestedType(targetObject, childName);
    boolean model = targetObject.type() == MetadataObject.Type.SEMANTIC_MODEL;
    Preconditions.checkArgument(
        !children
            || (childName == null
                && (model
                    || targetObject.type() == MetadataObject.Type.TABLE
                    || targetObject.type() == MetadataObject.Type.VIEW)),
        "Only tables, views and semantic models support children");
    Preconditions.checkState(
        !SqlSessions.hasActiveSession(),
        "A snapshot read must start outside an active SQL session");
    BindingEndpoint endpoint = prepareReadEndpoint(metalake, targetObject, requestedType);
    TargetType targetType = bindingType(requestedType, endpoint);
    return SqlSessions.readSnapshot(
        () -> {
          NamespacedEntityId ids;
          try {
            ids =
                new RelationalEntityStoreIdResolver()
                    .getEntityIds(endpoint.ident(), endpoint.type());
          } catch (NoSuchEntityException e) {
            throw missingTarget(targetObject, e);
          }
          MetadataObject canonical =
              NameIdentifierUtil.toMetadataObject(endpoint.ident(), endpoint.type());
          if (!GlossaryBindingAccess.forResolvedTarget(
                  metalake, authorizationEnabled, canonical, ids)
              .canReadTarget(canonical)) {
            throw new ForbiddenException(
                "Caller lacks read access to target %s", targetObject.fullName());
          }
          long metalakeId = ids.namespaceIds()[0];
          String output = viewColumnName(endpoint, targetType, targetObject, childName);
          long targetId = resolveTargetId(ids.entityId(), targetObject, targetType, childName);
          GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
          if (access.lakeViewDenied()) {
            return project.apply(new BoundTerms(metalakeId, access, List.of(), Map.of()));
          }
          BoundTerms bound =
              visibleTargetTerms(
                  metalake,
                  metalakeId,
                  targetType,
                  targetId,
                  output,
                  children,
                  includeDomains,
                  status,
                  access);
          return project.apply(bound);
        });
  }

  private BoundTerms visibleTargetTerms(
      String metalake,
      long metalakeId,
      TargetType targetType,
      long targetId,
      String output,
      boolean children,
      boolean includeDomains,
      @Nullable GlossaryTerm.Status status,
      GlossaryAccess access) {
    Set<Long> direct = new HashSet<>();
    Map<Long, Set<Long>> byChild = new HashMap<>();
    Map<String, Set<Long>> viewOutputs = new TreeMap<>();
    if (children && targetType == TargetType.VIEW) {
      direct.addAll(BINDINGS.listTermIds(metalakeId, targetType, targetId));
      for (GlossaryTermBindingPO row :
          BINDINGS.listByTargets(metalakeId, TargetType.VIEW_COLUMN, List.of(targetId))) {
        viewOutputs
            .computeIfAbsent(row.getViewColumnName(), ignored -> new HashSet<>())
            .add(row.getTermId());
      }
    } else if (children) {
      List<GlossaryTermBindingPO> rows =
          SessionUtils.getWithoutCommit(
              GlossaryTermBindingMapper.class,
              mapper ->
                  targetType == TargetType.SEMANTIC_MODEL
                      ? mapper.listBySemanticModel(metalakeId, targetId)
                      : mapper.listByTable(metalakeId, targetId));
      for (GlossaryTermBindingPO row : rows) {
        if (targetType.name().equals(row.getTargetType())) {
          direct.add(row.getTermId());
        } else {
          byChild
              .computeIfAbsent(row.getTargetId(), ignored -> new HashSet<>())
              .add(row.getTermId());
        }
      }
    } else {
      direct.addAll(BINDINGS.listTermIds(metalakeId, targetType, targetId, output));
    }
    Set<Long> termIds = new HashSet<>(direct);
    byChild.values().forEach(termIds::addAll);
    viewOutputs.values().forEach(termIds::addAll);
    Map<Long, GlossaryTermEntity> visible = new HashMap<>();
    for (GlossaryTermEntity term :
        terms.listTermsByIds(NamespaceUtil.ofGlossaryTerm(metalake), metalakeId, termIds)) {
      if (isTermVisible(term, access, status)) {
        visible.put(term.id(), includeDomains ? visibleDomains(term, access) : term);
      }
    }
    Map<String, List<GlossaryTermEntity>> childTerms =
        visibleChildTerms(targetType, byChild, visible);
    viewOutputs.forEach(
        (name, ids) -> {
          List<GlossaryTermEntity> matches = sortedVisibleTerms(ids, visible);
          if (!matches.isEmpty()) {
            childTerms.put(name, matches);
          }
        });
    return new BoundTerms(metalakeId, access, sortedVisibleTerms(direct, visible), childTerms);
  }

  private static Map<String, List<GlossaryTermEntity>> visibleChildTerms(
      TargetType targetType, Map<Long, Set<Long>> byChild, Map<Long, GlossaryTermEntity> visible) {
    Map<String, List<GlossaryTermEntity>> childTerms = new TreeMap<>();
    Map<Long, List<GlossaryTermEntity>> visibleChildren = new HashMap<>();
    byChild.forEach(
        (id, bound) -> {
          List<GlossaryTermEntity> matches = sortedVisibleTerms(bound, visible);
          if (!matches.isEmpty()) {
            visibleChildren.put(id, matches);
          }
        });
    for (List<Long> batch :
        Lists.partition(List.copyOf(visibleChildren.keySet()), TARGET_ID_BATCH_SIZE)) {
      if (targetType == TargetType.SEMANTIC_MODEL) {
        SessionUtils.getWithoutCommit(
                SemanticModelMetricMapper.class,
                mapper -> mapper.listSemanticModelMetricsByMetricIds(batch))
            .forEach(
                metric ->
                    childTerms.put(metric.metricName(), visibleChildren.get(metric.metricId())));
      } else {
        SessionUtils.getWithoutCommit(
                TableColumnMapper.class, mapper -> mapper.listColumnPOsByColumnIds(batch))
            .forEach(
                column ->
                    childTerms.put(
                        column.getColumnName(), visibleChildren.get(column.getColumnId())));
      }
    }
    return childTerms;
  }

  private static List<GlossaryTermEntity> sortedVisibleTerms(
      Set<Long> ids, Map<Long, GlossaryTermEntity> visible) {
    return ids.stream()
        .map(visible::get)
        .filter(Objects::nonNull)
        .sorted(Comparator.comparing(GlossaryTermEntity::name))
        .toList();
  }

  @Nullable
  private static Set<TargetType> resolveBindingFilterTypes(
      @Nullable TermBinding.Kind kind, @Nullable Set<MetadataObject.Type> types) {
    if (kind == null && (types == null || types.isEmpty())) {
      return null;
    }
    Set<TargetType> allowed = EnumSet.noneOf(TargetType.class);
    if (kind == null || kind == TermBinding.Kind.IMPLEMENTED_BY) {
      allowed.add(TargetType.VIEW_COLUMN);
      for (MetadataObject.Type type : TermBinding.IMPLEMENTED_BY_TYPES) {
        allowed.add(TargetType.fromMetadataObjectType(type));
      }
    }
    if (kind == null || kind == TermBinding.Kind.USED_BY) {
      allowed.add(TargetType.METRIC);
    }
    if (types != null && !types.isEmpty()) {
      Set<TargetType> requested = EnumSet.noneOf(TargetType.class);
      for (MetadataObject.Type type : types) {
        requested.add(TargetType.fromMetadataObjectType(type));
        if (type == MetadataObject.Type.COLUMN) {
          requested.add(TargetType.VIEW_COLUMN);
        }
        if (type == MetadataObject.Type.SEMANTIC_MODEL) {
          requested.add(TargetType.METRIC);
        }
      }
      allowed.retainAll(requested);
    }
    return allowed;
  }

  record ResolvedBinding(long termId, TermBinding binding) {}

  // A view and all of its outputs share the same lookup and authorization identity.
  private static TargetType resolutionType(TargetType type) {
    return type == TargetType.VIEW_COLUMN ? TargetType.VIEW : type;
  }

  static List<ResolvedBinding> resolveBindings(
      List<GlossaryTermBindingPO> rows, GlossaryBindingAccess objectAccess) {
    Map<TargetType, Set<Long>> idsByType = new EnumMap<>(TargetType.class);
    for (GlossaryTermBindingPO row : rows) {
      idsByType
          .computeIfAbsent(
              resolutionType(TargetType.valueOf(row.getTargetType())),
              ignored -> new LinkedHashSet<>())
          .add(row.getTargetId());
    }

    Map<TargetType, Map<Long, MetadataObject>> objectsByType = new EnumMap<>(TargetType.class);
    Map<Long, SemanticModelMetricPO> metricsById = new HashMap<>();
    Map<Long, MetadataObject> semanticModelsById = new HashMap<>();

    for (Map.Entry<TargetType, Set<Long>> entry : idsByType.entrySet()) {
      TargetType type = entry.getKey();
      if (type == TargetType.METRIC) {
        Set<Long> modelIds = new LinkedHashSet<>();
        List<SemanticModelMetricPO> metrics =
            SessionUtils.getWithoutCommit(
                SemanticModelMetricMapper.class,
                mapper ->
                    mapper.listSemanticModelMetricsByMetricIds(List.copyOf(entry.getValue())));
        for (SemanticModelMetricPO metric : metrics) {
          metricsById.put(metric.metricId(), metric);
          modelIds.add(metric.semanticModelId());
        }
        if (!modelIds.isEmpty()) {
          semanticModelsById.putAll(
              MetadataObjectService.resolveMetadataObjects(
                  MetadataObject.Type.SEMANTIC_MODEL, List.copyOf(modelIds)));
        }
      } else {
        objectsByType.put(
            type,
            MetadataObjectService.resolveMetadataObjects(
                type.toMetadataObjectType(), List.copyOf(entry.getValue())));
      }
    }

    List<ResolvedBinding> result = new ArrayList<>(rows.size());
    for (GlossaryTermBindingPO row : rows) {
      TargetType type = TargetType.valueOf(row.getTargetType());
      if (type == TargetType.METRIC) {
        SemanticModelMetricPO metricPO = metricsById.get(row.getTargetId());
        if (metricPO == null) {
          continue;
        }
        MetadataObject modelObj = semanticModelsById.get(metricPO.semanticModelId());
        if (modelObj != null) {
          objectAccess.registerTarget(modelObj, metricPO.semanticModelId());
          MetadataObject schemaObj = MetadataObjects.parent(modelObj);
          if (schemaObj != null) {
            objectAccess.registerTarget(schemaObj, metricPO.schemaId());
            MetadataObject catalogObj = MetadataObjects.parent(schemaObj);
            if (catalogObj != null) {
              objectAccess.registerTarget(catalogObj, metricPO.catalogId());
            }
          }
          result.add(
              new ResolvedBinding(
                  row.getTermId(), TermBinding.usedBy(modelObj, metricPO.metricName())));
        }
      } else {
        MetadataObject obj =
            objectsByType.getOrDefault(resolutionType(type), Map.of()).get(row.getTargetId());
        if (obj != null) {
          if (type != TargetType.COLUMN) {
            objectAccess.registerTarget(obj, row.getTargetId());
          }
          TermBinding binding =
              type == TargetType.VIEW_COLUMN
                  ? TermBinding.implementedByViewColumn(obj, row.getViewColumnName())
                  : TermBinding.implementedBy(obj);
          result.add(new ResolvedBinding(row.getTermId(), binding));
        }
      }
    }
    return result;
  }

  @SuppressWarnings("UnusedVariable") // Error Prone treats private record components as unused.
  private record BindingEndpoint(NameIdentifier ident, EntityType type, NamespacedEntityId ids) {}

  private static NoSuchMetadataObjectException missingTarget(
      MetadataObject object, NotFoundException missing) {
    return new NoSuchMetadataObjectException(
        missing, "Metadata object %s does not exist", object.fullName());
  }

  private static NameIdentifier canonicalTarget(String metalake, MetadataObject object) {
    NameIdentifier raw = MetadataObjectUtil.toEntityIdent(metalake, object);
    if (object.type() == MetadataObject.Type.CATALOG) {
      return raw;
    }
    GravitinoEnv env = GravitinoEnv.getInstance();
    return CapabilityHelpers.normalizeMetadataIdentifier(
        raw,
        Capability.Scope.valueOf(object.type().name()),
        env.catalogManager(),
        env::entityStore);
  }

  private BindingEndpoint prepareReadEndpoint(
      String metalake, MetadataObject object, TargetType requested) {
    GlossaryBindingAccess access = GlossaryBindingAccess.forRequest(metalake, authorizationEnabled);
    boolean canUseObject = access.canReadTarget(object);
    if (object.type() == MetadataObject.Type.COLUMN) {
      // COLUMN does not encode its parent type. Check access before loading a catalog,
      // then enforce the selected parent again using its snapshot identity.
      MetadataObject view = MetadataObjects.parse(object.parent(), MetadataObject.Type.VIEW);
      if (canUseObject || access.canReadTarget(view)) {
        BindingEndpoint endpoint = registeredColumnEndpoint(metalake, object, view, canUseObject);
        if (endpoint != null) {
          // If the table check failed, the view check already passed above.
          if (endpoint.type() == EntityType.COLUMN || !canUseObject || access.canReadTarget(view)) {
            return endpoint;
          }
          canUseObject = false;
        }
      }
    }
    if (!canUseObject) {
      throw new ForbiddenException("Caller lacks read access to target %s", object.fullName());
    }
    // The column probe already ruled out a registered target.
    return object.type() == MetadataObject.Type.COLUMN
        ? importEndpoint(metalake, object, EntityType.COLUMN)
        : prepareEndpoint(metalake, object, requested);
  }

  @Nullable
  private static BindingEndpoint registeredColumnEndpoint(
      String metalake, MetadataObject column, MetadataObject view, boolean canUseTable) {
    RelationalEntityStoreIdResolver resolver = new RelationalEntityStoreIdResolver();
    try {
      NameIdentifier table;
      if (canUseTable) {
        // Resolve a registered table column in one pass. Its canonical parent already
        // includes any physical table name mapping made by the catalog.
        NameIdentifier ident = canonicalTarget(metalake, column);
        try {
          return new BindingEndpoint(
              ident, EntityType.COLUMN, resolver.getEntityIds(ident, EntityType.COLUMN));
        } catch (NoSuchEntityException missingColumn) {
          table = NameIdentifier.of(ident.namespace().levels());
        }
      } else {
        table = canonicalTarget(metalake, GlossaryBindingAccess.normalizeTarget(column));
      }
      // A registered table wins even when it lacks this column.
      resolver.getEntityId(table, EntityType.TABLE);
      return null;
    } catch (NoSuchEntityException missingTable) {
      NameIdentifier ident = canonicalTarget(metalake, view);
      try {
        return new BindingEndpoint(
            ident, EntityType.VIEW, resolver.getEntityIds(ident, EntityType.VIEW));
      } catch (NoSuchEntityException missingView) {
        // Preserve cold registration for table columns only.
        return null;
      }
    } catch (NotFoundException missing) {
      throw missingTarget(column, missing);
    }
  }

  private static TargetType requestedType(MetadataObject object, @Nullable String childName) {
    Preconditions.checkArgument(object != null, "Bound object cannot be null");
    if (childName == null) {
      return TargetType.fromMetadataObjectType(object.type());
    }
    Preconditions.checkArgument(StringUtils.isNotBlank(childName), "Child name cannot be blank");
    return switch (object.type()) {
      case VIEW -> TargetType.VIEW_COLUMN;
      case SEMANTIC_MODEL -> TargetType.METRIC;
      default -> throw new IllegalArgumentException("Expected a view or semantic model");
    };
  }

  private static TargetType bindingType(TargetType requested, BindingEndpoint endpoint) {
    return requested == TargetType.COLUMN && endpoint.type() == EntityType.VIEW
        ? TargetType.VIEW_COLUMN
        : requested;
  }

  // Check the current output list only inside the read snapshot or after locking the view.
  private static String viewColumnName(
      BindingEndpoint endpoint,
      TargetType type,
      MetadataObject target,
      @Nullable String childName) {
    if (type != TargetType.VIEW_COLUMN) {
      return "";
    }
    String output = childName == null ? target.name() : childName;
    if (Arrays.stream(ViewMetaService.getInstance().getViewByIdentifier(endpoint.ident()).columns())
        .noneMatch(column -> column.name().equals(output))) {
      throw new NoSuchMetadataObjectException(
          "View column %s does not exist in %s", output, endpoint.ident());
    }
    EntityFieldLimits.checkMaxLength(
        output, EntityFieldLimits.MAX_COLUMN_NAME_LENGTH, "output column name", EntityType.VIEW);
    return output;
  }

  // A cold registration may import catalog metadata and take tree locks. Finish it before
  // opening a write transaction or read snapshot. Only the fenced identity can be written.
  private static BindingEndpoint prepareEndpoint(
      String metalake, MetadataObject object, TargetType requested) {
    RelationalEntityStoreIdResolver resolver = new RelationalEntityStoreIdResolver();
    EntityType type = MetadataObjectUtil.toEntityType(object);
    try {
      NameIdentifier ident = canonicalTarget(metalake, object);
      try {
        return new BindingEndpoint(ident, type, resolver.getEntityIds(ident, type));
      } catch (NoSuchEntityException missing) {
        if (type == EntityType.CATALOG
            || type == EntityType.SEMANTIC_MODEL
            || requested == TargetType.VIEW_COLUMN) {
          throw missing;
        }
      }
    } catch (NotFoundException missing) {
      throw missingTarget(object, missing);
    }
    return importEndpoint(metalake, object, type);
  }

  private static BindingEndpoint importEndpoint(
      String metalake, MetadataObject object, EntityType type) {
    try {
      MetadataObjectUtil.checkMetadataObject(metalake, object);
      NameIdentifier ident = canonicalTarget(metalake, object);
      return new BindingEndpoint(
          ident, type, new RelationalEntityStoreIdResolver().getEntityIds(ident, type));
    } catch (NotFoundException missing) {
      throw missingTarget(object, missing);
    }
  }

  private static long resolveTargetId(
      long entityId,
      MetadataObject targetObject,
      TargetType targetType,
      @Nullable String metricName) {
    if (targetType == TargetType.METRIC) {
      SemanticModelMetricPO metric =
          SessionUtils.getWithoutCommit(
              SemanticModelMetricMapper.class,
              mapper -> mapper.selectSemanticModelMetricByModelIdAndName(entityId, metricName));
      if (metric == null) {
        throw new NoSuchMetadataObjectException(
            "Metric %s does not exist in semantic model %s", metricName, targetObject.fullName());
      }
      return metric.metricId();
    }
    return entityId;
  }

  private static List<String> normalizeTermNames(@Nullable String[] names) {
    if (names == null || names.length == 0) {
      return List.of();
    }
    List<String> result = new ArrayList<>(names.length);
    for (String name : names) {
      Preconditions.checkArgument(StringUtils.isNotBlank(name), "Term name cannot be blank");
      result.add(name);
    }
    return result;
  }

  /** Definition and visible direct relationship identities from one exact business version. */
  public record TermRevision(
      GlossaryTermEntity term,
      Set<Long> broader,
      Set<Long> related,
      Set<Long> contains,
      @Nullable Long replacedBy) {}

  /** Lists accessible business versions newest first for a stable term identity. */
  public List<Long> listTermRevisions(String metalake, long termId) {
    return listTermRevisions(metalake, termId, null, Integer.MAX_VALUE);
  }

  /**
   * Returns at most limit visible version IDs in descending order. Pass null for the first page and
   * its last returned ID as the exclusive cursor for the next page.
   */
  public List<Long> listTermRevisions(
      String metalake, long termId, @Nullable Long beforeRevisionId, int limit) {
    return listTermRevisions(metalake, lake -> termId, beforeRevisionId, limit);
  }

  /** Lists visible history by current live name or the reserved name of an unpublished create. */
  public List<Long> listTermRevisions(
      String metalake, String name, @Nullable Long beforeRevisionId, int limit) {
    return listTermRevisions(metalake, historyIdentity(metalake, name), beforeRevisionId, limit);
  }

  private List<Long> listTermRevisions(
      String metalake, LongUnaryOperator resolveId, @Nullable Long beforeRevisionId, int limit) {
    Preconditions.checkArgument(limit > 0, "limit must be positive");
    Preconditions.checkArgument(
        beforeRevisionId == null || beforeRevisionId > 0, "beforeRevisionId must be positive");
    return readHistory(
        metalake,
        resolveId,
        (mapper, head) -> {
          long termId = head.getTermId();
          long upper =
              beforeRevisionId == null
                  ? head.getLastRevision()
                  : Math.min(head.getLastRevision(), beforeRevisionId - 1);
          if (!authorizationEnabled && readable == ALL_TERMS)
            return mapper.listRevisionIdsByTermId(termId, upper, limit);
          List<Long> result = new ArrayList<>();
          GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
          Map<Long, Long> currentUserIds = new HashMap<>();
          boolean hideCandidate = historyCandidateHidden(metalake, mapper, head, access);
          while (upper > 0 && result.size() < limit) {
            int batchSize = Math.min(100, Math.max(limit - result.size(), 16));
            List<Revision> rows = mapper.listRevisionsByTermId(termId, upper, batchSize);
            for (Revision row : rows) {
              if (canReadTermRevision(metalake, head, row, access, currentUserIds, hideCandidate)) {
                result.add(row.getRevisionId());
                if (result.size() == limit) break;
              }
            }
            if (rows.size() < batchSize) break;
            upper = rows.get(rows.size() - 1).getRevisionId() - 1;
          }
          return result;
        });
  }

  /**
   * Reads the definition, domain names and direct edges frozen for the exact version. When
   * authorization or visibility filtering is active, deleted or hidden domains and relation targets
   * are omitted.
   */
  public TermRevision getTermRevision(String metalake, long termId, long revisionId) {
    return readTermRevision(
        metalake,
        ignored -> termId,
        revisionId,
        (snapshot, term, access, publication) -> {
          GlossaryTermEntity result =
              revisionView(snapshot, term, access, publication, term.version());
          if (!authorizationEnabled && readable == ALL_TERMS) {
            return new TermRevision(
                result,
                Set.copyOf(snapshot.broader()),
                Set.copyOf(snapshot.related()),
                snapshot.contains(),
                snapshot.replacedBy());
          }
          return new TermRevision(
              result,
              visibleEndpoints(
                  snapshot.definition().getMetalakeId(), term, snapshot.broader(), access),
              visibleEndpoints(
                  snapshot.definition().getMetalakeId(), term, snapshot.related(), access),
              visibleEndpoints(
                  snapshot.definition().getMetalakeId(), term, snapshot.contains(), access),
              snapshot.replacedBy() == null
                      || visibleEndpoints(
                              snapshot.definition().getMetalakeId(),
                              term,
                              Set.of(snapshot.replacedBy()),
                              access)
                          .isEmpty()
                  ? null
                  : snapshot.replacedBy());
        });
  }

  /**
   * Submits an exact saved draft for review. Only the creator or an authorized editor may submit
   * it.
   */
  public TermPublication submitDraft(String metalake, long termId, long draftRevisionId) {
    Namespace namespace = NamespaceUtil.ofGlossaryTerm(metalake);
    return withLockedHistory(
        namespace,
        ignored -> termId,
        true,
        (mapper, head) -> {
          if (!Objects.equals(head.getCandidateRevision(), draftRevisionId))
            throw staleCandidateConflict();
          Revision row = mapper.getRevisionByTermIdAndRevisionId(termId, draftRevisionId);
          if (!State.DRAFT.name().equals(row.getLifecycle())) throw staleCandidateConflict();
          Snapshot draft = GlossaryTermRevisions.decodeSnapshot(row);
          long lake = draft.definition().getMetalakeId();
          GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
          lockAuthorityDomains(lake, termId, draft, access);
          if (!canReadTermRevision(head, row, access, draft, draft.term(namespace)))
            throw new NoSuchTermException("Glossary draft does not exist");
          GlossaryTermEntity base = null;
          if (head.getPublishedRevision() != null) {
            List<GlossaryTermEntity> live = terms.listTermsByIds(namespace, lake, Set.of(termId));
            if (live.isEmpty()) throw staleCandidateConflict();
            requireFreshCandidate(lake, head, row, draft);
            base = live.get(0);
            if (!draft.domainIds().equals(DOMAINS.domainIds(lake, termId))) {
              TermDomains.checkSingleDomain(draft.domainIds().size());
              String[] destination = draft.currentDomainNames();
              if (destination.length != draft.domainIds().size()) {
                throw new NoSuchDomainException("The proposed governing domain no longer exists");
              }
              requireMoveDestination(
                  access, destination, base.status() != GlossaryTerm.Status.APPROVED);
            }
          } else {
            TermDomains.checkSingleDomain(draft.domainIds().size());
          }
          restoreDraftDefinitionStatus(draft, base);
          if (hasTermVisibilityFilter()) {
            GlossaryTermEntity proposed = draft.term(NamespaceUtil.ofGlossaryTerm(metalake));
            requireVisibleWrite(termId, proposed, head, State.SUBMITTED, base != null);
          }
          return GlossaryTermRevisions.recordTermRevision(
              lake, draft, row.getBaseMetaVersion(), State.SUBMITTED, head.getReservedName());
        });
  }

  /** Publishes exactly the submitted candidate, atomically applying its definition and edges. */
  public TermPublication publishCandidate(String metalake, long termId, long candidateRevisionId) {
    return recordCandidateDecision(metalake, termId, candidateRevisionId, State.PUBLISHED);
  }

  /** Rejects exactly the submitted candidate and leaves the published snapshot in place. */
  public TermPublication rejectCandidate(String metalake, long termId, long candidateRevisionId) {
    return recordCandidateDecision(metalake, termId, candidateRevisionId, State.REJECTED);
  }

  /**
   * Returns an exact submitted revision to draft for editing, using the publication policy's
   * decision authority. The new draft retains the proposal and its name reservation. Decisions
   * targeting the old submission can no longer apply.
   *
   * @param metalake the metalake containing the term
   * @param termId the stable term ID
   * @param candidateRevisionId the submitted business revision
   * @return publication metadata for the new draft
   * @throws TermVersionConflictException if the submission is no longer current or the published
   *     definition or its symmetric relationships changed
   * @throws ForbiddenException if the publication policy or governing domain denies the decision
   */
  public TermPublication returnCandidateToDraft(
      String metalake, long termId, long candidateRevisionId) {
    return recordCandidateDecision(metalake, termId, candidateRevisionId, State.DRAFT);
  }

  static long resolveMetalakeId(String metalake) {
    try {
      return MetalakeMetaService.getInstance().getMetalakeIdByName(metalake);
    } catch (NoSuchEntityException missing) {
      throw new NoSuchMetalakeException(missing, "Metalake %s does not exist", metalake);
    }
  }

  private GlossaryTermEntity alter(
      String metalake,
      String name,
      boolean conditional,
      @Nullable String token,
      TermChange[] changes) {
    Preconditions.checkArgument(
        changes != null && changes.length > 0, "At least one term change is required");
    NameIdentifier ident = NameIdentifierUtil.ofGlossaryTerm(metalake, name);
    if (policy.requiresApproval(metalake)) {
      return terms.withHierarchyLock(
          ident.namespace(),
          lake -> {
            Long id =
                withRevisionMapper(
                    m -> m.findTermIdByReservedName(lake, GlossaryTermNames.key(name)));
            if (id != null) {
              return withRevisionMapper(
                  mapper -> {
                    Head head = mapper.getRevisionHeadByMetalakeAndTermId(lake, id);
                    Revision row =
                        mapper.getRevisionByTermIdAndRevisionId(id, head.getCandidateRevision());
                    if (!canReadTermRevision(metalake, head, row)) throw missingRelationRoot(ident);
                    return editTermCandidate(
                        ident, lake, head, row, null, conditional, token, changes);
                  });
            }
            if (conditional) {
              return editWithPublicationToken(metalake, ident, lake, token, changes);
            }
            return editPublishedTerm(metalake, ident, false, null, changes, true);
          },
          missing -> {
            throw missingRelationRoot(ident);
          });
    }
    return editPublishedTerm(metalake, ident, conditional, token, changes, false);
  }

  private static void requireDeletableStatus(GlossaryTermEntity term) {
    if (term.status() == GlossaryTerm.Status.APPROVED) {
      throw new ForbiddenException("Deprecate the approved glossary term before deleting it");
    }
  }

  // Unpublished creates have a name reservation and revision rows, but no live definition or
  // bindings.
  // The metalake hierarchy mutex serializes deletion with candidate edits and publication.
  private boolean dropUnpublishedTerm(NameIdentifier ident, long lake) {
    String metalake = ident.namespace().level(0);
    return withRevisionMapper(
        mapper -> {
          Long id = mapper.findTermIdByReservedName(lake, GlossaryTermNames.key(ident.name()));
          if (id == null) return false;
          Head head = mapper.getRevisionHeadByMetalakeAndTermId(lake, id);
          Revision row = mapper.getRevisionByTermIdAndRevisionId(id, head.getCandidateRevision());
          Snapshot snapshot = GlossaryTermRevisions.decodeSnapshot(row);
          GlossaryTermEntity term = snapshot.term(ident.namespace());
          GlossaryAccess access = accessForMetalake(metalake);
          lockAuthorityDomains(lake, id, snapshot, access);
          TermPublication publication =
              readablePublication(head, row, access, snapshot, term, null);
          if (publication == null) return false;
          if (!access.canManage(revisionAuthority(access, head, snapshot, term))) {
            throw new ForbiddenException("Deleting a glossary term requires MANAGE_DEFINITIONS");
          }
          GlossaryTermEntity draft =
              revisionView(snapshot, term, access, publication, term.version());
          handler.handle(
              draft,
              null,
              () -> {
                mapper.deleteRevisionsByTermId(id);
                mapper.deleteRevisionHeadByTermId(id);
              });
          return true;
        });
  }

  private GlossaryTermEntity editWithPublicationToken(
      String metalake,
      NameIdentifier ident,
      long lake,
      @Nullable String token,
      TermChange[] changes) {
    GlossaryTermEntity live = relationRoot(ident).term();
    GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
    requireEdit(access, ident, live);
    validateRevisionToken(token);
    if (live.revisionToken().equals(token)) {
      return editPublishedTerm(metalake, ident, true, token, changes, true);
    }
    return withRevisionMapper(
        mapper -> {
          Head head = mapper.getRevisionHeadByMetalakeAndTermId(lake, live.id());
          if (head == null || head.getCandidateRevision() == null) throw staleCandidateConflict();
          Revision row =
              mapper.getRevisionByTermIdAndRevisionId(live.id(), head.getCandidateRevision());
          if (!canReadTermRevision(metalake, head, row, access)) throw missingRelationRoot(ident);
          return editTermCandidate(ident, lake, head, row, live, true, token, changes);
        });
  }

  private GlossaryTermEntity editTermCandidate(
      NameIdentifier ident,
      long lake,
      Head head,
      Revision row,
      @Nullable GlossaryTermEntity live,
      boolean conditional,
      @Nullable String token,
      TermChange[] changes) {
    String metalake = ident.namespace().level(0);
    Snapshot previous = GlossaryTermRevisions.decodeSnapshot(row);
    GlossaryTermEntity term = previous.term(ident.namespace());
    TermPublication publication = GlossaryTermRevisions.toPublicationResult(head, row);
    checkRevision(
        ident, TermEdits.toPublicationView(term, term.domains(), publication), conditional, token);
    if (publication.state() == State.SUBMITTED) {
      throw new TermVersionConflictException(
          "Return the submitted candidate to draft before editing");
    }
    GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
    List<TermChange> content = new ArrayList<>();
    TermRelations relations =
        new TermRelations(lake, term.id(), head.getPublishedRevision() == null);
    relations.replace(previous);
    Long uncheckedReplacement = previous.effectiveReplacement();
    List<TermDomains.Edit> domainEdits = new ArrayList<>();
    Set<String> targetKeys = new HashSet<>();
    for (TermChange change : changes) {
      TermRelations.Edit edge = TermRelations.Edit.from(change);
      TermDomains.Edit domain = TermDomains.Edit.from(change);
      if (edge != null) targetKeys.add(GlossaryTermNames.key(edge.target()));
      if (domain != null) domainEdits.add(domain);
    }
    Map<String, Long> targets = terms.getIdsByKeys(lake, targetKeys);
    Set<Long> termLocks = new HashSet<>(targets.values());
    if (!targetKeys.isEmpty()) {
      termLocks.addAll(previous.broader());
      termLocks.addAll(previous.related());
      termLocks.addAll(previous.contains());
      if (uncheckedReplacement != null) termLocks.add(uncheckedReplacement);
    }
    if (live != null) termLocks.add(live.id());
    Map<Long, GlossaryTermEntity> lockedTerms = terms.lockByIds(ident.namespace(), lake, termLocks);
    if (live != null) {
      live = lockedTerms.get(live.id());
      if (live == null
          || !GlossaryTermNames.key(live.name()).equals(GlossaryTermNames.key(ident.name()))) {
        throw missingRelationRoot(ident);
      }
      requireFreshCandidate(lake, head, row, previous);
    }
    Set<Long> liveMembers = live == null ? Set.of() : DOMAINS.domainIds(lake, term.id());
    Set<Long> endpointDomains =
        access.needsDomainScopes()
            ? DOMAINS.domainIdsForTerms(lake, lockedTerms.keySet())
            : Set.of();
    LockedDomains lockedDomains =
        planCandidateDomains(
            lake, term.id(), liveMembers, previous.domains(), domainEdits, access, endpointDomains);
    TermDomains domains = lockedDomains.plan();
    GlossaryAccess lockedAccess = lockedDomains.access();
    Map<Long, GlossaryTermEntity> referenceTerms =
        endpointDomains.isEmpty()
            ? lockedTerms
            : reloadLockedTerms(ident.namespace(), lake, lockedTerms.keySet());
    Map<RelationType, Map<String, Long>> resolvedReferences = new EnumMap<>(RelationType.class);
    State state = State.SUBMITTED;
    for (TermChange change : changes) {
      TermRelations.Edit edge = TermRelations.Edit.from(change);
      TermDomains.Edit domain = TermDomains.Edit.from(change);
      if (edge != null) {
        // Later assignments in this request displace an endpoint already checked by name.
        if (edge.setsReplacement() && uncheckedReplacement != null) {
          if (uncheckedReplacement.equals(relations.replacement())) {
            checkRetainedReference(lake, term, uncheckedReplacement, lockedAccess);
          }
          uncheckedReplacement = null;
        }
        Map<String, Long> resolved =
            resolvedReferences.computeIfAbsent(edge.type(), ignored -> new HashMap<>());
        String targetKey = GlossaryTermNames.key(edge.target());
        Long removedId = resolved.get(targetKey);
        if (!edge.add() && removedId == null) {
          removedId =
              findSnapshotReference(
                  previous.referenceNames(), relations.targets(edge.type()), edge.target());
        }
        if (!edge.add() && removedId != null) {
          checkRetainedReference(lake, term, removedId, lockedAccess);
          resolved.put(targetKey, removedId);
          relations.edit(edge, removedId);
        } else if (head.getPublishedRevision() == null
            && GlossaryTermNames.key(term.name()).equals(targetKey)) {
          relations.edit(edge, term.id());
        } else {
          GlossaryTermEntity endpoint = referenceTerms.get(targets.get(targetKey));
          if (endpoint == null
              || !targetKey.equals(GlossaryTermNames.key(endpoint.name()))
              || !lockedAccess.canRead(endpoint)
              || !readable.test(endpoint))
            throw new NoSuchTermException("Referenced term does not exist");
          relations.edit(edge, endpoint.id());
          resolved.put(targetKey, endpoint.id());
        }
      } else if (domain == null) {
        if (change instanceof TermChange.SetStatus status)
          state = resolvePublicationState(true, status.getNewStatus());
        content.add(change);
      }
    }
    relations.validate(depthLimit);
    if (live != null) {
      // A destination steward may read the proposal. Editing still requires source authority.
      requireEdit(
          lockedAccess, ident, publishedTerm(lockedAccess, term.namespace(), lake, term.id()));
      if (hasTermVisibilityFilter() && !isVisibleRevision(term, publication)) {
        throw missingRelationRoot(ident);
      }
    } else if (!previous.domains().isEmpty()
        && !canReadTermRevision(head, row, lockedAccess, previous, term)) {
      throw missingRelationRoot(ident);
    }
    boolean isMove = live == null ? domains.changed() : !liveMembers.equals(domains.ids());
    if (!domainEdits.isEmpty() || (state == State.SUBMITTED && (live == null || isMove))) {
      domains.checkSingleDomain();
    }
    if (isMove) {
      requireMoveDestination(
          lockedAccess,
          domains.names(),
          live == null || live.status() != GlossaryTerm.Status.APPROVED);
    }
    boolean domainsChanged = domains.changed() || !previous.domainIds().equals(domains.ids());
    GlossaryTermEntity edited =
        TermEdits.apply(
            term,
            content.toArray(new TermChange[0]),
            !previous.related().equals(relations.related())
                || !previous.broader().equals(relations.broader())
                || !previous.contains().equals(relations.targets(RelationType.CONTAINS))
                || !Objects.equals(previous.replacedBy(), relations.replacement()),
            domainsChanged ? domains.names() : null,
            true);
    Preconditions.checkArgument(
        head.getPublishedRevision() != null || edited.status() != GlossaryTerm.Status.DEPRECATED,
        "Omit status to submit a new term or specify DRAFT to save it.");
    String key = GlossaryTermNames.key(edited.name());
    relations.validateRetainedAssignment(edited.status(), previous.effectiveReplacement());
    if (edited == term && state == publication.state()) {
      if (hasTermVisibilityFilter()) {
        requireVisible(ident, TermEdits.toPublicationView(term, term.domains(), publication));
      }
      terms.validateTermNameSynonymsAndSourceRef(edited);
      checkTermNameReservation(lake, edited);
      return revisionView(previous, term, lockedAccess, publication, term.version());
    }
    Snapshot next =
        GlossaryTermRevisions.captureSnapshot(
            lake,
            edited,
            domains.ids(),
            relations.broader(),
            relations.related(),
            relations.targets(RelationType.CONTAINS),
            relations.replacement());
    if (state == State.SUBMITTED) {
      restoreDraftDefinitionStatus(next, live);
    }
    relations.validateCandidateLinks(GlossaryTerm.Status.valueOf(next.definition().getStatus()));
    next =
        next.withCandidateReferenceNames(
            previous.referenceNames(), previous.baseRelated(), previous.creatorUserId());
    next.definition().setCurrentVersion(Math.incrementExact(row.getBaseMetaVersion()));
    GlossaryTermEntity proposed = next.term(ident.namespace());
    requireVisibleWrite(ident, proposed, head, state, live != null);
    terms.validateTermNameSynonymsAndSourceRef(edited);
    checkTermNameReservation(lake, edited);
    TermPublication result =
        GlossaryTermRevisions.recordTermRevision(
            lake,
            next,
            row.getBaseMetaVersion(),
            state,
            head.getPublishedRevision() == null ? key : null);
    return visibleDomains(
        TermEdits.toPublicationView(proposed, domains.names(), result), lockedAccess);
  }

  private GlossaryTermEntity editPublishedTerm(
      String metalake,
      NameIdentifier ident,
      boolean conditional,
      @Nullable String token,
      TermChange[] changes,
      boolean approval) {
    TermChange[] request = changes.clone();
    List<TermRelations.Edit> edits = new ArrayList<>();
    List<TermDomains.Edit> domainEdits = new ArrayList<>();
    List<TermChange> content = new ArrayList<>();
    GlossaryTerm.Status requestedStatus = null;
    for (TermChange change : request) {
      TermRelations.Edit edit = TermRelations.Edit.from(change);
      TermDomains.Edit domainEdit = TermDomains.Edit.from(change);
      if (edit != null) {
        edits.add(edit);
      } else if (domainEdit != null) {
        domainEdits.add(domainEdit);
      } else {
        content.add(change);
        // Under approval DRAFT saves a candidate without changing its definition status.
        if (change instanceof TermChange.SetStatus status
            && (!approval || status.getNewStatus() == GlossaryTerm.Status.DEPRECATED)) {
          requestedStatus = status.getNewStatus();
        }
      }
    }
    GlossaryTerm.Status finalStatus = requestedStatus;
    if (!edits.isEmpty() || finalStatus != null) {
      return terms.withHierarchyLock(
          ident.namespace(),
          lake -> {
            GlossaryTermEntity root = relationRoot(ident).term();
            GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
            return withRelationPlan(
                lake,
                root,
                edits,
                domainEdits,
                access,
                false,
                approval,
                finalStatus,
                locked -> {
                  requireEdit(access, ident, locked);
                  checkRevision(ident, locked, conditional, token);
                },
                (locked, plan, lockedDomains) ->
                    applyChanges(
                        approval,
                        ident,
                        locked,
                        content.toArray(new TermChange[0]),
                        plan,
                        lockedDomains.plan(),
                        lockedDomains.access()));
          },
          missing -> {
            throw missingRelationRoot(ident);
          });
    }
    return terms.withLockedTerm(
        ident,
        TermEdits.needsHierarchyLock(request),
        locked -> {
          GlossaryTermEntity before =
              locked.orElseThrow(() -> new NoSuchTermException("Term %s does not exist", ident));
          GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
          requireEdit(access, ident, before);
          checkRevision(ident, before, conditional, token);
          LockedDomains lockedDomains =
              domainEdits.isEmpty() && before.domains().length == 0
                  ? new LockedDomains(null, access)
                  : planDomains(lakeOf(ident), before, domainEdits, access, approval, Set.of());
          return applyChanges(
              approval,
              ident,
              before,
              content.toArray(new TermChange[0]),
              null,
              lockedDomains.plan(),
              lockedDomains.access());
        });
  }

  private void requireEdit(GlossaryAccess access, NameIdentifier ident, GlossaryTermEntity term) {
    if (!access.canRead(term)) {
      throw missingRelationRoot(ident);
    }
    requireVisible(ident, term);
    // Draft visibility already required edit access, including any live owner lookup.
    if (term.status() != GlossaryTerm.Status.DRAFT && !access.canEdit(term)) {
      throw new ForbiddenException(
          "Editing a glossary term requires MANAGE_DEFINITIONS or ownership with CREATE_DEFINITION");
    }
  }

  private static void requireStatusAuthority(
      GlossaryAccess access, GlossaryTermEntity term, GlossaryTerm.Status status) {
    if (status != GlossaryTerm.Status.DRAFT && !access.canManage(term)) {
      throw new ForbiddenException(
          "Approving or deprecating a glossary term requires MANAGE_DEFINITIONS");
    }
  }

  private void checkRevision(
      NameIdentifier ident,
      GlossaryTermEntity before,
      boolean conditional,
      @Nullable String token) {
    if (conditional) {
      validateRevisionToken(token);
      if (!before.revisionToken().equals(token)) {
        throw new TermVersionConflictException("Term %s has changed", ident);
      }
    }
  }

  private static void validateRevisionToken(@Nullable String token) {
    Preconditions.checkArgument(
        token != null && token.length() == 36 && UUID.fromString(token).toString().equals(token),
        "Malformed glossary revision token");
  }

  private GlossaryTermEntity applyChanges(
      boolean approval,
      NameIdentifier ident,
      GlossaryTermEntity before,
      TermChange[] request,
      @Nullable TermRelations plan,
      @Nullable TermDomains domains,
      GlossaryAccess access) {
    boolean membership = domains != null && domains.changed();
    if (domains != null) {
      // A domain may have been renamed between the initial term read and its domain locks.
      before = withVisibleLockedDomains(ident, before, domains);
    }
    GlossaryTermEntity after =
        TermEdits.apply(
            before,
            request,
            plan != null && plan.changed(),
            membership ? domains.names() : null,
            approval);

    State state = approval ? State.SUBMITTED : State.PUBLISHED;
    for (TermChange change : request) {
      if (change instanceof TermChange.SetStatus status) {
        state = resolvePublicationState(approval, status.getNewStatus());
        if (!approval && status.getNewStatus() != before.status()) {
          requireStatusAuthority(access, before, status.getNewStatus());
          if (membership) {
            requireStatusAuthority(access, after, status.getNewStatus());
          }
        }
      }
    }
    long lake = lakeOf(ident);
    if (plan != null) {
      plan.validateRetainedAssignment(after.status(), null);
    }
    if (before == after && state != State.DRAFT) {
      Head head = withRevisionMapper(m -> m.getRevisionHeadByMetalakeAndTermId(lake, after.id()));
      if (head == null) {
        requireVisibleWrite(ident, after, null, State.PUBLISHED, false);
        head = GlossaryTermRevisions.loadOrCreateRevisionHead(lake, before.id());
      }
      long publishedRevision = head.getPublishedRevision();
      Revision row =
          withRevisionMapper(
              m -> m.getRevisionByTermIdAndRevisionId(after.id(), publishedRevision));
      Snapshot snapshot = GlossaryTermRevisions.decodeSnapshot(row);
      GlossaryTermEntity saved = snapshot.term(ident.namespace());
      TermPublication publication = GlossaryTermRevisions.toPublicationResult(head, row);
      // Bindings can advance the live revision without creating a business version.
      if (hasTermVisibilityFilter()) {
        requireVisible(ident, saved);
        requireVisible(
            ident,
            TermEdits.toPublicationView(saved, saved.domains(), publication, after.version()));
      }
      return revisionView(snapshot, saved, access, publication, after.version());
    }
    Snapshot frozen = captureTermWithRelationships(lake, after, plan, domains);
    if (state == State.SUBMITTED) {
      restoreDraftDefinitionStatus(frozen, before);
    }
    if (approval && plan != null) {
      plan.validateCandidateLinks(GlossaryTerm.Status.valueOf(frozen.definition().getStatus()));
    }
    if (before == after && state == State.DRAFT) {
      frozen.definition().setCurrentVersion(Math.incrementExact(before.version()));
    }
    GlossaryTermEntity proposed = frozen.term(ident.namespace());
    if (hasTermVisibilityFilter()) {
      Head head =
          withRevisionMapper(m -> m.getRevisionHeadByMetalakeAndTermId(lake, proposed.id()));
      requireVisibleWrite(ident, proposed, head, state, true);
    }
    if (approval || TermEdits.needsHierarchyLock(request)) {
      terms.validateTermNameSynonymsAndSourceRef(after);
      checkTermNameReservation(lake, after);
    }
    GlossaryTermRevisions.loadOrCreateRevisionHead(lake, before.id());
    Snapshot snapshot =
        state == State.PUBLISHED
            ? frozen
            : frozen.withCandidateReferenceNames(
                Map.of(), edges.listRelated(lake, after.id()), null);
    if (state == State.PUBLISHED)
      handler.handle(
          before,
          after,
          () -> {
            persistDefinition(ident, after);
            if (plan != null) {
              plan.persist();
            }
            if (membership) {
              domains.persist();
            }
          });
    TermPublication result =
        GlossaryTermRevisions.recordTermRevision(lake, snapshot, before.version(), state, null);
    return visibleDomains(TermEdits.toPublicationView(proposed, after.domains(), result), access);
  }

  GlossaryTermEntity revisionView(
      Snapshot snapshot,
      GlossaryTermEntity term,
      GlossaryAccess access,
      TermPublication publication,
      long revision) {
    String[] domains =
        authorizationEnabled ? snapshot.visibleDomainNames(access::canUseDomain) : term.domains();
    return TermEdits.toPublicationView(term, domains, publication, revision);
  }

  private static void restoreDraftDefinitionStatus(
      Snapshot snapshot, @Nullable GlossaryTermEntity live) {
    // New terms and older saved drafts can carry DRAFT in the definition itself.
    if (GlossaryTerm.Status.DRAFT.name().equals(snapshot.definition().getStatus())) {
      GlossaryTerm.Status status =
          live == null || live.status() == GlossaryTerm.Status.DRAFT
              ? GlossaryTerm.Status.APPROVED
              : live.status();
      snapshot.definition().setStatus(status.name());
    }
  }

  private static State resolvePublicationState(
      boolean requiresApproval, @Nullable GlossaryTerm.Status explicit) {
    if (!requiresApproval) return State.PUBLISHED;
    Preconditions.checkArgument(
        explicit != GlossaryTerm.Status.APPROVED,
        "Omit APPROVED to submit a candidate for publication, or specify DRAFT to save it.");
    return explicit == GlossaryTerm.Status.DRAFT ? State.DRAFT : State.SUBMITTED;
  }

  private static <T> T withRevisionMapper(Function<GlossaryTermRevisionMapper, T> operation) {
    return SessionUtils.getWithoutCommit(GlossaryTermRevisionMapper.class, operation);
  }

  private void checkTermNameReservation(long lake, GlossaryTermEntity term) {
    Long reserved =
        withRevisionMapper(
            m -> m.findTermIdByReservedName(lake, GlossaryTermNames.key(term.name())));
    if (reserved != null && !reserved.equals(term.id()))
      throw new TermAlreadyExistsException("Term name already exists");
  }

  private Snapshot captureTermWithRelationships(
      long lake,
      GlossaryTermEntity term,
      @Nullable TermRelations plan,
      @Nullable TermDomains domains) {
    return GlossaryTermRevisions.captureSnapshot(
        lake,
        term,
        domains == null ? DOMAINS.domainIds(lake, term.id()) : domains.ids(),
        plan == null ? edges.listBroader(lake, term.id()) : plan.broader(),
        plan == null ? edges.listRelated(lake, term.id()) : plan.related(),
        plan == null
            ? edges.neighbors(lake, term.id(), RelationType.CONTAINS, false)
            : plan.targets(RelationType.CONTAINS),
        plan == null ? edges.replacement(lake, term.id()) : plan.replacement());
  }

  private Set<Long> visibleEndpoints(
      long lake, GlossaryTermEntity term, Set<Long> ids, GlossaryAccess access) {
    Set<Long> result = new HashSet<>();
    for (GlossaryTermEntity endpoint : terms.listTermsByIds(term.namespace(), lake, ids)) {
      if (access.canRead(endpoint) && readable.test(endpoint)) result.add(endpoint.id());
    }
    return Set.copyOf(result);
  }

  @FunctionalInterface
  interface VersionProjection<T> {
    T project(
        Snapshot saved,
        GlossaryTermEntity term,
        GlossaryAccess access,
        TermPublication publication);
  }

  <T> T readTermRevision(
      String metalake, String name, long revisionId, VersionProjection<T> projection) {
    return readTermRevision(metalake, historyIdentity(metalake, name), revisionId, projection);
  }

  boolean unrestrictedHistory() {
    return !authorizationEnabled && !hasTermVisibilityFilter();
  }

  private <T> T readTermRevision(
      String metalake,
      LongUnaryOperator resolveId,
      long revisionId,
      VersionProjection<T> projection) {
    Preconditions.checkArgument(revisionId > 0, "version must be positive");
    return readHistory(
        metalake,
        resolveId,
        (mapper, head) -> {
          Revision row = mapper.getRevisionByTermIdAndRevisionId(head.getTermId(), revisionId);
          if (row == null) throw new NoSuchTermException("Glossary revision does not exist");
          Snapshot snapshot = GlossaryTermRevisions.decodeSnapshot(row);
          GlossaryTermEntity term = snapshot.term(NamespaceUtil.ofGlossaryTerm(metalake));
          GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
          boolean hideCandidate =
              !Objects.equals(revisionId, head.getCandidateRevision())
                  && historyCandidateHidden(metalake, mapper, head, access);
          TermPublication publication =
              filterHistoryPublication(
                  term,
                  readablePublication(head, row, access, snapshot, term, null),
                  hideCandidate);
          if (publication == null)
            throw new NoSuchTermException("Glossary revision does not exist");
          return projection.project(snapshot, term, access, publication);
        });
  }

  private boolean historyCandidateHidden(
      String metalake, GlossaryTermRevisionMapper mapper, Head head, GlossaryAccess access) {
    Long candidate = head.getCandidateRevision();
    return hasTermVisibilityFilter()
        && candidate != null
        && !canReadTermRevision(
            metalake,
            head,
            mapper.getRevisionByTermIdAndRevisionId(head.getTermId(), candidate),
            access);
  }

  @Nullable
  private TermPublication filterHistoryPublication(
      GlossaryTermEntity term, @Nullable TermPublication publication, boolean hideCandidate) {
    if (publication == null || !hideCandidate || publication.candidateRevisionId() == null) {
      return publication;
    }
    TermPublication visible =
        new TermPublication(
            publication.termId(),
            publication.revisionId(),
            publication.state(),
            publication.publishedRevisionId(),
            null);
    // An extension can filter on publication pointers as well as on the term's definition.
    return isVisibleRevision(term, visible) ? visible : null;
  }

  private LongUnaryOperator historyIdentity(String metalake, String name) {
    NameIdentifier ident = NameIdentifierUtil.ofGlossaryTerm(metalake, name);
    return lake -> {
      try {
        return terms.getIds(ident).entityId();
      } catch (NoSuchEntityException missing) {
        Long id =
            withRevisionMapper(m -> m.findTermIdByReservedName(lake, GlossaryTermNames.key(name)));
        if (id == null) throw new NoSuchTermException("Glossary term does not exist");
        return id;
      }
    };
  }

  private <T> T readHistory(
      String metalake,
      LongUnaryOperator resolveId,
      BiFunction<GlossaryTermRevisionMapper, Head, T> read) {
    Namespace ns = NamespaceUtil.ofGlossaryTerm(metalake);
    T result =
        SqlSessions.readSnapshot(
            () -> {
              long lake = resolveMetalakeId(metalake);
              long id = resolveId.applyAsLong(lake);
              return withRevisionMapper(
                  mapper -> readScopedVersion(metalake, lake, id, mapper, read, false, false));
            });
    // Only a legacy live term without pointers needs a write transaction for its baseline.
    return result != null ? result : withLockedHistory(ns, resolveId, false, read);
  }

  private <T> T withLockedHistory(
      Namespace ns,
      LongUnaryOperator resolveId,
      boolean requireEditor,
      BiFunction<GlossaryTermRevisionMapper, Head, T> read) {
    return terms.withHierarchyLock(
        ns,
        lake -> {
          long id = resolveId.applyAsLong(lake);
          Set<Long> locks =
              terms.listTermsByIds(ns, lake, Set.of(id)).isEmpty() ? Set.of() : Set.of(id);
          return edges.withHierarchyLock(
              lake,
              locks,
              () ->
                  withRevisionMapper(
                      mapper ->
                          readScopedVersion(
                              ns.level(0), lake, id, mapper, read, true, requireEditor)));
        });
  }

  @Nullable
  private <T> T readScopedVersion(
      String metalake,
      long lake,
      long id,
      GlossaryTermRevisionMapper mapper,
      BiFunction<GlossaryTermRevisionMapper, Head, T> read,
      boolean mayInitialize,
      boolean requireEditor) {
    List<GlossaryTermEntity> live =
        terms.listTermsByIds(NamespaceUtil.ofGlossaryTerm(metalake), lake, Set.of(id));
    Head head = mapper.getRevisionHeadByMetalakeAndTermId(lake, id);
    if (live.isEmpty()) {
      if (head == null
          || head.getPublishedRevision() != null
          || !canReadTermRevision(
              metalake, head, mapper.getRevisionByTermIdAndRevisionId(id, head.getLastRevision())))
        throw new NoSuchTermException("Glossary term does not exist");
    } else {
      GlossaryTermEntity current = live.get(0);
      GlossaryAccess access = GlossaryAccess.forRequest(metalake, authorizationEnabled);
      if (!readable.test(current) || (requireEditor && !access.canEdit(current)))
        throw new NoSuchTermException("Glossary term does not exist");
      if (!access.canRead(current)) {
        if (head == null || head.getCandidateRevision() == null)
          throw new NoSuchTermException("Glossary term does not exist");
        Revision row = mapper.getRevisionByTermIdAndRevisionId(id, head.getCandidateRevision());
        Snapshot snapshot = GlossaryTermRevisions.decodeSnapshot(row);
        if (!canReviewMove(head, row, access, snapshot, snapshot.term(current.namespace())))
          throw new NoSuchTermException("Glossary term does not exist");
      }
      if (head == null) {
        if (!mayInitialize) return null;
        head = GlossaryTermRevisions.loadOrCreateRevisionHead(lake, current.id());
      }
    }
    return read.apply(mapper, head);
  }

  private boolean canReadTermRevision(String metalake, Head head, Revision row) {
    return canReadTermRevision(
        metalake, head, row, GlossaryAccess.forRequest(metalake, authorizationEnabled));
  }

  private boolean canReadTermRevision(
      String metalake, Head head, Revision row, GlossaryAccess access) {
    return canReadTermRevision(metalake, head, row, access, null, false);
  }

  private boolean canReadTermRevision(
      String metalake,
      Head head,
      Revision row,
      GlossaryAccess access,
      @Nullable Map<Long, Long> currentUserIds,
      boolean hideCandidate) {
    Snapshot snapshot = GlossaryTermRevisions.decodeSnapshot(row);
    GlossaryTermEntity term = snapshot.term(NamespaceUtil.ofGlossaryTerm(metalake));
    return canReadTermRevision(head, row, access, snapshot, term, currentUserIds, hideCandidate);
  }

  private boolean canReadTermRevision(
      Head head, Revision row, GlossaryAccess access, Snapshot snapshot, GlossaryTermEntity term) {
    return canReadTermRevision(head, row, access, snapshot, term, null, false);
  }

  private boolean canReadTermRevision(
      Head head,
      Revision row,
      GlossaryAccess access,
      Snapshot snapshot,
      GlossaryTermEntity term,
      @Nullable Map<Long, Long> currentUserIds,
      boolean hideCandidate) {
    if (hasTermVisibilityFilter()) {
      return filterHistoryPublication(
              term,
              readablePublication(head, row, access, snapshot, term, currentUserIds),
              hideCandidate)
          != null;
    }
    return canAccessTermRevision(head, row, access, snapshot, term, currentUserIds);
  }

  @Nullable
  private TermPublication readablePublication(
      Head head,
      Revision row,
      GlossaryAccess access,
      Snapshot snapshot,
      GlossaryTermEntity term,
      @Nullable Map<Long, Long> currentUserIds) {
    if (!canAccessTermRevision(head, row, access, snapshot, term, currentUserIds)) return null;
    TermPublication publication = GlossaryTermRevisions.toPublicationResult(head, row);
    if (publication.candidateRevisionId() != null
        && publication.publishedRevisionId() != null
        && publication.state() == State.PUBLISHED
        && !access.canEdit(revisionAuthority(access, head, snapshot, term))) {
      publication =
          new TermPublication(
              term.id(),
              row.getRevisionId(),
              State.PUBLISHED,
              publication.publishedRevisionId(),
              null);
    }
    return !hasTermVisibilityFilter() || isVisibleRevision(term, publication) ? publication : null;
  }

  private boolean canAccessTermRevision(
      Head head,
      Revision row,
      GlossaryAccess access,
      Snapshot snapshot,
      GlossaryTermEntity term,
      @Nullable Map<Long, Long> currentUserIds) {
    if (access.lakeViewDenied()) return false;
    GlossaryTermEntity authority = revisionAuthority(access, head, snapshot, term);
    if (State.PUBLISHED.name().equals(row.getLifecycle())) {
      // A steward who can only review the move cannot read the source term's published history.
      return term.status() == GlossaryTerm.Status.DRAFT
          ? access.canEdit(authority)
          : access.canRead(authority);
    }
    if (head.getPublishedRevision() != null) {
      return access.canEdit(authority) || canReviewMove(head, row, access, snapshot, term);
    }
    if (access.canManage(authority)) return true;
    String currentUser = PrincipalUtils.getCurrentUserName();
    if (!term.auditInfo().creator().equals(currentUser)) return false;
    if (!access.canCreate(List.of(authority.domains()))) return false;
    long metalakeId = snapshot.definition().getMetalakeId();
    Long currentUserId;
    if (currentUserIds != null && currentUserIds.containsKey(metalakeId)) {
      currentUserId = currentUserIds.get(metalakeId);
    } else {
      currentUserId =
          SessionUtils.getWithoutCommit(
              UserMetaMapper.class,
              m -> m.selectUserIdByMetalakeIdAndName(metalakeId, currentUser));
      if (currentUserIds != null) {
        currentUserIds.put(metalakeId, currentUserId);
      }
    }
    return currentUserId != null && currentUserId.equals(snapshot.creatorUserId());
  }

  private boolean canReviewMove(
      Head head,
      Revision row,
      GlossaryAccess access,
      Snapshot snapshot,
      GlossaryTermEntity proposed) {
    if (!Objects.equals(head.getCandidateRevision(), row.getRevisionId())
        || !State.SUBMITTED.name().equals(row.getLifecycle())) return false;
    String[] destination = snapshot.currentDomainNames();
    return destination.length == snapshot.domainIds().size()
        && access.canManage(TermEdits.withDomains(proposed, destination));
  }

  private GlossaryTermEntity revisionAuthority(
      GlossaryAccess access, Head head, Snapshot snapshot, GlossaryTermEntity term) {
    if (!access.needsDomainScopes()) return term;
    if (head.getPublishedRevision() == null) {
      return TermEdits.withDomains(term, snapshot.currentDomainNames());
    }
    return publishedTerm(
        access, term.namespace(), snapshot.definition().getMetalakeId(), term.id());
  }

  private GlossaryTermEntity publishedTerm(
      GlossaryAccess access, Namespace ns, long lake, long termId) {
    return access.publishedTerm(
        termId,
        () ->
            terms.listTermsByIds(ns, lake, Set.of(termId)).stream()
                .findFirst()
                .orElseThrow(() -> new NoSuchTermException("Glossary term does not exist")));
  }

  // The caller holds the term or unpublished version head lock. A domain can still move or
  // be renamed until its own row is locked. Resolve privileges only after acquiring these locks.
  private static void lockAuthorityDomains(
      long lake, long termId, @Nullable Snapshot candidate, GlossaryAccess access) {
    if (!access.needsDomainScopes()) return;
    Set<Long> members = DOMAINS.domainIds(lake, termId);
    Set<Long> candidateIds = candidate == null ? Set.of() : candidate.domainIds();
    if (!members.isEmpty() || !candidateIds.isEmpty()) {
      DOMAINS.lockDomains(lake, members, candidateIds, Set.of(), ignored -> {});
    }
  }

  private TermPublication recordCandidateDecision(
      String metalake, long termId, long candidateRevisionId, State outcome) {
    if (!policy.canPublishOrRejectCandidate(metalake, termId, candidateRevisionId))
      throw new ForbiddenException("Publication decision is not authorized");
    Namespace ns = NamespaceUtil.ofGlossaryTerm(metalake);
    return terms.withHierarchyLock(
        ns,
        lake ->
            withRevisionMapper(
                mapper -> {
                  Head head = mapper.getRevisionHeadByMetalakeAndTermId(lake, termId);
                  if (head == null
                      || !Objects.equals(head.getCandidateRevision(), candidateRevisionId))
                    throw staleCandidateConflict();
                  Revision row =
                      mapper.getRevisionByTermIdAndRevisionId(termId, candidateRevisionId);
                  if (!State.SUBMITTED.name().equals(row.getLifecycle()))
                    throw staleCandidateConflict();
                  Snapshot snapshot = GlossaryTermRevisions.decodeSnapshot(row, mapper);
                  Set<Long> locks = new HashSet<>();
                  if (outcome == State.PUBLISHED) {
                    locks.addAll(snapshot.related());
                    locks.addAll(snapshot.broader());
                    locks.addAll(snapshot.contains());
                    if (snapshot.replacedBy() != null) locks.add(snapshot.replacedBy());
                  }
                  if (head.getPublishedRevision() != null) {
                    if (terms.listTermsByIds(ns, lake, Set.of(termId)).isEmpty()) {
                      throw new NoSuchTermException("Glossary term %s does not exist", termId);
                    }
                    locks.add(termId);
                    if (outcome == State.PUBLISHED) {
                      locks.addAll(edges.listBroader(lake, termId));
                      locks.addAll(edges.listRelated(lake, termId));
                      locks.addAll(edges.neighbors(lake, termId, RelationType.CONTAINS, false));
                      locks.addAll(edges.neighbors(lake, termId, RelationType.REPLACED_BY, false));
                    }
                  }
                  boolean[] lockedEntered = {false};
                  try {
                    return edges.withHierarchyLock(
                        lake,
                        locks,
                        () -> {
                          lockedEntered[0] = true;
                          SessionUtils.clearSessionCache();
                          Head locked = mapper.getRevisionHeadByMetalakeAndTermId(lake, termId);
                          if (!Objects.equals(locked.getCandidateRevision(), candidateRevisionId))
                            throw staleCandidateConflict();
                          GlossaryTermEntity after = snapshot.term(ns);
                          Long published =
                              outcome == State.PUBLISHED
                                  ? Long.valueOf(candidateRevisionId)
                                  : locked.getPublishedRevision();
                          TermPublication decision =
                              outcome == State.DRAFT
                                  ? GlossaryTermRevisions.nextPublication(
                                      termId, locked, outcome, false)
                                  : new TermPublication(
                                      termId, candidateRevisionId, outcome, published, null);
                          if (hasTermVisibilityFilter()
                              && !isVisibleRevision(
                                  after, GlossaryTermRevisions.toPublicationResult(locked, row)))
                            throw new NoSuchTermException("Glossary term does not exist");
                          GlossaryAccess access =
                              GlossaryAccess.forRequest(metalake, authorizationEnabled);
                          Map<Long, DomainPO> publicationDomains = Map.of();
                          if (outcome == State.PUBLISHED) {
                            Set<Long> authorityDomains = DOMAINS.domainIds(lake, termId);
                            if (access.needsDomainScopes()) {
                              authorityDomains.addAll(DOMAINS.domainIdsForTerms(lake, locks));
                            }
                            publicationDomains =
                                DOMAINS.lockDomains(
                                    lake,
                                    authorityDomains,
                                    snapshot.domainIds(),
                                    Set.of(),
                                    ignored -> {});
                          } else {
                            lockAuthorityDomains(lake, termId, snapshot, access);
                          }
                          GlossaryTermEntity before = null;
                          if (locked.getPublishedRevision() != null
                              && (outcome == State.PUBLISHED || hasTermVisibilityFilter())) {
                            before = publishedTerm(access, ns, lake, termId);
                            if (!readable.test(before)) {
                              throw new NoSuchTermException("Glossary term does not exist");
                            }
                          }
                          String publishedSnapshot = null;
                          if (outcome == State.PUBLISHED) {
                            // Binding changes may have advanced the live row since submission.
                            long liveVersion =
                                before == null ? 1 : Math.incrementExact(before.version());
                            if (liveVersion != after.version()) {
                              snapshot.definition().setCurrentVersion(liveVersion);
                              after = snapshot.term(ns);
                              publishedSnapshot = snapshot.encode();
                            }
                          }
                          if (hasTermVisibilityFilter() && !isVisibleRevision(after, decision)) {
                            throw new NoSuchTermException("Glossary term does not exist");
                          }
                          String[] destination = snapshot.currentDomainNames();
                          boolean missingDestination =
                              destination.length != snapshot.domainIds().size();
                          if (locked.getPublishedRevision() != null
                              && missingDestination
                              && outcome == State.PUBLISHED) {
                            throw new NoSuchDomainException(
                                "The proposed governing domain no longer exists");
                          }
                          GlossaryTermEntity decisionTarget =
                              missingDestination && outcome != State.PUBLISHED
                                  ? revisionAuthority(access, locked, snapshot, after)
                                  : TermEdits.withDomains(after, destination);
                          if (!access.canManage(decisionTarget)) {
                            throw new ForbiddenException(
                                "Deciding a glossary candidate requires MANAGE_DEFINITIONS");
                          }
                          if (outcome != State.REJECTED && locked.getPublishedRevision() != null) {
                            requireFreshCandidate(lake, locked, row, snapshot);
                          }
                          if (outcome == State.DRAFT) {
                            return GlossaryTermRevisions.recordTermRevision(
                                lake,
                                snapshot,
                                row.getBaseMetaVersion(),
                                State.DRAFT,
                                locked.getReservedName());
                          }
                          if (outcome == State.PUBLISHED) {
                            persistCandidateAsLiveTerm(
                                metalake,
                                lake,
                                before,
                                snapshot,
                                after,
                                decision,
                                access,
                                publicationDomains);
                          }
                          locked.setPublishedRevision(decision.publishedRevisionId());
                          locked.setCandidateRevision(null);
                          locked.setReservedName(null);
                          mapper.updateRevisionLifecycle(
                              termId, candidateRevisionId, outcome.name(), publishedSnapshot);
                          mapper.updateRevisionHead(locked);
                          return decision;
                        });
                  } catch (NoSuchEntityException missing) {
                    if (!lockedEntered[0]) {
                      throw new NoSuchTermException(
                          missing, "Referenced term is no longer visible");
                    }
                    throw missing;
                  }
                }));
  }

  private void persistCandidateAsLiveTerm(
      String metalake,
      long lake,
      @Nullable GlossaryTermEntity before,
      Snapshot snapshot,
      GlossaryTermEntity after,
      TermPublication decision,
      GlossaryAccess access,
      Map<Long, DomainPO> domainRows) {
    long id = after.id();
    TermRelations relations = new TermRelations(lake, id, before == null);
    Long successor = snapshot.effectiveReplacement();
    if (before != null
        && before.status() != GlossaryTerm.Status.DEPRECATED
        && successor != null
        && successor.equals(relations.replacement())) {
      // Reactivating a legacy row skips the normal edge insertion and its validation.
      checkRetainedReference(lake, before, successor, access);
      edges.validateProposedEdge(lake, id, successor, RelationType.REPLACED_BY, after.status());
    }
    relations.replace(snapshot);
    Set<Long> changedEndpoints = relations.changedEndpointsToAuthorize();
    if (!visibleEndpoints(lake, after, changedEndpoints, access).equals(changedEndpoints))
      throw new NoSuchTermException("Referenced term is no longer visible");
    relations.validate(depthLimit);
    Set<Long> current = before == null ? Set.of() : DOMAINS.domainIds(lake, id);
    GlossaryAccess lockedAccess = access.forLockedTerm(id);
    Map<Long, String> oldNames = new HashMap<>(), newNames = new HashMap<>();
    for (long domain : current) {
      DomainPO target = domainRows.get(domain);
      oldNames.put(domain, target.domainName());
    }
    for (long domain : snapshot.domainIds()) {
      DomainPO target = domainRows.get(domain);
      String frozenName = snapshot.domains().get(domain);
      if (target == null) {
        throw new NoSuchDomainException("Domain %s does not exist", frozenName);
      }
      if (before == null) {
        if (!Domain.GENERAL.equals(target.domainName()))
          requireAccessToResolvedDomain(frozenName, target, lockedAccess);
        lockedAccess.requireCreate(List.of(target.domainName()));
      }
      newNames.put(domain, target.domainName());
    }
    TermDomains domains = new TermDomains(lake, id, oldNames);
    domains.replace(newNames);
    if (before == null || domains.changed()) domains.checkSingleDomain();
    if (before != null) {
      before = withVisibleLockedDomains(id, before, domains);
    }
    if (before == null && authorizationEnabled) {
      lockCandidateCreator(lake, after.auditInfo().creator(), snapshot.creatorUserId());
    }
    GlossaryTermEntity resolvedAfter = TermEdits.withDomains(after, domains.names());
    if (resolvedAfter != after
        && hasTermVisibilityFilter()
        && !isVisibleRevision(resolvedAfter, decision)) {
      throw new NoSuchTermException("Glossary term %s does not exist", id);
    }
    if (!lockedAccess.canManage(resolvedAfter)) {
      throw new ForbiddenException("Publishing a glossary term requires MANAGE_DEFINITIONS");
    }
    checkTermNameReservation(lake, resolvedAfter);
    terms.validateTermNameSynonymsAndSourceRef(resolvedAfter);
    GlossaryTermEntity finalBefore = before;
    handler.handle(
        finalBefore,
        resolvedAfter,
        () -> {
          if (finalBefore == null) persistNewTerm(metalake, resolvedAfter, relations);
          else {
            persistDefinition(finalBefore.nameIdentifier(), resolvedAfter);
            relations.persist();
            domains.persist();
          }
        });
  }

  private void requireFreshCandidate(long lake, Head head, Revision row, Snapshot candidate) {
    // base_meta_version records the live row version the proposal started from. Binding changes
    // advance that row version even when the published definition is unchanged.
    // A later publication gets a higher business revision ID and supersedes the candidate.
    // A peer can change a symmetric RELATED edge without publishing a revision of this term.
    if (head.getPublishedRevision() >= row.getRevisionId()
        || !edges.listRelated(lake, head.getTermId()).equals(candidate.baseRelated())) {
      throw new TermVersionConflictException(
          "The published term changed. Create a new proposal against the current term.");
    }
  }

  private static TermVersionConflictException staleCandidateConflict() {
    return new TermVersionConflictException("The exact submitted candidate is no longer current");
  }

  private static void lockCandidateCreator(long lake, String name, @Nullable Long expectedId) {
    UserPO creator =
        expectedId == null
            ? null
            : SessionUtils.getWithoutCommit(
                UserMetaMapper.class, m -> m.selectUserMetaByIdForShare(expectedId));
    if (creator == null || creator.getMetalakeId() != lake || !name.equals(creator.getUserName())) {
      throw new NoSuchUserException("Original candidate creator %s no longer exists", name);
    }
  }

  @Nullable
  private static Long findSnapshotReference(
      Map<Long, String> names, Set<Long> members, String name) {
    String key = GlossaryTermNames.key(name);
    for (long id : members) {
      String previous = names.get(id);
      if (previous != null && key.equals(GlossaryTermNames.key(previous))) return id;
    }
    return null;
  }

  private void persistNewTerm(
      String metalake, GlossaryTermEntity term, @Nullable TermRelations plan) {
    try {
      terms.insert(term, false);
    } catch (EntityAlreadyExistsException e) {
      throw new TermAlreadyExistsException(e, "Term name or source reference already exists");
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    if (plan != null) {
      plan.persist();
    }
    if (authorizationEnabled) {
      OwnerMetaService.getInstance()
          .setOwner(
              term.nameIdentifier(),
              EntityType.GLOSSARY_TERM,
              NameIdentifierUtil.ofUser(metalake, term.auditInfo().creator()),
              EntityType.USER);
    }
  }

  private void persistDefinition(NameIdentifier ident, GlossaryTermEntity after) {
    try {
      terms.update(ident, (GlossaryTermEntity ignored) -> after);
    } catch (EntityAlreadyExistsException e) {
      throw new TermAlreadyExistsException(e, "Term name or source reference already exists");
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private List<GlossaryTermEntity> loadTerms(String metalake) {
    try {
      return terms.list(NamespaceUtil.ofGlossaryTerm(metalake));
    } catch (NoSuchEntityException e) {
      throw new NoSuchMetalakeException(e, "Metalake %s does not exist", metalake);
    }
  }

  private static long termReadMetalakeId(NameIdentifier ident) {
    try {
      return MetalakeMetaService.getInstance().getMetalakeIdByName(ident.namespace().level(0));
    } catch (NoSuchEntityException missing) {
      throw missingRelationRoot(ident);
    }
  }

  private GlossaryTermEntity requireVisible(NameIdentifier ident, GlossaryTermEntity term) {
    if (!readable.test(term)) {
      throw missingRelationRoot(ident);
    }
    return term;
  }

  private GlossaryTermEntity withVisibleLockedDomains(
      Object requested, GlossaryTermEntity term, TermDomains domains) {
    GlossaryTermEntity locked = TermEdits.withDomains(term, domains.originalNames());
    if (locked != term && !readable.test(locked)) {
      throw new NoSuchTermException("Term %s does not exist", requested);
    }
    return locked;
  }

  private void requireVisibleWrite(
      Object requested,
      GlossaryTermEntity proposed,
      @Nullable Head head,
      State state,
      boolean existingLiveTerm) {
    if (hasTermVisibilityFilter()) {
      TermPublication publication =
          GlossaryTermRevisions.nextPublication(proposed.id(), head, state, existingLiveTerm);
      if (!isVisibleRevision(proposed, publication)) {
        throw new NoSuchTermException("Term %s does not exist", requested);
      }
    }
  }

  private boolean isVisibleRevision(GlossaryTermEntity term, TermPublication publication) {
    return readable.test(term)
        && readable.test(TermEdits.toPublicationView(term, term.domains(), publication));
  }

  private GlossaryTermEntity loadRootForView(
      NameIdentifier ident, long metalakeId, GlossaryAccess access) {
    if (access.lakeViewDenied()) {
      throw missingRelationRoot(ident);
    }
    try {
      return terms.get(ident, metalakeId);
    } catch (NoSuchEntityException missing) {
      throw missingRelationRoot(ident);
    }
  }

  private ScopedTerm relationRoot(NameIdentifier requested) {
    try {
      return terms.getWithMetalakeId(requested);
    } catch (NoSuchEntityException missing) {
      throw missingRelationRoot(requested);
    }
  }

  // A relation caller must receive the same error for missing and unreadable roots.
  private static NoSuchTermException missingRelationRoot(NameIdentifier requested) {
    return new NoSuchTermException("Term %s does not exist", requested);
  }

  record LockedDomains(@Nullable TermDomains plan, GlossaryAccess access) {}

  /**
   * Locks domains after the term rows, checks visibility for newly selected domains, and authorizes
   * the final membership. An editor can remove a known source membership even when it is hidden.
   */
  private LockedDomains planDomains(
      long lake,
      GlossaryTermEntity term,
      List<TermDomains.Edit> edits,
      GlossaryAccess termAccess,
      boolean approval,
      Set<Long> endpoints) {
    long termId = term.id();
    Set<Long> members = term.domains().length == 0 ? Set.of() : DOMAINS.domainIds(lake, termId);
    Set<String> requested = new HashSet<>();
    Set<String> additions = new HashSet<>();
    for (TermDomains.Edit edit : edits) {
      requested.add(edit.domain());
      if (edit.add()) additions.add(edit.domain());
    }
    if (edits.stream().anyMatch(edit -> !edit.add())) requested.add(Domain.GENERAL);
    Set<Long> authorityDomains = new HashSet<>(members);
    if (termAccess.needsDomainScopes()) {
      authorityDomains.addAll(DOMAINS.domainIdsForTerms(lake, endpoints));
    }
    if (authorityDomains.isEmpty() && requested.isEmpty()) {
      return new LockedDomains(new TermDomains(lake, termId, Map.of()), termAccess);
    }
    // Parent changes take the domain row lock. Recheck against the parents observed after locking.
    GlossaryAccess access = termAccess.forLockedTerm(termId);
    Map<String, DomainPO> targets = new HashMap<>();
    Map<Long, DomainPO> locked =
        DOMAINS.lockDomains(
            lake,
            authorityDomains,
            requested,
            domain -> {
              String name = domain.domainName();
              if (!Domain.GENERAL.equals(name)
                  && (additions.contains(name) || !members.contains(domain.domainId())))
                requireVisibleDomain(name, domain, access);
              targets.put(name, domain);
            });
    Map<Long, String> current = new HashMap<>();
    for (long id : members) {
      current.put(id, locked.get(id).domainName());
    }
    TermDomains plan = new TermDomains(lake, termId, current);
    if (!members.isEmpty()) {
      requireEdit(access, term.nameIdentifier(), TermEdits.withDomains(term, plan.originalNames()));
    }
    for (TermDomains.Edit edit : edits) {
      DomainPO target = targets.get(edit.domain());
      plan.edit(edit, target.domainId(), target.domainName());
    }
    if (!edits.isEmpty()) {
      if (plan.ids().isEmpty()) plan.defaultToGeneral(targets.get(Domain.GENERAL).domainId());
      plan.checkSingleDomain();
      if (plan.changed()) {
        requireMoveDestination(
            access, plan.names(), !approval || term.status() != GlossaryTerm.Status.APPROVED);
      }
    }
    return new LockedDomains(plan, access);
  }

  private LockedDomains planCandidateDomains(
      long lake,
      long termId,
      Set<Long> liveMembers,
      Map<Long, String> previousDomains,
      List<TermDomains.Edit> edits,
      GlossaryAccess termAccess,
      Set<Long> endpointDomains) {
    Set<String> requested = new HashSet<>();
    Map<String, Long> snapshotIdsByName = new HashMap<>();
    previousDomains.forEach((id, name) -> snapshotIdsByName.put(name, id));
    for (TermDomains.Edit edit : edits) {
      if (edit.add() || !snapshotIdsByName.containsKey(edit.domain())) requested.add(edit.domain());
    }
    if (edits.stream().anyMatch(edit -> !edit.add())) requested.add(Domain.GENERAL);
    Set<Long> authorityDomains = new HashSet<>(liveMembers);
    authorityDomains.addAll(endpointDomains);
    if (authorityDomains.isEmpty() && previousDomains.isEmpty() && requested.isEmpty()) {
      return new LockedDomains(new TermDomains(lake, termId, Map.of()), termAccess);
    }
    // Parent changes take the domain row lock. Recheck against the parents observed after locking.
    GlossaryAccess access = termAccess.forLockedTerm(termId);
    Map<String, DomainPO> targets = new HashMap<>();
    Map<Long, DomainPO> locked =
        DOMAINS.lockDomains(
            lake,
            authorityDomains,
            previousDomains.keySet(),
            requested,
            domain -> {
              String name = domain.domainName();
              if (!Domain.GENERAL.equals(name)) requireVisibleDomain(name, domain, access);
              targets.put(name, domain);
            });
    Map<Long, String> current = new HashMap<>(previousDomains);
    for (long id : previousDomains.keySet()) {
      DomainPO row = locked.get(id);
      if (row != null) {
        current.put(id, row.domainName());
      }
    }
    TermDomains plan = new TermDomains(lake, termId, current);
    for (TermDomains.Edit edit : edits) {
      // After a name is added in this request, later removals refer to that live identity.
      if (edit.add()) snapshotIdsByName.remove(edit.domain());
      Long originalId = snapshotIdsByName.get(edit.domain());
      DomainPO target = originalId == null ? targets.get(edit.domain()) : locked.get(originalId);
      if (target != null) {
        plan.edit(edit, target.domainId(), target.domainName());
      } else if (!edit.add() && originalId != null) {
        plan.edit(edit, originalId, edit.domain());
      }
    }
    if (!edits.isEmpty() && plan.ids().isEmpty())
      plan.defaultToGeneral(targets.get(Domain.GENERAL).domainId());
    for (long id : plan.ids()) {
      if (!locked.containsKey(id)) {
        throw new NoSuchDomainException("Domain %s does not exist", current.get(id));
      }
    }
    return new LockedDomains(plan, access);
  }

  /**
   * Resolves the domain scope of a list filter: the domain and its visible direct subdomains. A
   * missing domain and a hidden draft domain report the same error.
   */
  Set<Long> domainScope(
      String metalake,
      long metalakeId,
      String name,
      GlossaryAccess access,
      @Nullable TermLookupBudget budget) {
    DomainPO domain = DOMAINS.findDomain(metalakeId, name);
    requireVisibleDomain(name, domain, access);
    Set<Long> scope = new HashSet<>();
    scope.add(domain.domainId());
    if (budget != null) {
      budget.consume(1);
      budget.consume(
          SessionUtils.getWithoutCommit(
              DomainRelMapper.class,
              mapper ->
                  mapper.countLiveChildren(metalakeId, domain.domainId(), budget.remaining() + 1)));
    }
    for (DomainEntity child :
        DomainRelService.getInstance()
            .listSubDomains(NameIdentifierUtil.ofDomain(metalake, domain.domainName()))) {
      if (access.canUseDomain(child)) {
        scope.add(child.id());
      }
    }
    return scope;
  }

  private static void requireMoveDestination(
      GlossaryAccess access, String[] destination, boolean requireCreate) {
    for (String name : destination) {
      if (!Domain.GENERAL.equals(name) && !access.canUseDomain(name)) {
        // A legacy membership retained by removal may have been hidden from the editor.
        throw new ForbiddenException(
            "Selecting a governing domain requires read access to the destination");
      }
    }
    if (requireCreate) access.requireCreate(List.of(destination));
  }

  private static void requireVisibleDomain(
      String name, @Nullable DomainPO domain, GlossaryAccess access) {
    if (domain == null || !name.equals(domain.domainName())) {
      throw new NoSuchDomainException("Domain %s does not exist", name);
    }
    requireAccessToResolvedDomain(name, domain, access);
  }

  private static void requireAccessToResolvedDomain(
      String requestedName, DomainPO domain, GlossaryAccess access) {
    if (!access.canUseDomain(domain.domainName())) {
      if (Domain.Status.DRAFT.name().equals(domain.status())) {
        throw new NoSuchDomainException("Domain %s does not exist", requestedName);
      }
      throw new ForbiddenException("Cannot use domain %s", requestedName);
    }
  }

  /** Returns the term with only the domains the caller can see. Stored membership is unchanged. */
  static GlossaryTermEntity visibleDomains(GlossaryTermEntity term, GlossaryAccess access) {
    String[] domains = term.domains();
    String[] visible = Arrays.stream(domains).filter(access::canUseDomain).toArray(String[]::new);
    return visible.length == domains.length ? term : TermEdits.withDomains(term, visible);
  }

  private static List<GlossaryTermEntity> visibleDomains(
      List<GlossaryTermEntity> terms, GlossaryAccess access) {
    List<GlossaryTermEntity> result = new ArrayList<>(terms.size());
    for (GlossaryTermEntity term : terms) {
      result.add(visibleDomains(term, access));
    }
    return result;
  }

  private static long lakeOf(NameIdentifier ident) {
    return MetalakeMetaService.getInstance().getMetalakeIdByName(ident.namespace().level(0));
  }

  // A retained ID can be removed from the candidate after deletion. A surviving term must be
  // readable.
  private void checkRetainedReference(
      long lake, GlossaryTermEntity root, long target, GlossaryAccess access) {
    for (GlossaryTermEntity endpoint :
        terms.listTermsByIds(root.namespace(), lake, Set.of(target))) {
      if (!access.canRead(endpoint) || !readable.test(endpoint)) {
        throw new NoSuchTermException("Referenced term does not exist");
      }
    }
  }

  @FunctionalInterface
  private interface RelationWrite<T> {
    T apply(GlossaryTermEntity root, @Nullable TermRelations relations, LockedDomains domains);
  }

  private <T> T withRelationPlan(
      long lake,
      GlossaryTermEntity root,
      List<TermRelations.Edit> edits,
      List<TermDomains.Edit> domainEdits,
      GlossaryAccess access,
      boolean creating,
      boolean approval,
      @Nullable GlossaryTerm.Status finalStatus,
      Consumer<GlossaryTermEntity> checkRoot,
      RelationWrite<T> work) {
    if (creating && edits.isEmpty()) {
      return work.apply(
          root, null, planDomains(lake, root, domainEdits, access, approval, Set.of()));
    }
    String rootKey = GlossaryTermNames.key(root.name());
    Set<String> keys = new LinkedHashSet<>();
    for (TermRelations.Edit edit : edits) {
      keys.add(GlossaryTermNames.key(edit.target()));
    }
    keys.remove(rootKey);
    Map<String, Long> targets = terms.getIdsByKeys(lake, keys);
    Set<Long> endpoints = new HashSet<>(targets.values());
    // Earlier 2.0 development builds kept outgoing edges when a term was reapproved.
    // Do not inherit one when that term is deprecated again.
    boolean discardLegacyReplacement = !creating && root.status() != GlossaryTerm.Status.DEPRECATED;
    boolean endDeprecation = finalStatus != null && finalStatus != GlossaryTerm.Status.DEPRECATED;
    if (!creating
        && (discardLegacyReplacement
            || endDeprecation
            || edits.stream().anyMatch(TermRelations.Edit::setsReplacement))) {
      endpoints.addAll(edges.neighbors(lake, root.id(), RelationType.REPLACED_BY, false));
    }
    Set<Long> locks = new HashSet<>(endpoints);
    if (!creating) {
      locks.add(root.id());
    }
    return edges.withHierarchyLock(
        lake,
        locks,
        () -> {
          GlossaryTermEntity locked = creating ? root : terms.get(root.nameIdentifier());
          checkRoot.accept(locked);
          LockedDomains domains =
              planDomains(lake, locked, domainEdits, access, approval, endpoints);
          Set<Long> visibleIds = visibleEndpoints(lake, locked, endpoints, domains.access());
          TermRelations plan = new TermRelations(lake, root.id(), creating);
          if (discardLegacyReplacement) plan.clearReplacement();
          for (TermRelations.Edit edit : edits) {
            String key = GlossaryTermNames.key(edit.target());
            Long id = key.equals(rootKey) ? root.id() : targets.get(key);
            if (id == null || (!id.equals(root.id()) && !visibleIds.contains(id))) {
              throw new NoSuchTermException("Term %s does not exist", edit.target());
            }
            if (edit.setsReplacement()
                && plan.replacement() != null
                && !visibleIds.contains(plan.replacement())) {
              throw new NoSuchTermException("Referenced term does not exist");
            }
            plan.edit(edit, id);
          }
          if (endDeprecation) {
            plan.endDeprecation();
          }
          plan.validate(depthLimit);
          return work.apply(locked, plan, domains);
        });
  }
}
