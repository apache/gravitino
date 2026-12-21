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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.dto.authorization.OwnerDTO;
import org.apache.gravitino.dto.glossary.TermDTO;
import org.apache.gravitino.dto.glossary.TermLinkDTO;
import org.apache.gravitino.dto.glossary.TermMatchDTO;
import org.apache.gravitino.dto.glossary.TermPublicationDTO;
import org.apache.gravitino.dto.responses.ObjectTermsResponse;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.LookupTooBroadException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.meta.GlossaryTermEntity;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermRevisionMapper;
import org.apache.gravitino.storage.relational.service.GlossaryTermMetaService;
import org.apache.gravitino.storage.relational.service.GlossaryTermRelService;
import org.apache.gravitino.storage.relational.service.GlossaryTermRelService.RelationType;
import org.apache.gravitino.storage.relational.service.GlossaryTermRevisions;
import org.apache.gravitino.storage.relational.service.MetalakeMetaService;
import org.apache.gravitino.storage.relational.service.OwnerMetaService;
import org.apache.gravitino.storage.relational.session.SqlSessions;
import org.apache.gravitino.storage.relational.utils.SessionUtils;

/**
 * Builds caller-visible term snapshots with their owner and direct relations. On reads, the
 * optional status filter applies to roots, traversed terms and returned relation names.
 */
public final class GlossaryTermViews {
  private final GlossaryManager manager;

  /** Uses the manager's authorization and term visibility for roots and relation endpoints. */
  public GlossaryTermViews(GlossaryManager manager) {
    this.manager = manager;
  }

  /** Returns the terms matching a domain and case-insensitive name fragment. */
  public TermDTO[] listTerms(
      String metalake,
      @Nullable String domain,
      @Nullable String nameContains,
      @Nullable GlossaryTerm.Status status) {
    return listTerms(metalake, domain, nameContains, status, List.of(), false);
  }

  /**
   * Lists visible definitions, optionally annotating exact matches and their binding previews.
   *
   * @param metalake the metalake name
   * @param domain optional domain filter
   * @param nameContains optional literal name fragment
   * @param status optional filter on roots and relation endpoints
   * @param words original lookup words, or an empty list for browsing
   * @param bindings whether to include a binding preview
   * @return the visible term snapshots
   * @throws ForbiddenException if previews are requested for visible terms and the configured
   *     authorizer cannot check resolved target IDs
   * @throws LookupTooBroadException if the exact lookup exceeds its work budget
   */
  public TermDTO[] listTerms(
      String metalake,
      @Nullable String domain,
      @Nullable String nameContains,
      @Nullable GlossaryTerm.Status status,
      List<String> words,
      boolean bindings) {
    Preconditions.checkArgument(!bindings || !words.isEmpty(), "bindings requires match words");
    Map<String, String> keys = GlossaryTermQuery.wordKeys(words);
    return SqlSessions.readSnapshot(
        () -> {
          GlossaryTermQuery query =
              new GlossaryTermQuery(manager, metalake, domain, nameContains, status, keys);
          return projectTermSnapshots(
              metalake,
              query.lake,
              query.access,
              query.definitions(true),
              status,
              keys.isEmpty() ? null : query,
              bindings);
        });
  }

  /** Lists names without loading owner or relation projections. */
  public String[] listTermNames(
      String metalake,
      @Nullable String domain,
      @Nullable String nameContains,
      @Nullable GlossaryTerm.Status status) {
    return listTermNames(metalake, domain, nameContains, status, List.of());
  }

  /**
   * Lists visible names matching the supplied filters without projecting their definitions.
   *
   * @param metalake the metalake name
   * @param domain optional domain filter
   * @param nameContains optional literal name fragment
   * @param status optional term status
   * @param words original lookup words, or an empty list for browsing
   * @return the matching names
   * @throws LookupTooBroadException if the exact lookup exceeds its work budget
   */
  public String[] listTermNames(
      String metalake,
      @Nullable String domain,
      @Nullable String nameContains,
      @Nullable GlossaryTerm.Status status,
      List<String> words) {
    Map<String, String> keys = GlossaryTermQuery.wordKeys(words);
    return SqlSessions.readSnapshot(
        () -> new GlossaryTermQuery(manager, metalake, domain, nameContains, status, keys).names());
  }

  /** Lists all visible bindings of a term that match the requested filters. */
  public List<TermBinding> listTermBindings(
      String metalake,
      String term,
      @Nullable TermBinding.Kind kind,
      @Nullable Set<MetadataObject.Type> types,
      @Nullable GlossaryTerm.Status status) {
    return manager.listTermBindings(metalake, term, kind, types, status);
  }

  /**
   * Atomically changes bindings on an object, view output or metric and returns its visible direct
   * term names. Pass a VIEW and its exact child name for a view output. COLUMN writes target table
   * columns only. A missing target or term and an unauthorized write fail the entire change.
   */
  public String[] associateTerms(
      String metalake,
      MetadataObject object,
      @Nullable String childName,
      @Nullable String[] add,
      @Nullable String[] remove) {
    if (childName == null) {
      return manager.associateTerms(metalake, object, add, remove);
    }
    return object.type() == MetadataObject.Type.VIEW
        ? manager.associateViewColumnTerms(metalake, object, childName, add, remove)
        : manager.associateMetricTerms(metalake, object, childName, add, remove);
  }

  /** Lists visible direct term names without projecting owners, domains, relations or children. */
  public String[] listTargetTermNames(
      String metalake,
      MetadataObject object,
      @Nullable String childName,
      @Nullable GlossaryTerm.Status status) {
    return manager.readTargetTerms(
        metalake,
        object,
        childName,
        false,
        false,
        status,
        bound -> bound.direct().stream().map(GlossaryTermEntity::name).toArray(String[]::new));
  }

  /**
   * Returns the visible direct definitions for an object, view output or metric in a single read
   * snapshot.
   */
  public TermDTO[] listDirectTargetTerms(
      String metalake,
      MetadataObject object,
      @Nullable String childName,
      @Nullable GlossaryTerm.Status status) {
    return manager.readTargetTerms(
        metalake,
        object,
        childName,
        false,
        true,
        status,
        bound ->
            projectTermSnapshots(metalake, bound.lake(), bound.access(), bound.direct(), status));
  }

  /**
   * Returns visible direct terms and the matching children of a table, view or semantic model.
   * Target authorization, status and nested domain visibility are evaluated within the binding read
   * snapshot.
   *
   * @throws IllegalArgumentException when the target does not support the requested expansion
   * @throws ForbiddenException when the caller cannot read the target
   * @throws NoSuchMetadataObjectException when the authorized target is missing
   */
  public ObjectTermsResponse listTargetTermsWithChildren(
      String metalake, MetadataObject object, @Nullable GlossaryTerm.Status status) {
    return manager.readTargetTerms(
        metalake,
        object,
        null,
        true,
        true,
        status,
        bound -> {
          Map<Long, GlossaryTermEntity> distinct = new LinkedHashMap<>();
          bound.direct().forEach(term -> distinct.put(term.id(), term));
          bound
              .children()
              .values()
              .forEach(terms -> terms.forEach(term -> distinct.putIfAbsent(term.id(), term)));
          List<GlossaryTermEntity> roots = List.copyOf(distinct.values());
          TermDTO[] projected =
              projectTermSnapshots(metalake, bound.lake(), bound.access(), roots, status);
          Map<Long, TermDTO> byId = new HashMap<>();
          for (int i = 0; i < roots.size(); i++) {
            byId.put(roots.get(i).id(), projected[i]);
          }
          TermDTO[] direct =
              bound.direct().stream().map(term -> byId.get(term.id())).toArray(TermDTO[]::new);
          List<ObjectTermsResponse.Child> result = new ArrayList<>();
          bound
              .children()
              .forEach(
                  (name, terms) ->
                      result.add(
                          new ObjectTermsResponse.Child(
                              name, terms.stream().map(term -> byId.get(term.id())).toList())));
          return new ObjectTermsResponse(direct, result);
        });
  }

  /**
   * Lists the visible business version IDs, newest first and strictly below the optional cursor.
   */
  public long[] listTermRevisions(
      String metalake, String name, @Nullable Long beforeRevisionId, int limit) {
    Preconditions.checkArgument(limit >= 1 && limit <= 100, "limit must be between 1 and 100");
    return manager.listTermRevisions(metalake, name, beforeRevisionId, limit).stream()
        .mapToLong(Long::longValue)
        .toArray();
  }

  /**
   * Projects the exact version without mixing in live owner, bindings or incoming hierarchy edges.
   */
  public TermDTO getTermRevision(String metalake, String name, long revisionId) {
    return manager.readTermRevision(
        metalake,
        name,
        revisionId,
        (snapshot, term, access, publication) ->
            projectRevision(
                snapshot,
                manager.revisionView(snapshot, term, access, publication, term.version()),
                () -> access,
                Set.of(),
                null,
                snapshot.replacedBy(),
                manager.unrestrictedHistory()));
  }

  /** Drops the term if it is visible and the caller may delete it. */
  public boolean dropTerm(String metalake, String name) {
    return manager.dropTerm(metalake, name);
  }

  /** Returns a term and its visible neighbors from one database snapshot. */
  public TermDTO getTerm(String metalake, String name, @Nullable GlossaryTerm.Status status) {
    return SqlSessions.readSnapshot(
        () -> {
          GlossaryManager.SnapshotTerms snapshot =
              manager.getTermInSnapshot(metalake, name, status);
          return projectTermSnapshots(
              metalake, snapshot.metalakeId(), snapshot.access(), snapshot.terms(), status)[0];
        });
  }

  /** Returns each visible ancestor or descendant once, excluding the root. */
  public TermDTO[] getTermHierarchy(
      String metalake,
      String name,
      GlossaryManager.Direction direction,
      @Nullable GlossaryTerm.Status status) {
    Preconditions.checkArgument(
        direction == GlossaryManager.Direction.BROADER
            || direction == GlossaryManager.Direction.NARROWER,
        "direction must be BROADER or NARROWER");
    return projectRelations(metalake, name, direction, true, status);
  }

  /** Reads direct neighbors and their authorized projections in the same snapshot. */
  public TermDTO[] listTermRelations(
      String metalake,
      String name,
      GlossaryOperations.RelationDirection direction,
      @Nullable GlossaryTerm.Status status) {
    return projectRelations(
        metalake, name, GlossaryManager.Direction.valueOf(direction.name()), false, status);
  }

  private TermDTO[] projectRelations(
      String metalake,
      String name,
      GlossaryManager.Direction direction,
      boolean transitive,
      @Nullable GlossaryTerm.Status status) {
    return SqlSessions.readSnapshot(
        () -> {
          GlossaryManager.SnapshotTerms snapshot =
              manager.listRelationsInSnapshot(metalake, name, direction, transitive, status);
          return projectTermSnapshots(
              metalake, snapshot.metalakeId(), snapshot.access(), snapshot.terms(), status);
        });
  }

  /**
   * Creates and projects the new term in one transaction. A caller supplying an outer transaction
   * must roll it back if this method fails.
   */
  public TermDTO createTerm(String metalake, TermSpec spec) {
    return applyChangeAndProjectTerm(metalake, () -> manager.createTerm(metalake, spec));
  }

  /**
   * Applies the ordered edits and projects the resulting revision in one transaction. A caller
   * supplying an outer transaction must roll it back if this method fails.
   */
  public TermDTO alterTerm(
      String metalake, String name, @Nullable String revision, TermChange[] changes) {
    return applyChangeAndProjectTerm(
        metalake,
        () ->
            revision == null
                ? manager.alterTerm(metalake, name, changes)
                : manager.alterTerm(metalake, name, revision, changes));
  }

  private TermDTO applyChangeAndProjectTerm(String metalake, Supplier<GlossaryTermEntity> change) {
    SessionUtils.beginTransaction();
    try {
      GlossaryTermEntity term = change.get();
      long lake = MetalakeMetaService.getInstance().getMetalakeIdByName(metalake);
      TermDTO result = projectWriteResult(metalake, lake, term);
      SessionUtils.commitTransaction();
      return result;
    } catch (RuntimeException | Error e) {
      SessionUtils.rollbackTransaction();
      throw e;
    }
  }

  private TermDTO projectWriteResult(String metalake, long lake, GlossaryTermEntity term) {
    GlossaryTermRevisions.Snapshot snapshot =
        GlossaryTermRevisions.decodeSnapshot(
            SessionUtils.getWithoutCommit(
                GlossaryTermRevisionMapper.class,
                mapper ->
                    mapper.getRevisionByTermIdAndRevisionId(
                        term.id(), term.publication().revisionId())));
    // Incoming BROADER edges belong to the children and are independent of this version.
    Set<Long> children = GlossaryTermRelService.getInstance().listNarrower(lake, term.id());
    OwnerDTO owner = owners(metalake, Map.of(term.id(), term.nameIdentifier())).get(term.name());
    return projectRevision(
        snapshot,
        term,
        () -> manager.accessForMetalake(metalake),
        children,
        owner,
        snapshot.effectiveReplacement(),
        false);
  }

  private TermDTO projectRevision(
      GlossaryTermRevisions.Snapshot snapshot,
      GlossaryTermEntity term,
      Supplier<GlossaryAccess> accessSupplier,
      Set<Long> children,
      @Nullable OwnerDTO owner,
      @Nullable Long replacement,
      boolean includeRetired) {
    Set<Long> endpoints = new HashSet<>(children);
    endpoints.addAll(snapshot.broader());
    endpoints.addAll(snapshot.related());
    endpoints.addAll(snapshot.contains());
    if (replacement != null) endpoints.add(replacement);
    Map<Long, String> visible = new HashMap<>();
    if (includeRetired) {
      visible.putAll(snapshot.referenceNames());
      endpoints.removeAll(visible.keySet());
    }
    if (!endpoints.isEmpty()) {
      addVisibleEndpointNames(
          term,
          snapshot.definition().getMetalakeId(),
          endpoints,
          accessSupplier.get(),
          null,
          visible);
    }
    String[] narrower = visibleRelationNames(children, visible);
    // Only currently visible identities may contribute their saved display name.
    snapshot.referenceNames().forEach(visible::replace);
    return toDTO(
        term,
        visibleRelationNames(snapshot.broader(), visible),
        narrower,
        visibleRelationNames(snapshot.related(), visible),
        owner,
        null,
        null,
        visibleRelationNames(snapshot.contains(), visible),
        replacement == null ? null : visible.get(replacement));
  }

  private TermDTO[] projectTermSnapshots(
      String metalake,
      long lake,
      @Nullable GlossaryAccess resolvedAccess,
      List<GlossaryTermEntity> roots,
      @Nullable GlossaryTerm.Status status) {
    return projectTermSnapshots(metalake, lake, resolvedAccess, roots, status, null, false);
  }

  private TermDTO[] projectTermSnapshots(
      String metalake,
      long lake,
      @Nullable GlossaryAccess resolvedAccess,
      List<GlossaryTermEntity> roots,
      @Nullable GlossaryTerm.Status status,
      @Nullable GlossaryTermQuery lookup,
      boolean includeBindings) {
    if (roots.isEmpty()) {
      return new TermDTO[0];
    }
    Map<Long, NameIdentifier> identifiers =
        roots.stream()
            .collect(Collectors.toMap(GlossaryTermEntity::id, GlossaryTermEntity::nameIdentifier));
    Set<Long> ids = identifiers.keySet();
    GlossaryTermRelService edges = GlossaryTermRelService.getInstance();
    Map<Long, List<Long>> broader = new HashMap<>();
    Map<Long, List<Long>> narrower = new HashMap<>();
    Map<Long, List<Long>> contains = new HashMap<>();
    Map<Long, Long> replacements = new HashMap<>();
    Map<Long, List<Long>> related = new HashMap<>();
    Set<Long> endpoints = new HashSet<>();
    (lookup == null
            ? edges.listBroaderEdges(lake, ids)
            : lookup.edges(ids, RelationType.BROADER, false))
        .forEach(
            e -> recordRelationEndpoint(broader, e.getFromTermId(), e.getToTermId(), endpoints));
    (lookup == null
            ? edges.listNarrowerEdges(lake, ids)
            : lookup.edges(ids, RelationType.BROADER, true))
        .forEach(
            e -> recordRelationEndpoint(narrower, e.getToTermId(), e.getFromTermId(), endpoints));
    (lookup == null
            ? edges.listRelatedEdges(lake, ids)
            : lookup.edges(ids, RelationType.RELATED, false))
        .forEach(
            e -> {
              if (ids.contains(e.getFromTermId())) {
                recordRelationEndpoint(related, e.getFromTermId(), e.getToTermId(), endpoints);
              }
              if (ids.contains(e.getToTermId())) {
                recordRelationEndpoint(related, e.getToTermId(), e.getFromTermId(), endpoints);
              }
            });
    (lookup == null
            ? edges.readEdges(lake, ids, RelationType.CONTAINS, false)
            : lookup.edges(ids, RelationType.CONTAINS, false))
        .forEach(
            e -> recordRelationEndpoint(contains, e.getFromTermId(), e.getToTermId(), endpoints));
    (lookup == null
            ? edges.readEdges(lake, ids, RelationType.REPLACED_BY, false)
            : lookup.edges(ids, RelationType.REPLACED_BY, false))
        .forEach(
            e -> {
              replacements.put(e.getFromTermId(), e.getToTermId());
              endpoints.add(e.getToTermId());
            });
    Map<Long, String> names = new HashMap<>();
    // Every result root has already passed the same read and status filters in this snapshot.
    for (long id : ids) {
      if (endpoints.remove(id)) {
        names.put(id, identifiers.get(id).name());
      }
    }
    if (lookup != null) {
      lookup.addEndpointNames(endpoints, names);
    } else if (!endpoints.isEmpty()) {
      GlossaryAccess access =
          resolvedAccess != null ? resolvedAccess : manager.accessForMetalake(metalake);
      addVisibleEndpointNames(roots.get(0), lake, endpoints, access, status, names);
    }
    Map<String, OwnerDTO> owners = owners(metalake, identifiers);
    Map<Long, GlossaryTermQuery.Preview> previews =
        includeBindings ? lookup.previews(ids) : Map.of();
    return roots.stream()
        .map(
            term ->
                toDTO(
                    term,
                    visibleRelationNames(broader.getOrDefault(term.id(), List.of()), names),
                    visibleRelationNames(narrower.getOrDefault(term.id(), List.of()), names),
                    visibleRelationNames(related.getOrDefault(term.id(), List.of()), names),
                    owners.get(term.name()),
                    lookup == null ? null : lookup.matches(term),
                    previews.get(term.id()),
                    visibleRelationNames(contains.getOrDefault(term.id(), List.of()), names),
                    term.status() == GlossaryTerm.Status.DEPRECATED
                        ? names.get(replacements.get(term.id()))
                        : null))
        .toArray(TermDTO[]::new);
  }

  private void addVisibleEndpointNames(
      GlossaryTermEntity root,
      long lake,
      Set<Long> endpoints,
      GlossaryAccess access,
      @Nullable GlossaryTerm.Status status,
      Map<Long, String> names) {
    for (GlossaryTermEntity term :
        GlossaryTermMetaService.getInstance().listTermsByIds(root.namespace(), lake, endpoints)) {
      if (manager.isTermVisible(term, access, status)) {
        names.put(term.id(), term.name());
      }
    }
  }

  private static Map<String, OwnerDTO> owners(
      String metalake, Map<Long, NameIdentifier> identifiers) {
    Map<String, OwnerDTO> owners = new HashMap<>();
    OwnerMetaService.getInstance()
        .listOwnersByObjectIds(metalake, identifiers, EntityType.GLOSSARY_TERM)
        .forEach(
            rel ->
                owners.put(
                    rel.source().name(),
                    OwnerDTO.builder()
                        .withName(rel.targetEntity().name())
                        .withType(Owner.Type.valueOf(rel.targetEntity().type().name()))
                        .build()));
    return owners;
  }

  private static TermDTO toDTO(
      GlossaryTermEntity term,
      String[] broader,
      String[] narrower,
      String[] related,
      @Nullable OwnerDTO owner,
      @Nullable List<TermMatchDTO> matches,
      @Nullable GlossaryTermQuery.Preview preview,
      @Nullable String[] contains,
      @Nullable String replacedBy) {
    return new TermDTO(
        term.name(),
        term.definition(),
        term.synonyms(),
        term.status(),
        term.domains(),
        broader,
        narrower,
        related,
        Arrays.stream(term.links())
            .map(link -> new TermLinkDTO(link.label(), link.url()))
            .toArray(TermLinkDTO[]::new),
        owner,
        term.sourceRef(),
        term.properties(),
        term.version(),
        term.revisionToken(),
        DTOConverters.toDTO(term.auditInfo()),
        matches,
        preview == null ? null : preview.bindings(),
        preview == null ? null : preview.truncated(),
        term.publication() == null ? null : TermPublicationDTO.from(term.publication()),
        contains,
        replacedBy);
  }

  private static void recordRelationEndpoint(
      Map<Long, List<Long>> edges, long root, long neighbor, Set<Long> endpoints) {
    edges.computeIfAbsent(root, ignored -> new ArrayList<>()).add(neighbor);
    endpoints.add(neighbor);
  }

  private static String[] visibleRelationNames(Collection<Long> ids, Map<Long, String> visible) {
    return ids.stream()
        .filter(visible::containsKey)
        .map(visible::get)
        .sorted()
        .toArray(String[]::new);
  }
}
