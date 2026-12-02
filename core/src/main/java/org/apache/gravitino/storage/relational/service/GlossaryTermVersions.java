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

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import javax.annotation.Nullable;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.glossary.TermPublication;
import org.apache.gravitino.glossary.TermPublication.State;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.meta.GlossaryTermEntity;
import org.apache.gravitino.meta.GlossaryTermNames;
import org.apache.gravitino.storage.relational.mapper.DomainMetaMapper;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermMetaMapper;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermVersionMapper;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermVersionMapper.Head;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermVersionMapper.Version;
import org.apache.gravitino.storage.relational.po.DomainPO;
import org.apache.gravitino.storage.relational.po.GlossaryTermPO;
import org.apache.gravitino.storage.relational.utils.SessionUtils;

/** Operations on immutable business versions within the glossary manager's term transaction. */
public final class GlossaryTermVersions {
  private GlossaryTermVersions() {}

  /** Definition, audit, direct broader/related edges and domain membership at write time. */
  public record Snapshot(
      GlossaryTermPO definition,
      List<String> synonyms,
      Map<Long, String> domains,
      Set<Long> broader,
      Set<Long> related,
      Set<Long> baseRelated,
      Map<Long, String> referenceNames,
      @Nullable Long creatorUserId) {
    /** Older snapshots may omit the display names of relation targets. */
    public Snapshot {
      referenceNames = referenceNames == null ? Map.of() : Map.copyOf(referenceNames);
    }

    /** Captures current endpoint names and retains previously saved names for retired endpoints. */
    public Snapshot withReferenceNames(
        Map<Long, String> previousNames, Set<Long> originalRelated, @Nullable Long creatorId) {
      Set<Long> ids = new HashSet<>(broader);
      ids.addAll(related);
      Map<Long, String> names = new HashMap<>(previousNames);
      names.keySet().retainAll(ids);
      for (List<Long> batch : Lists.partition(List.copyOf(ids), 500)) {
        SessionUtils.getWithoutCommit(
                GlossaryTermMetaMapper.class,
                mapper -> mapper.listLookupEndpoints(definition.getMetalakeId(), batch))
            .forEach(row -> names.put(row.getTermId(), row.getName()));
      }
      return new Snapshot(
          definition, synonyms, domains, broader, related, originalRelated, names, creatorId);
    }

    /** Frozen domain identities used to revalidate membership on publication. */
    public Set<Long> domainIds() {
      return domains.keySet();
    }

    /** Resolves the current names of surviving member domains by their original identities. */
    public String[] currentDomainNames() {
      return loadDomainsById(domainIds()).stream().map(DomainPO::domainName).toArray(String[]::new);
    }

    /** Filters frozen names using access to the same domain identity at read time. */
    public String[] visibleDomainNames(Predicate<String> readable) {
      return loadDomainsById(domainIds()).stream()
          .filter(domain -> readable.test(domain.domainName()))
          .map(domain -> domains.get(domain.domainId()))
          .sorted()
          .toArray(String[]::new);
    }

    /** Materializes the definition without consulting current term or relationship rows. */
    public GlossaryTermEntity term(Namespace ns) {
      return GlossaryTermMetaService.getInstance()
          .fromPO(definition, synonyms, List.copyOf(domains.values()), ns);
    }

    /** Saves candidate reference names and rejects ambiguous targets before an edit is recorded. */
    public Snapshot withCandidateReferenceNames(
        Map<Long, String> previousNames, Set<Long> originalRelated, @Nullable Long creatorId) {
      Snapshot snapshot = withReferenceNames(previousNames, originalRelated, creatorId);
      for (Set<Long> members : List.of(broader, related)) {
        Set<String> distinctNames = new HashSet<>();
        for (long id : members) {
          String name = snapshot.referenceNames().get(id);
          if (name != null && !distinctNames.add(GlossaryTermNames.key(name))) {
            throw new IllegalArgumentException(
                "Remove the retired relationship before adding its same-name replacement");
          }
        }
      }
      return snapshot;
    }
  }

  /** Freezes the proposed definition and its final relationships in one transaction. */
  public static Snapshot captureSnapshot(
      long lake, GlossaryTermEntity term, Set<Long> domains, Set<Long> broader, Set<Long> related) {
    return captureSnapshot(
        GlossaryTermMetaService.getInstance().toPO(term, lake),
        List.of(term.synonyms()),
        domains,
        broader,
        related);
  }

  private static Snapshot captureSnapshot(
      GlossaryTermPO definition,
      List<String> synonyms,
      Set<Long> domains,
      Set<Long> broader,
      Set<Long> related) {
    Map<Long, String> names = new HashMap<>();
    for (DomainPO domain : loadDomainsById(domains)) {
      names.put(domain.domainId(), domain.domainName());
    }
    return new Snapshot(definition, synonyms, names, broader, related, Set.of(), Map.of(), null);
  }

  /**
   * Returns the version head of a locked live term, recording its pre-change definition as the
   * first published version when it predates version history. Bindings are outside the snapshot.
   */
  public static Head loadOrCreateVersionHead(long lake, long termId) {
    return SessionUtils.getWithoutCommit(
        GlossaryTermVersionMapper.class,
        versions -> {
          Head head = versions.getVersionHeadByMetalakeAndTermId(lake, termId);
          if (head != null) {
            return head;
          }
          Snapshot baseline =
              SessionUtils.getWithoutCommit(
                  GlossaryTermMetaMapper.class,
                  terms -> {
                    GlossaryTermPO definition = terms.getByIdForUpdate(lake, termId);
                    GlossaryTermRelService relations = GlossaryTermRelService.getInstance();
                    return captureSnapshot(
                        definition,
                        terms.synonyms(termId),
                        GlossaryTermDomainService.getInstance().domainIds(lake, termId),
                        relations.listBroader(lake, termId),
                        relations.listRelated(lake, termId));
                  });
          recordTermVersion(
              lake, baseline, baseline.definition().getCurrentVersion(), State.PUBLISHED, null);
          return versions.getVersionHeadByMetalakeAndTermId(lake, termId);
        });
  }

  /** Decodes the exact version previously recorded. */
  public static Snapshot decodeSnapshot(Version version) {
    return decodeSnapshot(version, null);
  }

  /** Freezes an open legacy candidate's default domain before its lifecycle changes. */
  public static Snapshot decodeSnapshot(
      Version version, @Nullable GlossaryTermVersionMapper lockedMapper) {
    try {
      Snapshot snapshot =
          JsonUtils.anyFieldMapper().readValue(version.getSnapshot(), Snapshot.class);
      if (!snapshot.domains().isEmpty()
          || !(State.DRAFT.name().equals(version.getLifecycle())
              || State.SUBMITTED.name().equals(version.getLifecycle()))) return snapshot;
      // An open proposal written before General existed used an empty set as its destination.
      DomainPO general =
          GlossaryTermDomainService.getInstance()
              .findDomain(snapshot.definition().getMetalakeId(), Domain.GENERAL);
      Preconditions.checkState(
          general != null, "Missing built-in General domain; complete the metastore upgrade");
      Snapshot normalized =
          new Snapshot(
              snapshot.definition(),
              snapshot.synonyms(),
              Map.of(general.domainId(), Domain.GENERAL),
              snapshot.broader(),
              snapshot.related(),
              snapshot.baseRelated(),
              snapshot.referenceNames(),
              snapshot.creatorUserId());
      if (lockedMapper != null) {
        lockedMapper.freezeLegacySnapshot(
            snapshot.definition().getTermId(),
            version.getVersionId(),
            JsonUtils.anyFieldMapper().writeValueAsString(normalized));
      }
      return normalized;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Appends a new snapshot, superseding any outstanding candidate. Caller holds the term lock. */
  public static TermPublication recordTermVersion(
      long lake, Snapshot snapshot, long baseRevision, State state, @Nullable String reservation) {
    return SessionUtils.getWithoutCommit(
        GlossaryTermVersionMapper.class,
        mapper -> {
          long id = snapshot.definition().getTermId();
          Head head = mapper.getVersionHeadByMetalakeAndTermId(lake, id);
          if (head == null) {
            mapper.insertVersionHead(lake, id, reservation);
            head = mapper.getVersionHeadByMetalakeAndTermId(lake, id);
          }
          if (head.getCandidateVersion() != null) {
            decodeSnapshot(
                mapper.getVersionByTermIdAndVersionId(id, head.getCandidateVersion()), mapper);
            mapper.updateVersionLifecycle(id, head.getCandidateVersion(), State.SUPERSEDED.name());
          }
          TermPublication result = nextPublication(id, head, state, false);
          long next = result.versionId();
          Version row = new Version();
          row.setVersionId(next);
          row.setLifecycle(state.name());
          row.setBaseRevision(baseRevision);
          try {
            Snapshot saved =
                state == State.PUBLISHED
                    ? snapshot.withReferenceNames(
                        snapshot.referenceNames(), snapshot.baseRelated(), snapshot.creatorUserId())
                    : snapshot;
            row.setSnapshot(JsonUtils.anyFieldMapper().writeValueAsString(saved));
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
          mapper.insertTermVersion(id, row);
          head.setLastVersion(next);
          head.setPublishedVersion(result.publishedVersionId());
          head.setCandidateVersion(result.candidateVersionId());
          head.setReservedName(state == State.PUBLISHED ? null : reservation);
          mapper.updateVersionHead(head);
          return result;
        });
  }

  /**
   * Returns the next write's publication metadata while the term is locked. A live term without
   * history receives a published baseline at version one before the write is recorded.
   */
  public static TermPublication nextPublication(
      long id, @Nullable Head head, State state, boolean existingLiveTerm) {
    long last = existingLiveTerm ? 1L : 0L;
    Long published = existingLiveTerm ? 1L : null;
    if (head != null) {
      last = head.getLastVersion();
      published = head.getPublishedVersion();
    }
    long next = Math.incrementExact(last);
    return state == State.PUBLISHED
        ? new TermPublication(id, next, state, next, null)
        : new TermPublication(id, next, state, published, next);
  }

  /** Identifies the requested snapshot independently of the current pointers. */
  public static TermPublication toPublicationResult(Head head, Version row) {
    return new TermPublication(
        head.getTermId(),
        row.getVersionId(),
        State.valueOf(row.getLifecycle()),
        head.getPublishedVersion(),
        head.getCandidateVersion());
  }

  private static List<DomainPO> loadDomainsById(Set<Long> ids) {
    if (ids.isEmpty()) return List.of();
    return SessionUtils.getWithoutCommit(
        DomainMetaMapper.class, mapper -> mapper.listDomainPOsByDomainIds(List.copyOf(ids)));
  }
}
