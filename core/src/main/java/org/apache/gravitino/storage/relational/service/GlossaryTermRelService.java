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
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.glossary.GlossaryTerm;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermMetaMapper;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermRelMapper;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.po.GlossaryTermPO;
import org.apache.gravitino.storage.relational.po.GlossaryTermRelPO;
import org.apache.gravitino.storage.relational.utils.SessionUtils;

/**
 * Stores glossary edges and serializes hierarchy changes per metalake using a database mutex.
 *
 * <p>Writes join an enclosing SessionUtils transaction or commit their own. Lock order is the live
 * metalake fence, hierarchy mutex, then live term rows in ascending ID order. A missing metalake or
 * endpoint throws NoSuchEntityException. Duplicate additions and absent removals return false.
 * RELATED pairs are stored with the lower ID first. The store rejects self-links, cycles in
 * CONTAINS or REPLACED_BY, and invalid replacement assignments. The manager validates the broader
 * hierarchy, checks authorization and records revisions and audit changes.
 *
 * <p>Use withHierarchyLock around the complete read/validate/write operation, before locking any
 * terms. Multiple changes must plan and lock all their term IDs in order before making changes.
 * Plain reads take no locks and return only live endpoints. The manager runs a read-only walk in
 * one database snapshot so every frontier sees the same graph. These ID-only reads do not apply
 * authorization/status filters: the manager must filter each frontier before expanding it.
 */
public final class GlossaryTermRelService {
  private static final int FRONTIER_BATCH_SIZE = 500;
  private static final GlossaryTermRelService INSTANCE = new GlossaryTermRelService();

  /** Persisted edge kinds. Only RELATED is symmetric. */
  public enum RelationType {
    /** A directed child-to-parent edge. */
    BROADER,
    /** An undirected pair stored in ascending ID order. */
    RELATED,
    /** A directed whole-to-part edge. */
    CONTAINS,
    /**
     * A directed replacement link. At assignment the published predecessor must be deprecated and
     * the published successor approved. Leaving DEPRECATED clears the outgoing link. Deprecating
     * the successor preserves its incoming links.
     */
    REPLACED_BY
  }

  private GlossaryTermRelService() {}

  /** Returns the shared relation storage service. */
  public static GlossaryTermRelService getInstance() {
    return INSTANCE;
  }

  /**
   * Runs work under the live metalake fence and exclusive database hierarchy mutex. The lock stays
   * held until the outermost transaction commits or rolls back, including after this method
   * returns. Cached reads made before acquiring the lock are discarded. A standalone failure rolls
   * back this operation. Nested transactions have no savepoints: an enclosing owner must propagate
   * the failure or explicitly roll back, rather than catch it and commit partial work. The callback
   * must not acquire new locks earlier than the hierarchy mutex in lock order. Reacquiring an
   * already-held parent fence in the same mode (as add/remove do) is safe.
   *
   * @param metalakeId the live metalake ID
   * @param work the complete read/validate/write operation
   * @param <T> the result type
   * @return the callback result
   */
  public <T> T withHierarchyLock(long metalakeId, Supplier<T> work) {
    Preconditions.checkArgument(work != null, "work cannot be null");
    return SessionUtils.doWithCommitAndFetchResult(
        GlossaryTermRelMapper.class,
        mapper -> {
          SessionUtils.clearSessionCache();
          if (SessionUtils.getWithoutCommit(
                  MetalakeMetaMapper.class, m -> m.selectMetalakeMetaByIdForShare(metalakeId))
              == null) {
            throw new NoSuchEntityException("Metalake %s does not exist", metalakeId);
          }
          lockHierarchy(metalakeId);
          return work.get();
        });
  }

  /**
   * Runs work after acquiring the metalake fence, hierarchy mutex and all planned live endpoints in
   * ascending term ID order. A missing endpoint prevents the callback from running.
   */
  public <T> T withHierarchyLock(long metalakeId, Set<Long> termIds, Supplier<T> work) {
    checkIds(termIds);
    Preconditions.checkArgument(work != null, "work cannot be null");
    return withHierarchyLock(
        metalakeId,
        () -> {
          SessionUtils.doWithoutCommit(
              GlossaryTermRelMapper.class,
              mapper -> {
                for (Long id : termIds.stream().sorted().toList()) {
                  if (mapper.lockTerm(metalakeId, id) == null) {
                    throw new NoSuchEntityException(
                        "Glossary term %s does not exist in metalake %s", id, metalakeId);
                  }
                }
              });
          return work.get();
        });
  }

  /**
   * Adds an edge if absent, verifying both live endpoints in this metalake. The store checks
   * containment and replacement cycles, and the cardinality and statuses of a new replacement. The
   * caller validates the broader hierarchy and records revisions under withHierarchyLock.
   */
  public boolean add(long metalakeId, long fromId, long toId, RelationType type) {
    checkEdge(fromId, toId, type);
    long from = type == RelationType.RELATED ? Math.min(fromId, toId) : fromId;
    long to = type == RelationType.RELATED ? Math.max(fromId, toId) : toId;
    return withHierarchyLock(
        metalakeId,
        Set.of(from, to),
        () ->
            SessionUtils.getWithoutCommit(
                GlossaryTermRelMapper.class,
                mapper -> {
                  if (mapper.exists(metalakeId, from, to, type.name()) != 0) {
                    return false;
                  }
                  if (type == RelationType.CONTAINS || type == RelationType.REPLACED_BY) {
                    validateDirectedEdge(metalakeId, from, to, type);
                  }
                  mapper.insert(metalakeId, from, to, type.name());
                  return true;
                }));
  }

  /** Removes a live edge if present. Both endpoints must still exist in this metalake. */
  public boolean remove(long metalakeId, long fromId, long toId, RelationType type) {
    checkEdge(fromId, toId, type);
    long from = type == RelationType.RELATED ? Math.min(fromId, toId) : fromId;
    long to = type == RelationType.RELATED ? Math.max(fromId, toId) : toId;
    return withHierarchyLock(
        metalakeId,
        Set.of(from, to),
        () ->
            SessionUtils.getWithoutCommit(
                GlossaryTermRelMapper.class,
                mapper ->
                    mapper.remove(
                            metalakeId, from, to, type.name(), nextDeletedAt(mapper, metalakeId))
                        == 1));
  }

  /**
   * Lists outgoing or incoming direct IDs of a typed edge. RELATED has the same result both ways.
   */
  public Set<Long> neighbors(long lake, long termId, RelationType type, boolean reverse) {
    boolean incoming = reverse && type != RelationType.RELATED;
    return neighbors(
        readEdges(lake, Set.of(termId), type, incoming),
        termId,
        incoming,
        type == RelationType.RELATED);
  }

  /** Returns the single designated successor, or null when the term has none. */
  public @Nullable Long replacement(long lake, long termId) {
    return Iterables.getOnlyElement(neighbors(lake, termId, RelationType.REPLACED_BY, false), null);
  }

  /** Returns the live direct broader IDs, or an empty set when none exist. */
  public Set<Long> listBroader(long metalakeId, long termId) {
    return neighbors(listBroaderEdges(metalakeId, Set.of(termId)), termId, false, false);
  }

  /** Returns the live direct narrower IDs, or an empty set when none exist. */
  public Set<Long> listNarrower(long metalakeId, long termId) {
    return neighbors(listNarrowerEdges(metalakeId, Set.of(termId)), termId, true, false);
  }

  /** Returns the live related IDs from either orientation of the stored pair. */
  public Set<Long> listRelated(long metalakeId, long termId) {
    return neighbors(
        readEdges(metalakeId, Set.of(termId), RelationType.RELATED, false), termId, false, true);
  }

  /**
   * Reads all outgoing BROADER edges of a frontier in bounded batches; an empty frontier runs no
   * SQL.
   */
  public List<GlossaryTermRelPO> listBroaderEdges(long metalakeId, Set<Long> termIds) {
    return readEdges(metalakeId, termIds, RelationType.BROADER, false);
  }

  /**
   * Reads all incoming BROADER edges of a frontier in bounded batches; an empty frontier runs no
   * SQL.
   */
  public List<GlossaryTermRelPO> listNarrowerEdges(long metalakeId, Set<Long> termIds) {
    return readEdges(metalakeId, termIds, RelationType.BROADER, true);
  }

  /** Reads each live RELATED pair touching the frontier once, in canonical endpoint order. */
  public List<GlossaryTermRelPO> listRelatedEdges(long metalakeId, Set<Long> ids) {
    return readEdges(metalakeId, ids, RelationType.RELATED, false);
  }

  /**
   * Walks all live ancestors in bounded batches at each level, including the terminal frontier. IDs
   * are visited once, even for diamonds or malformed cycles; the root is excluded.
   */
  public Set<Long> ancestors(long metalakeId, long termId) {
    return walk(metalakeId, termId, RelationType.BROADER, false);
  }

  /** Walks all live descendants with the same snapshot and deduplication rules as ancestors. */
  public Set<Long> descendants(long metalakeId, long termId) {
    return walk(metalakeId, termId, RelationType.BROADER, true);
  }

  /** Purges at most limit retired edges older than cutoff without touching live replacements. */
  public int collect(long cutoff, int limit) {
    Preconditions.checkArgument(limit >= 0, "limit must be nonnegative");
    if (limit == 0) {
      return 0;
    }
    return SessionUtils.doWithCommitAndFetchResult(
        GlossaryTermRelMapper.class,
        mapper -> {
          int count = 0;
          for (GlossaryTermRelPO row : mapper.expired(cutoff, limit)) {
            count += mapper.purge(row);
          }
          return count;
        });
  }

  // The caller already holds the live parent fence in the current transaction.
  void lockHierarchy(long metalakeId) {
    Preconditions.checkState(
        SessionUtils.isInTransaction(), "Hierarchy locks require a transaction");
    SessionUtils.doWithoutCommit(
        GlossaryTermRelMapper.class,
        mapper -> {
          mapper.ensureLock(metalakeId);
          Preconditions.checkState(
              mapper.lockHierarchy(metalakeId) != null,
              "Missing glossary hierarchy mutex for %s",
              metalakeId);
        });
    SessionUtils.clearSessionCache();
  }

  // Storage cleanup only. The manager plans surviving-term revision/audit changes in T5.
  void removeTerm(long metalakeId, long termId) {
    SessionUtils.doWithoutCommit(
        GlossaryTermRelMapper.class,
        mapper -> mapper.removeTerm(metalakeId, termId, nextDeletedAt(mapper, metalakeId)));
  }

  // Exclusive metalake deletion excludes all hierarchy-lock holders and waiters via the parent
  // fence.
  void dropMetalake(long metalakeId) {
    SessionUtils.doWithoutCommit(
        GlossaryTermRelMapper.class,
        mapper -> {
          mapper.dropMetalake(metalakeId, nextDeletedAt(mapper, metalakeId));
          mapper.dropLock(metalakeId);
        });
  }

  /** Reads live edges of one kind touching the requested frontier in the selected direction. */
  public List<GlossaryTermRelPO> readEdges(
      long metalakeId, Set<Long> ids, RelationType type, boolean reverse) {
    boolean incoming = reverse && type != RelationType.RELATED;
    checkIds(ids);
    if (ids.isEmpty()) {
      return Collections.emptyList();
    }
    return SessionUtils.getWithoutCommit(
        GlossaryTermRelMapper.class,
        mapper -> {
          if (ids.size() <= FRONTIER_BATCH_SIZE) {
            return mapper.listEdges(metalakeId, ids, type.name(), incoming, null, null);
          }
          // A symmetric pair can match one endpoint in each of two batches.
          Set<GlossaryTermRelPO> edges =
              new TreeSet<>(
                  Comparator.comparing(GlossaryTermRelPO::getFromTermId)
                      .thenComparing(GlossaryTermRelPO::getToTermId));
          for (List<Long> batch : Lists.partition(List.copyOf(ids), FRONTIER_BATCH_SIZE)) {
            edges.addAll(mapper.listEdges(metalakeId, batch, type.name(), incoming, null, null));
          }
          return new ArrayList<>(edges);
        });
  }

  /**
   * Checks a candidate's outgoing edge before saving it. Publication rechecks the current endpoint
   * statuses while holding both endpoint locks.
   *
   * @throws NoSuchTermException if the proposed successor no longer exists
   * @throws IllegalArgumentException if the replacement statuses are invalid or the edge forms a
   *     cycle
   */
  public void validateProposedEdge(
      long lake, long from, long to, RelationType type, GlossaryTerm.Status proposedStatus) {
    if (type == RelationType.REPLACED_BY) {
      List<GlossaryTermPO> targets =
          SessionUtils.getWithoutCommit(
              GlossaryTermMetaMapper.class,
              mapper -> mapper.listLookupEndpoints(lake, List.of(to)));
      if (targets.isEmpty()) {
        throw new NoSuchTermException("Referenced term is no longer visible");
      }
      validateReplacementStatus(proposedStatus.name(), targets.get(0).getStatus());
    }
    checkDirectedCycle(lake, from, to, type);
  }

  private void validateDirectedEdge(long lake, long from, long to, RelationType type) {
    if (type == RelationType.REPLACED_BY) {
      Preconditions.checkArgument(
          neighbors(lake, from, type, false).isEmpty(),
          "A glossary term can have only one replacement");
      SessionUtils.doWithoutCommit(
          GlossaryTermMetaMapper.class,
          mapper ->
              validateReplacementStatus(
                  mapper.getByIdForUpdate(lake, from).getStatus(),
                  mapper.getByIdForUpdate(lake, to).getStatus()));
    }
    checkDirectedCycle(lake, from, to, type);
  }

  private static void validateReplacementStatus(String source, String successor) {
    Preconditions.checkArgument(
        GlossaryTerm.Status.DEPRECATED.name().equals(source)
            && GlossaryTerm.Status.APPROVED.name().equals(successor),
        "A replacement requires a deprecated source and an approved successor");
  }

  private void checkDirectedCycle(long lake, long from, long to, RelationType type) {
    // A new replacement must point to an approved term. Only deprecated terms have an effective
    // outgoing replacement, so the path ends at the successor even if it retains a legacy row.
    boolean cycle =
        type == RelationType.REPLACED_BY ? from == to : walk(lake, to, type, false).contains(from);
    Preconditions.checkArgument(!cycle, "%s would create a cycle", type);
  }

  private Set<Long> walk(long metalakeId, long root, RelationType type, boolean reverse) {
    Set<Long> visited = new LinkedHashSet<>();
    visited.add(root);
    Set<Long> frontier = Set.of(root);
    while (!frontier.isEmpty()) {
      List<GlossaryTermRelPO> edges = readEdges(metalakeId, frontier, type, reverse);
      Set<Long> next = new LinkedHashSet<>();
      for (GlossaryTermRelPO edge : edges) {
        long id = reverse ? edge.getFromTermId() : edge.getToTermId();
        if (visited.add(id)) {
          next.add(id);
        }
      }
      frontier = next;
    }
    visited.remove(root);
    return visited;
  }

  private Set<Long> neighbors(
      List<GlossaryTermRelPO> edges, long root, boolean reverse, boolean related) {
    Set<Long> result = new LinkedHashSet<>();
    for (GlossaryTermRelPO edge : edges) {
      result.add(
          reverse || (related && edge.getToTermId() == root)
              ? edge.getFromTermId()
              : edge.getToTermId());
    }
    return result;
  }

  private void checkEdge(long fromId, long toId, RelationType type) {
    Preconditions.checkArgument(type != null, "relation type cannot be null");
    Preconditions.checkArgument(fromId != toId, "A glossary term cannot be linked to itself");
  }

  private void checkIds(Set<Long> ids) {
    Preconditions.checkArgument(ids != null, "term IDs cannot be null");
    for (Long id : ids) {
      Preconditions.checkArgument(id != null, "term ID cannot be null");
    }
  }

  private long nextDeletedAt(GlossaryTermRelMapper mapper, long metalakeId) {
    // The mutex serializes tombstone generation; PostgreSQL's clock or repeated same-ms changes
    // must not collide with retained generations of the same edge. The index starts with
    // metalake_id.
    return Math.max(
        Math.max(1L, System.currentTimeMillis()),
        Math.addExact(mapper.lastDeletedAt(metalakeId), 1L));
  }
}
