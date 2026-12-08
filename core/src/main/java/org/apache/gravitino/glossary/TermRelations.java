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
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.storage.relational.po.GlossaryTermRelPO;
import org.apache.gravitino.storage.relational.service.GlossaryTermRelService;
import org.apache.gravitino.storage.relational.service.GlossaryTermRelService.RelationType;
import org.apache.gravitino.storage.relational.service.GlossaryTermRevisions.Snapshot;

/** The net changes to one term's edges, calculated under the hierarchy mutex. */
final class TermRelations {
  record Edit(RelationType type, String target, boolean add) {
    boolean setsReplacement() {
      return type == RelationType.REPLACED_BY && add;
    }

    @Nullable
    static Edit from(TermChange change) {
      if (change instanceof TermChange.AddBroader c) {
        return new Edit(RelationType.BROADER, c.getBroader(), true);
      }
      if (change instanceof TermChange.RemoveBroader c) {
        return new Edit(RelationType.BROADER, c.getBroader(), false);
      }
      if (change instanceof TermChange.AddRelated c) {
        return new Edit(RelationType.RELATED, c.getRelated(), true);
      }
      if (change instanceof TermChange.RemoveRelated c) {
        return new Edit(RelationType.RELATED, c.getRelated(), false);
      }
      if (change instanceof TermChange.AddContains c) {
        return new Edit(RelationType.CONTAINS, c.getContained(), true);
      }
      if (change instanceof TermChange.RemoveContains c) {
        return new Edit(RelationType.CONTAINS, c.getContained(), false);
      }
      if (change instanceof TermChange.SetReplacement c) {
        return new Edit(RelationType.REPLACED_BY, c.getReplacement(), true);
      }
      if (change instanceof TermChange.ClearReplacement c) {
        return new Edit(RelationType.REPLACED_BY, c.getReplacement(), false);
      }
      return null;
    }
  }

  private static final GlossaryTermRelService EDGES = GlossaryTermRelService.getInstance();
  private final long lake;
  private final long root;
  private final Map<RelationType, Set<Long>> original = new EnumMap<>(RelationType.class);
  private final Map<RelationType, Set<Long>> proposed = new EnumMap<>(RelationType.class);
  private boolean replacementAssigned;

  TermRelations(long lake, long root, boolean creating) {
    this.lake = lake;
    this.root = root;
    for (RelationType type : RelationType.values()) {
      Set<Long> ids = creating ? Set.of() : EDGES.neighbors(lake, root, type, false);
      original.put(type, ids);
      proposed.put(type, new LinkedHashSet<>(ids));
    }
  }

  void edit(Edit edit, long target) {
    Preconditions.checkArgument(root != target, "A term cannot reference itself");
    Set<Long> targets = proposed.get(edit.type());
    if (edit.add()) {
      if (edit.setsReplacement()) {
        targets.clear();
        replacementAssigned = true;
      }
      targets.add(target);
    } else {
      targets.remove(target);
    }
  }

  Set<Long> targets(RelationType type) {
    return Set.copyOf(proposed.get(type));
  }

  Set<Long> broader() {
    return targets(RelationType.BROADER);
  }

  Set<Long> related() {
    return targets(RelationType.RELATED);
  }

  @Nullable
  Long replacement() {
    return Iterables.getOnlyElement(proposed.get(RelationType.REPLACED_BY), null);
  }

  void clearReplacement() {
    proposed.get(RelationType.REPLACED_BY).clear();
  }

  void endDeprecation(Set<Long> visibleIds) {
    Long target = replacement();
    if (target == null) return;
    Preconditions.checkArgument(!replacementAssigned, "A replacement requires a deprecated source");
    if (!visibleIds.contains(target)) {
      throw new NoSuchTermException("Referenced term does not exist");
    }
    clearReplacement();
  }

  void validateRetainedAssignment(GlossaryTerm.Status status, @Nullable Long previous) {
    Long target = replacement();
    if (replacementAssigned
        && target != null
        && (target.equals(previous) || original.get(RelationType.REPLACED_BY).contains(target))) {
      // A repeat assignment can target a successor that has since been deprecated.
      EDGES.validateProposedEdge(lake, root, target, RelationType.REPLACED_BY, status);
    }
  }

  void replace(Snapshot snapshot) {
    replace(RelationType.BROADER, snapshot.broader());
    replace(RelationType.RELATED, snapshot.related());
    replace(RelationType.CONTAINS, snapshot.contains());
    replace(
        RelationType.REPLACED_BY,
        snapshot.effectiveReplacement() == null
            ? Set.of()
            : Set.of(snapshot.effectiveReplacement()));
  }

  private void replace(RelationType type, Set<Long> targets) {
    proposed.get(type).clear();
    proposed.get(type).addAll(targets);
  }

  boolean changed() {
    return !original.equals(proposed);
  }

  Set<Long> changedEndpointsToAuthorize() {
    Set<Long> ids = new HashSet<>();
    for (RelationType type : RelationType.values()) {
      ids.addAll(Sets.symmetricDifference(original.get(type), proposed.get(type)));
    }
    return ids;
  }

  void validateCandidateLinks(GlossaryTerm.Status status) {
    for (RelationType type : new RelationType[] {RelationType.CONTAINS, RelationType.REPLACED_BY}) {
      for (long target : Sets.difference(proposed.get(type), original.get(type))) {
        EDGES.validateProposedEdge(lake, root, target, type, status);
      }
    }
  }

  void validate(int limit) {
    Set<Long> oldParents = original.get(RelationType.BROADER);
    Set<Long> oldRelated = original.get(RelationType.RELATED);
    Set<Long> parents = broader();
    Set<Long> related = related();
    if (oldParents.containsAll(parents) && oldRelated.containsAll(related)) {
      return;
    }
    // Only paths through root can become longer, and only pairs spanning its two sides
    // can acquire a new ancestor relationship. Read the final outgoing edges from the plan.
    Map<Long, Set<Long>> above = graph(true);
    Map<Long, Set<Long>> below = graph(false);
    Preconditions.checkArgument(
        depth(root, above, new HashMap<>(), limit) + depth(root, below, new HashMap<>(), limit)
            <= limit,
        "Glossary hierarchy exceeds the maximum depth of %s links",
        limit);
    for (long id : related) {
      Preconditions.checkArgument(
          !above.containsKey(id) && !below.containsKey(id),
          "Related terms cannot be ancestors or descendants");
    }
    if (!oldParents.containsAll(parents)) {
      for (GlossaryTermRelPO edge : EDGES.listRelatedEdges(lake, below.keySet())) {
        long a = edge.getFromTermId(), b = edge.getToTermId();
        if (a == root || b == root) {
          continue; // Root's final RELATED set was checked above.
        }
        Preconditions.checkArgument(
            !(below.containsKey(a) && above.containsKey(b)
                || below.containsKey(b) && above.containsKey(a)),
            "Broader change would make related terms ancestors");
      }
    }
  }

  private Map<Long, Set<Long>> graph(boolean upward) {
    Set<Long> parents = broader();
    Map<Long, Set<Long>> graph = new HashMap<>();
    Set<Long> frontier = Set.of(root);
    while (!frontier.isEmpty()) {
      frontier.forEach(id -> graph.put(id, new HashSet<>()));
      if (upward && frontier.contains(root)) {
        graph.get(root).addAll(parents);
      } else {
        for (GlossaryTermRelPO edge :
            upward
                ? EDGES.listBroaderEdges(lake, frontier)
                : EDGES.listNarrowerEdges(lake, frontier)) {
          long from = upward ? edge.getFromTermId() : edge.getToTermId();
          long to = upward ? edge.getToTermId() : edge.getFromTermId();
          // Incoming walks can encounter an old outgoing edge of root which this edit removed.
          if (!upward && to == root && !parents.contains(from)) {
            continue;
          }
          Preconditions.checkArgument(to != root, "Glossary hierarchy contains a cycle");
          graph.get(from).add(to);
        }
      }
      Set<Long> next = new HashSet<>();
      for (long id : frontier) {
        next.addAll(graph.get(id));
      }
      next.removeAll(graph.keySet());
      frontier = next;
    }
    return graph;
  }

  private static int depth(
      long id, Map<Long, Set<Long>> graph, Map<Long, Integer> known, int remaining) {
    Preconditions.checkArgument(remaining >= 0, "Glossary hierarchy exceeds the maximum depth");
    Integer cached = known.get(id);
    if (cached != null) {
      Preconditions.checkArgument(cached >= 0, "Glossary hierarchy contains a cycle");
      return cached;
    }
    known.put(id, -1);
    int result = 0;
    for (long next : graph.get(id)) {
      result = Math.max(result, 1 + depth(next, graph, known, remaining - 1));
    }
    known.put(id, result);
    return result;
  }

  void persist() {
    for (RelationType type : RelationType.values()) {
      persist(type, original.get(type), proposed.get(type));
    }
  }

  private void persist(RelationType type, Set<Long> before, Set<Long> after) {
    // Each add or remove reacquires locks already held by this transaction. For large batches,
    // the extra database round trips can keep other writers waiting on the hierarchy mutex longer.
    for (long id : before) {
      if (!after.contains(id)) {
        EDGES.remove(lake, root, id, type);
      }
    }
    for (long id : after) {
      if (!before.contains(id)) {
        EDGES.add(lake, root, id, type);
      }
    }
  }
}
