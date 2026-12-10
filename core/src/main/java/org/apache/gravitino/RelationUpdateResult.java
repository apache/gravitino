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
package org.apache.gravitino;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;

/**
 * A relation update's final entities and, when available, its actual transaction-local changes.
 *
 * @param <E> The related entity type.
 */
public final class RelationUpdateResult<E extends Entity & HasIdentifier> {
  private final List<E> entities;
  @Nullable private final RelationEdgeTarget[] added;
  @Nullable private final RelationEdgeTarget[] removed;

  private RelationUpdateResult(
      List<E> entities,
      @Nullable RelationEdgeTarget[] added,
      @Nullable RelationEdgeTarget[] removed) {
    this.entities = List.copyOf(entities);
    this.added = added == null ? null : added.clone();
    this.removed = removed == null ? null : removed.clone();
  }

  /**
   * Creates a result without change attribution, for compatibility with stores returning lists.
   *
   * @param <E> The related entity type.
   * @param entities The final related entities.
   * @return A result whose change sets are unavailable, rather than known to be empty.
   */
  public static <E extends Entity & HasIdentifier> RelationUpdateResult<E> withoutChanges(
      List<E> entities) {
    return new RelationUpdateResult<>(entities, null, null);
  }

  /**
   * Creates a result with actual changes computed under the update's locks.
   *
   * @param <E> The related entity type.
   * @param entities The final related entities.
   * @param added The pairs actually added; empty for a known no-op.
   * @param removed The pairs actually removed; empty for a known no-op.
   * @return The update result.
   */
  public static <E extends Entity & HasIdentifier> RelationUpdateResult<E> withChanges(
      List<E> entities, RelationEdgeTarget[] added, RelationEdgeTarget[] removed) {
    return new RelationUpdateResult<>(
        entities,
        Objects.requireNonNull(added, "added"),
        Objects.requireNonNull(removed, "removed"));
  }

  /**
   * @return The final related entities as an unmodifiable list.
   */
  public List<E> entities() {
    return entities;
  }

  /**
   * @return The actual additions, or empty when attribution is unavailable.
   */
  public Optional<RelationEdgeTarget[]> addedTargets() {
    return Optional.ofNullable(added).map(targets -> targets.clone());
  }

  /**
   * @return The actual removals, or empty when attribution is unavailable.
   */
  public Optional<RelationEdgeTarget[]> removedTargets() {
    return Optional.ofNullable(removed).map(targets -> targets.clone());
  }
}
