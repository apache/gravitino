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

package org.apache.gravitino.tag;

import java.util.AbstractList;
import java.util.List;
import org.apache.gravitino.meta.TagEntity;

/** Immutable assignments and actual deltas returned by a locked storage update. */
public final class TagAssignmentUpdateResult extends AbstractList<TagEntity> {
  private final List<TagEntity> assignments;
  private final TagValue[] added;
  private final TagValue[] removed;

  /**
   * Creates a storage result compatible with the relation operation's list return type.
   *
   * @param assignments The resulting direct assignments.
   * @param added Pairs actually added by the transaction.
   * @param removed Pairs actually removed by the transaction.
   */
  public TagAssignmentUpdateResult(
      List<TagEntity> assignments, TagValue[] added, TagValue[] removed) {
    this.assignments = List.copyOf(assignments);
    this.added = added.clone();
    this.removed = removed.clone();
  }

  @Override
  public TagEntity get(int index) {
    return assignments.get(index);
  }

  @Override
  public int size() {
    return assignments.size();
  }

  /**
   * @return The pairs actually added, as a defensive copy.
   */
  public TagValue[] added() {
    return added.clone();
  }

  /**
   * @return The pairs actually removed, as a defensive copy.
   */
  public TagValue[] removed() {
    return removed.clone();
  }
}
