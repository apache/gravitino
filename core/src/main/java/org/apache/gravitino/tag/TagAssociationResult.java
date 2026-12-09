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

import javax.annotation.Nullable;

/** Resulting tag names and actual assignment deltas for success listeners. */
public final class TagAssociationResult {
  private final String[] tagNames;
  private final TagValue[] added;
  private final TagValue[] removed;
  private final boolean actualDeltasAvailable;

  /**
   * Creates an association result.
   *
   * @param tagNames The resulting associated tag names.
   * @param added The added pairs.
   * @param removed The removed pairs.
   */
  public TagAssociationResult(
      String[] tagNames, @Nullable TagValue[] added, @Nullable TagValue[] removed) {
    this(tagNames, added, removed, true);
  }

  private TagAssociationResult(
      String[] tagNames,
      @Nullable TagValue[] added,
      @Nullable TagValue[] removed,
      boolean actualDeltasAvailable) {
    this.actualDeltasAvailable = actualDeltasAvailable;
    this.tagNames = tagNames.clone();
    this.added = added == null ? new TagValue[0] : added.clone();
    this.removed = removed == null ? new TagValue[0] : removed.clone();
  }

  /**
   * Creates a compatibility result whose actual changes are unavailable.
   *
   * @param tagNames The resulting associated tag names.
   * @return A result with unavailable attribution, distinct from a known empty delta.
   */
  public static TagAssociationResult withoutActualDeltas(String[] tagNames) {
    return new TagAssociationResult(tagNames, null, null, false);
  }

  /**
   * @return Whether additions and removals are known actual changes.
   */
  public boolean hasActualDeltas() {
    return actualDeltasAvailable;
  }

  /**
   * @return The resulting tag names, as a defensive copy.
   */
  public String[] tagNames() {
    return tagNames.clone();
  }

  /**
   * @return The added pairs as a defensive copy. Consult {@link #hasActualDeltas()} before treating
   *     an empty array as a known no-op.
   */
  public TagValue[] added() {
    return added.clone();
  }

  /**
   * @return The removed pairs as a defensive copy. Consult {@link #hasActualDeltas()} before
   *     treating an empty array as a known no-op.
   */
  public TagValue[] removed() {
    return removed.clone();
  }
}
