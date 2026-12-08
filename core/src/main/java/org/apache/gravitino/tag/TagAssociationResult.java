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

/** Resulting tag names and actual assignment deltas for success listeners. */
public final class TagAssociationResult {
  private final String[] tagNames;
  private final TagValue[] added;
  private final TagValue[] removed;

  /**
   * Creates an association result.
   *
   * @param tagNames The resulting associated tag names.
   * @param added The added pairs.
   * @param removed The removed pairs.
   */
  public TagAssociationResult(String[] tagNames, TagValue[] added, TagValue[] removed) {
    this.tagNames = tagNames.clone();
    this.added = added == null ? new TagValue[0] : added.clone();
    this.removed = removed == null ? new TagValue[0] : removed.clone();
  }

  /**
   * @return The resulting tag names, as a defensive copy.
   */
  public String[] tagNames() {
    return tagNames.clone();
  }

  /**
   * @return The added pairs, as a defensive copy.
   */
  public TagValue[] added() {
    return added.clone();
  }

  /**
   * @return The removed pairs, as a defensive copy.
   */
  public TagValue[] removed() {
    return removed.clone();
  }
}
