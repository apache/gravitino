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
package org.apache.gravitino.dto.responses;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;

/** A page of visible business revision IDs in descending order. */
public class TermRevisionListResponse extends BaseResponse {
  @JsonProperty("revisions")
  private final long[] revisions;

  /** Creates a response for deserialization. */
  public TermRevisionListResponse() {
    revisions = null;
  }

  /**
   * Creates a page from the caller-visible revision IDs.
   *
   * @param revisions the visible revision IDs in descending order
   */
  public TermRevisionListResponse(long[] revisions) {
    super(0);
    this.revisions = revisions.clone();
  }

  /**
   * Returns a copy of the revision IDs.
   *
   * @return a copy of the revision IDs, or null if the field is unset
   */
  public long[] getRevisions() {
    return revisions == null ? null : revisions.clone();
  }

  @Override
  public void validate() {
    super.validate();
    Preconditions.checkArgument(revisions != null, "revisions must not be null");
  }
}
