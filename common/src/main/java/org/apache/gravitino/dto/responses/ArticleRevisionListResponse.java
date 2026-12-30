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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import lombok.Getter;
import org.apache.gravitino.dto.kb.ArticleRevisionSummaryDTO;
import org.apache.gravitino.kb.ArticleRevisionPage;

/** A page of committed revisions. */
@Getter
public class ArticleRevisionListResponse extends BaseResponse {
  private final List<ArticleRevisionSummaryDTO> revisions;
  private final boolean hasMore;

  /**
   * Creates a revision page response.
   *
   * @param revisions the visible revision summaries
   * @param hasMore whether another visible revision follows
   */
  @JsonCreator
  public ArticleRevisionListResponse(
      @JsonProperty("revisions") List<ArticleRevisionSummaryDTO> revisions,
      @JsonProperty("hasMore") boolean hasMore) {
    super(0);
    this.revisions =
        revisions == null ? null : Collections.unmodifiableList(new ArrayList<>(revisions));
    this.hasMore = hasMore;
  }

  /** {@inheritDoc} */
  @Override
  public void validate() {
    super.validate();
    Preconditions.checkArgument(revisions != null, "revisions is required");
    for (ArticleRevisionSummaryDTO summary : revisions) {
      Preconditions.checkArgument(summary != null, "revision summary is required");
      Preconditions.checkArgument(summary.revision() > 0, "revision must be positive");
      Preconditions.checkArgument(summary.title() != null, "revision title is required");
      Preconditions.checkArgument(summary.status() != null, "revision status is required");
      Preconditions.checkArgument(summary.auditInfo() != null, "revision audit info is required");
    }
  }

  /**
   * @return the visible revision summaries and continuation flag
   */
  public ArticleRevisionPage toPage() {
    return ArticleRevisionPage.of(ImmutableList.copyOf(revisions), hasMore);
  }
}
