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

package org.apache.gravitino.kb;

import com.google.common.collect.ImmutableList;
import java.util.List;
import org.apache.gravitino.annotation.Evolving;

/** One page of revision summaries visible to the caller. */
@Evolving
public class ArticleRevisionPage {

  private final List<ArticleRevisionSummary> revisions;
  private final boolean hasMore;

  /**
   * Creates a page of visible Article revisions.
   *
   * @param revisions the summaries on this page
   * @param hasMore whether another visible revision follows this page
   * @return the page
   */
  public static ArticleRevisionPage of(List<ArticleRevisionSummary> revisions, boolean hasMore) {
    return new ArticleRevisionPage(revisions, hasMore);
  }

  private ArticleRevisionPage(List<ArticleRevisionSummary> revisions, boolean hasMore) {
    this.revisions = revisions == null ? ImmutableList.of() : ImmutableList.copyOf(revisions);
    this.hasMore = hasMore;
  }

  /**
   * @return the summaries in this page
   */
  public List<ArticleRevisionSummary> revisions() {
    return revisions;
  }

  /**
   * @return whether another visible revision follows this page
   */
  public boolean hasMore() {
    return hasMore;
  }
}
