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
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import lombok.Getter;
import org.apache.gravitino.dto.kb.ArticleBodyDTO;
import org.apache.gravitino.dto.kb.ArticleDTO;
import org.apache.gravitino.kb.ArticleBody;
import org.apache.gravitino.kb.ArticleMetadata;
import org.apache.gravitino.kb.ArticleRevision;

/** A read-only revision, including source and visible metadata from one snapshot. */
@Getter
public class ArticleRevisionResponse extends BaseResponse implements ArticleRevision {
  private final long revision;

  @JsonIgnoreProperties("revisionToken")
  private final ArticleDTO article;

  private final ArticleBodyDTO body;

  /**
   * Creates a revision response.
   *
   * @param revision the committed revision number
   * @param article the visible metadata
   * @param body the stored source
   */
  @JsonCreator
  public ArticleRevisionResponse(
      @JsonProperty("revision") long revision,
      @JsonProperty("article") ArticleDTO article,
      @JsonProperty("body") ArticleBodyDTO body) {
    super(0);
    this.revision = revision;
    this.article = article;
    this.body = body;
  }

  /** {@inheritDoc} */
  @Override
  public void validate() {
    super.validate();
    Preconditions.checkArgument(revision > 0, "revision must be positive");
    Preconditions.checkArgument(article != null, "article is required");
    Preconditions.checkArgument(body != null, "body is required");
    body.toBody();
  }

  /** {@inheritDoc} */
  @Override
  public long revision() {
    return revision;
  }

  /** {@inheritDoc} */
  @Override
  public ArticleMetadata article() {
    return article;
  }

  /** {@inheritDoc} */
  @Override
  public ArticleBody body() {
    return body.toBody();
  }
}
