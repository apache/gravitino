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

package org.apache.gravitino.dto.kb;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Getter;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.kb.ArticleRevisionSummary;
import org.apache.gravitino.kb.ArticleStatus;

/** Wire representation of a committed Article revision summary. */
@Getter
public class ArticleRevisionSummaryDTO implements ArticleRevisionSummary {
  private final long revision;
  private final String title;
  private final ArticleStatus status;

  @JsonProperty("audit_info")
  private final AuditDTO auditInfo;

  /**
   * Creates a visible revision summary.
   *
   * @param revision the committed revision number
   * @param title the saved title
   * @param status the saved publication status
   * @param auditInfo the saved Article audit
   */
  @JsonCreator
  public ArticleRevisionSummaryDTO(
      @JsonProperty("revision") long revision,
      @JsonProperty("title") String title,
      @JsonProperty("status") ArticleStatus status,
      @JsonProperty("audit_info") AuditDTO auditInfo) {
    this.revision = revision;
    this.title = title;
    this.status = status;
    this.auditInfo = auditInfo;
  }

  /** {@inheritDoc} */
  @Override
  public long revision() {
    return revision;
  }

  /** {@inheritDoc} */
  @Override
  public String title() {
    return title;
  }

  /** {@inheritDoc} */
  @Override
  public ArticleStatus status() {
    return status;
  }

  /** {@inheritDoc} */
  @Override
  public AuditDTO auditInfo() {
    return auditInfo;
  }
}
