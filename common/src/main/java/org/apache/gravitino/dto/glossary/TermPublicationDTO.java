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
package org.apache.gravitino.dto.glossary;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import javax.annotation.Nullable;
import lombok.Getter;
import org.apache.gravitino.glossary.TermPublication;

/** The exact business revision returned by a write and its current publication pointers. */
@Getter
public final class TermPublicationDTO {
  @JsonSerialize(using = ToStringSerializer.class)
  private final long termId;

  private final long revisionId;

  @JsonSerialize(using = ToStringSerializer.class)
  private final TermPublication.State state;

  @JsonInclude(JsonInclude.Include.ALWAYS)
  private final @Nullable Long publishedRevisionId;

  @JsonInclude(JsonInclude.Include.ALWAYS)
  private final @Nullable Long candidateRevisionId;

  /**
   * Creates the wire representation of the publication result.
   *
   * @param termId stable ID shared by all revisions of the term
   * @param revisionId revision number of the returned snapshot
   * @param state lifecycle state of the returned revision
   * @param publishedRevisionId current published revision, or {@code null} before first publication
   * @param candidateRevisionId current candidate revision, or {@code null} if no candidate is
   *     visible
   */
  @JsonCreator
  public TermPublicationDTO(
      @JsonProperty("termId") long termId,
      @JsonProperty("revisionId") long revisionId,
      @JsonProperty("state") TermPublication.State state,
      @JsonProperty("publishedRevisionId") @Nullable Long publishedRevisionId,
      @JsonProperty("candidateRevisionId") @Nullable Long candidateRevisionId) {
    this.termId = termId;
    this.revisionId = revisionId;
    this.state = state;
    this.publishedRevisionId = publishedRevisionId;
    this.candidateRevisionId = candidateRevisionId;
  }

  /**
   * Projects the business revision independently of the live concurrency version.
   *
   * @param publication publication result to convert
   * @return the wire representation of the returned revision and its publication pointers
   */
  public static TermPublicationDTO from(TermPublication publication) {
    return new TermPublicationDTO(
        publication.termId(),
        publication.revisionId(),
        publication.state(),
        publication.publishedRevisionId(),
        publication.candidateRevisionId());
  }
}
