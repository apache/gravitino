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

package org.apache.gravitino.glossary;

import com.google.common.base.Preconditions;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.gravitino.annotation.Evolving;

/**
 * Result of a glossary write or history read. Revision numbers are scoped to the stable term ID.
 */
@Evolving
public final class TermPublication {
  /** Lifecycle of this exact revision. */
  public enum State {
    /**
     * Published at least once. The published revision ID identifies the currently live snapshot.
     */
    PUBLISHED,
    /** Saved privately without submission. */
    DRAFT,
    /** Awaiting a publication decision. */
    SUBMITTED,
    /** A decision declined this exact candidate. */
    REJECTED,
    /** A newer candidate replaced this one. */
    SUPERSEDED
  }

  private final long termId;
  private final long revisionId;
  private final State state;
  @Nullable private final Long publishedRevisionId;
  @Nullable private final Long candidateRevisionId;

  /**
   * Describes one revision and the current publication state of its term.
   *
   * @param termId stable term ID shared by all its revisions
   * @param revisionId positive revision number of the returned snapshot
   * @param state lifecycle state of the returned revision
   * @param publishedRevisionId current published revision, or null before first publication
   * @param candidateRevisionId current candidate revision, or null if no candidate is visible
   */
  public TermPublication(
      long termId,
      long revisionId,
      State state,
      @Nullable Long publishedRevisionId,
      @Nullable Long candidateRevisionId) {
    Preconditions.checkArgument(revisionId >= 1, "revisionId must be positive");
    Preconditions.checkArgument(state != null, "state cannot be null");
    Preconditions.checkArgument(
        publishedRevisionId == null || publishedRevisionId >= 1,
        "publishedRevisionId must be positive");
    Preconditions.checkArgument(
        candidateRevisionId == null || candidateRevisionId >= 1,
        "candidateRevisionId must be positive");
    this.termId = termId;
    this.revisionId = revisionId;
    this.state = state;
    this.publishedRevisionId = publishedRevisionId;
    this.candidateRevisionId = candidateRevisionId;
  }

  /**
   * @return the stable term ID retained across renames and publication
   */
  public long termId() {
    return termId;
  }

  /**
   * @return the revision number of the returned snapshot
   */
  public long revisionId() {
    return revisionId;
  }

  /**
   * @return the lifecycle state of the returned revision
   */
  public State state() {
    return state;
  }

  /**
   * @return the current published revision, or null before first publication
   */
  @Nullable
  public Long publishedRevisionId() {
    return publishedRevisionId;
  }

  /**
   * @return the current candidate revision, or null if no candidate is visible
   */
  @Nullable
  public Long candidateRevisionId() {
    return candidateRevisionId;
  }

  @Override
  public boolean equals(@Nullable Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof TermPublication)) {
      return false;
    }
    TermPublication that = (TermPublication) o;
    return termId == that.termId
        && revisionId == that.revisionId
        && state == that.state
        && Objects.equals(publishedRevisionId, that.publishedRevisionId)
        && Objects.equals(candidateRevisionId, that.candidateRevisionId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(termId, revisionId, state, publishedRevisionId, candidateRevisionId);
  }

  @Override
  public String toString() {
    return "TermPublication{termId="
        + termId
        + ", revisionId="
        + revisionId
        + ", state="
        + state
        + ", publishedRevisionId="
        + publishedRevisionId
        + ", candidateRevisionId="
        + candidateRevisionId
        + "}";
  }
}
