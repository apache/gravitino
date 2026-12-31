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
package org.apache.gravitino.classification;

import com.google.common.base.Preconditions;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.annotation.Evolving;

/**
 * Reviewable finding recommending a sensitive column tag inferred from direct column-level Spark
 * OpenLineage evidence.
 */
@Evolving
public final class ColumnTagFinding {

  private final String findingId;
  private final String metalake;
  private final NameIdentifier sourceTable;
  private final String sourceColumn;
  private final NameIdentifier destinationTable;
  private final String destinationColumn;
  private final String suggestedTag;
  private final String runId;
  private final Instant eventTime;
  private final FindingStatus status;
  @Nullable private final String reviewedBy;
  @Nullable private final Instant reviewedAt;

  /**
   * Creates a new {@link ColumnTagFinding}.
   *
   * @param findingId Unique finding identifier.
   * @param metalake Metalake name.
   * @param sourceTable Source table identifier ({@code catalog.schema.table}).
   * @param sourceColumn Source column name.
   * @param destinationTable Destination table identifier ({@code catalog.schema.table}).
   * @param destinationColumn Destination column name.
   * @param suggestedTag Suggested sensitive tag name.
   * @param runId OpenLineage run identifier.
   * @param eventTime OpenLineage event timestamp.
   * @param status Current review status.
   * @param reviewedBy Reviewer principal name, if reviewed.
   * @param reviewedAt Review timestamp, if reviewed.
   */
  public ColumnTagFinding(
      String findingId,
      String metalake,
      NameIdentifier sourceTable,
      String sourceColumn,
      NameIdentifier destinationTable,
      String destinationColumn,
      String suggestedTag,
      String runId,
      Instant eventTime,
      FindingStatus status,
      @Nullable String reviewedBy,
      @Nullable Instant reviewedAt) {
    Preconditions.checkArgument(findingId != null, "findingId must not be null");
    Preconditions.checkArgument(metalake != null, "metalake must not be null");
    Preconditions.checkArgument(sourceTable != null, "sourceTable must not be null");
    Preconditions.checkArgument(sourceColumn != null, "sourceColumn must not be null");
    Preconditions.checkArgument(destinationTable != null, "destinationTable must not be null");
    Preconditions.checkArgument(destinationColumn != null, "destinationColumn must not be null");
    Preconditions.checkArgument(suggestedTag != null, "suggestedTag must not be null");
    Preconditions.checkArgument(runId != null, "runId must not be null");
    Preconditions.checkArgument(eventTime != null, "eventTime must not be null");
    Preconditions.checkArgument(status != null, "status must not be null");
    this.findingId = findingId;
    this.metalake = metalake;
    this.sourceTable = sourceTable;
    this.sourceColumn = sourceColumn;
    this.destinationTable = destinationTable;
    this.destinationColumn = destinationColumn;
    this.suggestedTag = suggestedTag;
    this.runId = runId;
    this.eventTime = eventTime;
    this.status = status;
    this.reviewedBy = reviewedBy;
    this.reviewedAt = reviewedAt;
  }

  /**
   * @return The unique finding ID.
   */
  public String findingId() {
    return findingId;
  }

  /**
   * @return The metalake name.
   */
  public String metalake() {
    return metalake;
  }

  /**
   * @return The source table identifier.
   */
  public NameIdentifier sourceTable() {
    return sourceTable;
  }

  /**
   * @return The source column name.
   */
  public String sourceColumn() {
    return sourceColumn;
  }

  /**
   * @return The destination table identifier.
   */
  public NameIdentifier destinationTable() {
    return destinationTable;
  }

  /**
   * @return The destination column name.
   */
  public String destinationColumn() {
    return destinationColumn;
  }

  /**
   * @return The suggested sensitive tag name.
   */
  public String suggestedTag() {
    return suggestedTag;
  }

  /**
   * @return The OpenLineage run ID.
   */
  public String runId() {
    return runId;
  }

  /**
   * @return The OpenLineage event time.
   */
  public Instant eventTime() {
    return eventTime;
  }

  /**
   * @return The current review status.
   */
  public FindingStatus status() {
    return status;
  }

  /**
   * @return The reviewer principal name, if reviewed.
   */
  public Optional<String> reviewedBy() {
    return Optional.ofNullable(reviewedBy);
  }

  /**
   * @return The review timestamp, if reviewed.
   */
  public Optional<Instant> reviewedAt() {
    return Optional.ofNullable(reviewedAt);
  }

  /**
   * Returns a copy of this finding with an updated review status.
   *
   * @param newStatus The new review status.
   * @param reviewer The reviewer principal name.
   * @param timestamp The review timestamp.
   * @return An updated {@link ColumnTagFinding}.
   */
  public ColumnTagFinding withReview(FindingStatus newStatus, String reviewer, Instant timestamp) {
    return new ColumnTagFinding(
        findingId,
        metalake,
        sourceTable,
        sourceColumn,
        destinationTable,
        destinationColumn,
        suggestedTag,
        runId,
        eventTime,
        newStatus,
        reviewer,
        timestamp);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ColumnTagFinding)) {
      return false;
    }
    ColumnTagFinding that = (ColumnTagFinding) o;
    return Objects.equals(findingId, that.findingId)
        && Objects.equals(metalake, that.metalake)
        && Objects.equals(sourceTable, that.sourceTable)
        && Objects.equals(sourceColumn, that.sourceColumn)
        && Objects.equals(destinationTable, that.destinationTable)
        && Objects.equals(destinationColumn, that.destinationColumn)
        && Objects.equals(suggestedTag, that.suggestedTag)
        && Objects.equals(runId, that.runId)
        && Objects.equals(eventTime, that.eventTime)
        && status == that.status
        && Objects.equals(reviewedBy, that.reviewedBy)
        && Objects.equals(reviewedAt, that.reviewedAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        findingId,
        metalake,
        sourceTable,
        sourceColumn,
        destinationTable,
        destinationColumn,
        suggestedTag,
        runId,
        eventTime,
        status,
        reviewedBy,
        reviewedAt);
  }
}
