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
package org.apache.gravitino.stats;

import java.time.Instant;
import java.util.Optional;
import javax.annotation.Nullable;

/**
 * Trusted ingestion evidence and partition-level statistics used to evaluate partition freshness
 * and completeness independently of maintenance job outcomes (such as compaction).
 */
public final class PartitionArrivalEvidence {

  private final boolean evidenceAvailable;
  @Nullable private final Instant evidenceObservationTime;
  private final boolean partitionPresent;
  @Nullable private final Instant partitionIngestionTime;
  @Nullable private final Long liveRowCount;
  @Nullable private final Long physicalFileRecordCount;
  private final boolean hasDeletes;

  private PartitionArrivalEvidence(
      boolean evidenceAvailable,
      @Nullable Instant evidenceObservationTime,
      boolean partitionPresent,
      @Nullable Instant partitionIngestionTime,
      @Nullable Long liveRowCount,
      @Nullable Long physicalFileRecordCount,
      boolean hasDeletes) {
    this.evidenceAvailable = evidenceAvailable;
    this.evidenceObservationTime = evidenceObservationTime;
    this.partitionPresent = partitionPresent;
    this.partitionIngestionTime = partitionIngestionTime;
    this.liveRowCount = liveRowCount;
    this.physicalFileRecordCount = physicalFileRecordCount;
    this.hasDeletes = hasDeletes;
  }

  /**
   * Returns whether ingestion evidence is available (false during source/catalog outages).
   *
   * @return {@code true} if evidence is available.
   */
  public boolean evidenceAvailable() {
    return evidenceAvailable;
  }

  /**
   * Returns when the ingestion evidence was observed.
   *
   * @return The observation time, if available.
   */
  public Optional<Instant> evidenceObservationTime() {
    return Optional.ofNullable(evidenceObservationTime);
  }

  /**
   * Returns whether the expected partition is present in the table.
   *
   * @return {@code true} if the partition is present.
   */
  public boolean partitionPresent() {
    return partitionPresent;
  }

  /**
   * Returns the trusted ingestion time of the partition (distinct from compaction/maintenance
   * snapshot timestamps).
   *
   * @return The partition ingestion time, if present.
   */
  public Optional<Instant> partitionIngestionTime() {
    return Optional.ofNullable(partitionIngestionTime);
  }

  /**
   * Returns the live row count (accounting for deletes), if reliably measured.
   *
   * @return The live row count, if available.
   */
  public Optional<Long> liveRowCount() {
    return Optional.ofNullable(liveRowCount);
  }

  /**
   * Returns the raw physical data-file record count, which is unreliable as a live row count when
   * {@link #hasDeletes()} is {@code true}.
   *
   * @return The physical file record count, if available.
   */
  public Optional<Long> physicalFileRecordCount() {
    return Optional.ofNullable(physicalFileRecordCount);
  }

  /**
   * Returns whether delete files (equality or position deletes) are present for this partition.
   *
   * @return {@code true} if deletes are present.
   */
  public boolean hasDeletes() {
    return hasDeletes;
  }

  /**
   * Creates a new builder for {@link PartitionArrivalEvidence}.
   *
   * @return A new builder.
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link PartitionArrivalEvidence}. */
  public static final class Builder {
    private boolean evidenceAvailable = true;
    @Nullable private Instant evidenceObservationTime;
    private boolean partitionPresent;
    @Nullable private Instant partitionIngestionTime;
    @Nullable private Long liveRowCount;
    @Nullable private Long physicalFileRecordCount;
    private boolean hasDeletes;

    private Builder() {}

    /**
     * Sets whether ingestion evidence is available.
     *
     * @param evidenceAvailable {@code true} if available.
     * @return This builder.
     */
    public Builder withEvidenceAvailable(boolean evidenceAvailable) {
      this.evidenceAvailable = evidenceAvailable;
      return this;
    }

    /**
     * Sets when the ingestion evidence was observed.
     *
     * @param evidenceObservationTime The observation time.
     * @return This builder.
     */
    public Builder withEvidenceObservationTime(@Nullable Instant evidenceObservationTime) {
      this.evidenceObservationTime = evidenceObservationTime;
      return this;
    }

    /**
     * Sets whether the expected partition is present.
     *
     * @param partitionPresent {@code true} if present.
     * @return This builder.
     */
    public Builder withPartitionPresent(boolean partitionPresent) {
      this.partitionPresent = partitionPresent;
      return this;
    }

    /**
     * Sets the trusted ingestion timestamp of the partition.
     *
     * @param partitionIngestionTime The ingestion timestamp.
     * @return This builder.
     */
    public Builder withPartitionIngestionTime(@Nullable Instant partitionIngestionTime) {
      this.partitionIngestionTime = partitionIngestionTime;
      return this;
    }

    /**
     * Sets the reliable live row count.
     *
     * @param liveRowCount The live row count.
     * @return This builder.
     */
    public Builder withLiveRowCount(@Nullable Long liveRowCount) {
      this.liveRowCount = liveRowCount;
      return this;
    }

    /**
     * Sets the physical data-file record count.
     *
     * @param physicalFileRecordCount The physical file record count.
     * @return This builder.
     */
    public Builder withPhysicalFileRecordCount(@Nullable Long physicalFileRecordCount) {
      this.physicalFileRecordCount = physicalFileRecordCount;
      return this;
    }

    /**
     * Sets whether delete files exist for the partition.
     *
     * @param hasDeletes {@code true} if delete files exist.
     * @return This builder.
     */
    public Builder withHasDeletes(boolean hasDeletes) {
      this.hasDeletes = hasDeletes;
      return this;
    }

    /**
     * Builds the {@link PartitionArrivalEvidence}.
     *
     * @return A new {@link PartitionArrivalEvidence}.
     */
    public PartitionArrivalEvidence build() {
      return new PartitionArrivalEvidence(
          evidenceAvailable,
          evidenceObservationTime,
          partitionPresent,
          partitionIngestionTime,
          liveRowCount,
          physicalFileRecordCount,
          hasDeletes);
    }
  }
}
