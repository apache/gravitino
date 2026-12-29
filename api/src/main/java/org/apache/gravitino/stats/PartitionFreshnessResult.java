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

import com.google.common.base.Preconditions;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.annotation.Evolving;

/** Result of an on-demand daily partition freshness and completeness check. */
@Evolving
public final class PartitionFreshnessResult {

  private final String partitionName;
  private final PartitionFreshnessStatus status;
  private final Instant observationTime;
  private final Instant deadlineTime;
  @Nullable private final Instant arrivalTime;
  @Nullable private final Long rowCount;
  private final String reason;

  /**
   * Creates a new {@link PartitionFreshnessResult}.
   *
   * @param partitionName The expected partition name (e.g., {@code dt=2026-12-28}).
   * @param status The evaluated freshness status.
   * @param observationTime The timestamp when the check observed the evidence.
   * @param deadlineTime The expected arrival deadline in UTC.
   * @param arrivalTime The trusted ingestion arrival time, if the partition arrived.
   * @param rowCount The live row count, if reliably measured.
   * @param reason Human-readable explanation of the check result.
   */
  public PartitionFreshnessResult(
      String partitionName,
      PartitionFreshnessStatus status,
      Instant observationTime,
      Instant deadlineTime,
      @Nullable Instant arrivalTime,
      @Nullable Long rowCount,
      String reason) {
    Preconditions.checkArgument(partitionName != null, "partitionName must not be null");
    Preconditions.checkArgument(status != null, "status must not be null");
    Preconditions.checkArgument(observationTime != null, "observationTime must not be null");
    Preconditions.checkArgument(deadlineTime != null, "deadlineTime must not be null");
    Preconditions.checkArgument(reason != null, "reason must not be null");
    this.partitionName = partitionName;
    this.status = status;
    this.observationTime = observationTime;
    this.deadlineTime = deadlineTime;
    this.arrivalTime = arrivalTime;
    this.rowCount = rowCount;
    this.reason = reason;
  }

  /**
   * Returns the expected partition name.
   *
   * @return The partition name.
   */
  public String partitionName() {
    return partitionName;
  }

  /**
   * Returns the evaluated freshness status.
   *
   * @return The freshness status.
   */
  public PartitionFreshnessStatus status() {
    return status;
  }

  /**
   * Returns the observation timestamp of the check.
   *
   * @return The observation time.
   */
  public Instant observationTime() {
    return observationTime;
  }

  /**
   * Returns the expected arrival deadline.
   *
   * @return The deadline time.
   */
  public Instant deadlineTime() {
    return deadlineTime;
  }

  /**
   * Returns the trusted ingestion arrival time if the partition arrived.
   *
   * @return An optional containing the arrival time.
   */
  public Optional<Instant> arrivalTime() {
    return Optional.ofNullable(arrivalTime);
  }

  /**
   * Returns the live row count if reliably measured.
   *
   * @return An optional containing the live row count.
   */
  public Optional<Long> rowCount() {
    return Optional.ofNullable(rowCount);
  }

  /**
   * Returns a human-readable explanation of the result.
   *
   * @return The reason string.
   */
  public String reason() {
    return reason;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof PartitionFreshnessResult)) {
      return false;
    }
    PartitionFreshnessResult that = (PartitionFreshnessResult) o;
    return Objects.equals(partitionName, that.partitionName)
        && status == that.status
        && Objects.equals(observationTime, that.observationTime)
        && Objects.equals(deadlineTime, that.deadlineTime)
        && Objects.equals(arrivalTime, that.arrivalTime)
        && Objects.equals(rowCount, that.rowCount)
        && Objects.equals(reason, that.reason);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        partitionName, status, observationTime, deadlineTime, arrivalTime, rowCount, reason);
  }
}
