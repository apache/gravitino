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
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

/**
 * Evaluates on-demand freshness and completeness checks for expected daily Iceberg partitions using
 * trusted ingestion evidence and partition statistics.
 */
public final class PartitionFreshnessChecker {

  /** Standard statistic name for live row count. */
  public static final String STAT_ROW_COUNT = "row_count";

  /** Custom statistic name for Iceberg delete file count. */
  public static final String STAT_DELETE_FILE_NUMBER =
      Statistic.CUSTOM_PREFIX + "delete-file-number";

  /** Custom statistic name for physical data-file record count. */
  public static final String STAT_PHYSICAL_RECORD_COUNT =
      Statistic.CUSTOM_PREFIX + "physical-record-count";

  /**
   * Evaluates partition freshness and completeness against trusted ingestion evidence.
   *
   * @param expectation The daily partition freshness expectation.
   * @param targetPartitionDate The logical date of the partition being checked.
   * @param evidence The trusted ingestion evidence.
   * @param checkTime The current time at which the on-demand check is executed.
   * @return The evaluated {@link PartitionFreshnessResult}.
   */
  public PartitionFreshnessResult check(
      PartitionFreshnessExpectation expectation,
      LocalDate targetPartitionDate,
      PartitionArrivalEvidence evidence,
      Instant checkTime) {
    Preconditions.checkArgument(expectation != null, "expectation must not be null");
    Preconditions.checkArgument(
        targetPartitionDate != null, "targetPartitionDate must not be null");
    Preconditions.checkArgument(evidence != null, "evidence must not be null");
    Preconditions.checkArgument(checkTime != null, "checkTime must not be null");

    String partitionName = expectation.formatPartitionName(targetPartitionDate);
    Instant deadline = expectation.deadlineFor(targetPartitionDate);

    if (!evidence.evidenceAvailable() || evidence.evidenceObservationTime().isEmpty()) {
      return new PartitionFreshnessResult(
          partitionName,
          PartitionFreshnessStatus.UNKNOWN,
          checkTime,
          deadline,
          null,
          null,
          "Ingestion evidence is unavailable");
    }

    Instant observationTime = evidence.evidenceObservationTime().get();
    Duration evidenceAge = Duration.between(observationTime, checkTime);
    if (evidenceAge.compareTo(expectation.maxEvidenceStaleness()) > 0) {
      return new PartitionFreshnessResult(
          partitionName,
          PartitionFreshnessStatus.UNKNOWN,
          observationTime,
          deadline,
          null,
          null,
          "Ingestion evidence is stale (age " + evidenceAge + ")");
    }

    if (!evidence.partitionPresent()) {
      if (observationTime.isAfter(deadline)) {
        return new PartitionFreshnessResult(
            partitionName,
            PartitionFreshnessStatus.MISSED_DEADLINE,
            observationTime,
            deadline,
            null,
            null,
            "Partition is absent after expected deadline " + deadline);
      }
      return new PartitionFreshnessResult(
          partitionName,
          PartitionFreshnessStatus.PENDING,
          observationTime,
          deadline,
          null,
          null,
          "Partition has not arrived yet; deadline is " + deadline);
    }

    Optional<Instant> arrivalTimeOpt = evidence.partitionIngestionTime();
    if (arrivalTimeOpt.isEmpty()) {
      return new PartitionFreshnessResult(
          partitionName,
          PartitionFreshnessStatus.UNKNOWN,
          observationTime,
          deadline,
          null,
          null,
          "Partition is present but trusted ingestion timestamp is missing");
    }

    Instant arrivalTime = arrivalTimeOpt.get();
    Long reliableRowCount = resolveReliableLiveRowCount(evidence);

    if (expectation.minRowCount().isPresent()) {
      if (reliableRowCount == null) {
        String reason =
            evidence.hasDeletes()
                ? "Live row count is unavailable because deletes make physical file record counts unreliable"
                : "Live row count measurement is unavailable";
        return new PartitionFreshnessResult(
            partitionName,
            PartitionFreshnessStatus.UNKNOWN,
            observationTime,
            deadline,
            arrivalTime,
            null,
            reason);
      }
      long minRows = expectation.minRowCount().get();
      if (reliableRowCount < minRows) {
        return new PartitionFreshnessResult(
            partitionName,
            PartitionFreshnessStatus.FAILED_COUNT,
            observationTime,
            deadline,
            arrivalTime,
            reliableRowCount,
            "Live row count " + reliableRowCount + " is below expected minimum " + minRows);
      }
    }

    if (!arrivalTime.isAfter(deadline)) {
      return new PartitionFreshnessResult(
          partitionName,
          PartitionFreshnessStatus.ON_TIME,
          observationTime,
          deadline,
          arrivalTime,
          reliableRowCount,
          "Partition arrived on time at " + arrivalTime);
    }

    return new PartitionFreshnessResult(
        partitionName,
        PartitionFreshnessStatus.LATE_RECOVERED,
        observationTime,
        deadline,
        arrivalTime,
        reliableRowCount,
        "Partition arrived late at " + arrivalTime + " (deadline was " + deadline + ")");
  }

  /**
   * Evaluates partition freshness and completeness by extracting statistics from {@link
   * PartitionStatistics} alongside trusted ingestion presence/time evidence.
   *
   * @param expectation The daily partition freshness expectation.
   * @param targetPartitionDate The logical date of the partition being checked.
   * @param partitionStatistics The partition statistics list (e.g., from {@link
   *     SupportsPartitionStatistics}).
   * @param evidenceAvailable Whether the ingestion/partition source is reachable.
   * @param evidenceObservationTime When the evidence was observed.
   * @param partitionIngestionTime Trusted ingestion timestamp for the partition, if ingested.
   * @param checkTime The current time at which the check is executed.
   * @return The evaluated {@link PartitionFreshnessResult}.
   */
  public PartitionFreshnessResult checkFromStatistics(
      PartitionFreshnessExpectation expectation,
      LocalDate targetPartitionDate,
      List<PartitionStatistics> partitionStatistics,
      boolean evidenceAvailable,
      Instant evidenceObservationTime,
      Instant partitionIngestionTime,
      Instant checkTime) {
    String partitionName = expectation.formatPartitionName(targetPartitionDate);
    PartitionStatistics matched =
        partitionStatistics == null
            ? null
            : partitionStatistics.stream()
                .filter(ps -> partitionName.equals(ps.partitionName()))
                .findFirst()
                .orElse(null);

    if (matched == null) {
      return check(
          expectation,
          targetPartitionDate,
          PartitionArrivalEvidence.builder()
              .withEvidenceAvailable(evidenceAvailable)
              .withEvidenceObservationTime(evidenceObservationTime)
              .withPartitionPresent(false)
              .build(),
          checkTime);
    }

    Long liveRowCount = null;
    Long physicalRecordCount = null;
    boolean hasDeletes = false;

    for (Statistic stat : matched.statistics()) {
      if (STAT_ROW_COUNT.equals(stat.name()) && stat.value().isPresent()) {
        Object val = stat.value().get().value();
        if (val instanceof Number) {
          liveRowCount = ((Number) val).longValue();
        }
      } else if (STAT_PHYSICAL_RECORD_COUNT.equals(stat.name()) && stat.value().isPresent()) {
        Object val = stat.value().get().value();
        if (val instanceof Number) {
          physicalRecordCount = ((Number) val).longValue();
        }
      } else if (STAT_DELETE_FILE_NUMBER.equals(stat.name()) && stat.value().isPresent()) {
        Object val = stat.value().get().value();
        if (val instanceof Number && ((Number) val).longValue() > 0) {
          hasDeletes = true;
        }
      }
    }

    PartitionArrivalEvidence evidence =
        PartitionArrivalEvidence.builder()
            .withEvidenceAvailable(evidenceAvailable)
            .withEvidenceObservationTime(evidenceObservationTime)
            .withPartitionPresent(true)
            .withPartitionIngestionTime(partitionIngestionTime)
            .withLiveRowCount(liveRowCount)
            .withPhysicalFileRecordCount(physicalRecordCount)
            .withHasDeletes(hasDeletes)
            .build();
    return check(expectation, targetPartitionDate, evidence, checkTime);
  }

  private Long resolveReliableLiveRowCount(PartitionArrivalEvidence evidence) {
    if (evidence.liveRowCount().isPresent()) {
      return evidence.liveRowCount().get();
    }
    // Physical file record counts are only a valid proxy when there are no delete files.
    if (!evidence.hasDeletes() && evidence.physicalFileRecordCount().isPresent()) {
      return evidence.physicalFileRecordCount().get();
    }
    return null;
  }
}
