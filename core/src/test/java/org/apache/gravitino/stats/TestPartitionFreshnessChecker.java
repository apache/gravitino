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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.meta.AuditInfo;
import org.junit.jupiter.api.Test;

public class TestPartitionFreshnessChecker {

  private final PartitionFreshnessChecker checker = new PartitionFreshnessChecker();

  @Test
  public void testOnTimeArrivalWithRowCount() {
    PartitionFreshnessExpectation expectation =
        PartitionFreshnessExpectation.builder()
            .withPartitionKey("dt")
            .withTimeZone(ZoneId.of("UTC"))
            .withExpectedArrivalTime(LocalTime.of(6, 0))
            .withMinRowCount(1000L)
            .build();

    LocalDate targetDate = LocalDate.of(2026, 12, 28);
    Instant deadline = expectation.deadlineFor(targetDate);
    Instant arrivalTime = deadline.minus(Duration.ofMinutes(30));
    Instant checkTime = deadline.plus(Duration.ofMinutes(15));

    PartitionArrivalEvidence evidence =
        PartitionArrivalEvidence.builder()
            .withEvidenceAvailable(true)
            .withEvidenceObservationTime(checkTime)
            .withPartitionPresent(true)
            .withPartitionIngestionTime(arrivalTime)
            .withLiveRowCount(1500L)
            .build();

    PartitionFreshnessResult result = checker.check(expectation, targetDate, evidence, checkTime);
    assertEquals("dt=2026-12-28", result.partitionName());
    assertEquals(PartitionFreshnessStatus.ON_TIME, result.status());
    assertEquals(checkTime, result.observationTime());
    assertEquals(Optional.of(arrivalTime), result.arrivalTime());
    assertEquals(Optional.of(1500L), result.rowCount());
  }

  @Test
  public void testConfirmedAbsenceAndPending() {
    PartitionFreshnessExpectation expectation =
        PartitionFreshnessExpectation.builder()
            .withPartitionKey("dt")
            .withTimeZone(ZoneId.of("America/New_York"))
            .withExpectedArrivalTime(LocalTime.of(6, 0))
            .build();

    LocalDate targetDate = LocalDate.of(2026, 12, 28);
    Instant deadline = expectation.deadlineFor(targetDate);

    // Before deadline: PENDING
    Instant beforeDeadline = deadline.minus(Duration.ofMinutes(10));
    PartitionArrivalEvidence beforeEvidence =
        PartitionArrivalEvidence.builder()
            .withEvidenceAvailable(true)
            .withEvidenceObservationTime(beforeDeadline)
            .withPartitionPresent(false)
            .build();
    PartitionFreshnessResult pending =
        checker.check(expectation, targetDate, beforeEvidence, beforeDeadline);
    assertEquals(PartitionFreshnessStatus.PENDING, pending.status());

    // After deadline: MISSED_DEADLINE
    Instant afterDeadline = deadline.plus(Duration.ofMinutes(10));
    PartitionArrivalEvidence afterEvidence =
        PartitionArrivalEvidence.builder()
            .withEvidenceAvailable(true)
            .withEvidenceObservationTime(afterDeadline)
            .withPartitionPresent(false)
            .build();
    PartitionFreshnessResult missed =
        checker.check(expectation, targetDate, afterEvidence, afterDeadline);
    assertEquals(PartitionFreshnessStatus.MISSED_DEADLINE, missed.status());
  }

  @Test
  public void testLateRecovery() {
    PartitionFreshnessExpectation expectation =
        PartitionFreshnessExpectation.builder()
            .withPartitionKey("dt")
            .withTimeZone(ZoneId.of("UTC"))
            .withExpectedArrivalTime(LocalTime.of(6, 0))
            .withMinRowCount(500L)
            .build();

    LocalDate targetDate = LocalDate.of(2026, 12, 28);
    Instant deadline = expectation.deadlineFor(targetDate);
    Instant lateArrival = deadline.plus(Duration.ofHours(2));
    Instant checkTime = lateArrival.plus(Duration.ofMinutes(5));

    PartitionArrivalEvidence evidence =
        PartitionArrivalEvidence.builder()
            .withEvidenceAvailable(true)
            .withEvidenceObservationTime(checkTime)
            .withPartitionPresent(true)
            .withPartitionIngestionTime(lateArrival)
            .withLiveRowCount(800L)
            .build();

    PartitionFreshnessResult result = checker.check(expectation, targetDate, evidence, checkTime);
    assertEquals(PartitionFreshnessStatus.LATE_RECOVERED, result.status());
    assertEquals(Optional.of(800L), result.rowCount());
  }

  @Test
  public void testFailedCountCheck() {
    PartitionFreshnessExpectation expectation =
        PartitionFreshnessExpectation.builder()
            .withPartitionKey("dt")
            .withTimeZone(ZoneId.of("UTC"))
            .withExpectedArrivalTime(LocalTime.of(6, 0))
            .withMinRowCount(1000L)
            .build();

    LocalDate targetDate = LocalDate.of(2026, 12, 28);
    Instant deadline = expectation.deadlineFor(targetDate);
    Instant arrivalTime = deadline.minus(Duration.ofMinutes(15));
    Instant checkTime = deadline.plus(Duration.ofMinutes(5));

    PartitionArrivalEvidence evidence =
        PartitionArrivalEvidence.builder()
            .withEvidenceAvailable(true)
            .withEvidenceObservationTime(checkTime)
            .withPartitionPresent(true)
            .withPartitionIngestionTime(arrivalTime)
            .withLiveRowCount(10L)
            .build();

    PartitionFreshnessResult result = checker.check(expectation, targetDate, evidence, checkTime);
    assertEquals(PartitionFreshnessStatus.FAILED_COUNT, result.status());
    assertEquals(Optional.of(10L), result.rowCount());
  }

  @Test
  public void testCompactionWithoutNewDataStillReportsMissedDeadline() {
    PartitionFreshnessExpectation expectation =
        PartitionFreshnessExpectation.builder()
            .withPartitionKey("dt")
            .withTimeZone(ZoneId.of("UTC"))
            .withExpectedArrivalTime(LocalTime.of(6, 0))
            .build();

    LocalDate targetDate = LocalDate.of(2026, 12, 28);
    Instant deadline = expectation.deadlineFor(targetDate);
    Instant checkTime = deadline.plus(Duration.ofMinutes(20));

    // Even if compaction ran after deadline on older partitions, the expected partition is absent
    // in PartitionStatistics.
    PartitionFreshnessResult result =
        checker.checkFromStatistics(
            expectation, targetDate, Collections.emptyList(), true, checkTime, null, checkTime);
    assertEquals(PartitionFreshnessStatus.MISSED_DEADLINE, result.status());
  }

  @Test
  public void testSourceOutageAndStaleEvidenceReturnUnknown() {
    PartitionFreshnessExpectation expectation =
        PartitionFreshnessExpectation.builder()
            .withPartitionKey("dt")
            .withTimeZone(ZoneId.of("UTC"))
            .withExpectedArrivalTime(LocalTime.of(6, 0))
            .withMaxEvidenceStaleness(Duration.ofMinutes(30))
            .build();

    LocalDate targetDate = LocalDate.of(2026, 12, 28);
    Instant deadline = expectation.deadlineFor(targetDate);
    Instant checkTime = deadline.plus(Duration.ofHours(1));

    // Source outage: evidence unavailable
    PartitionArrivalEvidence outageEvidence =
        PartitionArrivalEvidence.builder().withEvidenceAvailable(false).build();
    PartitionFreshnessResult outageResult =
        checker.check(expectation, targetDate, outageEvidence, checkTime);
    assertEquals(PartitionFreshnessStatus.UNKNOWN, outageResult.status());

    // Stale evidence: observation time is older than maxEvidenceStaleness
    Instant staleObservation = checkTime.minus(Duration.ofHours(2));
    PartitionArrivalEvidence staleEvidence =
        PartitionArrivalEvidence.builder()
            .withEvidenceAvailable(true)
            .withEvidenceObservationTime(staleObservation)
            .withPartitionPresent(false)
            .build();
    PartitionFreshnessResult staleResult =
        checker.check(expectation, targetDate, staleEvidence, checkTime);
    assertEquals(PartitionFreshnessStatus.UNKNOWN, staleResult.status());
  }

  @Test
  public void testDeletesMakePhysicalFileRecordCountUnreliable() {
    PartitionFreshnessExpectation expectation =
        PartitionFreshnessExpectation.builder()
            .withPartitionKey("dt")
            .withTimeZone(ZoneId.of("UTC"))
            .withExpectedArrivalTime(LocalTime.of(6, 0))
            .withMinRowCount(100L)
            .build();

    LocalDate targetDate = LocalDate.of(2026, 12, 28);
    Instant deadline = expectation.deadlineFor(targetDate);
    Instant arrivalTime = deadline.minus(Duration.ofMinutes(10));
    Instant checkTime = deadline.plus(Duration.ofMinutes(5));

    // Physical record count is 500, but delete files exist and no live row_count is available.
    PartitionStatistics statsWithDeletes =
        new PartitionStatistics() {
          @Override
          public String partitionName() {
            return "dt=2026-12-28";
          }

          @Override
          public Statistic[] statistics() {
            return new Statistic[] {
              new TestStatistic(
                  PartitionFreshnessChecker.STAT_PHYSICAL_RECORD_COUNT,
                  StatisticValues.longValue(500L)),
              new TestStatistic(
                  PartitionFreshnessChecker.STAT_DELETE_FILE_NUMBER, StatisticValues.longValue(2L))
            };
          }
        };

    PartitionFreshnessResult result =
        checker.checkFromStatistics(
            expectation,
            targetDate,
            List.of(statsWithDeletes),
            true,
            checkTime,
            arrivalTime,
            checkTime);
    assertEquals(PartitionFreshnessStatus.UNKNOWN, result.status());
    assertTrue(result.rowCount().isEmpty());
  }

  @Test
  public void testTablePropertiesRoundTrip() {
    PartitionFreshnessExpectation expectation =
        PartitionFreshnessExpectation.builder()
            .withPartitionKey("dt")
            .withTimeZone(ZoneId.of("America/Los_Angeles"))
            .withExpectedArrivalTime(LocalTime.of(7, 30))
            .withArrivalDayOffset(1)
            .withMinRowCount(250L)
            .withMaxEvidenceStaleness(Duration.ofMinutes(45))
            .build();

    Map<String, String> props = expectation.toTableProperties();
    Optional<PartitionFreshnessExpectation> parsed =
        PartitionFreshnessExpectation.fromTableProperties(props);
    assertTrue(parsed.isPresent());
    assertEquals(expectation, parsed.get());

    assertFalse(
        PartitionFreshnessExpectation.fromTableProperties(
                Map.of(PartitionFreshnessExpectation.PROP_ENABLED, "false"))
            .isPresent());
  }

  private static final class TestStatistic implements Statistic {
    private final String name;
    private final StatisticValue<?> value;

    private TestStatistic(String name, StatisticValue<?> value) {
      this.name = name;
      this.value = value;
    }

    @Override
    public String name() {
      return name;
    }

    @Override
    public Optional<StatisticValue<?>> value() {
      return Optional.of(value);
    }

    @Override
    public boolean reserved() {
      return !name.startsWith(CUSTOM_PREFIX);
    }

    @Override
    public boolean modifiable() {
      return true;
    }

    @Override
    public AuditInfo auditInfo() {
      return AuditInfo.EMPTY;
    }
  }
}
