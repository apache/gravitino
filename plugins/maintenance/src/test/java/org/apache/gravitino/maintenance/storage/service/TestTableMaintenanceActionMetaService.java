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

package org.apache.gravitino.maintenance.storage.service;

import static org.apache.gravitino.maintenance.storage.TableMaintenanceActionTestUtils.expireClaim;
import static org.apache.gravitino.maintenance.storage.TableMaintenanceActionTestUtils.insertJobRun;
import static org.apache.gravitino.maintenance.storage.TableMaintenanceActionTestUtils.setJobRunStatus;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.maintenance.TableMaintenanceConfig;
import org.apache.gravitino.maintenance.dto.MaintenanceActionStatus;
import org.apache.gravitino.maintenance.model.OccupancyClaim;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;

class TestTableMaintenanceActionMetaService extends TestJDBCBackend {

  @TestTemplate
  void testInsertBindSampleFinishAndDeleteKeepsMetrics() {
    TableMaintenanceActionMetaService actionService =
        TableMaintenanceActionMetaService.getInstance();
    TableSnapshotMetricsMetaService metricsService = TableSnapshotMetricsMetaService.getInstance();

    long before = System.currentTimeMillis();
    OccupancyClaim claim =
        actionService
            .tryAcquireInFlight(
                10L,
                20L,
                "system_iceberg_compaction",
                TableMaintenanceConfig.forTest(1, 1, 1, 500L, 1_000L, 4, 10).claimTimeoutMs())
            .orElseThrow();
    long after = System.currentTimeMillis();
    Assertions.assertNull(actionService.getById(claim.actionId()).jobId());
    Assertions.assertEquals(0L, actionService.getById(claim.actionId()).finishedAt());
    // DB clock may skew slightly from the JVM; allow a small window.
    Assertions.assertTrue(claim.createdAt() >= before - 5_000L);
    Assertions.assertTrue(claim.createdAt() <= after + 5_000L);
    Assertions.assertEquals(claim.createdAt(), actionService.getById(claim.actionId()).createdAt());
    Assertions.assertEquals(
        "system_iceberg_compaction", actionService.getById(claim.actionId()).policyType());

    long jobId = 999L;
    long tableId = 10L;
    long policyId = 20L;
    insertStartedJob(jobId);
    actionService.bindJobId(claim, jobId);
    Assertions.assertEquals(jobId, actionService.getByJobIdAndTableId(jobId, tableId).jobId());
    Assertions.assertEquals(0L, actionService.getByJobIdAndTableId(jobId, tableId).finishedAt());

    long beforeMetricsId =
        metricsService.insertMetrics(
            tableId, policyId, "system_iceberg_compaction", 100L, "{\"mse\":1}");
    long actionId = claim.actionId();
    actionService.recordBeforeMetrics(actionId, beforeMetricsId);
    Assertions.assertEquals(
        beforeMetricsId, actionService.getByJobIdAndTableId(jobId, tableId).beforeMetricsId());
    actionService.recordBeforeMetrics(actionId, beforeMetricsId);
    Assertions.assertEquals(
        beforeMetricsId, actionService.getByJobIdAndTableId(jobId, tableId).beforeMetricsId());
    Assertions.assertThrows(
        IllegalStateException.class,
        () -> actionService.recordBeforeMetrics(actionId, beforeMetricsId + 1));

    long afterMetricsId =
        metricsService.insertMetrics(
            tableId, policyId, "system_iceberg_compaction", 200L, "{\"mse\":2}");
    actionService.recordAfterMetrics(actionId, afterMetricsId);
    actionService.markFinished(actionId);
    // Idempotent finish when already closed.
    actionService.markFinished(actionId);

    actionService.deleteByJobId(jobId);

    Assertions.assertTrue(actionService.listByJobId(jobId).isEmpty());
    Assertions.assertEquals(
        "{\"mse\":1}", metricsService.getMetrics(beforeMetricsId).metricsValue());
    Assertions.assertEquals(
        "{\"mse\":2}", metricsService.getMetrics(afterMetricsId).metricsValue());
  }

  @TestTemplate
  void testOneJobBindsMultipleTablesAndMarkFinishedClosesPerRow() {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    TableMaintenanceConfig config = TableMaintenanceConfig.forTest(1, 1, 1, 500L, 1_000L, 4, 10);
    long jobId = 777L;
    insertStartedJob(jobId);
    OccupancyClaim claimA =
        actions
            .tryAcquireInFlight(101L, 201L, "system_iceberg_compaction", config.claimTimeoutMs())
            .orElseThrow();
    OccupancyClaim claimB =
        actions
            .tryAcquireInFlight(102L, 202L, "system_iceberg_compaction", config.claimTimeoutMs())
            .orElseThrow();
    actions.bindJobId(claimA, jobId);
    actions.bindJobId(claimB, jobId);

    Assertions.assertEquals(2, actions.listByJobId(jobId).size());

    actions.recordBeforeMetrics(claimA.actionId(), 11L);
    actions.recordBeforeMetrics(claimB.actionId(), 22L);

    actions.markFinished(claimA.actionId());
    long finishedAtA = actions.getByJobIdAndTableId(jobId, 101L).finishedAt();
    Assertions.assertTrue(finishedAtA > 0L);
    Assertions.assertEquals(0L, actions.getByJobIdAndTableId(jobId, 102L).finishedAt());

    actions.recordAfterMetrics(claimB.actionId(), 33L);
    actions.markFinished(claimB.actionId());
    Assertions.assertTrue(actions.getByJobIdAndTableId(jobId, 102L).finishedAt() > 0L);
    Assertions.assertEquals(33L, actions.getByJobIdAndTableId(jobId, 102L).afterMetricsId());
    // Idempotent finish for already closed A keeps its first finish time.
    actions.markFinished(claimA.actionId());
    Assertions.assertEquals(finishedAtA, actions.getByJobIdAndTableId(jobId, 101L).finishedAt());
  }

  @TestTemplate
  void testMarkFinishedRecordsFirstResult() {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long jobId = 778L;
    insertStartedJob(jobId);
    long failed = claimAndBind(111L, jobId);
    long succeeded = claimAndBind(112L, jobId);
    long skipped = claimAndBind(113L, jobId);
    long unreported = claimAndBind(114L, jobId);
    Assertions.assertNull(actions.getById(failed).status());

    actions.markFinished(failed, MaintenanceActionStatus.FAILED, "Snapshot drifted");
    // A repeated finish keeps the first result.
    actions.markFinished(failed, MaintenanceActionStatus.SUCCEEDED, null);
    Assertions.assertEquals("FAILED", actions.getById(failed).status());
    Assertions.assertEquals("Snapshot drifted", actions.getById(failed).error());

    actions.markFinished(succeeded, MaintenanceActionStatus.SUCCEEDED, null);
    Assertions.assertEquals("SUCCEEDED", actions.getById(succeeded).status());
    Assertions.assertNull(actions.getById(succeeded).error());

    actions.markFinished(skipped, MaintenanceActionStatus.SKIPPED, null);
    Assertions.assertEquals("SKIPPED", actions.getById(skipped).status());

    actions.markFinished(unreported);
    Assertions.assertTrue(actions.getById(unreported).finishedAt() > 0L);
    Assertions.assertNull(actions.getById(unreported).status());
    Assertions.assertNull(actions.getById(unreported).error());
  }

  @TestTemplate
  void testMarkFinishedTruncatesLongError() {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    int max = TableMaintenanceActionMetaService.MAX_ERROR_LENGTH;
    long jobId = 779L;
    insertStartedJob(jobId);

    long plain = claimAndBind(121L, jobId);
    actions.markFinished(plain, MaintenanceActionStatus.FAILED, "x".repeat(max + 1));
    Assertions.assertEquals("x".repeat(max), actions.getById(plain).error());

    // The limit falls in the middle of a surrogate pair, so the whole pair is dropped.
    long surrogate = claimAndBind(122L, jobId);
    actions.markFinished(
        surrogate, MaintenanceActionStatus.FAILED, "x".repeat(max - 1) + "\uD83D\uDE00");
    Assertions.assertEquals("x".repeat(max - 1), actions.getById(surrogate).error());
  }

  @TestTemplate
  void testBindJobIdIdempotentWhenAlreadyBoundToSameJob() {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    TableMaintenanceConfig config = TableMaintenanceConfig.forTest(1, 1, 1, 500L, 1_000L, 4, 10);
    long tableId = 31L;
    long policyId = 41L;
    long jobId = 5100L;
    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(
                tableId, policyId, "system_iceberg_compaction", config.claimTimeoutMs())
            .orElseThrow();
    actions.bindJobId(claim, jobId);
    // Spark lazy-bound first; submit-side bind must not fail.
    actions.bindJobId(claim, jobId);
    Assertions.assertEquals(jobId, actions.getByJobIdAndTableId(jobId, tableId).jobId());
  }

  @TestTemplate
  void testBindJobIdsIdempotentWhenAlreadyBoundToSameJob() {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    TableMaintenanceConfig config = TableMaintenanceConfig.forTest(1, 1, 1, 500L, 1_000L, 4, 10);
    long tableId = 37L;
    long policyA = 48L;
    long policyB = 49L;
    long jobId = 5700L;
    OccupancyClaim claimA =
        actions
            .tryAcquireInFlight(
                tableId, policyA, "system_iceberg_compaction", config.claimTimeoutMs())
            .orElseThrow();
    OccupancyClaim claimB =
        actions
            .tryAcquireInFlight(
                tableId, policyB, "system_iceberg_snapshot_expiration", config.claimTimeoutMs())
            .orElseThrow();
    actions.bindJobId(claimA, jobId);
    actions.bindJobId(claimB, jobId);
    // Spark may lazy-bind before commit-chain submit-side bindJobIds.
    actions.bindJobIds(List.of(claimA, claimB), jobId);
    Assertions.assertEquals(jobId, actions.getById(claimA.actionId()).jobId());
    Assertions.assertEquals(jobId, actions.getById(claimB.actionId()).jobId());
  }

  @TestTemplate
  void testBindJobIdFailsWhenBoundToDifferentJob() {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    TableMaintenanceConfig config = TableMaintenanceConfig.forTest(1, 1, 1, 500L, 1_000L, 4, 10);
    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(32L, 42L, "system_iceberg_compaction", config.claimTimeoutMs())
            .orElseThrow();
    actions.bindJobId(claim, 5200L);
    Assertions.assertThrows(IllegalStateException.class, () -> actions.bindJobId(claim, 5201L));
  }

  @TestTemplate
  void testOneJobMultiplePoliciesOnSameTableRecordAndFinishPerPolicy() {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    TableMaintenanceConfig config = TableMaintenanceConfig.forTest(1, 1, 1, 500L, 1_000L, 4, 10);
    long tableId = 36L;
    long policyA = 46L;
    long policyB = 47L;
    long jobId = 5600L;
    insertStartedJob(jobId);
    OccupancyClaim claimA =
        actions
            .tryAcquireInFlight(
                tableId, policyA, "system_iceberg_compaction", config.claimTimeoutMs())
            .orElseThrow();
    OccupancyClaim claimB =
        actions
            .tryAcquireInFlight(
                tableId, policyB, "system_iceberg_snapshot_expiration", config.claimTimeoutMs())
            .orElseThrow();
    actions.bindJobId(claimA, jobId);
    actions.bindJobId(claimB, jobId);

    actions.recordBeforeMetrics(claimA.actionId(), 11L);
    actions.recordBeforeMetrics(claimB.actionId(), 22L);
    Assertions.assertEquals(
        11L, actions.getByJobIdAndTableIdAndPolicyId(jobId, tableId, policyA).beforeMetricsId());
    Assertions.assertEquals(
        22L, actions.getByJobIdAndTableIdAndPolicyId(jobId, tableId, policyB).beforeMetricsId());

    actions.markFinished(claimA.actionId());
    Assertions.assertTrue(
        actions.getByJobIdAndTableIdAndPolicyId(jobId, tableId, policyA).finishedAt() > 0L);
    Assertions.assertEquals(
        0L, actions.getByJobIdAndTableIdAndPolicyId(jobId, tableId, policyB).finishedAt());
  }

  @TestTemplate
  void testTryAcquireRejectsLiveUnboundAndReclaimsExpired() throws Exception {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long tableId = 11L;
    long policyId = 21L;
    long timeoutMs = TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS;

    Optional<OccupancyClaim> first =
        actions.tryAcquireInFlight(tableId, policyId, "system_iceberg_compaction", timeoutMs);
    Assertions.assertTrue(first.isPresent());
    Assertions.assertEquals(0L, actions.getById(first.get().actionId()).finishedAt());
    Assertions.assertTrue(
        actions
            .tryAcquireInFlight(tableId, policyId, "system_iceberg_compaction", timeoutMs)
            .isEmpty());

    OccupancyClaim expired = expireClaim(first.get(), timeoutMs);
    // Let the DB clock advance so reclaim cannot reuse the original fencing token.
    Thread.sleep(2L);

    Optional<OccupancyClaim> reclaimed =
        actions.tryAcquireInFlight(tableId, policyId, "system_iceberg_compaction", timeoutMs);
    Assertions.assertTrue(reclaimed.isPresent());
    Assertions.assertNotEquals(first.get().actionId(), reclaimed.get().actionId());
    Assertions.assertTrue(actions.getById(first.get().actionId()).finishedAt() > 0);
    Assertions.assertTrue(reclaimed.get().createdAt() > expired.createdAt());
    Assertions.assertEquals(0L, actions.getById(reclaimed.get().actionId()).finishedAt());

    Assertions.assertThrows(IllegalStateException.class, () -> actions.bindJobId(expired, 1001L));
    actions.bindJobId(reclaimed.get(), 1002L);
    Assertions.assertEquals(1002L, actions.getById(reclaimed.get().actionId()).jobId());
  }

  @TestTemplate
  void testDeleteUnboundClaimFencesAgainstReclaim() throws Exception {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long tableId = 12L;
    long policyId = 22L;
    long timeoutMs = TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS;

    Optional<OccupancyClaim> first =
        actions.tryAcquireInFlight(tableId, policyId, "system_iceberg_compaction", timeoutMs);
    Assertions.assertTrue(first.isPresent());
    Assertions.assertTrue(actions.deleteUnboundClaim(first.get()));
    Assertions.assertNull(actions.getById(first.get().actionId()));

    Optional<OccupancyClaim> second =
        actions.tryAcquireInFlight(tableId, policyId, "system_iceberg_compaction", timeoutMs);
    Assertions.assertTrue(second.isPresent());
    OccupancyClaim expired = expireClaim(second.get(), timeoutMs);
    // Let the DB clock advance so reclaim cannot reuse the original fencing token.
    Thread.sleep(2L);
    Optional<OccupancyClaim> reclaimed =
        actions.tryAcquireInFlight(tableId, policyId, "system_iceberg_compaction", timeoutMs);
    Assertions.assertTrue(reclaimed.isPresent());
    Assertions.assertNotEquals(second.get().actionId(), reclaimed.get().actionId());
    Assertions.assertTrue(actions.getById(second.get().actionId()).finishedAt() > 0);
    Assertions.assertTrue(reclaimed.get().createdAt() > expired.createdAt());
    Assertions.assertNotEquals(second.get().createdAt(), reclaimed.get().createdAt());

    // Stale submitter cleanup must not delete the reclaimed live claim.
    Assertions.assertFalse(actions.deleteUnboundClaim(second.get()));
    Assertions.assertNotNull(actions.getById(reclaimed.get().actionId()));
    Assertions.assertNull(actions.getById(reclaimed.get().actionId()).jobId());
    Assertions.assertEquals(0L, actions.getById(reclaimed.get().actionId()).finishedAt());

    Assertions.assertTrue(actions.deleteUnboundClaim(reclaimed.get()));
    Assertions.assertNull(actions.getById(reclaimed.get().actionId()));
  }

  @TestTemplate
  void testDeleteClaimsFencesAgainstReclaim() throws Exception {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long tableId = 38L;
    long policyId = 50L;
    long timeoutMs = TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS;

    Optional<OccupancyClaim> first =
        actions.tryAcquireInFlight(tableId, policyId, "system_iceberg_compaction", timeoutMs);
    Assertions.assertTrue(first.isPresent());
    OccupancyClaim expired = expireClaim(first.get(), timeoutMs);
    // Let the DB clock advance so reclaim cannot reuse the original fencing token.
    Thread.sleep(2L);
    Optional<OccupancyClaim> reclaimed =
        actions.tryAcquireInFlight(tableId, policyId, "system_iceberg_compaction", timeoutMs);
    Assertions.assertTrue(reclaimed.isPresent());
    Assertions.assertNotEquals(first.get().actionId(), reclaimed.get().actionId());
    Assertions.assertTrue(actions.getById(first.get().actionId()).finishedAt() > 0);
    Assertions.assertTrue(reclaimed.get().createdAt() > expired.createdAt());

    // Failed submit cleanup uses deleteClaims; stale created_at must not remove live claim.
    actions.deleteClaims(List.of(first.get()));
    Assertions.assertNotNull(actions.getById(reclaimed.get().actionId()));
    Assertions.assertNull(actions.getById(reclaimed.get().actionId()).jobId());
    Assertions.assertEquals(0L, actions.getById(reclaimed.get().actionId()).finishedAt());

    actions.deleteClaims(List.of(reclaimed.get()));
    Assertions.assertNull(actions.getById(reclaimed.get().actionId()));
  }

  @TestTemplate
  void testTryAcquireBatchClaimsAllPoliciesOrNone() {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long tableId = 31L;
    long policyA = 41L;
    long policyB = 42L;
    long timeoutMs = 60_000L;

    Map<Long, String> policyTypes = new LinkedHashMap<>();
    policyTypes.put(policyA, "system_iceberg_compaction");
    policyTypes.put(policyB, "system_iceberg_snapshot_expiration");
    Optional<List<OccupancyClaim>> batch =
        actions.tryAcquireInFlightBatch(tableId, policyTypes, timeoutMs);
    Assertions.assertTrue(batch.isPresent());
    Assertions.assertEquals(2, batch.get().size());
    Assertions.assertEquals(0L, actions.getById(batch.get().get(0).actionId()).finishedAt());
    Assertions.assertEquals(0L, actions.getById(batch.get().get(1).actionId()).finishedAt());
    Assertions.assertEquals(
        "system_iceberg_compaction", actions.getById(batch.get().get(0).actionId()).policyType());
    Assertions.assertEquals(
        "system_iceberg_snapshot_expiration",
        actions.getById(batch.get().get(1).actionId()).policyType());

    // Partial hold blocks the whole chain.
    Assertions.assertTrue(
        actions.tryAcquireInFlightBatch(tableId, policyTypes, timeoutMs).isEmpty());
    Assertions.assertTrue(
        actions
            .tryAcquireInFlight(tableId, policyA, "system_iceberg_compaction", timeoutMs)
            .isEmpty());

    long jobId = 3100L;
    insertStartedJob(jobId);
    actions.bindJobIds(batch.get(), jobId);
    Assertions.assertEquals(jobId, actions.getById(batch.get().get(0).actionId()).jobId());
    Assertions.assertEquals(jobId, actions.getById(batch.get().get(1).actionId()).jobId());

    actions.markFinished(batch.get().get(0).actionId());
    actions.markFinished(batch.get().get(1).actionId());
    Assertions.assertTrue(actions.getById(batch.get().get(0).actionId()).finishedAt() > 0);
    Assertions.assertTrue(actions.getById(batch.get().get(1).actionId()).finishedAt() > 0);
  }

  @TestTemplate
  void testTryAcquireRejectsSecondPolicyOfSameType() {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long tableId = 39L;
    long timeoutMs = 60_000L;
    Assertions.assertTrue(
        actions
            .tryAcquireInFlight(tableId, 51L, "system_iceberg_compaction", timeoutMs)
            .isPresent());
    Assertions.assertTrue(
        actions.tryAcquireInFlight(tableId, 52L, "system_iceberg_compaction", timeoutMs).isEmpty());
    Assertions.assertTrue(
        actions
            .tryAcquireInFlight(tableId, 53L, "system_iceberg_snapshot_expiration", timeoutMs)
            .isPresent());
  }

  @TestTemplate
  void testSucceededJobStillAcceptsCallbackWrites() throws Exception {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    TableMaintenanceConfig config = TableMaintenanceConfig.forTest(1, 1, 1, 500L, 1_000L, 4, 10);
    long jobId = 6100L;
    insertJobRun(jobId, "STARTED");
    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(41L, 51L, "system_iceberg_compaction", config.claimTimeoutMs())
            .orElseThrow();
    actions.bindJobId(claim, jobId);
    setJobRunStatus(jobId, "SUCCEEDED");

    Assertions.assertNotNull(actions.getWritableBoundAction(claim.actionId()));
    actions.recordBeforeMetrics(claim.actionId(), 71L);
    actions.markFinished(claim.actionId());
    Assertions.assertEquals(71L, actions.getById(claim.actionId()).beforeMetricsId());
    Assertions.assertTrue(actions.getById(claim.actionId()).finishedAt() > 0L);
  }

  @TestTemplate
  void testCancellingFailedAndCancelledJobsRefuseCallbackWrites() throws Exception {
    assertRefusedWrites(6201L, "CANCELLING", 42L, 52L);
    assertRefusedWrites(6202L, "FAILED", 43L, 53L);
    assertRefusedWrites(6203L, "CANCELLED", 44L, 54L);
  }

  @TestTemplate
  void testIdempotentMetricsRetrySucceedsAfterJobRefusesWrites() throws Exception {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    TableMaintenanceConfig config = TableMaintenanceConfig.forTest(1, 1, 1, 500L, 1_000L, 4, 10);
    long jobId = 6300L;
    insertJobRun(jobId, "STARTED");
    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(45L, 55L, "system_iceberg_compaction", config.claimTimeoutMs())
            .orElseThrow();
    actions.bindJobId(claim, jobId);
    actions.recordBeforeMetrics(claim.actionId(), 81L);
    setJobRunStatus(jobId, "CANCELLING");

    actions.recordBeforeMetrics(claim.actionId(), 81L);
    Assertions.assertEquals(81L, actions.getById(claim.actionId()).beforeMetricsId());
    Assertions.assertEquals(0L, actions.getById(claim.actionId()).finishedAt());
  }

  private static void assertRefusedWrites(long jobId, String status, long tableId, long policyId)
      throws Exception {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    TableMaintenanceConfig config = TableMaintenanceConfig.forTest(1, 1, 1, 500L, 1_000L, 4, 10);
    insertJobRun(jobId, "STARTED");
    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(
                tableId, policyId, "system_iceberg_compaction", config.claimTimeoutMs())
            .orElseThrow();
    actions.bindJobId(claim, jobId);
    setJobRunStatus(jobId, status);

    Assertions.assertNull(actions.getWritableBoundAction(claim.actionId()));
    Assertions.assertThrows(
        NoSuchEntityException.class, () -> actions.recordBeforeMetrics(claim.actionId(), 91L));
    Assertions.assertNull(actions.getById(claim.actionId()).beforeMetricsId());
    Assertions.assertThrows(
        NoSuchEntityException.class, () -> actions.markFinished(claim.actionId()));
    Assertions.assertEquals(0L, actions.getById(claim.actionId()).finishedAt());
  }

  private static void insertStartedJob(long jobId) {
    try {
      insertJobRun(jobId, "STARTED");
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static long claimAndBind(long tableId, long jobId) {
    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(
                tableId,
                201L,
                "system_iceberg_compaction",
                TableMaintenanceConfig.forTest(1, 1, 1, 500L, 1_000L, 4, 10).claimTimeoutMs())
            .orElseThrow();
    actions.bindJobId(claim, jobId);
    return claim.actionId();
  }
}
