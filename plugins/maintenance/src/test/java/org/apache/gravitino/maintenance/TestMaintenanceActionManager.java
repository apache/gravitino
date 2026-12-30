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
package org.apache.gravitino.maintenance;

import static org.apache.gravitino.maintenance.storage.TableMaintenanceActionTestUtils.deleteJobRunRow;
import static org.apache.gravitino.maintenance.storage.TableMaintenanceActionTestUtils.expireClaim;
import static org.apache.gravitino.maintenance.storage.TableMaintenanceActionTestUtils.insertJobRun;
import static org.apache.gravitino.maintenance.storage.TableMaintenanceActionTestUtils.setJobDeletedAt;
import static org.apache.gravitino.maintenance.storage.TableMaintenanceActionTestUtils.setJobFinishedAt;
import static org.apache.gravitino.maintenance.storage.TableMaintenanceActionTestUtils.setJobRunStatus;
import static org.apache.gravitino.maintenance.storage.TableMaintenanceActionTestUtils.shiftFinishedAt;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.job.JobHandle;
import org.apache.gravitino.maintenance.model.OccupancyClaim;
import org.apache.gravitino.maintenance.storage.po.TableMaintenanceActionPO;
import org.apache.gravitino.maintenance.storage.service.TableMaintenanceActionMetaService;
import org.apache.gravitino.meta.JobEntity;
import org.apache.gravitino.meta.JobTemplateEntity;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.service.JobMetaService;
import org.apache.gravitino.utils.NamespaceUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;

class TestMaintenanceActionManager extends TestJDBCBackend {

  @TestTemplate
  void testUnboundClaimAndBoundSlotOccupyUntilMarkFinished() throws Exception {
    String metalakeName = "maint_occ_ml";
    createAndInsertMakeLake(metalakeName);
    createAndInsertCatalog(metalakeName, "cat");
    createAndInsertSchema(metalakeName, "cat", "sch");
    TableEntity table = createAndInsertTableEntity(Namespace.of(metalakeName, "cat", "sch"), "tbl");
    JobTemplateEntity template =
        createAndInsertShellJobTemplateEntity("maint-template", "comment", metalakeName);
    JobEntity job = insertJob(metalakeName, template.name());

    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    MaintenanceActionManager actionManager = new MaintenanceActionManager(actions);
    long policyId = insertPolicy(metalakeName, "occ-policy").id();

    Assertions.assertFalse(actionManager.isOccupied(table.id(), policyId));

    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(
                table.id(),
                policyId,
                "system_iceberg_compaction",
                TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS)
            .orElseThrow();
    Assertions.assertTrue(actionManager.isOccupied(table.id(), policyId));

    actions.bindJobId(claim, job.id());
    Assertions.assertTrue(actionManager.isOccupied(table.id(), policyId));
    Assertions.assertFalse(actionManager.canStart(table.id(), policyId, 3_600_000L));

    actions.markFinished(claim.actionId());
    Assertions.assertFalse(actionManager.isOccupied(table.id(), policyId));
    long finishedAt = actions.getByJobIdAndTableId(job.id(), table.id()).finishedAt();
    Assertions.assertTrue(finishedAt > 0L);
  }

  @TestTemplate
  void testMinIntervalUsesActionFinishedAtOnly() throws Exception {
    String metalakeName = "maint_occ_ml2";
    createAndInsertMakeLake(metalakeName);
    createAndInsertCatalog(metalakeName, "cat");
    createAndInsertSchema(metalakeName, "cat", "sch");
    TableEntity table = createAndInsertTableEntity(Namespace.of(metalakeName, "cat", "sch"), "tbl");

    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    MaintenanceActionManager actionManager = new MaintenanceActionManager(actions);
    long policyId = insertPolicy(metalakeName, "occ-policy-2").id();

    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(
                table.id(),
                policyId,
                "system_iceberg_compaction",
                TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS)
            .orElseThrow();
    long jobId = 8001L;
    insertJobRun(jobId, "STARTED");
    actions.bindJobId(claim, jobId);
    actions.markFinished(claim.actionId());
    // Move the finish 10s into the past on the database clock, so a 500ms window has elapsed.
    shiftFinishedAt(claim.actionId(), -10_000L);

    Assertions.assertTrue(actionManager.isCoolingDown(table.id(), policyId, 60_000L));
    Assertions.assertFalse(actionManager.isCoolingDown(table.id(), policyId, 500L));
  }

  @TestTemplate
  void testExpiredUnboundClaimDoesNotBlock() throws Exception {
    String metalakeName = "maint_occ_ml3";
    createAndInsertMakeLake(metalakeName);
    createAndInsertCatalog(metalakeName, "cat");
    createAndInsertSchema(metalakeName, "cat", "sch");
    TableEntity table = createAndInsertTableEntity(Namespace.of(metalakeName, "cat", "sch"), "tbl");

    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long claimTimeoutMs = TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS;
    MaintenanceActionManager actionManager = new MaintenanceActionManager(actions, claimTimeoutMs);
    long policyId = insertPolicy(metalakeName, "occ-policy-3").id();

    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
            .orElseThrow();
    Assertions.assertTrue(actions.hasLiveUnboundClaim(table.id(), policyId, claimTimeoutMs));
    Assertions.assertTrue(actionManager.isOccupied(table.id(), policyId));

    expireClaim(claim, claimTimeoutMs);

    // Unbound TTL is evaluated in the DAO against the database clock, so the manager agrees with
    // acquire/reclaim even when the JVM clock would disagree (multi-node skew).
    Assertions.assertFalse(actions.hasLiveUnboundClaim(table.id(), policyId, claimTimeoutMs));
    Assertions.assertFalse(actionManager.isOccupied(table.id(), policyId));
    Assertions.assertTrue(
        actions
            .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
            .isPresent());
    Assertions.assertEquals(claim.actionId(), actions.getById(claim.actionId()).actionId());
  }

  @TestTemplate
  void testTerminalJobReleasesSlotWithoutSparkFinishCallback() throws Exception {
    String metalakeName = "maint_occ_ml4";
    createAndInsertMakeLake(metalakeName);
    createAndInsertCatalog(metalakeName, "cat");
    createAndInsertSchema(metalakeName, "cat", "sch");
    TableEntity table = createAndInsertTableEntity(Namespace.of(metalakeName, "cat", "sch"), "tbl");
    JobTemplateEntity template =
        createAndInsertShellJobTemplateEntity("maint-template", "comment", metalakeName);

    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long claimTimeoutMs = TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS;
    MaintenanceActionManager actionManager = new MaintenanceActionManager(actions, claimTimeoutMs);

    // Cancelling deletes the SparkApplication, so the driver never reaches the finish callback.
    // A failed job that never closed its action leaves the same stale row. TMS follows the job
    // system: CANCELLED and FAILED release the slot at once.
    for (JobHandle.Status terminal :
        new JobHandle.Status[] {JobHandle.Status.CANCELLED, JobHandle.Status.FAILED}) {
      long policyId = insertPolicy(metalakeName, "occ-policy-" + terminal).id();
      JobEntity job = insertJob(metalakeName, template.name());
      OccupancyClaim claim =
          actions
              .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
              .get();
      actions.bindJobId(claim, job.id());
      Assertions.assertTrue(actionManager.isOccupied(table.id(), policyId), terminal.name());

      // CANCELLING is not terminal: the job system has not recorded a result yet.
      setJobRunStatus(job.id(), JobHandle.Status.CANCELLING.name());
      Assertions.assertTrue(actionManager.isOccupied(table.id(), policyId), terminal.name());

      setJobRunStatus(job.id(), terminal.name());
      setJobFinishedAt(job.id(), System.currentTimeMillis());
      Assertions.assertFalse(actionManager.isOccupied(table.id(), policyId), terminal.name());
      Assertions.assertTrue(actionManager.canStart(table.id(), policyId, 0L), terminal.name());
      // The occupancy check only reads; closing the row is left to the acquire below.
      Assertions.assertEquals(0L, actions.getById(claim.actionId()).finishedAt());

      OccupancyClaim next =
          actions
              .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
              .orElseThrow();
      Assertions.assertNotEquals(claim.actionId(), next.actionId(), terminal.name());
      TableMaintenanceActionPO closed = actions.getById(claim.actionId());
      Assertions.assertTrue(closed.finishedAt() > 0L, terminal.name());
      Assertions.assertEquals(job.id(), closed.jobId());
      // Closing a stale row must not invent metrics.
      Assertions.assertNull(closed.beforeMetricsId());
      Assertions.assertNull(closed.afterMetricsId());
      Assertions.assertTrue(actionManager.isOccupied(table.id(), policyId), terminal.name());
    }

    long succeededPolicy = insertPolicy(metalakeName, "occ-policy-SUCCEEDED").id();
    JobEntity succeededJob = insertJob(metalakeName, template.name());
    OccupancyClaim succeededClaim =
        actions
            .tryAcquireInFlight(
                table.id(), succeededPolicy, "system_iceberg_compaction", claimTimeoutMs)
            .orElseThrow();
    actions.bindJobId(succeededClaim, succeededJob.id());
    setJobRunStatus(succeededJob.id(), JobHandle.Status.SUCCEEDED.name());
    setJobFinishedAt(succeededJob.id(), System.currentTimeMillis());
    Assertions.assertTrue(actionManager.isOccupied(table.id(), succeededPolicy));
    setJobFinishedAt(succeededJob.id(), System.currentTimeMillis() - 2 * claimTimeoutMs);
    Assertions.assertFalse(actionManager.isOccupied(table.id(), succeededPolicy));
    OccupancyClaim succeededNext =
        actions
            .tryAcquireInFlight(
                table.id(), succeededPolicy, "system_iceberg_compaction", claimTimeoutMs)
            .orElseThrow();
    Assertions.assertNotEquals(succeededClaim.actionId(), succeededNext.actionId());
    Assertions.assertTrue(actions.getById(succeededClaim.actionId()).finishedAt() > 0L);
  }

  @TestTemplate
  void testCancelledOrFailedJobReleasesSlotImmediately() throws Exception {
    String metalakeName = "maint_occ_ml6";
    createAndInsertMakeLake(metalakeName);
    createAndInsertCatalog(metalakeName, "cat");
    createAndInsertSchema(metalakeName, "cat", "sch");
    TableEntity table = createAndInsertTableEntity(Namespace.of(metalakeName, "cat", "sch"), "tbl");
    JobTemplateEntity template =
        createAndInsertShellJobTemplateEntity("maint-template", "comment", metalakeName);

    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long claimTimeoutMs = TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS;
    MaintenanceActionManager actionManager = new MaintenanceActionManager(actions, claimTimeoutMs);

    for (JobHandle.Status terminal :
        new JobHandle.Status[] {JobHandle.Status.CANCELLED, JobHandle.Status.FAILED}) {
      long policyId = insertPolicy(metalakeName, "occ-policy-immediate-" + terminal).id();
      JobEntity job = insertJob(metalakeName, template.name());
      OccupancyClaim claim =
          actions
              .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
              .orElseThrow();
      actions.bindJobId(claim, job.id());

      // Job system already recorded CANCELLED / FAILED, so TMS releases the slot at once.
      setJobRunStatus(job.id(), terminal.name());
      setJobFinishedAt(job.id(), System.currentTimeMillis());
      Assertions.assertFalse(actionManager.isOccupied(table.id(), policyId), terminal.name());
      Assertions.assertTrue(
          actions
              .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
              .isPresent(),
          terminal.name());
      Assertions.assertTrue(actions.getById(claim.actionId()).finishedAt() > 0L, terminal.name());
    }
  }

  @TestTemplate
  void testSucceededJobHoldsSlotDuringClaimTimeoutAfterFinish() throws Exception {
    String metalakeName = "maint_occ_ml6_succeeded";
    createAndInsertMakeLake(metalakeName);
    createAndInsertCatalog(metalakeName, "cat");
    createAndInsertSchema(metalakeName, "cat", "sch");
    TableEntity table = createAndInsertTableEntity(Namespace.of(metalakeName, "cat", "sch"), "tbl");
    JobTemplateEntity template =
        createAndInsertShellJobTemplateEntity("maint-template", "comment", metalakeName);

    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long claimTimeoutMs = TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS;
    MaintenanceActionManager actionManager = new MaintenanceActionManager(actions, claimTimeoutMs);
    long policyId = insertPolicy(metalakeName, "occ-policy-succeeded-grace").id();
    JobEntity job = insertJob(metalakeName, template.name());
    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
            .orElseThrow();
    actions.bindJobId(claim, job.id());

    setJobRunStatus(job.id(), JobHandle.Status.SUCCEEDED.name());
    setJobFinishedAt(job.id(), System.currentTimeMillis());
    Assertions.assertTrue(actionManager.isOccupied(table.id(), policyId));
    Assertions.assertTrue(
        actions
            .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
            .isEmpty());

    setJobFinishedAt(job.id(), System.currentTimeMillis() - 2 * claimTimeoutMs);
    Assertions.assertFalse(actionManager.isOccupied(table.id(), policyId));
    Assertions.assertTrue(
        actions
            .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
            .isPresent());
    Assertions.assertTrue(actions.getById(claim.actionId()).finishedAt() > 0L);
  }

  @TestTemplate
  void testSoftDeletedJobHoldsSlotDuringClaimTimeoutThenReleases() throws Exception {
    String metalakeName = "maint_occ_ml7";
    createAndInsertMakeLake(metalakeName);
    createAndInsertCatalog(metalakeName, "cat");
    createAndInsertSchema(metalakeName, "cat", "sch");
    TableEntity table = createAndInsertTableEntity(Namespace.of(metalakeName, "cat", "sch"), "tbl");
    JobTemplateEntity template =
        createAndInsertShellJobTemplateEntity("maint-template", "comment", metalakeName);

    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long claimTimeoutMs = TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS;
    MaintenanceActionManager actionManager = new MaintenanceActionManager(actions, claimTimeoutMs);
    long policyId = insertPolicy(metalakeName, "occ-policy-soft-del").id();
    JobEntity job = insertJob(metalakeName, template.name());
    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
            .orElseThrow();
    actions.bindJobId(claim, job.id());

    // A template drop soft-deletes the job row while its driver may still be running.
    setJobDeletedAt(job.id(), System.currentTimeMillis());
    Assertions.assertTrue(actionManager.isOccupied(table.id(), policyId));

    setJobDeletedAt(job.id(), System.currentTimeMillis() - 2 * claimTimeoutMs);
    Assertions.assertFalse(actionManager.isOccupied(table.id(), policyId));
    Assertions.assertTrue(
        actions
            .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
            .isPresent());
    Assertions.assertTrue(actions.getById(claim.actionId()).finishedAt() > 0L);
  }

  @TestTemplate
  void testMissingJobRowReleasesSlotAndUnboundClaimIsNotReclaimed() throws Exception {
    String metalakeName = "maint_occ_ml8";
    createAndInsertMakeLake(metalakeName);
    createAndInsertCatalog(metalakeName, "cat");
    createAndInsertSchema(metalakeName, "cat", "sch");
    TableEntity table = createAndInsertTableEntity(Namespace.of(metalakeName, "cat", "sch"), "tbl");
    JobTemplateEntity template =
        createAndInsertShellJobTemplateEntity("maint-template", "comment", metalakeName);

    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long claimTimeoutMs = TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS;
    MaintenanceActionManager actionManager = new MaintenanceActionManager(actions, claimTimeoutMs);

    // An unbound claim has no job at all and must keep its slot until its own TTL expires.
    long unboundPolicy = insertPolicy(metalakeName, "occ-policy-unbound").id();
    OccupancyClaim unbound =
        actions
            .tryAcquireInFlight(
                table.id(), unboundPolicy, "system_iceberg_compaction", claimTimeoutMs)
            .orElseThrow();
    actions.tryAcquireInFlight(
        table.id(), unboundPolicy, "system_iceberg_compaction", claimTimeoutMs);
    Assertions.assertTrue(actionManager.isOccupied(table.id(), unboundPolicy));
    Assertions.assertEquals(0L, actions.getById(unbound.actionId()).finishedAt());

    long policyId = insertPolicy(metalakeName, "occ-policy-missing").id();
    JobEntity job = insertJob(metalakeName, template.name());
    OccupancyClaim claim =
        actions
            .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
            .orElseThrow();
    actions.bindJobId(claim, job.id());
    Assertions.assertTrue(actionManager.isOccupied(table.id(), policyId));

    deleteJobRunRow(job.id());
    Assertions.assertFalse(actionManager.isOccupied(table.id(), policyId));
    Assertions.assertTrue(
        actions
            .tryAcquireInFlight(table.id(), policyId, "system_iceberg_compaction", claimTimeoutMs)
            .isPresent());
    Assertions.assertTrue(actions.getById(claim.actionId()).finishedAt() > 0L);
    // The unbound claim is still live.
    Assertions.assertEquals(0L, actions.getById(unbound.actionId()).finishedAt());
  }

  @TestTemplate
  void testTerminalJobIsReclaimedByBatchAcquire() throws Exception {
    String metalakeName = "maint_occ_ml5";
    createAndInsertMakeLake(metalakeName);
    createAndInsertCatalog(metalakeName, "cat");
    createAndInsertSchema(metalakeName, "cat", "sch");
    TableEntity table = createAndInsertTableEntity(Namespace.of(metalakeName, "cat", "sch"), "tbl");
    JobTemplateEntity template =
        createAndInsertShellJobTemplateEntity("maint-template", "comment", metalakeName);

    TableMaintenanceActionMetaService actions = TableMaintenanceActionMetaService.getInstance();
    long claimTimeoutMs = TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS;
    long cancelledPolicy = insertPolicy(metalakeName, "occ-batch-1").id();
    long runningPolicy = insertPolicy(metalakeName, "occ-batch-2").id();

    JobEntity cancelledJob = insertJob(metalakeName, template.name());
    JobEntity runningJob = insertJob(metalakeName, template.name());
    OccupancyClaim cancelledClaim =
        actions
            .tryAcquireInFlight(
                table.id(), cancelledPolicy, "system_iceberg_compaction", claimTimeoutMs)
            .orElseThrow();
    OccupancyClaim runningClaim =
        actions
            .tryAcquireInFlight(
                table.id(), runningPolicy, "system_iceberg_compaction", claimTimeoutMs)
            .orElseThrow();
    actions.bindJobId(cancelledClaim, cancelledJob.id());
    actions.bindJobId(runningClaim, runningJob.id());
    setJobRunStatus(cancelledJob.id(), JobHandle.Status.CANCELLED.name());

    // A live job still holds its slot, so the whole chain stays unclaimed.
    Assertions.assertFalse(
        actions
            .tryAcquireInFlightBatch(
                table.id(),
                ImmutableMap.of(cancelledPolicy, "custom", runningPolicy, "custom"),
                claimTimeoutMs)
            .isPresent());

    setJobRunStatus(runningJob.id(), JobHandle.Status.SUCCEEDED.name());
    Assertions.assertTrue(
        actions
            .tryAcquireInFlightBatch(
                table.id(),
                ImmutableMap.of(cancelledPolicy, "custom", runningPolicy, "custom"),
                claimTimeoutMs)
            .isPresent());
    Assertions.assertTrue(actions.getById(cancelledClaim.actionId()).finishedAt() > 0L);
    Assertions.assertTrue(actions.getById(runningClaim.actionId()).finishedAt() > 0L);
  }

  private JobEntity insertJob(String metalakeName, String templateName) throws IOException {
    JobEntity job =
        JobEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withJobExecutionId(RandomIdGenerator.INSTANCE.nextId() + "")
            .withNamespace(NamespaceUtil.ofJob(metalakeName))
            .withJobTemplateName(templateName)
            .withStatus(JobHandle.Status.STARTED)
            .withAuditInfo(AUDIT_INFO)
            .withStartedAt(System.currentTimeMillis())
            .withFinishedAt(0L)
            .build();
    JobMetaService.getInstance().insertJob(job, false);
    return job;
  }

  private PolicyEntity insertPolicy(String metalakeName, String policyName) throws IOException {
    return createAndInsertPolicyEntity(
        policyName,
        "comment",
        PolicyContents.custom(
            ImmutableMap.of("k", "v"), ImmutableSet.of(MetadataObject.Type.TABLE), null),
        metalakeName);
  }
}
