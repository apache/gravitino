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
package org.apache.gravitino.job;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.OwnerDispatcher;
import org.apache.gravitino.authorization.OwnerManager;
import org.apache.gravitino.cache.NoOpsCache;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.connector.job.JobContext;
import org.apache.gravitino.connector.job.JobExecutionInfo;
import org.apache.gravitino.connector.job.JobExecutor;
import org.apache.gravitino.exceptions.InUseException;
import org.apache.gravitino.exceptions.NoSuchJobException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.hook.JobHookDispatcher;
import org.apache.gravitino.job.local.LocalJobExecutor;
import org.apache.gravitino.job.local.LocalJobExecutorConfigs;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.JobEntity;
import org.apache.gravitino.meta.JobTemplateEntity;
import org.apache.gravitino.meta.UserEntity;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.DatabaseFixture;
import org.apache.gravitino.storage.relational.RelationalEntityStore;
import org.apache.gravitino.storage.relational.ResetStrategy;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.Mockito;

/**
 * Tests the job system in a multi-node deployment: two Gravitino servers, each with its own {@link
 * JobManager} and {@link LocalJobExecutor}, share the same relational metadata store. The status
 * pull and the cleanup are triggered manually, so that the test controls which node runs them when.
 */
@DatabaseFixture(resetStrategy = ResetStrategy.FRESH_DATABASE)
public class TestJobManagerMultiNode extends TestJDBCBackend {

  private static final String METALAKE = "metalake_job_multi_node";

  private static final String TEMPLATE = "sleep_job";

  private static final String ECHO_TEMPLATE = "echo_job";

  // Active jobs not updated for this long are expired, and finished jobs are cleaned up after it.
  // The tests move the job timestamps back instead of waiting for it to elapse.
  private static final long JOB_KEEP_TIME_IN_MS = TimeUnit.HOURS.toMillis(1);

  // A cancellation of a local job is answered by its owner within a few pull intervals.
  private static final long JOB_STATUS_PULL_INTERVAL_IN_MS = TimeUnit.MINUTES.toMillis(1);

  // A submission not recorded within three pull intervals is reconciled with the job executor.
  private static final long SUBMISSION_TIMEOUT_IN_MS = 3 * JOB_STATUS_PULL_INTERVAL_IN_MS;

  private File testDir;

  private Config config;

  private LocalJobExecutor executorA;

  private LocalJobExecutor executorB;

  private JobManager nodeA;

  private JobManager nodeB;

  private EntityStore entityStore;

  private OwnerDispatcher savedOwnerDispatcher;

  @BeforeEach
  public void setUpNodes() throws Exception {
    savedOwnerDispatcher = GravitinoEnv.getInstance().internalOwnerDispatcher();
    FieldUtils.writeField(GravitinoEnv.getInstance(), "internalOwnerDispatcher", null, true);
    testDir = Files.createTempDirectory("gravitino-test-job-multi-node").toFile();

    // Both nodes share the same staging directory, like a deployment on shared storage.
    config = newConfig(new File(testDir, "staging"));
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);

    // Both nodes share the same metadata store, backed by the relational backend under test.
    RelationalEntityStore relationalEntityStore = new RelationalEntityStore();
    FieldUtils.writeField(relationalEntityStore, "backend", backend, true);
    FieldUtils.writeField(relationalEntityStore, "cache", new NoOpsCache(config), true);
    entityStore = relationalEntityStore;

    createAndInsertMakeLake(METALAKE);
    backend.insert(newSleepJobTemplateEntity(), false);
    backend.insert(newEchoJobTemplateEntity(), false);

    executorA = newLocalJobExecutor(config);
    executorB = newLocalJobExecutor(config);
    nodeA = newJobManager(config, entityStore, executorA);
    nodeB = newJobManager(config, entityStore, executorB);
  }

  @AfterEach
  public void tearDownNodes() throws Exception {
    // Closing a node also kills the job processes it runs.
    if (nodeA != null) {
      nodeA.close();
    }
    if (nodeB != null) {
      nodeB.close();
    }
    FileUtils.deleteDirectory(testDir);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalOwnerDispatcher", savedOwnerDispatcher, true);
  }

  @TestTemplate
  public void testJobIsOnlyTrackedByItsOwnerNode() throws IOException {
    JobEntity job = nodeA.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "0"));
    Assertions.assertTrue(executorA.ownsJob(job.jobExecutionId()));
    Assertions.assertFalse(executorB.ownsJob(job.jobExecutionId()));
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(() -> executorA.getJobStatus(job.jobExecutionId()) == JobHandle.Status.SUCCEEDED);

    // Before the fix, node B couldn't find the job in its own executor and marked it as FAILED.
    nodeB.pullAndUpdateJobStatus();
    JobEntity afterNodeBPull = getJob(job.name());
    Assertions.assertEquals(JobHandle.Status.QUEUED, afterNodeBPull.status());
    Assertions.assertEquals(job.auditInfo(), afterNodeBPull.auditInfo());

    nodeA.pullAndUpdateJobStatus();
    JobEntity afterNodeAPull = getJob(job.name());
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, afterNodeAPull.status());
    Assertions.assertTrue(afterNodeAPull.finishedAt() > 0);
  }

  @TestTemplate
  public void testShortJobRecordsActualTimestamps() throws IOException {
    // The job starts and finishes between two polls, so it is never observed as STARTED.
    JobEntity job = nodeA.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "1"));
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(() -> executorA.getJobStatus(job.jobExecutionId()) == JobHandle.Status.SUCCEEDED);
    JobExecutionInfo info = executorA.getJobExecutionInfo(job.jobExecutionId());

    // The job is polled after it finished, the recorded times are still when it actually ran.
    nodeA.pullAndUpdateJobStatus();

    JobEntity finished = getJob(job.name());
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, finished.status());
    // The metadata store keeps the timestamps in milliseconds.
    Assertions.assertEquals(info.startedAt().toEpochMilli(), finished.startedAt());
    Assertions.assertEquals(info.finishedAt().toEpochMilli(), finished.finishedAt());
    Assertions.assertTrue(
        finished.startedAt() >= job.auditInfo().createTime().toEpochMilli(), finished.toString());
    Assertions.assertTrue(finished.finishedAt() - finished.startedAt() >= 900, finished.toString());
  }

  @TestTemplate
  public void testSubmissionLeftByExitedNodeIsSettledByAnotherNode() throws Exception {
    // The server exits right after the job executor accepts the job, before it records the
    // submission. The job was registered before the submission, so it's not lost.
    AtomicReference<String> submitted = new AtomicReference<>();
    JobExecutor crashingExecutor = Mockito.spy(newLocalJobExecutor(config));
    Mockito.doAnswer(
            invocation -> {
              submitted.set((String) invocation.callRealMethod());
              throw new SimulatedServerExit();
            })
        .when(crashingExecutor)
        .submitJob(Mockito.any(JobContext.class), Mockito.any(JobTemplate.class));
    JobManager crashingNode = newJobManager(config, entityStore, crashingExecutor);
    try {
      Assertions.assertThrows(
          SimulatedServerExit.class,
          () -> crashingNode.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600")));
      JobEntity pending = onlyJob();
      Assertions.assertEquals(JobHandle.Status.QUEUED, pending.status());
      Assertions.assertEquals(
          JobManager.pendingSubmissionExecutionId(pending.id()), pending.jobExecutionId());

      // Within the submission timeout, the job is left to the server submitting it.
      nodeB.pullAndUpdateJobStatus();
      Assertions.assertEquals(pending, getJob(pending.name()));

      // Beyond it, the job is reconciled with the job executor, which has no execution of it on
      // node B, so it's marked as FAILED.
      moveJobTimestampsBack(pending.name(), SUBMISSION_TIMEOUT_IN_MS + 60_000L);
      nodeB.pullAndUpdateJobStatus();
      JobEntity settled = getJob(pending.name());
      Assertions.assertEquals(JobHandle.Status.FAILED, settled.status());
      Assertions.assertTrue(settled.finishedAt() > 0);
      Assertions.assertNotNull(submitted.get());
    } finally {
      // Closing the node kills the job process it launched.
      crashingNode.close();
    }
  }

  @TestTemplate
  public void testSubmissionLeftByExitedNodeIsRecordedWhenExecutorHasIt() throws Exception {
    AtomicReference<String> submitted = new AtomicReference<>();
    JobExecutor crashingExecutor = Mockito.spy(newLocalJobExecutor(config));
    Mockito.doAnswer(
            invocation -> {
              submitted.set((String) invocation.callRealMethod());
              throw new SimulatedServerExit();
            })
        .when(crashingExecutor)
        .submitJob(Mockito.any(JobContext.class), Mockito.any(JobTemplate.class));
    JobManager crashingNode = newJobManager(config, entityStore, crashingExecutor);
    // A job executor that can look up a job by its Gravitino job id finds the execution.
    JobExecutor lookupExecutor = Mockito.spy(newLocalJobExecutor(config));
    Mockito.doAnswer(invocation -> Optional.ofNullable(submitted.get()))
        .when(lookupExecutor)
        .findSubmittedJob(Mockito.any(JobContext.class), Mockito.any(JobTemplate.class));
    JobManager lookupNode = newJobManager(config, entityStore, lookupExecutor);
    try {
      Assertions.assertThrows(
          SimulatedServerExit.class,
          () -> crashingNode.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "0")));
      JobEntity pending = onlyJob();
      moveJobTimestampsBack(pending.name(), SUBMISSION_TIMEOUT_IN_MS + 60_000L);

      lookupNode.pullAndUpdateJobStatus();
      JobEntity recorded = getJob(pending.name());
      Assertions.assertEquals(submitted.get(), recorded.jobExecutionId());
      Assertions.assertEquals(JobHandle.Status.QUEUED, recorded.status());

      // From then on the job is tracked by the node owning the execution like any other job.
      Awaitility.await()
          .atMost(1, TimeUnit.MINUTES)
          .until(
              () -> crashingExecutor.getJobStatus(submitted.get()) == JobHandle.Status.SUCCEEDED);
      crashingNode.pullAndUpdateJobStatus();
      Assertions.assertEquals(JobHandle.Status.SUCCEEDED, getJob(pending.name()).status());
    } finally {
      crashingNode.close();
      lookupNode.close();
    }
  }

  @TestTemplate
  public void testSubmissionSettledByAnotherNodeIsCancelled() throws Exception {
    // The submission takes longer than the submission timeout, so node B settles the job while it
    // is being submitted. Node A then cancels the execution it can no longer record.
    AtomicReference<String> submitted = new AtomicReference<>();
    JobExecutor decidingExecutor = Mockito.mock(JobExecutor.class);
    Mockito.when(decidingExecutor.findSubmittedJob(Mockito.any(), Mockito.any()))
        .thenReturn(Optional.empty());
    JobManager decidingNode = newJobManager(config, entityStore, decidingExecutor);
    JobExecutor slowExecutor = Mockito.spy(newLocalJobExecutor(config));
    Mockito.doAnswer(
            invocation -> {
              JobContext context = invocation.getArgument(0);
              String jobName = JobHandle.JOB_ID_PREFIX + context.jobId();
              moveJobTimestampsBack(jobName, SUBMISSION_TIMEOUT_IN_MS + 60_000L);
              decidingNode.pullAndUpdateJobStatus();
              Assertions.assertEquals(JobHandle.Status.FAILED, getJob(jobName).status());
              submitted.set((String) invocation.callRealMethod());
              return submitted.get();
            })
        .when(slowExecutor)
        .submitJob(Mockito.any(JobContext.class), Mockito.any(JobTemplate.class));
    JobManager slowNode = newJobManager(config, entityStore, slowExecutor);
    try {
      RuntimeException failure =
          Assertions.assertThrows(
              RuntimeException.class,
              () -> slowNode.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600")));
      Assertions.assertTrue(failure.getMessage().contains(submitted.get()), failure.getMessage());

      Awaitility.await()
          .atMost(1, TimeUnit.MINUTES)
          .until(() -> slowExecutor.getJobStatus(submitted.get()) == JobHandle.Status.CANCELLED);
      JobEntity settled = onlyJob();
      Assertions.assertEquals(JobHandle.Status.FAILED, settled.status());
      // The settled job keeps no execution id it never recorded.
      Assertions.assertEquals(
          JobManager.pendingSubmissionExecutionId(settled.id()), settled.jobExecutionId());
    } finally {
      slowNode.close();
      decidingNode.close();
    }
  }

  @TestTemplate
  public void testJobCancelledFromAnotherNodeDuringSubmissionIsCancelled() throws Exception {
    AtomicReference<String> submitted = new AtomicReference<>();
    JobExecutor slowExecutor = Mockito.spy(newLocalJobExecutor(config));
    Mockito.doAnswer(
            invocation -> {
              JobContext context = invocation.getArgument(0);
              String jobName = JobHandle.JOB_ID_PREFIX + context.jobId();
              // Node B has no execution to cancel yet, so it only marks the job as CANCELLING.
              Assertions.assertEquals(
                  JobHandle.Status.CANCELLING, nodeB.cancelJob(METALAKE, jobName).status());
              submitted.set((String) invocation.callRealMethod());
              return submitted.get();
            })
        .when(slowExecutor)
        .submitJob(Mockito.any(JobContext.class), Mockito.any(JobTemplate.class));
    JobManager slowNode = newJobManager(config, entityStore, slowExecutor);
    try {
      JobEntity job = slowNode.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600"));
      Assertions.assertEquals(JobHandle.Status.CANCELLING, job.status());
      Assertions.assertEquals(submitted.get(), job.jobExecutionId());
      Awaitility.await()
          .atMost(1, TimeUnit.MINUTES)
          .until(() -> slowExecutor.getJobStatus(submitted.get()) == JobHandle.Status.CANCELLED);

      slowNode.pullAndUpdateJobStatus();
      Assertions.assertEquals(JobHandle.Status.CANCELLED, getJob(job.name()).status());
    } finally {
      slowNode.close();
    }
  }

  @TestTemplate
  public void testCancelJobFromAnotherNode() throws IOException {
    JobEntity job = runLongJobOnNodeA();

    // Node B can't cancel the job itself, so it only marks the job as CANCELLING.
    JobEntity cancelling = nodeB.cancelJob(METALAKE, job.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, cancelling.status());
    Assertions.assertEquals(JobHandle.Status.STARTED, executorA.getJobStatus(job.jobExecutionId()));

    // Node B leaves the cancellation to node A when it pulls job statuses, as node A still has
    // time to answer it.
    nodeB.pullAndUpdateJobStatus();
    Assertions.assertEquals(JobHandle.Status.CANCELLING, getJob(job.name()).status());
    Assertions.assertEquals(JobHandle.Status.STARTED, executorA.getJobStatus(job.jobExecutionId()));

    // Node A cancels the job when it pulls the job status next time.
    nodeA.pullAndUpdateJobStatus();
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(() -> executorA.getJobStatus(job.jobExecutionId()) == JobHandle.Status.CANCELLED);
    // The first pull may already see the job as CANCELLED if the process exits quickly.
    Assertions.assertTrue(
        EnumSet.of(JobHandle.Status.CANCELLING, JobHandle.Status.CANCELLED)
            .contains(getJob(job.name()).status()));

    nodeA.pullAndUpdateJobStatus();
    JobEntity cancelled = getJob(job.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLED, cancelled.status());
    Assertions.assertTrue(cancelled.finishedAt() > 0);
  }

  @TestTemplate
  public void testJobsLeftByExitedNodeAreExpiredByAnotherNode() throws Exception {
    JobEntity startedJob = runLongJobOnNodeA();
    // Cancel this job from node B, node A exits before cancelling it.
    JobEntity cancellingJob = nodeA.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600"));
    nodeB.cancelJob(METALAKE, cancellingJob.name());

    // Node A exits, and nobody updates its jobs anymore.
    nodeA.close();
    nodeA = null;

    // Neither the status pull nor the cleanup of node B touches the jobs before they expire.
    nodeB.pullAndUpdateJobStatus();
    nodeB.cleanUpStagingDirs();
    Assertions.assertEquals(JobHandle.Status.STARTED, getJob(startedJob.name()).status());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, getJob(cancellingJob.name()).status());

    // Once the jobs have not been updated for the keep time, node B marks them as finished.
    moveJobTimestampsBack(startedJob.name());
    moveJobTimestampsBack(cancellingJob.name());
    nodeB.cleanUpStagingDirs();
    JobEntity failedJob = getJob(startedJob.name());
    JobEntity cancelledJob = getJob(cancellingJob.name());
    Assertions.assertEquals(JobHandle.Status.FAILED, failedJob.status());
    Assertions.assertEquals(JobHandle.Status.CANCELLED, cancelledJob.status());

    // The finished jobs are kept for another keep time, and then cleaned up.
    nodeB.cleanUpStagingDirs();
    Assertions.assertTrue(jobExists(startedJob.name()));
    Assertions.assertTrue(jobExists(cancellingJob.name()));

    moveJobTimestampsBack(startedJob.name());
    moveJobTimestampsBack(cancellingJob.name());
    nodeB.cleanUpStagingDirs();
    Assertions.assertFalse(jobExists(startedJob.name()));
    Assertions.assertFalse(jobExists(cancellingJob.name()));
  }

  @TestTemplate
  public void testCancelJobLeftByExitedNodeFromAnotherNode() throws Exception {
    JobEntity job = runLongJobOnNodeA();

    // Node A exits, e.g. its server restarts, and the job process is gone with it.
    nodeA.close();
    nodeA = null;

    // Node B can't cancel the job itself, so it marks the job as CANCELLING and gives the owner
    // time to answer. Until then, the job still blocks deleting its template.
    Assertions.assertEquals(
        JobHandle.Status.CANCELLING, nodeB.cancelJob(METALAKE, job.name()).status());
    nodeB.pullAndUpdateJobStatus();
    Assertions.assertEquals(JobHandle.Status.CANCELLING, getJob(job.name()).status());
    Assertions.assertThrows(
        InUseException.class, () -> nodeB.deleteJobTemplate(METALAKE, TEMPLATE));

    // Nobody answers the cancellation in time, so node B marks the job as CANCELLED, and the
    // template can be deleted.
    moveJobTimestampsBack(
        job.name(), 3 * JOB_STATUS_PULL_INTERVAL_IN_MS + TimeUnit.MINUTES.toMillis(1));
    nodeB.pullAndUpdateJobStatus();
    JobEntity cancelled = getJob(job.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLED, cancelled.status());
    Assertions.assertTrue(cancelled.finishedAt() > 0);
    Assertions.assertTrue(nodeB.deleteJobTemplate(METALAKE, TEMPLATE));
  }

  @TestTemplate
  public void testGetJobOutputFromAnotherNode() throws IOException {
    JobEntity job = runEchoJobOnNodeA("a");

    // Node B didn't run the job, it reads the output from the shared staging directory.
    JobEntity jobWithOutput = nodeB.getJob(METALAKE, job.name(), true);
    Assertions.assertEquals(ImmutableList.of("hello a"), jobWithOutput.stdout());
    Assertions.assertEquals(ImmutableList.of("oops a"), jobWithOutput.stderr());

    // The output doesn't depend on the node that ran the job being alive.
    nodeA.close();
    nodeA = null;
    Assertions.assertEquals(
        ImmutableList.of("hello a"), nodeB.getJob(METALAKE, job.name(), true).stdout());
  }

  @TestTemplate
  public void testGetJobOutputAfterTemplateRenamed() throws IOException {
    JobEntity job = runEchoJobOnNodeA("b");

    String newName = ECHO_TEMPLATE + "_renamed";
    nodeA.alterJobTemplate(METALAKE, ECHO_TEMPLATE, JobTemplateChange.rename(newName));

    // The job reports the new template name, which its staging directory doesn't depend on.
    JobEntity jobWithOutput = nodeB.getJob(METALAKE, job.name(), true);
    Assertions.assertEquals(newName, jobWithOutput.jobTemplateName());
    Assertions.assertEquals(ImmutableList.of("hello b"), jobWithOutput.stdout());
  }

  @TestTemplate
  public void testGetJobOutputOfTemplateNamedWithSpecialCharacters() throws IOException {
    // Template names are not restricted, and must not affect running the job or reading its output.
    for (String templateName : ImmutableList.of("etl job \"v2\" 中文 #1", "team/etl")) {
      backend.insert(
          newScriptJobTemplateEntity(
              templateName, "echo \"hello $1\"\necho \"oops $1\" >&2\n", "{{name}}"),
          false);

      JobEntity job = nodeA.runJob(METALAKE, templateName, ImmutableMap.of("name", "d"));
      Awaitility.await()
          .atMost(1, TimeUnit.MINUTES)
          .until(() -> executorA.getJobStatus(job.jobExecutionId()) == JobHandle.Status.SUCCEEDED);

      JobEntity jobWithOutput = nodeB.getJob(METALAKE, job.name(), true);
      Assertions.assertEquals(ImmutableList.of("hello d"), jobWithOutput.stdout(), templateName);
      Assertions.assertEquals(ImmutableList.of("oops d"), jobWithOutput.stderr(), templateName);
    }
  }

  @TestTemplate
  public void testGetJobOutputDoesNotFollowSymlinkFromAnotherNode() throws IOException {
    // A file on the node reading the output, outside the staging directory.
    File secret = new File(testDir, "secret.txt");
    Files.writeString(secret.toPath(), "top secret\n");
    // The job replaces its own output file with an absolute symlink while running.
    String templateName = "symlink_job";
    backend.insert(
        newScriptJobTemplateEntity(
            templateName, "echo \"hello\"\nln -sf \"$1\" output.log\n", "{{target}}"),
        false);

    JobEntity job =
        nodeA.runJob(METALAKE, templateName, ImmutableMap.of("target", secret.getAbsolutePath()));
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(() -> executorA.getJobStatus(job.jobExecutionId()) == JobHandle.Status.SUCCEEDED);

    Assertions.assertEquals(
        Collections.emptyList(), nodeB.getJob(METALAKE, job.name(), true).stdout());
  }

  @TestTemplate
  public void testGetJobOutputFromNodeNotSharingStagingDir() throws IOException {
    JobEntity job = runEchoJobOnNodeA("c");

    // A node with a staging directory of its own can't reach the output, and reports none
    // instead of failing.
    Config otherConfig = newConfig(new File(testDir, "other-staging"));
    JobManager nodeC = newJobManager(otherConfig, entityStore, newLocalJobExecutor(otherConfig));
    try {
      JobEntity jobWithOutput = nodeC.getJob(METALAKE, job.name(), true);
      Assertions.assertEquals(Collections.emptyList(), jobWithOutput.stdout());
      Assertions.assertEquals(Collections.emptyList(), jobWithOutput.stderr());
    } finally {
      nodeC.close();
    }
  }

  private JobEntity runEchoJobOnNodeA(String name) throws IOException {
    JobEntity job = nodeA.runJob(METALAKE, ECHO_TEMPLATE, ImmutableMap.of("name", name));
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(() -> executorA.getJobStatus(job.jobExecutionId()) == JobHandle.Status.SUCCEEDED);
    return job;
  }

  @TestTemplate
  public void testStagingDirIsCleanedUpAfterTemplateRenamed() throws IOException {
    JobEntity job = runFinishedJobOnNodeA();
    Assertions.assertTrue(jobStagingDir(job).isDirectory());

    // Before the fix, the cleanup rebuilt the staging path from the new template name, missed the
    // directory and deleted only the job entity, leaking the directory.
    nodeA.alterJobTemplate(METALAKE, TEMPLATE, JobTemplateChange.rename("renamed_sleep_job"));
    Assertions.assertEquals("renamed_sleep_job", getJob(job.name()).jobTemplateName());
    moveJobTimestampsBack(job.name());
    nodeB.cleanUpStagingDirs();

    Assertions.assertFalse(jobExists(job.name()));
    assertNoStagingDirLeft(job);
  }

  @TestTemplate
  public void testStagingDirIsDeletedWithRenamedTemplate() throws IOException {
    JobEntity job = runFinishedJobOnNodeA();

    nodeA.alterJobTemplate(METALAKE, TEMPLATE, JobTemplateChange.rename("renamed_sleep_job"));
    nodeA.alterJobTemplate(
        METALAKE, "renamed_sleep_job", JobTemplateChange.rename("renamed_twice_sleep_job"));
    Assertions.assertTrue(nodeB.deleteJobTemplate(METALAKE, "renamed_twice_sleep_job"));

    Assertions.assertFalse(jobExists(job.name()));
    assertNoStagingDirLeft(job);
  }

  @TestTemplate
  public void testStagingDirIsCleanedUpAfterMetalakeRenamed() throws IOException {
    JobEntity job = runFinishedJobOnNodeA();
    moveJobTimestampsBack(job.name());

    String newMetalake = METALAKE + "_renamed";
    entityStore.update(
        NameIdentifierUtil.ofMetalake(METALAKE),
        BaseMetalake.class,
        Entity.EntityType.METALAKE,
        metalake ->
            BaseMetalake.builder()
                .withId(metalake.id())
                .withName(newMetalake)
                .withComment(metalake.comment())
                .withProperties(metalake.properties())
                .withAuditInfo(metalake.auditInfo())
                .withVersion(metalake.getVersion())
                .build());
    nodeB.cleanUpStagingDirs();

    Assertions.assertThrows(
        NoSuchJobException.class, () -> nodeB.getJob(newMetalake, job.name(), false));
    assertNoStagingDirLeft(job);
  }

  private JobEntity runFinishedJobOnNodeA() throws IOException {
    JobEntity job = nodeA.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "0"));
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(() -> executorA.getJobStatus(job.jobExecutionId()) == JobHandle.Status.SUCCEEDED);
    nodeA.pullAndUpdateJobStatus();
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, getJob(job.name()).status());
    return job;
  }

  private File jobStagingDir(JobEntity job) {
    return new File(testDir, "staging/job-runs/" + job.name());
  }

  // Checks the whole staging directory rather than the expected path, so a directory left in any
  // layout is caught.
  private void assertNoStagingDirLeft(JobEntity job) throws IOException {
    try (Stream<Path> paths = Files.walk(new File(testDir, "staging").toPath())) {
      List<Path> left =
          paths
              .filter(path -> path.getFileName().toString().equals(job.name()))
              .collect(Collectors.toList());
      Assertions.assertTrue(left.isEmpty(), "Staging directory left behind: " + left);
    }
  }

  private JobEntity runLongJobOnNodeA() throws IOException {
    JobEntity job = nodeA.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600"));
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(() -> executorA.getJobStatus(job.jobExecutionId()) == JobHandle.Status.STARTED);
    nodeA.pullAndUpdateJobStatus();
    Assertions.assertEquals(JobHandle.Status.STARTED, getJob(job.name()).status());
    return job;
  }

  private JobEntity getJob(String jobName) {
    // Read through node B, as it works the same from any node sharing the metadata store.
    return nodeB.getJob(METALAKE, jobName, false);
  }

  // Simulates that the keep time has elapsed since the job was last updated, or finished.
  private void moveJobTimestampsBack(String jobName) throws IOException {
    moveJobTimestampsBack(jobName, JOB_KEEP_TIME_IN_MS + TimeUnit.MINUTES.toMillis(1));
  }

  private void moveJobTimestampsBack(String jobName, long offsetInMs) throws IOException {
    entityStore.update(
        NameIdentifierUtil.ofJob(METALAKE, jobName),
        JobEntity.class,
        Entity.EntityType.JOB,
        job ->
            JobEntity.builder()
                .withId(job.id())
                .withJobExecutionId(job.jobExecutionId())
                .withJobTemplateName(job.jobTemplateName())
                .withStatus(job.status())
                .withNamespace(job.namespace())
                .withAuditInfo(
                    AuditInfo.builder()
                        .withCreator(job.auditInfo().creator())
                        .withCreateTime(job.auditInfo().createTime().minusMillis(offsetInMs))
                        .withLastModifier(job.auditInfo().lastModifier())
                        .withLastModifiedTime(
                            job.auditInfo().lastModifiedTime() == null
                                ? null
                                : job.auditInfo().lastModifiedTime().minusMillis(offsetInMs))
                        .build())
                .withStartedAt(job.startedAt())
                .withFinishedAt(job.finishedAt() > 0 ? job.finishedAt() - offsetInMs : 0L)
                .withRuntimeJobTemplate(job.runtimeJobTemplate())
                .build());
  }

  private JobEntity onlyJob() {
    List<JobEntity> jobs = nodeB.listJobs(METALAKE, Optional.empty());
    Assertions.assertEquals(1, jobs.size(), jobs.toString());
    return jobs.get(0);
  }

  // Thrown by a job executor to simulate that the server exits in the middle of a submission. It
  // is an Error, so that the server doesn't handle it as a failed submission.
  private static class SimulatedServerExit extends Error {}

  private boolean jobExists(String jobName) {
    try {
      getJob(jobName);
      return true;
    } catch (NoSuchJobException e) {
      return false;
    }
  }

  private JobTemplateEntity newSleepJobTemplateEntity() throws IOException {
    // Exec the sleep, so that killing the job process also stops the sleep.
    return newScriptJobTemplateEntity(TEMPLATE, "exec sleep \"$1\"\n", "{{seconds}}");
  }

  private JobTemplateEntity newEchoJobTemplateEntity() throws IOException {
    return newScriptJobTemplateEntity(
        ECHO_TEMPLATE, "echo \"hello $1\"\necho \"oops $1\" >&2\n", "{{name}}");
  }

  private JobTemplateEntity newScriptJobTemplateEntity(
      String name, String scriptBody, String argument) throws IOException {
    // Not named after the template, whose name may contain any character.
    File script = Files.createTempFile(testDir.toPath(), "job", ".sh").toFile();
    Files.writeString(script.toPath(), "#!/bin/bash\n" + scriptBody);
    Assertions.assertTrue(script.setExecutable(true));

    return JobTemplateEntity.builder()
        .withId(RandomIdGenerator.INSTANCE.nextId())
        .withName(name)
        .withNamespace(NamespaceUtil.ofJobTemplate(METALAKE))
        .withTemplateContent(
            JobTemplateEntity.TemplateContent.builder()
                .withJobType(JobTemplate.JobType.SHELL)
                .withExecutable(script.getAbsolutePath())
                .withArguments(Lists.newArrayList(argument))
                .withEnvironments(Collections.emptyMap())
                .withCustomFields(Collections.emptyMap())
                .withScripts(Collections.emptyList())
                .build())
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
        .build();
  }

  private static Config newConfig(File stagingDir) {
    Config config = new Config(false) {};
    config.set(Configs.JOB_STAGING_DIR, stagingDir.getAbsolutePath());
    config.set(Configs.JOB_STAGING_DIR_KEEP_TIME_IN_MS, JOB_KEEP_TIME_IN_MS);
    config.set(Configs.JOB_STATUS_PULL_INTERVAL_IN_MS, JOB_STATUS_PULL_INTERVAL_IN_MS);
    return config;
  }

  // Configured the way JobExecutorFactory configures it for a server with this configuration.
  private static LocalJobExecutor newLocalJobExecutor(Config config) {
    LocalJobExecutor executor = new LocalJobExecutor();
    executor.initialize(
        ImmutableMap.of(LocalJobExecutorConfigs.STAGING_DIR, config.get(Configs.JOB_STAGING_DIR)));
    return executor;
  }

  private static JobManager newJobManager(
      Config config, EntityStore entityStore, JobExecutor jobExecutor) {
    JobManager jobManager =
        new JobManager(config, entityStore, RandomIdGenerator.INSTANCE, jobExecutor);
    // Stop the background schedulers, the test pulls the job status manually.
    jobManager.statusPullExecutor.shutdownNow();
    jobManager.cleanUpExecutor.shutdownNow();
    return jobManager;
  }

  @TestTemplate
  public void testOwnSubmissionSurvivesStatusPull() throws Exception {
    AtomicReference<JobManager> ownNode = new AtomicReference<>();
    JobExecutor slowExecutor = Mockito.spy(newLocalJobExecutor(config));
    Mockito.doAnswer(
            invocation -> {
              JobContext context = invocation.getArgument(0);
              String jobName = JobHandle.JOB_ID_PREFIX + context.jobId();
              // Force the persisted row beyond the submission timeout while this node is
              // submitting.
              moveJobTimestampsBack(jobName, SUBMISSION_TIMEOUT_IN_MS + 60_000L);
              ownNode.get().pullAndUpdateJobStatus();
              Assertions.assertEquals(JobHandle.Status.QUEUED, getJob(jobName).status());
              return invocation.callRealMethod();
            })
        .when(slowExecutor)
        .submitJob(Mockito.any(JobContext.class), Mockito.any(JobTemplate.class));
    JobManager slowNode = newJobManager(config, entityStore, slowExecutor);
    ownNode.set(slowNode);
    try {
      slowNode.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "0"));
    } finally {
      slowNode.close();
    }
  }

  @TestTemplate
  public void testRecoveredSubmissionRetainsCreatorOwnership() throws Exception {
    String userName = PrincipalUtils.getCurrentUserName();
    backend.insert(
        UserEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(userName)
            .withNamespace(AuthorizationUtils.ofUserNamespace(METALAKE))
            .withRoleNames(Collections.emptyList())
            .withRoleIds(Collections.emptyList())
            .withAuditInfo(AUDIT_INFO)
            .build(),
        false);
    OwnerDispatcher saved = GravitinoEnv.getInstance().internalOwnerDispatcher();
    Object savedCatalogManager =
        FieldUtils.readField(GravitinoEnv.getInstance(), "catalogManager", true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "catalogManager", Mockito.mock(CatalogManager.class), true);
    OwnerManager owners = new OwnerManager(entityStore);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "internalOwnerDispatcher", owners, true);
    AtomicReference<String> pendingName = new AtomicReference<>();
    AtomicReference<String> execution = new AtomicReference<>();
    JobExecutor crashingExecutor = Mockito.spy(newLocalJobExecutor(config));
    Mockito.doAnswer(
            invocation -> {
              JobContext context = invocation.getArgument(0);
              pendingName.set(JobHandle.JOB_ID_PREFIX + context.jobId());
              JobEntity registered = getJob(pendingName.get());
              Assertions.assertEquals(
                  userName,
                  owners
                      .getOwner(
                          METALAKE,
                          NameIdentifierUtil.toMetadataObject(
                              registered.nameIdentifier(), Entity.EntityType.JOB))
                      .orElseThrow()
                      .name());
              execution.set((String) invocation.callRealMethod());
              throw new SimulatedServerExit();
            })
        .when(crashingExecutor)
        .submitJob(Mockito.any(JobContext.class), Mockito.any(JobTemplate.class));
    JobManager crashing = newJobManager(config, entityStore, crashingExecutor);
    JobExecutor lookupExecutor = Mockito.mock(JobExecutor.class);
    Mockito.when(lookupExecutor.findSubmittedJob(Mockito.any(), Mockito.any()))
        .thenAnswer(invocation -> Optional.of(execution.get()));
    JobManager lookup = newJobManager(config, entityStore, lookupExecutor);
    try {
      // Prove the same real hook and owner store establish ownership on an ordinary run.
      JobEntity ordinary =
          new JobHookDispatcher(nodeA).runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "0"));
      Assertions.assertTrue(
          owners
              .getOwner(
                  METALAKE,
                  NameIdentifierUtil.toMetadataObject(
                      ordinary.nameIdentifier(), Entity.EntityType.JOB))
              .isPresent());
      Assertions.assertThrows(
          SimulatedServerExit.class,
          () ->
              new JobHookDispatcher(crashing)
                  .runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "0")));
      moveJobTimestampsBack(pendingName.get(), SUBMISSION_TIMEOUT_IN_MS + 60_000L);
      lookup.pullAndUpdateJobStatus();
      JobEntity recovered = getJob(pendingName.get());
      Assertions.assertEquals(execution.get(), recovered.jobExecutionId());
      Assertions.assertTrue(
          owners
              .getOwner(
                  METALAKE,
                  NameIdentifierUtil.toMetadataObject(
                      recovered.nameIdentifier(), Entity.EntityType.JOB))
              .isPresent(),
          "A recovered job must retain the ownership that permits its creator to get or cancel it");
    } finally {
      crashing.close();
      lookup.close();
      FieldUtils.writeField(GravitinoEnv.getInstance(), "internalOwnerDispatcher", saved, true);
      FieldUtils.writeField(
          GravitinoEnv.getInstance(), "catalogManager", savedCatalogManager, true);
    }
  }

  @TestTemplate
  public void testUnknownSubmissionRecoversAndRetriesCancellation() throws Exception {
    AtomicReference<JobHandle.Status> runnerStatus =
        new AtomicReference<>(JobHandle.Status.STARTED);
    AtomicReference<Boolean> reachable = new AtomicReference<>(false);
    AtomicInteger cancellations = new AtomicInteger();
    JobExecutor shared = Mockito.mock(LookupJobExecutor.class);
    Mockito.when(shared.ownsJob(Mockito.any())).thenReturn(true);
    Mockito.when(shared.submitJob(Mockito.any(), Mockito.any()))
        .thenThrow(new RuntimeException("accepted execution, response lost"));
    Mockito.when(shared.findSubmittedJob(Mockito.any(), Mockito.any()))
        .thenAnswer(
            invocation -> {
              if (!reachable.get()) {
                throw new RuntimeException("runner unavailable");
              }
              return Optional.of("shared-execution");
            });
    Mockito.when(shared.getJobExecutionInfo("shared-execution"))
        .thenAnswer(invocation -> JobExecutionInfo.of(runnerStatus.get()));
    Mockito.doAnswer(
            invocation -> {
              if (cancellations.incrementAndGet() == 1) {
                throw new RuntimeException("temporary cancel failure");
              }
              runnerStatus.set(JobHandle.Status.CANCELLED);
              return null;
            })
        .when(shared)
        .cancelJob("shared-execution");
    JobManager submitting = newJobManager(config, entityStore, shared);
    JobManager recovering = newJobManager(config, entityStore, shared);
    try {
      RuntimeException failure =
          Assertions.assertThrows(
              RuntimeException.class,
              () -> submitting.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600")));
      Assertions.assertTrue(failure.getMessage().contains("Check the job before retrying"));
      JobEntity pending = onlyJob();
      Assertions.assertEquals(JobHandle.Status.CANCELLING, pending.status());
      Assertions.assertTrue(jobStagingDir(pending).isDirectory());
      moveJobTimestampsBack(pending.name(), SUBMISSION_TIMEOUT_IN_MS + 60_000L);
      recovering.pullAndUpdateJobStatus();
      Assertions.assertEquals(pending.jobExecutionId(), getJob(pending.name()).jobExecutionId());
      reachable.set(true);
      recovering.pullAndUpdateJobStatus();
      Assertions.assertEquals("shared-execution", getJob(pending.name()).jobExecutionId());
      Assertions.assertEquals(JobHandle.Status.CANCELLING, getJob(pending.name()).status());
      recovering.pullAndUpdateJobStatus();
      Assertions.assertEquals(JobHandle.Status.CANCELLED, getJob(pending.name()).status());
      Assertions.assertEquals(2, cancellations.get());
      Mockito.verify(shared, Mockito.times(1)).submitJob(Mockito.any(), Mockito.any());
    } finally {
      submitting.close();
      recovering.close();
    }
  }

  @TestTemplate
  public void testRecordingFailureRetriesCancellationWithoutLookup() throws Exception {
    AtomicInteger updates = new AtomicInteger();
    EntityStore conflictingStore = Mockito.spy(entityStore);
    Mockito.doAnswer(
            invocation -> {
              if (updates.incrementAndGet() <= 3) {
                throw new OptimisticLockException("recording conflict");
              }
              return invocation.callRealMethod();
            })
        .when(conflictingStore)
        .update(
            Mockito.any(),
            Mockito.eq(JobEntity.class),
            Mockito.eq(Entity.EntityType.JOB),
            Mockito.any());
    AtomicInteger cancellations = new AtomicInteger();
    AtomicReference<JobHandle.Status> runnerStatus =
        new AtomicReference<>(JobHandle.Status.STARTED);
    JobExecutor shared = Mockito.mock(JobExecutor.class);
    Mockito.when(shared.ownsJob(Mockito.any())).thenReturn(true);
    Mockito.when(shared.submitJob(Mockito.any(), Mockito.any())).thenReturn("accepted-execution");
    // Like the default findSubmittedJob(), a lookup never finds the accepted execution.
    Mockito.when(shared.findSubmittedJob(Mockito.any(), Mockito.any()))
        .thenReturn(Optional.empty());
    Mockito.when(shared.getJobExecutionInfo("accepted-execution"))
        .thenAnswer(invocation -> JobExecutionInfo.of(runnerStatus.get()));
    Mockito.doAnswer(
            invocation -> {
              if (cancellations.incrementAndGet() == 1) {
                throw new RuntimeException("temporary cancellation failure");
              }
              runnerStatus.set(JobHandle.Status.CANCELLED);
              return null;
            })
        .when(shared)
        .cancelJob("accepted-execution");
    JobManager submitting = newJobManager(config, conflictingStore, shared);
    JobManager recovering = newJobManager(config, entityStore, shared);
    try {
      Assertions.assertThrows(
          RuntimeException.class,
          () -> submitting.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600")));
      JobEntity pending = onlyJob();
      Assertions.assertEquals("accepted-execution", pending.jobExecutionId());
      Assertions.assertEquals(JobHandle.Status.CANCELLING, pending.status());
      moveJobTimestampsBack(pending.name(), SUBMISSION_TIMEOUT_IN_MS + 60_000L);

      // The execution is still running, so the job is not settled as CANCELLED before it is.
      recovering.pullAndUpdateJobStatus();
      recovering.pullAndUpdateJobStatus();
      Assertions.assertEquals(JobHandle.Status.CANCELLED, getJob(pending.name()).status());
      Assertions.assertEquals(2, cancellations.get());
      Mockito.verify(shared, Mockito.never()).findSubmittedJob(Mockito.any(), Mockito.any());
    } finally {
      submitting.close();
      recovering.close();
    }
  }

  @TestTemplate
  public void testRecordingFailureRecoversAndRetriesCancellation() throws Exception {
    AtomicInteger updates = new AtomicInteger();
    EntityStore conflictingStore = Mockito.spy(entityStore);
    Mockito.doAnswer(
            invocation -> {
              if (updates.incrementAndGet() <= 3) {
                throw new OptimisticLockException("recording conflict");
              }
              return invocation.callRealMethod();
            })
        .when(conflictingStore)
        .update(
            Mockito.any(),
            Mockito.eq(JobEntity.class),
            Mockito.eq(Entity.EntityType.JOB),
            Mockito.any());
    AtomicInteger cancellations = new AtomicInteger();
    AtomicReference<JobHandle.Status> runnerStatus =
        new AtomicReference<>(JobHandle.Status.STARTED);
    JobExecutor shared = Mockito.mock(JobExecutor.class);
    Mockito.when(shared.ownsJob(Mockito.any())).thenReturn(true);
    Mockito.when(shared.submitJob(Mockito.any(), Mockito.any())).thenReturn("accepted-execution");
    Mockito.when(shared.findSubmittedJob(Mockito.any(), Mockito.any()))
        .thenReturn(Optional.of("accepted-execution"));
    Mockito.when(shared.getJobExecutionInfo("accepted-execution"))
        .thenAnswer(invocation -> JobExecutionInfo.of(runnerStatus.get()));
    Mockito.doAnswer(
            invocation -> {
              if (cancellations.incrementAndGet() == 1) {
                throw new RuntimeException("temporary cancellation failure");
              }
              runnerStatus.set(JobHandle.Status.CANCELLED);
              return null;
            })
        .when(shared)
        .cancelJob("accepted-execution");
    JobManager submitting = newJobManager(config, conflictingStore, shared);
    JobManager recovering = newJobManager(config, entityStore, shared);
    try {
      RuntimeException failure =
          Assertions.assertThrows(
              RuntimeException.class,
              () -> submitting.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600")));
      Assertions.assertFalse(failure instanceof OptimisticLockException);
      JobEntity pending = onlyJob();
      Assertions.assertEquals(JobHandle.Status.CANCELLING, pending.status());
      Assertions.assertEquals("accepted-execution", pending.jobExecutionId());
      Assertions.assertEquals(4, updates.get());
      moveJobTimestampsBack(pending.name(), SUBMISSION_TIMEOUT_IN_MS + 60_000L);
      recovering.pullAndUpdateJobStatus();
      Assertions.assertEquals("accepted-execution", getJob(pending.name()).jobExecutionId());
      recovering.pullAndUpdateJobStatus();
      Assertions.assertEquals(JobHandle.Status.CANCELLED, getJob(pending.name()).status());
      Assertions.assertEquals(2, cancellations.get());
      Mockito.verify(shared, Mockito.times(1)).submitJob(Mockito.any(), Mockito.any());
    } finally {
      submitting.close();
      recovering.close();
    }
  }

  @TestTemplate
  public void testDeleteJobTemplateRefreshesFinishedOwnedJobWithoutStatusPull() throws IOException {
    JobEntity job = nodeA.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "0"));
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(() -> executorA.getJobStatus(job.jobExecutionId()) == JobHandle.Status.SUCCEEDED);

    // Neither getJob nor listJobs refreshes status from the executor.
    Assertions.assertEquals(
        JobHandle.Status.QUEUED, nodeA.getJob(METALAKE, job.name(), false).status());
    Assertions.assertEquals(
        JobHandle.Status.QUEUED, nodeA.listJobs(METALAKE, Optional.of(TEMPLATE)).get(0).status());

    // Node B doesn't own the local job, so it cannot refresh it and template deletion still fails.
    Assertions.assertThrows(
        InUseException.class, () -> nodeB.deleteJobTemplate(METALAKE, TEMPLATE));

    // Node A owns the job, refreshes it to SUCCEEDED without a status pull, and deletes the
    // template along with its staging directory.
    Assertions.assertTrue(nodeA.deleteJobTemplate(METALAKE, TEMPLATE));
    Assertions.assertFalse(jobExists(job.name()));
    assertNoStagingDirLeft(job);
  }

  @TestTemplate
  public void testCancelAndDeleteTemplateRefreshOwnedJobWithoutStatusPull() throws IOException {
    JobEntity job = nodeA.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600"));
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(() -> executorA.getJobStatus(job.jobExecutionId()) == JobHandle.Status.STARTED);

    JobEntity afterCancel = nodeA.cancelJob(METALAKE, job.name());
    Assertions.assertTrue(
        EnumSet.of(JobHandle.Status.CANCELLING, JobHandle.Status.CANCELLED)
            .contains(afterCancel.status()));
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(() -> executorA.getJobStatus(job.jobExecutionId()) == JobHandle.Status.CANCELLED);

    // Repeating cancelJob on the owning node refreshes the status to CANCELLED right away.
    JobEntity cancelled = nodeA.cancelJob(METALAKE, job.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLED, cancelled.status());
    Assertions.assertTrue(cancelled.finishedAt() > 0);
    Assertions.assertEquals(JobHandle.Status.CANCELLED, getJob(job.name()).status());

    // Cancelling another running job and letting its process exit lets deleteJobTemplate on the
    // owning node refresh CANCELLING -> CANCELLED and delete the template without a status pull.
    JobEntity secondJob = nodeA.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600"));
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(
            () -> executorA.getJobStatus(secondJob.jobExecutionId()) == JobHandle.Status.STARTED);
    nodeA.cancelJob(METALAKE, secondJob.name());
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .until(
            () -> executorA.getJobStatus(secondJob.jobExecutionId()) == JobHandle.Status.CANCELLED);

    Assertions.assertTrue(nodeA.deleteJobTemplate(METALAKE, TEMPLATE));
    Assertions.assertFalse(jobExists(job.name()));
    Assertions.assertFalse(jobExists(secondJob.name()));
    assertNoStagingDirLeft(job);
    assertNoStagingDirLeft(secondJob);
  }

  @TestTemplate
  public void testSharedExecutorCancelAndDeleteTemplateRefreshFromAnyNode() throws Exception {
    AtomicReference<JobHandle.Status> firstStatus = new AtomicReference<>(JobHandle.Status.STARTED);
    AtomicReference<JobHandle.Status> secondStatus =
        new AtomicReference<>(JobHandle.Status.STARTED);
    AtomicInteger submittedCount = new AtomicInteger();

    JobExecutor shared = Mockito.mock(JobExecutor.class);
    Mockito.when(shared.ownsJob(Mockito.any())).thenReturn(true);
    Mockito.when(shared.submitJob(Mockito.any(), Mockito.any()))
        .thenAnswer(invocation -> "shared-exec-" + submittedCount.incrementAndGet());
    Mockito.doAnswer(
            invocation -> {
              if ("shared-exec-1".equals(invocation.getArgument(0))) {
                firstStatus.set(JobHandle.Status.CANCELLED);
              }
              return null;
            })
        .when(shared)
        .cancelJob(Mockito.any());
    Mockito.when(shared.getJobExecutionInfo("shared-exec-1"))
        .thenAnswer(invocation -> JobExecutionInfo.of(firstStatus.get()));
    Mockito.when(shared.getJobExecutionInfo("shared-exec-2"))
        .thenAnswer(invocation -> JobExecutionInfo.of(secondStatus.get()));

    JobManager server1 = newJobManager(config, entityStore, shared);
    JobManager server2 = newJobManager(config, entityStore, shared);
    try {
      JobEntity first = server1.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600"));
      // Any server owns a shared-executor job, so server2 sees CANCELLED right on cancelJob().
      JobEntity cancelled = server2.cancelJob(METALAKE, first.name());
      Assertions.assertEquals(JobHandle.Status.CANCELLED, cancelled.status());
      Assertions.assertTrue(cancelled.finishedAt() > 0);
      Assertions.assertEquals(
          JobHandle.Status.CANCELLED, server1.getJob(METALAKE, first.name(), false).status());

      // A second job finishes on the runner without a status pull; server2 still deletes the
      // template by refreshing the job directly from the shared executor.
      JobEntity second = server1.runJob(METALAKE, TEMPLATE, ImmutableMap.of("seconds", "600"));
      secondStatus.set(JobHandle.Status.SUCCEEDED);
      Assertions.assertTrue(server2.deleteJobTemplate(METALAKE, TEMPLATE));
      Assertions.assertFalse(jobExists(first.name()));
      Assertions.assertFalse(jobExists(second.name()));
    } finally {
      server1.close();
      server2.close();
    }
  }
}
