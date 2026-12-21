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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.OwnerDispatcher;
import org.apache.gravitino.connector.job.JobContext;
import org.apache.gravitino.connector.job.JobExecutionInfo;
import org.apache.gravitino.connector.job.JobExecutor;
import org.apache.gravitino.connector.job.JobSubmissionRejectedException;
import org.apache.gravitino.dto.job.JobTemplateDTO;
import org.apache.gravitino.dto.job.ShellJobTemplateDTO;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.exceptions.InUseException;
import org.apache.gravitino.exceptions.JobTemplateAlreadyExistsException;
import org.apache.gravitino.exceptions.MetalakeInUseException;
import org.apache.gravitino.exceptions.MetalakeNotInUseException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchJobException;
import org.apache.gravitino.exceptions.NoSuchJobTemplateException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NonEmptyEntityException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.job.local.LocalJobExecutor;
import org.apache.gravitino.job.local.LocalJobExecutorConfigs;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.lock.TreeLockUtils;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.JobEntity;
import org.apache.gravitino.meta.JobTemplateEntity;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.metalake.MetalakeManager;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.invocation.Invocation;

public class TestJobManager {

  private static class LogCollector extends AbstractAppender {
    private final List<LogEvent> events = new CopyOnWriteArrayList<>();

    private LogCollector() {
      super("jobManagerLogCollector", null, PatternLayout.createDefaultLayout(), true, null);
    }

    @Override
    public void append(LogEvent event) {
      events.add(event.toImmutable());
    }
  }

  private JobManager jobManager;

  private EntityStore entityStore;

  private Config config;

  private String testStagingDir;

  private String metalake = "test_metalake";

  private NameIdentifier metalakeIdent = NameIdentifier.of(metalake);

  private MockedStatic<MetalakeManager> mockedMetalake;

  private JobExecutor jobExecutor;

  private IdGenerator idGenerator;

  private OwnerDispatcher savedOwnerDispatcher;

  @BeforeEach
  public void setUp() throws IllegalAccessException, IOException {
    savedOwnerDispatcher = GravitinoEnv.getInstance().internalOwnerDispatcher();
    FieldUtils.writeField(GravitinoEnv.getInstance(), "internalOwnerDispatcher", null, true);
    config = new Config(false) {};
    testStagingDir = "test_staging_dir_" + UUID.randomUUID().toString();
    config.set(Configs.JOB_STAGING_DIR, testStagingDir);
    config.set(Configs.JOB_STAGING_DIR_KEEP_TIME_IN_MS, 1000L);

    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);

    entityStore = Mockito.mock(EntityStore.class);
    jobExecutor = Mockito.mock(LookupJobExecutor.class);
    // Mocks don't call the default interface methods, so stub the defaults explicitly.
    when(jobExecutor.ownsJob(any())).thenReturn(true);
    stubEntityStoreUpdateToApplyToRegisteredJob();
    idGenerator = new RandomIdGenerator();
    JobManager jm = new JobManager(config, entityStore, idGenerator, jobExecutor);
    jobManager = Mockito.spy(jm);

    // Stop the background schedulers to prevent interference with tests
    ScheduledExecutorService cleanUpExecutor = jobManager.cleanUpExecutor;
    if (cleanUpExecutor != null) {
      cleanUpExecutor.shutdownNow();
      try {
        if (!cleanUpExecutor.awaitTermination(100, TimeUnit.MILLISECONDS)) {
          cleanUpExecutor.shutdownNow();
        }
      } catch (InterruptedException e) {
        cleanUpExecutor.shutdownNow();
        Thread.currentThread().interrupt();
      }
    }

    ScheduledExecutorService statusPullExecutor = jobManager.statusPullExecutor;
    if (statusPullExecutor != null) {
      statusPullExecutor.shutdown();
      try {
        if (!statusPullExecutor.awaitTermination(100, TimeUnit.MILLISECONDS)) {
          statusPullExecutor.shutdownNow();
        }
      } catch (InterruptedException e) {
        statusPullExecutor.shutdownNow();
        Thread.currentThread().interrupt();
      }
    }

    mockedMetalake = mockStatic(MetalakeManager.class);
  }

  @AfterEach
  public void tearDown() throws Exception {
    // Reset mocks to ensure test isolation
    if (mockedMetalake != null) {
      mockedMetalake.reset();
    }
    Mockito.reset(entityStore, jobManager);
    // Clean up resources if necessary
    jobManager.close();
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalOwnerDispatcher", savedOwnerDispatcher, true);
    FileUtils.deleteDirectory(new File(testStagingDir));
    if (mockedMetalake != null) {
      mockedMetalake.close();
    }
  }

  @Test
  public void testRegisterJobTemplateReportsConcurrentMetalakeDeletion() throws IOException {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    NoSuchEntityException missing = new NoSuchEntityException("Metalake was deleted");
    doThrow(missing).when(entityStore).put(template, false);

    NoSuchMetalakeException failure =
        Assertions.assertThrows(
            NoSuchMetalakeException.class,
            () -> jobManager.registerJobTemplate(metalake, template));
    Assertions.assertSame(missing, failure.getCause());
  }

  @Test
  public void testRunJobReportsParentDisappearingDuringRegistration() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    for (Entity.EntityType parent :
        List.of(Entity.EntityType.METALAKE, Entity.EntityType.JOB_TEMPLATE)) {
      Mockito.reset(entityStore, jobExecutor);
      NoSuchEntityException missing = new NoSuchEntityException("Parent was deleted: %s", parent);
      doThrow(missing).when(entityStore).put(any(JobEntity.class), eq(false));

      NoSuchJobTemplateException failure =
          Assertions.assertThrows(
              NoSuchJobTemplateException.class,
              () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
      Assertions.assertSame(missing, failure.getCause());
      // The job is registered before it is submitted, so nothing runs for it.
      verify(jobExecutor, never()).submitJob(any(), any());
      verify(entityStore, times(1)).put(any(JobEntity.class), eq(false));
      assertNoJobStagingDir();
    }
  }

  @Test
  public void testRunJobReportsRegistrationConflictBeforeSubmission() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    OptimisticLockException conflict = new OptimisticLockException("lock wait timeout");
    doThrow(conflict).when(entityStore).put(any(JobEntity.class), eq(false));

    // Nothing has been submitted, so the conflict is reported as is and the caller can retry.
    Assertions.assertSame(
        conflict,
        Assertions.assertThrows(
            OptimisticLockException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap())));
    verify(jobExecutor, never()).submitJob(any(), any());
    assertNoJobStagingDir();
  }

  @Test
  public void testRunJobRegistersJobBeforeSubmission() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    AtomicReference<JobEntity> registeredAtSubmission = new AtomicReference<>();
    when(jobExecutor.submitJob(any(), any()))
        .thenAnswer(
            invocation -> {
              registeredAtSubmission.set(lastRegisteredJob());
              return "submitted_execution";
            });

    JobEntity job = jobManager.runJob(metalake, template.name(), Collections.emptyMap());

    JobEntity registered = registeredAtSubmission.get();
    Assertions.assertNotNull(registered, "The job must be registered before it is submitted");
    Assertions.assertEquals(job.id(), registered.id());
    Assertions.assertEquals(JobHandle.Status.QUEUED, registered.status());
    Assertions.assertEquals(
        JobManager.pendingSubmissionExecutionId(job.id()), registered.jobExecutionId());
    Assertions.assertEquals(registered.runtimeJobTemplate(), job.runtimeJobTemplate());
    // The submission is recorded on the registered job.
    Assertions.assertEquals("submitted_execution", job.jobExecutionId());
    Assertions.assertEquals(JobHandle.Status.QUEUED, job.status());
    Assertions.assertEquals(registered.auditInfo(), job.auditInfo());
    verify(jobExecutor, never()).cancelJob(any());
  }

  @Test
  public void testRunJobRetriesRecordingSubmissionOnConflict() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    when(jobExecutor.submitJob(any(), any())).thenReturn("submitted_execution");
    AtomicInteger attempts = new AtomicInteger();
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenAnswer(
            invocation -> {
              if (attempts.incrementAndGet() == 1) {
                throw new OptimisticLockException("job changed");
              }
              Function<JobEntity, JobEntity> updater = invocation.getArgument(3);
              return updater.apply(lastRegisteredJob());
            });

    JobEntity job = jobManager.runJob(metalake, template.name(), Collections.emptyMap());

    Assertions.assertEquals("submitted_execution", job.jobExecutionId());
    Assertions.assertEquals(2, attempts.get());
    verify(jobExecutor, never()).cancelJob(any());
  }

  @Test
  public void testRunJobCancelsExecutionWhenSubmissionCannotBeRecorded() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    when(jobExecutor.submitJob(any(), any())).thenReturn("submitted_conflict");
    OptimisticLockException conflict = new OptimisticLockException("lock wait timeout");
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenThrow(conflict);

    // Cancellation cannot guarantee that the execution has not already performed work.
    RuntimeException failure =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertFalse(failure instanceof OptimisticLockException);
    Assertions.assertSame(conflict, failure.getCause());
    Assertions.assertTrue(failure.getMessage().contains("submitted_conflict"));
    Assertions.assertTrue(failure.getMessage().contains("Check the execution before retrying"));
    // Three recording attempts and three attempts to retain cancellation intent are bounded.
    verify(entityStore, times(6))
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
    verify(jobExecutor, times(1)).cancelJob("submitted_conflict");

    // A failed cancellation is kept for diagnosis and is not a retryable conflict.
    Mockito.reset(jobExecutor);
    when(jobExecutor.submitJob(any(), any())).thenReturn("submitted_conflict_2");
    RuntimeException cancelFailure = new RuntimeException("executor unavailable");
    doThrow(cancelFailure).when(jobExecutor).cancelJob("submitted_conflict_2");
    RuntimeException second =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertFalse(second instanceof OptimisticLockException);
    Assertions.assertSame(conflict, second.getCause());
    Assertions.assertTrue(second.getMessage().contains("submitted_conflict_2"));
    Assertions.assertTrue(List.of(second.getSuppressed()).contains(cancelFailure));
  }

  @Test
  public void testRunJobKeepsExecutionIdWithCancellationAfterRecordingConflicts() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    when(jobExecutor.submitJob(any(), any())).thenReturn("submitted_conflict");
    AtomicInteger attempts = new AtomicInteger();
    AtomicReference<JobHandle.Status> latestStatus =
        new AtomicReference<>(JobHandle.Status.CANCELLING);
    AtomicReference<JobEntity> written = new AtomicReference<>();
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenAnswer(
            invocation -> {
              if (attempts.incrementAndGet() <= 3) {
                throw new OptimisticLockException("job changed");
              }
              Function<JobEntity, JobEntity> updater = invocation.getArgument(3);
              written.set(updater.apply(withStatus(lastRegisteredJob(), latestStatus.get())));
              return written.get();
            });

    // The job was cancelled while its execution id was being recorded. The execution id is kept
    // with the cancellation, so the status pull retries cancelling that execution.
    Assertions.assertThrows(
        RuntimeException.class,
        () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertEquals("submitted_conflict", written.get().jobExecutionId());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, written.get().status());
    verify(jobExecutor, times(1)).cancelJob("submitted_conflict");

    // Another server settled the job meanwhile, which is left as is.
    attempts.set(0);
    latestStatus.set(JobHandle.Status.FAILED);
    Assertions.assertThrows(
        RuntimeException.class,
        () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertEquals(JobHandle.Status.FAILED, written.get().status());
    Assertions.assertEquals(
        JobManager.pendingSubmissionExecutionId(written.get().id()),
        written.get().jobExecutionId());
    verify(jobExecutor, times(2)).cancelJob("submitted_conflict");
  }

  @Test
  public void testRunJobCancelsExecutionOfJobSettledDuringSubmission() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    when(jobExecutor.submitJob(any(), any())).thenReturn("submitted_late");
    // The submission took so long that the status pull marked the job as FAILED meanwhile.
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenAnswer(
            invocation -> {
              Function<JobEntity, JobEntity> updater = invocation.getArgument(3);
              return updater.apply(withStatus(lastRegisteredJob(), JobHandle.Status.FAILED));
            });

    RuntimeException failure =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertTrue(failure.getMessage().contains("submitted_late"));
    // The message tells why the job was settled and how to avoid it.
    Assertions.assertTrue(failure.getMessage().contains("marked it as FAILED"));
    Assertions.assertTrue(failure.getMessage().contains("gravitino.job.statusPullIntervalInMs"));
    verify(jobExecutor, times(1)).cancelJob("submitted_late");

    // Another server found another execution for the job and recorded it meanwhile.
    Mockito.reset(jobExecutor);
    when(jobExecutor.submitJob(any(), any())).thenReturn("submitted_late_2");
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenAnswer(
            invocation -> {
              Function<JobEntity, JobEntity> updater = invocation.getArgument(3);
              return updater.apply(withExecutionId(lastRegisteredJob(), "found_execution"));
            });
    RuntimeException recordedElsewhere =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertTrue(
        recordedElsewhere.getMessage().contains("recorded execution found_execution for it"));
    verify(jobExecutor, times(1)).cancelJob("submitted_late_2");
    verify(jobExecutor, never()).cancelJob("found_execution");
  }

  @Test
  public void testRunJobCancelsExecutionOfJobGoneBeforeRecording() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    when(jobExecutor.submitJob(any(), any())).thenReturn("submitted_orphan");
    // The job is gone by the time its submission is recorded, e.g. its metalake was dropped.
    NoSuchEntityException gone = new NoSuchEntityException("Job was deleted");
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenThrow(gone);

    RuntimeException failure =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertSame(gone, failure.getCause());
    Assertions.assertTrue(failure.getMessage().contains("submitted_orphan"));
    Assertions.assertTrue(failure.getMessage().contains("could not be recorded"));
    // Only a conflict is retried.
    verify(entityStore, times(1))
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
    verify(jobExecutor, times(1)).cancelJob("submitted_orphan");
  }

  @Test
  public void testRunJobDeletesJobWhoseSubmissionFails() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    RuntimeException executorFailure =
        new JobSubmissionRejectedException("executor rejected the job");
    when(jobExecutor.submitJob(any(), any())).thenThrow(executorFailure);

    RuntimeException failure =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertSame(executorFailure, failure);
    JobEntity registered = lastRegisteredJob();
    verify(entityStore, times(1))
        .delete(NameIdentifierUtil.ofJob(metalake, registered.name()), Entity.EntityType.JOB);
    assertNoJobStagingDir();

    // A failed deletion keeps its original cause, and the known rejection is settled as FAILED
    // without a lookup in the job executor.
    IOException deleteFailure = new IOException("store unavailable");
    doThrow(deleteFailure).when(entityStore).delete(any(), eq(Entity.EntityType.JOB));
    RuntimeException second =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertSame(executorFailure, second);
    Assertions.assertTrue(List.of(second.getSuppressed()).contains(deleteFailure));
    JobEntity rejected = lastRegisteredJob();
    Assertions.assertEquals(
        JobHandle.Status.FAILED, captureUpdatedJobEntity(rejected, rejected).status());
    assertNoJobStagingDir();
    verify(jobExecutor, never()).findSubmittedJob(any(), any());
    verify(jobExecutor, never()).cancelJob(any());
  }

  @Test
  public void testPullJobStatusLeavesSlowSubmissionToThisServer() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    long timeoutInMs = 3 * config.get(Configs.JOB_STATUS_PULL_INTERVAL_IN_MS);
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));
    // The registered job, as if its submission took longer than the timeout.
    doAnswer(
            invocation ->
                ImmutableList.of(
                    copyOf(lastRegisteredJob())
                        .withAuditInfo(
                            AuditInfo.builder()
                                .withCreator("test")
                                .withCreateTime(
                                    Instant.now().minusMillis(timeoutInMs).minusSeconds(10))
                                .build())
                        .build()))
        .when(jobManager)
        .listJobs(metalake, Optional.empty());
    when(jobExecutor.submitJob(any(), any()))
        .thenAnswer(
            invocation -> {
              // This server's own status pull runs while it is still submitting the job.
              jobManager.pullAndUpdateJobStatus();
              return "slow_execution";
            });

    JobEntity job = jobManager.runJob(metalake, template.name(), Collections.emptyMap());

    // The status pull left the job to its submission, which recorded it.
    Assertions.assertEquals("slow_execution", job.jobExecutionId());
    verify(jobExecutor, never()).findSubmittedJob(any(), any());
    verify(jobExecutor, never()).cancelJob(any());
    verify(entityStore, times(1))
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());

    // Once the submission is over, a job left pending, e.g. as it couldn't be recorded, is settled
    // by the status pull of this server too.
    doReturn(Optional.empty()).when(jobExecutor).findSubmittedJob(any(), any());
    jobManager.pullAndUpdateJobStatus();
    verify(jobExecutor, times(1)).findSubmittedJob(any(), any());
  }

  @Test
  public void testRunJobCancelsExecutionOfJobCancelledDuringSubmission() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    when(jobExecutor.submitJob(any(), any())).thenReturn("submitted_cancelled");
    // The job was cancelled while it was being submitted.
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenAnswer(
            invocation -> {
              Function<JobEntity, JobEntity> updater = invocation.getArgument(3);
              return updater.apply(withStatus(lastRegisteredJob(), JobHandle.Status.CANCELLING));
            });

    JobEntity job = jobManager.runJob(metalake, template.name(), Collections.emptyMap());

    Assertions.assertEquals("submitted_cancelled", job.jobExecutionId());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, job.status());
    verify(jobExecutor, times(1)).cancelJob("submitted_cancelled");
  }

  @Test
  public void testAlterJobTemplateDistinguishesMissingFromConflict() throws IOException {
    NoSuchEntityException missing = new NoSuchEntityException("Template was deleted");
    doThrow(missing).when(entityStore).update(any(), any(), any(), any());
    NoSuchJobTemplateException failure =
        Assertions.assertThrows(
            NoSuchJobTemplateException.class,
            () -> jobManager.alterJobTemplate(metalake, "shell_job"));
    Assertions.assertEquals(
        "Job template with name shell_job under metalake " + metalake + " does not exist",
        failure.getMessage());

    OptimisticLockException conflict = new OptimisticLockException("Template was modified");
    doThrow(conflict).when(entityStore).update(any(), any(), any(), any());
    Assertions.assertSame(
        conflict,
        Assertions.assertThrows(
            OptimisticLockException.class,
            () -> jobManager.alterJobTemplate(metalake, "shell_job")));
  }

  @Test
  public void testAlterJobTemplateRenameToExistingName() throws IOException {
    EntityAlreadyExistsException exists = new EntityAlreadyExistsException("Name already exists");
    doThrow(exists).when(entityStore).update(any(), any(), any(), any());

    JobTemplateAlreadyExistsException failure =
        Assertions.assertThrows(
            JobTemplateAlreadyExistsException.class,
            () ->
                jobManager.alterJobTemplate(
                    metalake, "shell_job", JobTemplateChange.rename("existing_job")));
    Assertions.assertSame(exists, failure.getCause());
    Assertions.assertEquals(
        "Failed to rename job template shell_job to existing_job under metalake "
            + metalake
            + ", a job template named existing_job already exists",
        failure.getMessage());

    // Without a rename change, a conflict is an invariant violation, not a name conflict.
    IllegalStateException unexpected =
        Assertions.assertThrows(
            IllegalStateException.class,
            () ->
                jobManager.alterJobTemplate(
                    metalake, "shell_job", JobTemplateChange.updateComment("new comment")));
    Assertions.assertSame(exists, unexpected.getCause());
  }

  @Test
  public void testListJobTemplates() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);
    JobTemplateEntity shellJobTemplate =
        newShellJobTemplateEntity("shell_job", "A shell job template");
    JobTemplateEntity sparkJobTemplate =
        newSparkJobTemplateEntity("spark_job", "A spark job template");

    when(entityStore.list(
            NamespaceUtil.ofJobTemplate(metalake),
            JobTemplateEntity.class,
            Entity.EntityType.JOB_TEMPLATE))
        .thenReturn(Lists.newArrayList(shellJobTemplate, sparkJobTemplate));

    List<JobTemplateEntity> templates = jobManager.listJobTemplates(metalake);
    Assertions.assertEquals(2, templates.size());
    Assertions.assertTrue(templates.contains(shellJobTemplate));
    Assertions.assertTrue(templates.contains(sparkJobTemplate));

    // Throw exception if metalake does not exist
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(NameIdentifier.of("non_existent"), entityStore))
        .thenThrow(new NoSuchMetalakeException("Metalake does not exist"));

    Exception e =
        Assertions.assertThrows(
            NoSuchMetalakeException.class, () -> jobManager.listJobTemplates("non_existent"));
    Assertions.assertEquals("Metalake does not exist", e.getMessage());

    // Throw exception if metalake is in use
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenThrow(new MetalakeInUseException("Metalake is in use"));

    e =
        Assertions.assertThrows(
            MetalakeInUseException.class, () -> jobManager.listJobTemplates(metalake));
    Assertions.assertEquals("Metalake is in use", e.getMessage());

    // Throw exception if entity store fails
    doThrow(new IOException("Entity store error"))
        .when(entityStore)
        .list(
            NamespaceUtil.ofJobTemplate(metalake),
            JobTemplateEntity.class,
            Entity.EntityType.JOB_TEMPLATE);

    Assertions.assertThrows(RuntimeException.class, () -> jobManager.listJobTemplates(metalake));
  }

  @Test
  public void testRegisterJobTemplate() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobTemplateEntity shellJobTemplate =
        newShellJobTemplateEntity("shell_job", "A shell job template");
    doNothing().when(entityStore).put(shellJobTemplate, false);

    // Register a new job template
    Assertions.assertDoesNotThrow(() -> jobManager.registerJobTemplate(metalake, shellJobTemplate));

    // Throw exception if job template already exists
    doThrow(new EntityAlreadyExistsException("Job template already exists"))
        .when(entityStore)
        .put(shellJobTemplate, false /* overwrite */);

    Exception e =
        Assertions.assertThrows(
            JobTemplateAlreadyExistsException.class,
            () -> jobManager.registerJobTemplate(metalake, shellJobTemplate));
    Assertions.assertEquals(
        "Job template with name shell_job under metalake test_metalake already exists",
        e.getMessage());

    // Throw exception if metalake does not exist
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(NameIdentifier.of("non_existent"), entityStore))
        .thenThrow(new NoSuchMetalakeException("Metalake does not exist"));

    e =
        Assertions.assertThrows(
            NoSuchMetalakeException.class,
            () -> jobManager.registerJobTemplate("non_existent", shellJobTemplate));
    Assertions.assertEquals("Metalake does not exist", e.getMessage());

    // Throw exception if metalake is in use
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenThrow(new MetalakeInUseException("Metalake is in use"));

    e =
        Assertions.assertThrows(
            MetalakeInUseException.class,
            () -> jobManager.registerJobTemplate(metalake, shellJobTemplate));
    Assertions.assertEquals("Metalake is in use", e.getMessage());

    // Throw exception if entity store fails
    doThrow(new IOException("Entity store error"))
        .when(entityStore)
        .put(shellJobTemplate, false /* overwrite */);

    Assertions.assertThrows(
        RuntimeException.class, () -> jobManager.registerJobTemplate(metalake, shellJobTemplate));
  }

  @Test
  public void testGetJobTemplate() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobTemplateEntity shellJobTemplate =
        newShellJobTemplateEntity("shell_job", "A shell job template");
    when(entityStore.get(
            NameIdentifierUtil.ofJobTemplate(metalake, shellJobTemplate.name()),
            Entity.EntityType.JOB_TEMPLATE,
            JobTemplateEntity.class))
        .thenReturn(shellJobTemplate);

    // Get an existing job template
    JobTemplateEntity retrievedTemplate = jobManager.getJobTemplate(metalake, "shell_job");
    Assertions.assertEquals(shellJobTemplate, retrievedTemplate);

    // Throw exception if job template does not exist
    when(entityStore.get(
            NameIdentifierUtil.ofJobTemplate(metalake, "non_existent"),
            Entity.EntityType.JOB_TEMPLATE,
            JobTemplateEntity.class))
        .thenThrow(new NoSuchEntityException("Job template does not exist"));

    Exception e =
        Assertions.assertThrows(
            NoSuchJobTemplateException.class,
            () -> jobManager.getJobTemplate(metalake, "non_existent"));
    Assertions.assertEquals(
        "Job template with name non_existent under metalake test_metalake does not exist",
        e.getMessage());

    // Throw exception if entity store fails
    doThrow(new IOException("Entity store error"))
        .when(entityStore)
        .get(
            NameIdentifierUtil.ofJobTemplate(metalake, "job"),
            Entity.EntityType.JOB_TEMPLATE,
            JobTemplateEntity.class);
    Assertions.assertThrows(
        RuntimeException.class, () -> jobManager.getJobTemplate(metalake, "job"));
  }

  /** A failed root CAS must not remove files belonging to the still-active template. */
  @Test
  public void testDeleteJobTemplateConflictPreservesStaging() throws IOException {
    JobEntity finishedJob = expiredJob();
    doReturn(Collections.singletonList(finishedJob))
        .when(jobManager)
        .listJobs(metalake, Optional.of("shell_job"));
    doThrow(new OptimisticLockException("template changed"))
        .when(entityStore)
        .delete(
            NameIdentifierUtil.ofJobTemplate(metalake, "shell_job"),
            Entity.EntityType.JOB_TEMPLATE);
    File directory = jobManager.jobStagingDir(finishedJob.id());
    Assertions.assertTrue(directory.mkdirs() || directory.isDirectory());
    File artifact = new File(directory, "artifact");
    Assertions.assertTrue(artifact.createNewFile());
    Assertions.assertThrows(
        OptimisticLockException.class, () -> jobManager.deleteJobTemplate(metalake, "shell_job"));
    Assertions.assertTrue(artifact.isFile());
    doReturn(true)
        .when(entityStore)
        .delete(
            NameIdentifierUtil.ofJobTemplate(metalake, "shell_job"),
            Entity.EntityType.JOB_TEMPLATE);
    Assertions.assertTrue(jobManager.deleteJobTemplate(metalake, "shell_job"));
    Assertions.assertFalse(directory.exists());
  }

  /** A successful delete must preserve files belonging to a same-name replacement. */
  @Test
  public void testDeletePreservesReplacementStaging() throws IOException {
    doReturn(Collections.emptyList()).when(jobManager).listJobs(metalake, Optional.of("shell_job"));
    File replacementDir = jobManager.jobStagingDir(999L);
    File replacementArtifact = new File(replacementDir, "new-job-artifact");
    when(entityStore.delete(
            NameIdentifierUtil.ofJobTemplate(metalake, "shell_job"),
            Entity.EntityType.JOB_TEMPLATE))
        .thenAnswer(
            invocation -> {
              // The database delete has committed. Another server recreates the template and
              // stages a new job before this server resumes its filesystem cleanup.
              Assertions.assertTrue(replacementDir.mkdirs());
              Assertions.assertTrue(replacementArtifact.createNewFile());
              return true;
            });

    Assertions.assertTrue(jobManager.deleteJobTemplate(metalake, "shell_job"));
    Assertions.assertTrue(replacementArtifact.isFile(), "Replacement job files must survive");
  }

  /** A job inserted after the initial check must prevent deletion without losing staging files. */
  @Test
  public void testDeleteJobTemplateReportsConcurrentActiveJob() throws IOException {
    JobEntity finishedJob = expiredJob();
    doReturn(Collections.singletonList(finishedJob))
        .when(jobManager)
        .listJobs(metalake, Optional.of("shell_job"));
    File directory = jobManager.jobStagingDir(finishedJob.id());
    Assertions.assertTrue(directory.mkdirs());
    File artifact = new File(directory, "artifact");
    Assertions.assertTrue(artifact.createNewFile());
    doThrow(new NonEmptyEntityException("A job was inserted concurrently"))
        .when(entityStore)
        .delete(
            NameIdentifierUtil.ofJobTemplate(metalake, "shell_job"),
            Entity.EntityType.JOB_TEMPLATE);

    Assertions.assertThrows(
        InUseException.class, () -> jobManager.deleteJobTemplate(metalake, "shell_job"));
    Assertions.assertTrue(artifact.isFile());
  }

  @Test
  public void testDeleteJobTemplate() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobTemplateEntity shellJobTemplate =
        newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(true)
        .when(entityStore)
        .delete(
            NameIdentifierUtil.ofJobTemplate(metalake, shellJobTemplate.name()),
            Entity.EntityType.JOB_TEMPLATE);

    doReturn(Collections.emptyList())
        .when(jobManager)
        .listJobs(metalake, Optional.of(shellJobTemplate.name()));

    // Delete an existing job template
    Assertions.assertTrue(() -> jobManager.deleteJobTemplate(metalake, "shell_job"));

    doReturn(false)
        .when(entityStore)
        .delete(
            NameIdentifierUtil.ofJobTemplate(metalake, "shell_job"),
            Entity.EntityType.JOB_TEMPLATE);

    // Delete a non-existing job template
    Assertions.assertFalse(() -> jobManager.deleteJobTemplate(metalake, "shell_job"));

    // Throw exception if entity store fails
    doThrow(new IOException("Entity store error"))
        .when(entityStore)
        .delete(NameIdentifierUtil.ofJobTemplate(metalake, "job"), Entity.EntityType.JOB_TEMPLATE);
    Assertions.assertThrows(
        RuntimeException.class, () -> jobManager.deleteJobTemplate(metalake, "job"));

    // Delete job template that is in use
    Lists.newArrayList(
            JobHandle.Status.QUEUED, JobHandle.Status.STARTED, JobHandle.Status.CANCELLING)
        .forEach(
            status -> {
              JobEntity activeJob = newJobEntity("shell_job", status);
              when(jobExecutor.getJobExecutionInfo(activeJob.jobExecutionId()))
                  .thenReturn(JobExecutionInfo.of(status));
              doReturn(Lists.newArrayList(activeJob))
                  .when(jobManager)
                  .listJobs(metalake, Optional.of(shellJobTemplate.name()));
              Assertions.assertThrows(
                  InUseException.class, () -> jobManager.deleteJobTemplate(metalake, "shell_job"));
            });

    // Delete job template that is not in use
    Lists.newArrayList(
            JobHandle.Status.CANCELLED, JobHandle.Status.FAILED, JobHandle.Status.SUCCEEDED)
        .forEach(
            status -> {
              doReturn(Lists.newArrayList(newJobEntity("shell_job", status)))
                  .when(jobManager)
                  .listJobs(metalake, Optional.of(shellJobTemplate.name()));
              Assertions.assertDoesNotThrow(
                  () -> jobManager.deleteJobTemplate(metalake, "shell_job"));
            });
  }

  @Test
  public void testListJobs() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobTemplateEntity shellJobTemplate =
        newShellJobTemplateEntity("shell_job", "A shell job template");
    when(jobManager.getJobTemplate(metalake, shellJobTemplate.name())).thenReturn(shellJobTemplate);

    JobEntity job1 = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    JobEntity job2 = newJobEntity("spark_job", JobHandle.Status.QUEUED);

    String[] levels =
        ArrayUtils.add(shellJobTemplate.namespace().levels(), shellJobTemplate.name());
    Namespace jobTemplateIdentNs = Namespace.of(levels);
    when(entityStore.list(jobTemplateIdentNs, JobEntity.class, Entity.EntityType.JOB))
        .thenReturn(Lists.newArrayList(job1));

    List<JobEntity> jobs = jobManager.listJobs(metalake, Optional.of(shellJobTemplate.name()));
    Assertions.assertEquals(1, jobs.size());
    Assertions.assertTrue(jobs.contains(job1));
    Assertions.assertFalse(jobs.contains(job2));

    // List all jobs without filtering by job template
    // Mock the listJobs method to return a list of jobs associated with the job template
    when(entityStore.list(NamespaceUtil.ofJob(metalake), JobEntity.class, Entity.EntityType.JOB))
        .thenReturn(Lists.newArrayList(job1, job2));

    jobs = jobManager.listJobs(metalake, Optional.empty());
    Assertions.assertEquals(2, jobs.size());
    Assertions.assertTrue(jobs.contains(job1));
    Assertions.assertTrue(jobs.contains(job2));

    // Throw exception if job template does not exist
    when(jobManager.getJobTemplate(metalake, "non_existent"))
        .thenThrow(new NoSuchJobTemplateException("Job template does not exist"));

    Exception e =
        Assertions.assertThrows(
            NoSuchJobTemplateException.class,
            () -> jobManager.listJobs(metalake, Optional.of("non_existent")));
    Assertions.assertEquals("Job template does not exist", e.getMessage());

    // Throw exception if entity store fails
    doThrow(new IOException("Entity store error"))
        .when(entityStore)
        .list(NamespaceUtil.ofJob(metalake), JobEntity.class, Entity.EntityType.JOB);
    Assertions.assertThrows(
        RuntimeException.class, () -> jobManager.listJobs(metalake, Optional.empty()));
  }

  @Test
  public void testGetJob() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobEntity job = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    when(entityStore.get(
            NameIdentifierUtil.ofJob(metalake, job.name()), Entity.EntityType.JOB, JobEntity.class))
        .thenReturn(job);

    // Get an existing job
    JobEntity retrievedJob = jobManager.getJob(metalake, job.name(), false);
    Assertions.assertEquals(job, retrievedJob);

    // Throw exception if job does not exist
    when(entityStore.get(
            NameIdentifierUtil.ofJob(metalake, "non_existent"),
            Entity.EntityType.JOB,
            JobEntity.class))
        .thenThrow(new NoSuchEntityException("Job does not exist"));

    Exception e =
        Assertions.assertThrows(
            NoSuchJobException.class, () -> jobManager.getJob(metalake, "non_existent", false));
    Assertions.assertEquals(
        "Job with ID non_existent under metalake test_metalake does not exist", e.getMessage());

    // Throw exception if entity store fails
    doThrow(new IOException("Entity store error"))
        .when(entityStore)
        .get(NameIdentifierUtil.ofJob(metalake, "job"), Entity.EntityType.JOB, JobEntity.class);
    Assertions.assertThrows(
        RuntimeException.class, () -> jobManager.getJob(metalake, "job", false));
  }

  @Test
  public void testGetJobWithOutput() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobEntity job = newJobEntity("shell_job", JobHandle.Status.SUCCEEDED);
    when(entityStore.get(
            NameIdentifierUtil.ofJob(metalake, job.name()), Entity.EntityType.JOB, JobEntity.class))
        .thenReturn(job);

    List<String> stdout = ImmutableList.of("line1", "line2");
    List<String> stderr = ImmutableList.of("err1");
    // The default gravitino.job.outputMaxLines (1000) / outputMaxBytes (256KB) values are what
    // JobManager should resolve and pass through, since the test config doesn't override them.
    when(jobExecutor.getJobStdout(job.jobExecutionId(), 1000, 256 * 1024)).thenReturn(stdout);
    when(jobExecutor.getJobStderr(job.jobExecutionId(), 1000, 256 * 1024)).thenReturn(stderr);

    // includeOutput = true fetches and attaches the output.
    JobEntity jobWithOutput = jobManager.getJob(metalake, job.name(), true);
    Assertions.assertEquals(stdout, jobWithOutput.stdout());
    Assertions.assertEquals(stderr, jobWithOutput.stderr());
    // The rest of the entity is unaffected.
    Assertions.assertEquals(job.jobExecutionId(), jobWithOutput.jobExecutionId());
    Assertions.assertEquals(job.status(), jobWithOutput.status());

    // includeOutput = false never touches the executor for output.
    JobEntity jobWithoutOutput = jobManager.getJob(metalake, job.name(), false);
    Assertions.assertNull(jobWithoutOutput.stdout());
    Assertions.assertNull(jobWithoutOutput.stderr());

    verify(jobExecutor, times(1)).getJobStdout(job.jobExecutionId(), 1000, 256 * 1024);
    verify(jobExecutor, times(1)).getJobStderr(job.jobExecutionId(), 1000, 256 * 1024);
  }

  @Test
  public void testGetJobWithOutputPerRequestCapsAreClampedToGlobal() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobEntity job = newJobEntity("shell_job", JobHandle.Status.SUCCEEDED);
    when(entityStore.get(
            NameIdentifierUtil.ofJob(metalake, job.name()), Entity.EntityType.JOB, JobEntity.class))
        .thenReturn(job);

    List<String> stdout = ImmutableList.of("line1");
    List<String> stderr = ImmutableList.of();

    // A per-request value smaller than the global default (1000 lines / 256KB) is honored as-is.
    when(jobExecutor.getJobStdout(job.jobExecutionId(), 10, 1024)).thenReturn(stdout);
    when(jobExecutor.getJobStderr(job.jobExecutionId(), 10, 1024)).thenReturn(stderr);
    JobEntity narrower = jobManager.getJob(metalake, job.name(), true, 10, 1024);
    Assertions.assertEquals(stdout, narrower.stdout());
    verify(jobExecutor, times(1)).getJobStdout(job.jobExecutionId(), 10, 1024);
    verify(jobExecutor, times(1)).getJobStderr(job.jobExecutionId(), 10, 1024);

    // A per-request value larger than the global default is clamped down to it - the global
    // configuration remains a hard upper bound, not just a fallback default.
    when(jobExecutor.getJobStdout(job.jobExecutionId(), 1000, 256 * 1024)).thenReturn(stdout);
    when(jobExecutor.getJobStderr(job.jobExecutionId(), 1000, 256 * 1024)).thenReturn(stderr);
    JobEntity clamped =
        jobManager.getJob(metalake, job.name(), true, 1_000_000, 1024 * 1024 * 1024);
    Assertions.assertEquals(stdout, clamped.stdout());
    verify(jobExecutor, times(1)).getJobStdout(job.jobExecutionId(), 1000, 256 * 1024);
    verify(jobExecutor, times(1)).getJobStderr(job.jobExecutionId(), 1000, 256 * 1024);

    // Non-positive per-request values are rejected outright.
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> jobManager.getJob(metalake, job.name(), true, 0, null));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> jobManager.getJob(metalake, job.name(), true, null, -1));
  }

  @Test
  public void testGetJobIgnoresInvalidOutputCapsWhenOutputNotRequested() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobEntity job = newJobEntity("shell_job", JobHandle.Status.SUCCEEDED);
    when(entityStore.get(
            NameIdentifierUtil.ofJob(metalake, job.name()), Entity.EntityType.JOB, JobEntity.class))
        .thenReturn(job);

    // maxLines/maxBytes are documented as ignored when includeOutput is false, so a non-positive
    // value here must not fail the call - it's never even inspected.
    JobEntity result = jobManager.getJob(metalake, job.name(), false, 0, -1);
    Assertions.assertEquals(job.jobExecutionId(), result.jobExecutionId());
    Assertions.assertNull(result.stdout());
    Assertions.assertNull(result.stderr());
    verify(jobExecutor, never()).getJobStdout(any(), anyInt(), anyInt());
    verify(jobExecutor, never()).getJobStderr(any(), anyInt(), anyInt());
  }

  @Test
  public void testGetJobWithOutputDegradesToEmptyWhenExecutorForgetsJob() throws IOException {
    // The job entity is confirmed to exist (via the entity store) before the executor is ever
    // consulted for output. The executor's own bookkeeping for a job's output is separate and can
    // legitimately expire or be lost (e.g. the local executor's in-memory state ages out
    // independently of the job entity/staging directory) - JobExecutor#getJobStdout/getJobStderr
    // report that as empty output, not an error, so getJob(..., true) must still return the full
    // entity with empty output rather than treat the job as missing.
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobEntity job = newJobEntity("shell_job", JobHandle.Status.SUCCEEDED);
    when(entityStore.get(
            NameIdentifierUtil.ofJob(metalake, job.name()), Entity.EntityType.JOB, JobEntity.class))
        .thenReturn(job);

    when(jobExecutor.getJobStdout(job.jobExecutionId(), 1000, 256 * 1024))
        .thenReturn(Collections.emptyList());
    when(jobExecutor.getJobStderr(job.jobExecutionId(), 1000, 256 * 1024))
        .thenReturn(Collections.emptyList());

    JobEntity jobWithOutput = jobManager.getJob(metalake, job.name(), true);
    Assertions.assertEquals(Collections.emptyList(), jobWithOutput.stdout());
    Assertions.assertEquals(Collections.emptyList(), jobWithOutput.stderr());
    // The entity itself is still fully returned, not treated as missing.
    Assertions.assertEquals(job.jobExecutionId(), jobWithOutput.jobExecutionId());
    Assertions.assertEquals(job.status(), jobWithOutput.status());
  }

  @Test
  public void testRunJob() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobTemplateEntity shellJobTemplate =
        newShellJobTemplateEntity("shell_job", "A shell job template");
    when(jobManager.getJobTemplate(metalake, shellJobTemplate.name())).thenReturn(shellJobTemplate);

    String jobExecutionId = "job_execution_id_for_test";
    when(jobExecutor.submitJob(any(), any())).thenReturn(jobExecutionId);

    doNothing().when(entityStore).put(any(JobEntity.class), anyBoolean());

    JobEntity jobEntity = jobManager.runJob(metalake, "shell_job", Collections.emptyMap());

    Assertions.assertEquals(jobExecutionId, jobEntity.jobExecutionId());
    Assertions.assertEquals("shell_job", jobEntity.jobTemplateName());
    Assertions.assertEquals(JobHandle.Status.QUEUED, jobEntity.status());

    // Test when job template does not exist
    when(jobManager.getJobTemplate(metalake, "non_existent"))
        .thenThrow(new NoSuchJobTemplateException("Job template does not exist"));

    Exception e =
        Assertions.assertThrows(
            NoSuchJobTemplateException.class,
            () -> jobManager.runJob(metalake, "non_existent", Collections.emptyMap()));
    Assertions.assertEquals("Job template does not exist", e.getMessage());

    // Test when job executor fails
    doThrow(new RuntimeException("Job executor error")).when(jobExecutor).submitJob(any(), any());

    Assertions.assertThrows(
        RuntimeException.class,
        () -> jobManager.runJob(metalake, "shell_job", Collections.emptyMap()));

    // Test when entity store fails
    doThrow(new IOException("Entity store error"))
        .when(entityStore)
        .put(any(JobEntity.class), anyBoolean());
    Mockito.clearInvocations(jobExecutor);

    Assertions.assertThrows(
        RuntimeException.class,
        () -> jobManager.runJob(metalake, "shell_job", Collections.emptyMap()));
    // A job that can't be registered is never submitted.
    verify(jobExecutor, never()).submitJob(any(), any());
  }

  @Test
  public void testRunJobQueuesJobBeforeSubmission() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);
    JobTemplateEntity shellJobTemplate =
        newShellJobTemplateEntity("shell_job", "A shell job template");
    when(jobManager.getJobTemplate(metalake, shellJobTemplate.name())).thenReturn(shellJobTemplate);
    doNothing().when(entityStore).put(any(JobEntity.class), anyBoolean());

    // The job executor may start the job right after it is submitted, so the queued time must be
    // taken before the submission to never be later than the reported started time.
    AtomicReference<Instant> submittedAt = new AtomicReference<>();
    when(jobExecutor.submitJob(any(), any()))
        .thenAnswer(
            invocation -> {
              Thread.sleep(5);
              submittedAt.set(Instant.now());
              return "job_execution_id_for_test";
            });

    JobEntity jobEntity = jobManager.runJob(metalake, "shell_job", Collections.emptyMap());

    Assertions.assertTrue(
        jobEntity.auditInfo().createTime().isBefore(submittedAt.get()),
        "The queued time should be taken before the job is submitted");
  }

  @Test
  public void testRunJobPropagatesJobExecutorRejection() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobTemplateEntity shellJobTemplate =
        newShellJobTemplateEntity("shell_job", "A shell job template");
    when(jobManager.getJobTemplate(metalake, shellJobTemplate.name())).thenReturn(shellJobTemplate);

    IllegalArgumentException rejection =
        new IllegalArgumentException(
            "gravitino.jobExecutor.local.sparkHome or SPARK_HOME environment variable must"
                + " be set for Spark jobs");
    doThrow(rejection).when(jobExecutor).submitJob(any(), any());

    // The rejection must reach the caller as is, so the REST layer reports the original reason
    // with a 400 instead of wrapping it into a generic 500 error.
    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> jobManager.runJob(metalake, "shell_job", Collections.emptyMap()));
    Assertions.assertSame(rejection, e);

    // The job registered before the submission is removed, and so is the staging directory of
    // the rejected job.
    ArgumentCaptor<JobEntity> registered = ArgumentCaptor.forClass(JobEntity.class);
    verify(entityStore, times(1)).put(registered.capture(), anyBoolean());
    verify(entityStore, times(1))
        .delete(
            NameIdentifierUtil.ofJob(metalake, registered.getValue().name()),
            Entity.EntityType.JOB);
    assertNoJobStagingDir();
  }

  @Test
  public void testRunJobPopulatesResolvedRuntimeJobTemplate() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    ShellJobTemplate templateWithPlaceholder =
        ShellJobTemplate.builder()
            .withName("shell_job_with_placeholder")
            .withComment("A shell job template with a placeholder")
            .withExecutable("/bin/echo")
            .withArguments(Lists.newArrayList("{{greeting}}"))
            .build();
    JobTemplateEntity jobTemplateEntity =
        JobTemplateEntity.builder()
            .withId(new Random().nextLong())
            .withName(templateWithPlaceholder.name())
            .withNamespace(NamespaceUtil.ofJobTemplate(metalake))
            .withTemplateContent(
                JobTemplateEntity.TemplateContent.fromJobTemplate(templateWithPlaceholder))
            .withComment(templateWithPlaceholder.comment())
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .build();
    when(jobManager.getJobTemplate(metalake, jobTemplateEntity.name()))
        .thenReturn(jobTemplateEntity);

    when(jobExecutor.submitJob(any(), any())).thenReturn("job_execution_id_for_test");
    doNothing().when(entityStore).put(any(JobEntity.class), anyBoolean());

    JobEntity jobEntity =
        jobManager.runJob(
            metalake, jobTemplateEntity.name(), Collections.singletonMap("greeting", "Hello!"));

    Assertions.assertNotNull(jobEntity.runtimeJobTemplate());
    ShellJobTemplateDTO runtimeJobTemplateDTO =
        (ShellJobTemplateDTO)
            JsonUtils.anyFieldMapper()
                .readValue(jobEntity.runtimeJobTemplate(), JobTemplateDTO.class);

    // The resolved runtime template must carry the actual value substituted for the placeholder,
    // not the original template's raw {{greeting}} string.
    Assertions.assertEquals(Lists.newArrayList("Hello!"), runtimeJobTemplateDTO.arguments());
    Assertions.assertEquals(jobTemplateEntity.name(), runtimeJobTemplateDTO.name());
    Assertions.assertEquals(jobTemplateEntity.comment(), runtimeJobTemplateDTO.comment());
    // JobManager doesn't fetch the resources, the runtime template keeps the resolved URI.
    Assertions.assertEquals("/bin/echo", runtimeJobTemplateDTO.executable());

    // The job executor gets the context of the job run and the template with the URIs.
    ArgumentCaptor<JobContext> contextCaptor = ArgumentCaptor.forClass(JobContext.class);
    ArgumentCaptor<JobTemplate> templateCaptor = ArgumentCaptor.forClass(JobTemplate.class);
    verify(jobExecutor).submitJob(contextCaptor.capture(), templateCaptor.capture());
    JobContext context = contextCaptor.getValue();
    Assertions.assertEquals(jobEntity.id(), context.jobId());
    Assertions.assertEquals(metalake, context.metalake());
    Assertions.assertTrue(context.stagingDir().isDirectory(), context::toString);
    Assertions.assertEquals("/bin/echo", templateCaptor.getValue().executable());
    Assertions.assertEquals(Lists.newArrayList("Hello!"), templateCaptor.getValue().arguments());
    // Nothing is fetched into the staging directory on behalf of the job executor.
    String[] staged = context.stagingDir().list();
    Assertions.assertTrue(staged == null || staged.length == 0);
  }

  @Test
  public void testRunJobResolvesDefaultValues() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobTemplateEntity jobTemplateEntity =
        newShellJobTemplateEntity(
            "shell_job_with_defaults",
            Lists.newArrayList(
                "--greeting", "{{greeting:-Hi}}", "--note", "{{note:-}}", "{{name}}"));
    when(jobManager.getJobTemplate(metalake, jobTemplateEntity.name()))
        .thenReturn(jobTemplateEntity);
    when(jobExecutor.submitJob(any(), any())).thenReturn("job_execution_id_for_test");
    doNothing().when(entityStore).put(any(JobEntity.class), anyBoolean());

    JobEntity jobEntity =
        jobManager.runJob(metalake, jobTemplateEntity.name(), ImmutableMap.of("name", "Bob"));

    ShellJobTemplateDTO runtimeJobTemplateDTO =
        (ShellJobTemplateDTO)
            JsonUtils.anyFieldMapper()
                .readValue(jobEntity.runtimeJobTemplate(), JobTemplateDTO.class);
    Assertions.assertEquals(
        Lists.newArrayList("--greeting", "Hi", "--note", "", "Bob"),
        runtimeJobTemplateDTO.arguments());
  }

  @Test
  public void testRunJobRejectsUnusedParametersBeforeStaging() {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobTemplateEntity jobTemplateEntity =
        newShellJobTemplateEntity(
            "shell_job_unused_key",
            Lists.newArrayList("--greeting", "{{greeting:-Hi}}", "{{name}}"));
    when(jobManager.getJobTemplate(metalake, jobTemplateEntity.name()))
        .thenReturn(jobTemplateEntity);

    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                jobManager.runJob(
                    metalake,
                    jobTemplateEntity.name(),
                    ImmutableMap.of("name", "Bob", "unused", "x")));
    Assertions.assertTrue(e.getMessage().contains("[unused]"), e.getMessage());
    Assertions.assertTrue(e.getMessage().contains("[greeting, name]"), e.getMessage());
    verify(jobExecutor, never()).submitJob(any(), any());
  }

  @Test
  public void testRunJobRejectsMissingParametersBeforeStaging() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobTemplateEntity jobTemplateEntity =
        newShellJobTemplateEntity(
            "shell_job_with_required", Lists.newArrayList("{{b}}", "{{a}}", "{{c:-x}}"));
    when(jobManager.getJobTemplate(metalake, jobTemplateEntity.name()))
        .thenReturn(jobTemplateEntity);

    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> jobManager.runJob(metalake, jobTemplateEntity.name(), Collections.emptyMap()));
    Assertions.assertTrue(e.getMessage().contains("[a, b]"), e.getMessage());

    verify(jobExecutor, never()).submitJob(any(), any());
    verify(entityStore, never()).put(any(JobEntity.class), anyBoolean());
    // Nothing was created for the job, not even the directory its staging directory would live in.
    Assertions.assertFalse(jobManager.jobStagingDir(0L).getParentFile().exists());
  }

  @Test
  public void testRunJobRemovesStagingDirWhenTemplateResolutionFails() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    // Both environment keys resolve to the same key, which fails the resolution after the
    // staging directory is created.
    ShellJobTemplate shellJobTemplate =
        ShellJobTemplate.builder()
            .withName("shell_job_with_duplicate_keys")
            .withExecutable("/bin/echo")
            .withEnvironments(ImmutableMap.of("{{a}}", "1", "{{b}}", "2"))
            .build();
    JobTemplateEntity jobTemplateEntity = toJobTemplateEntity(shellJobTemplate);
    when(jobManager.getJobTemplate(metalake, jobTemplateEntity.name()))
        .thenReturn(jobTemplateEntity);

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            jobManager.runJob(
                metalake, jobTemplateEntity.name(), ImmutableMap.of("a", "SAME", "b", "SAME")));

    verify(jobExecutor, never()).submitJob(any(), any());
    // The staging directory was created, and removed again when the template failed to resolve.
    File jobRunsDir = jobManager.jobStagingDir(0L).getParentFile();
    Assertions.assertTrue(jobRunsDir.isDirectory(), "The job staging directory was never created");
    Assertions.assertArrayEquals(new String[0], jobRunsDir.list());
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testRunJobRemovesStagingDirWhenResourceFetchFails() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    ShellJobTemplate shellJobTemplate =
        ShellJobTemplate.builder()
            .withName("shell_job_with_missing_executable")
            .withExecutable("/non_existent_dir_" + UUID.randomUUID() + "/run.sh")
            .build();
    JobTemplateEntity jobTemplateEntity = toJobTemplateEntity(shellJobTemplate);
    when(jobManager.getJobTemplate(metalake, jobTemplateEntity.name()))
        .thenReturn(jobTemplateEntity);
    // The default implementation localizes the job template into the staging directory, which
    // fails for the missing executable, before the job reaches submitJob(JobTemplate).
    when(jobExecutor.submitJob(any(), any())).thenCallRealMethod();

    Assertions.assertThrows(
        RuntimeException.class,
        () -> jobManager.runJob(metalake, jobTemplateEntity.name(), Collections.emptyMap()));

    verify(jobExecutor, never()).submitJob(any(JobTemplate.class));
    // The staging directory was created, and removed again when the job failed to be submitted.
    File jobRunsDir = jobManager.jobStagingDir(0L).getParentFile();
    Assertions.assertTrue(jobRunsDir.isDirectory(), "The job staging directory was never created");
    Assertions.assertArrayEquals(new String[0], jobRunsDir.list());
  }

  @Test
  public void testRegisterAndAlterJobTemplateRejectConflictingDefaults() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobTemplateEntity conflicting =
        newShellJobTemplateEntity(
            "shell_job_conflicting", Lists.newArrayList("{{mode:-all}}", "{{mode:-stats}}"));
    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> jobManager.registerJobTemplate(metalake, conflicting));
    Assertions.assertTrue(e.getMessage().contains("mode"), e.getMessage());
    verify(entityStore, never()).put(any(JobTemplateEntity.class), anyBoolean());

    JobTemplateEntity valid = newShellJobTemplateEntity("shell_job", "A shell job template");
    JobTemplateChange invalidUpdate =
        JobTemplateChange.updateTemplate(
            JobTemplateChange.ShellTemplateUpdate.builder()
                .withNewArguments(ImmutableList.of("--options", "{{options:-{}}"))
                .build());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> jobManager.updateJobTemplateEntity(valid.nameIdentifier(), valid, invalidUpdate));
  }

  @Test
  public void testRunJobSucceedsWhenStagingDirectoryAlreadyExists() throws Exception {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobTemplateEntity shellJobTemplate =
        newShellJobTemplateEntity("shell_job", "A shell job template");
    when(jobExecutor.submitJob(any(), any())).thenReturn("job_execution_id_for_test");
    doNothing().when(entityStore).put(any(JobEntity.class), anyBoolean());

    // Use a fixed job ID so that both runs resolve to the same staging directory.
    IdGenerator fixedIdGenerator = Mockito.mock(IdGenerator.class);
    when(fixedIdGenerator.nextId()).thenReturn(12345L);
    JobManager fixedIdJobManager =
        Mockito.spy(new JobManager(config, entityStore, fixedIdGenerator, jobExecutor));
    try {
      // Stop the background schedulers to prevent interference with the test, like setUp does.
      fixedIdJobManager.cleanUpExecutor.shutdownNow();
      fixedIdJobManager.statusPullExecutor.shutdownNow();
      when(fixedIdJobManager.getJobTemplate(metalake, shellJobTemplate.name()))
          .thenReturn(shellJobTemplate);

      JobEntity first = fixedIdJobManager.runJob(metalake, "shell_job", Collections.emptyMap());
      Assertions.assertEquals(12345L, first.id());

      // The staging directory for job 12345 exists now; running the job again must not fail on
      // directory creation.
      JobEntity second = fixedIdJobManager.runJob(metalake, "shell_job", Collections.emptyMap());
      Assertions.assertEquals(12345L, second.id());
    } finally {
      fixedIdJobManager.close();
    }
  }

  /** A metadata conflict must not replay the external cancellation operation. */
  @Test
  public void testCancelJobDoesNotReplayExecutorOnOccConflict() throws IOException {
    JobEntity job = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    when(jobManager.getJob(metalake, job.name(), false)).thenReturn(job);
    doNothing().when(jobExecutor).cancelJob(job.jobExecutionId());
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenThrow(new OptimisticLockException("job changed"));
    Assertions.assertThrows(
        OptimisticLockException.class, () -> jobManager.cancelJob(metalake, job.name()));
    verify(jobExecutor, times(1)).cancelJob(job.jobExecutionId());
  }

  @Test
  public void testCancelJob() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobEntity job = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    when(jobManager.getJob(metalake, job.name(), false)).thenReturn(job);
    doNothing().when(jobExecutor).cancelJob(job.jobExecutionId());
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.CANCELLING));
    stubEntityStoreUpdateToApply(job);

    // Cancel an existing job
    JobEntity cancelledJob = jobManager.cancelJob(metalake, job.name());
    Assertions.assertEquals(job.jobExecutionId(), cancelledJob.jobExecutionId());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, cancelledJob.status());

    // Test cancel a nonexistent job
    when(jobManager.getJob(metalake, "non_existent", false))
        .thenThrow(new NoSuchJobException("Job does not exist"));

    Exception e =
        Assertions.assertThrows(
            NoSuchJobException.class, () -> jobManager.cancelJob(metalake, "non_existent"));
    Assertions.assertEquals("Job does not exist", e.getMessage());

    // Test cancelling a finished job
    Lists.newArrayList(
            JobHandle.Status.CANCELLED, JobHandle.Status.FAILED, JobHandle.Status.SUCCEEDED)
        .forEach(
            status -> {
              JobEntity finishedJob = newJobEntity("shell_job", status);
              when(jobManager.getJob(metalake, finishedJob.name(), false)).thenReturn(finishedJob);

              JobEntity cancelledFinishedJob = jobManager.cancelJob(metalake, finishedJob.name());
              Assertions.assertEquals(
                  finishedJob.jobExecutionId(), cancelledFinishedJob.jobExecutionId());
              Assertions.assertEquals(status, cancelledFinishedJob.status());
            });

    // Test job executor failed to cancel the job
    doThrow(new RuntimeException("Job executor error"))
        .when(jobExecutor)
        .cancelJob(job.jobExecutionId());
    Assertions.assertThrows(
        RuntimeException.class, () -> jobManager.cancelJob(metalake, job.name()));

    // Test when entity store failed to update the job status
    doThrow(new IOException("Entity store error"))
        .when(entityStore)
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());

    Assertions.assertThrows(
        RuntimeException.class, () -> jobManager.cancelJob(metalake, job.name()));
  }

  @Test
  public void testCancelJobThrowsNoSuchJobExceptionWhenJobDeletedConcurrently() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobEntity job = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    when(jobManager.getJob(metalake, job.name(), false)).thenReturn(job);
    doNothing().when(jobExecutor).cancelJob(job.jobExecutionId());

    // Simulate the job having been deleted concurrently (e.g. by legacy-timeline cleanup) in the
    // gap between the getJob() snapshot above and the entityStore.update() call.
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenThrow(new NoSuchEntityException("Job does not exist"));

    Assertions.assertThrows(
        NoSuchJobException.class, () -> jobManager.cancelJob(metalake, job.name()));
  }

  @Test
  public void testCancelJobDoesNotRegressConcurrentlyFinishedJob() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    // getJob() observes the job as QUEUED (active), so the external cancel call fires. But by
    // the time entityStore.update() re-fetches the entity, a concurrent status poll has already
    // persisted a terminal status - that must not be regressed back to CANCELLING.
    JobEntity queuedSnapshot = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    when(jobManager.getJob(metalake, queuedSnapshot.name(), false)).thenReturn(queuedSnapshot);
    doNothing().when(jobExecutor).cancelJob(queuedSnapshot.jobExecutionId());

    JobEntity latestSucceeded =
        JobEntity.builder()
            .withId(queuedSnapshot.id())
            .withJobExecutionId(queuedSnapshot.jobExecutionId())
            .withNamespace(queuedSnapshot.namespace())
            .withJobTemplateName(queuedSnapshot.jobTemplateName())
            .withStatus(JobHandle.Status.SUCCEEDED)
            .withAuditInfo(queuedSnapshot.auditInfo())
            .withStartedAt(12345L)
            .withFinishedAt(67890L)
            .build();
    stubEntityStoreUpdateToApply(latestSucceeded);

    JobEntity result = jobManager.cancelJob(metalake, queuedSnapshot.name());
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, result.status());
    Assertions.assertEquals(12345L, result.startedAt());
    Assertions.assertEquals(67890L, result.finishedAt());
    verify(jobExecutor, never()).getJobExecutionInfo(any());
  }

  @Test
  public void testCancelJobDoesNotRegressAlreadyCancellingJob() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    // A concurrent cancelJob() call already moved the job to CANCELLING between the getJob()
    // snapshot and this update; re-applying CANCELLING here must not stamp a fresh
    // lastModifiedTime over the entity the other writer already wrote.
    JobEntity queuedSnapshot = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    when(jobManager.getJob(metalake, queuedSnapshot.name(), false)).thenReturn(queuedSnapshot);
    doNothing().when(jobExecutor).cancelJob(queuedSnapshot.jobExecutionId());
    when(jobExecutor.getJobExecutionInfo(queuedSnapshot.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.CANCELLING));

    JobEntity latestCancelling =
        JobEntity.builder()
            .withId(queuedSnapshot.id())
            .withJobExecutionId(queuedSnapshot.jobExecutionId())
            .withNamespace(queuedSnapshot.namespace())
            .withJobTemplateName(queuedSnapshot.jobTemplateName())
            .withStatus(JobHandle.Status.CANCELLING)
            .withAuditInfo(queuedSnapshot.auditInfo())
            .withStartedAt(12345L)
            .withFinishedAt(0L)
            .build();
    stubEntityStoreUpdateToApply(latestCancelling);

    JobEntity result = jobManager.cancelJob(metalake, queuedSnapshot.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, result.status());
    Assertions.assertEquals(12345L, result.startedAt());
    Assertions.assertEquals(0L, result.finishedAt());
  }

  @Test
  public void testCancelJobPreservesRuntimeJobTemplate() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    String runtimeJobTemplateJson =
        "{\"jobType\":\"shell\",\"name\":\"shell_job\",\"executable\":\"/bin/echo\"}";
    JobEntity job =
        JobEntity.builder()
            .withId(new Random().nextLong())
            .withJobExecutionId(new Random().nextLong() + "")
            .withNamespace(NamespaceUtil.ofJob(metalake))
            .withJobTemplateName("shell_job")
            .withStatus(JobHandle.Status.QUEUED)
            .withStartedAt(0L)
            .withFinishedAt(0L)
            .withRuntimeJobTemplate(runtimeJobTemplateJson)
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .build();
    when(jobManager.getJob(metalake, job.name(), false)).thenReturn(job);
    doNothing().when(jobExecutor).cancelJob(job.jobExecutionId());
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.CANCELLING));
    stubEntityStoreUpdateToApply(job);

    // The runtime job template is fixed at job creation, so cancelling must carry it forward
    // unchanged rather than dropping it while rebuilding the entity for the CANCELLING status.
    JobEntity cancelledJob = jobManager.cancelJob(metalake, job.name());
    Assertions.assertEquals(runtimeJobTemplateJson, cancelledJob.runtimeJobTemplate());
  }

  @Test
  public void testPullJobStatus() throws IOException {
    JobEntity job = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    BaseMetalake mockMetalake =
        BaseMetalake.builder()
            .withName(metalake)
            .withId(idGenerator.nextId())
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    when(entityStore.list(Namespace.empty(), BaseMetalake.class, Entity.EntityType.METALAKE))
        .thenReturn(ImmutableList.of(mockMetalake));

    // Mock MetalakeManager.listInUseMetalakes to return the test metalake
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));

    when(jobManager.listJobs(metalake, Optional.empty())).thenReturn(ImmutableList.of(job));

    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.QUEUED));
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());
    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());

    stubEntityStoreUpdateToApply(job);
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    // Once a job transitions to a terminal status, finishedAt must be set.
    JobEntity updatedJob = captureUpdatedJobEntity(job);
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, updatedJob.status());
    Assertions.assertNotNull(updatedJob.finishedAt());
    Assertions.assertTrue(updatedJob.finishedAt() > 0);
  }

  @Test
  public void testPullJobStatusPreservesRuntimeJobTemplate() throws IOException {
    String runtimeJobTemplateJson =
        "{\"jobType\":\"shell\",\"name\":\"shell_job\",\"executable\":\"/bin/echo\"}";
    JobEntity job =
        JobEntity.builder()
            .withId(new Random().nextLong())
            .withJobExecutionId(new Random().nextLong() + "")
            .withNamespace(NamespaceUtil.ofJob(metalake))
            .withJobTemplateName("shell_job")
            .withStatus(JobHandle.Status.QUEUED)
            .withStartedAt(0L)
            .withFinishedAt(0L)
            .withRuntimeJobTemplate(runtimeJobTemplateJson)
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .build();
    BaseMetalake mockMetalake =
        BaseMetalake.builder()
            .withName(metalake)
            .withId(idGenerator.nextId())
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    when(entityStore.list(Namespace.empty(), BaseMetalake.class, Entity.EntityType.METALAKE))
        .thenReturn(ImmutableList.of(mockMetalake));
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));
    when(jobManager.listJobs(metalake, Optional.empty())).thenReturn(ImmutableList.of(job));
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    stubEntityStoreUpdateToApply(job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    // The runtime job template is fixed at job creation, so a status-poll update must carry it
    // forward unchanged rather than dropping it while rebuilding the entity for the new status.
    JobEntity updatedJob = captureUpdatedJobEntity(job);
    Assertions.assertEquals(runtimeJobTemplateJson, updatedJob.runtimeJobTemplate());
  }

  @Test
  public void testPullJobStatusStartedAt() throws IOException {
    JobEntity job =
        JobEntity.builder()
            .withId(1L)
            .withJobExecutionId("job-execution-1")
            .withNamespace(NamespaceUtil.ofJob(metalake))
            .withJobTemplateName("shell_job")
            .withStatus(JobHandle.Status.QUEUED)
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .withStartedAt(0L)
            .withFinishedAt(0L)
            .build();

    BaseMetalake mockMetalake =
        BaseMetalake.builder()
            .withName(metalake)
            .withId(idGenerator.nextId())
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    when(entityStore.list(Namespace.empty(), BaseMetalake.class, Entity.EntityType.METALAKE))
        .thenReturn(ImmutableList.of(mockMetalake));
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));

    when(jobManager.listJobs(metalake, Optional.empty())).thenReturn(ImmutableList.of(job));

    // QUEUED -> STARTED: startedAt must be set, finishedAt must remain unset.
    stubEntityStoreUpdateToApply(job);
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.STARTED));
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity startedJob = captureUpdatedJobEntity(job);
    Assertions.assertEquals(JobHandle.Status.STARTED, startedJob.status());
    Assertions.assertNotNull(startedJob.startedAt());
    Assertions.assertTrue(startedJob.startedAt() > 0);
    Assertions.assertEquals(0L, startedJob.finishedAt());

    // STARTED -> SUCCEEDED: finishedAt must be set, and the previously-recorded startedAt must
    // be carried forward unchanged, not overwritten.
    Mockito.clearInvocations(entityStore);
    stubEntityStoreUpdateToApply(startedJob);
    when(jobManager.listJobs(metalake, Optional.empty())).thenReturn(ImmutableList.of(startedJob));
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity finishedJob = captureUpdatedJobEntity(startedJob);
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, finishedJob.status());
    Assertions.assertEquals(startedJob.startedAt(), finishedJob.startedAt());
    Assertions.assertNotNull(finishedJob.finishedAt());
    Assertions.assertTrue(finishedJob.finishedAt() > 0);
  }

  @Test
  public void testPullJobStatusStartedAtNotBackfilledOnDirectTerminalTransition()
      throws IOException {
    // A job that transitions QUEUED -> SUCCEEDED directly (skipping any poll that observes it
    // as STARTED) does not prove exactly when it started - e.g. LocalJobExecutor can also reach
    // FAILED directly from QUEUED without ever recording STARTED. Backfilling startedAt from the
    // queued time would understate queue latency and overstate execution duration, so startedAt
    // stays unset (0) unless a STARTED transition was actually observed.
    Instant queuedAt = Instant.now();
    JobEntity queuedJob =
        JobEntity.builder()
            .withId(1L)
            .withJobExecutionId("job-execution-1")
            .withNamespace(NamespaceUtil.ofJob(metalake))
            .withJobTemplateName("shell_job")
            .withStatus(JobHandle.Status.QUEUED)
            .withAuditInfo(AuditInfo.builder().withCreator("test").withCreateTime(queuedAt).build())
            .withStartedAt(0L)
            .withFinishedAt(0L)
            .build();

    BaseMetalake mockMetalake =
        BaseMetalake.builder()
            .withName(metalake)
            .withId(idGenerator.nextId())
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    when(entityStore.list(Namespace.empty(), BaseMetalake.class, Entity.EntityType.METALAKE))
        .thenReturn(ImmutableList.of(mockMetalake));
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));

    when(jobManager.listJobs(metalake, Optional.empty())).thenReturn(ImmutableList.of(queuedJob));
    stubEntityStoreUpdateToApply(queuedJob);
    when(jobExecutor.getJobExecutionInfo(queuedJob.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity succeededJob = captureUpdatedJobEntity(queuedJob);
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, succeededJob.status());
    Assertions.assertEquals(0L, succeededJob.startedAt());
    Assertions.assertNotNull(succeededJob.finishedAt());
    Assertions.assertTrue(succeededJob.finishedAt() > 0);
  }

  @Test
  public void testPullJobStatusStartedAtNotBackfilledOnDirectCancellation() throws IOException {
    // CANCELLED does not prove the job ever started (it may have been cancelled while still
    // QUEUED), so startedAt must NOT fall back to the queued time here - it stays unset.
    JobEntity cancellingJob =
        JobEntity.builder()
            .withId(1L)
            .withJobExecutionId("job-execution-1")
            .withNamespace(NamespaceUtil.ofJob(metalake))
            .withJobTemplateName("shell_job")
            .withStatus(JobHandle.Status.CANCELLING)
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .withStartedAt(0L)
            .withFinishedAt(0L)
            .build();

    BaseMetalake mockMetalake =
        BaseMetalake.builder()
            .withName(metalake)
            .withId(idGenerator.nextId())
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    when(entityStore.list(Namespace.empty(), BaseMetalake.class, Entity.EntityType.METALAKE))
        .thenReturn(ImmutableList.of(mockMetalake));
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));

    when(jobManager.listJobs(metalake, Optional.empty()))
        .thenReturn(ImmutableList.of(cancellingJob));
    stubEntityStoreUpdateToApply(cancellingJob);
    when(jobExecutor.getJobExecutionInfo(cancellingJob.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.CANCELLED));
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity cancelledJob = captureUpdatedJobEntity(cancellingJob);
    Assertions.assertEquals(JobHandle.Status.CANCELLED, cancelledJob.status());
    Assertions.assertEquals(0L, cancelledJob.startedAt());
    Assertions.assertNotNull(cancelledJob.finishedAt());
    Assertions.assertTrue(cancelledJob.finishedAt() > 0);
  }

  @Test
  public void testPullJobStatusSkipsJobDeletedConcurrently() throws IOException {
    assertStatusPollingContinues(new NoSuchEntityException("Job does not exist"));
  }

  /** Verifies OCC conflicts do not cancel future status polls. */
  @Test
  public void testPullJobStatusContinuesAfterOccConflict() throws IOException {
    assertStatusPollingContinues(new OptimisticLockException("Job changed concurrently"));
  }

  @Test
  public void testPullJobStatusDoesNotRegressConcurrentlyFinishedJob() throws IOException {
    // listJobs() observes the job as QUEUED, but by the time entityStore.update() re-fetches it,
    // a concurrent writer (e.g. another poll run) has already finished the job with a different
    // terminal status. The stale QUEUED snapshot - and the executor status derived from it - must
    // not be allowed to regress that terminal state or clobber its recorded startedAt/finishedAt.
    JobEntity queuedSnapshot = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    JobEntity latestSucceeded =
        JobEntity.builder()
            .withId(queuedSnapshot.id())
            .withJobExecutionId(queuedSnapshot.jobExecutionId())
            .withNamespace(queuedSnapshot.namespace())
            .withJobTemplateName(queuedSnapshot.jobTemplateName())
            .withStatus(JobHandle.Status.SUCCEEDED)
            .withAuditInfo(queuedSnapshot.auditInfo())
            .withStartedAt(12345L)
            .withFinishedAt(67890L)
            .build();

    BaseMetalake mockMetalake =
        BaseMetalake.builder()
            .withName(metalake)
            .withId(idGenerator.nextId())
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    when(entityStore.list(Namespace.empty(), BaseMetalake.class, Entity.EntityType.METALAKE))
        .thenReturn(ImmutableList.of(mockMetalake));
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));

    when(jobManager.listJobs(metalake, Optional.empty()))
        .thenReturn(ImmutableList.of(queuedSnapshot));
    stubEntityStoreUpdateToApply(latestSucceeded);
    // The stale QUEUED snapshot leads the poll to observe (and try to apply) FAILED - a
    // different terminal status than the one the job has actually already settled into.
    when(jobExecutor.getJobExecutionInfo(queuedSnapshot.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.FAILED));
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity result = captureUpdatedJobEntity(latestSucceeded);
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, result.status());
    Assertions.assertEquals(12345L, result.startedAt());
    Assertions.assertEquals(67890L, result.finishedAt());
  }

  @Test
  public void testPullJobStatusDoesNotRegressConcurrentlyCancellingJob() throws IOException {
    // listJobs() observes the job as QUEUED, but a concurrent cancelJob() moves it to CANCELLING
    // before entityStore.update() re-fetches it. The executor reports STARTED for this poll
    // (a legitimate observation for the same jobExecutionId) - that must not move the job back
    // out of CANCELLING, nor overwrite the startedAt it already carries.
    JobEntity queuedSnapshot = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    JobEntity latestCancelling =
        JobEntity.builder()
            .withId(queuedSnapshot.id())
            .withJobExecutionId(queuedSnapshot.jobExecutionId())
            .withNamespace(queuedSnapshot.namespace())
            .withJobTemplateName(queuedSnapshot.jobTemplateName())
            .withStatus(JobHandle.Status.CANCELLING)
            .withAuditInfo(queuedSnapshot.auditInfo())
            .withStartedAt(12345L)
            .withFinishedAt(0L)
            .build();

    BaseMetalake mockMetalake =
        BaseMetalake.builder()
            .withName(metalake)
            .withId(idGenerator.nextId())
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    when(entityStore.list(Namespace.empty(), BaseMetalake.class, Entity.EntityType.METALAKE))
        .thenReturn(ImmutableList.of(mockMetalake));
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));

    when(jobManager.listJobs(metalake, Optional.empty()))
        .thenReturn(ImmutableList.of(queuedSnapshot));
    stubEntityStoreUpdateToApply(latestCancelling);
    when(jobExecutor.getJobExecutionInfo(queuedSnapshot.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.STARTED));
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity result = captureUpdatedJobEntity(latestCancelling);
    Assertions.assertEquals(JobHandle.Status.CANCELLING, result.status());
    Assertions.assertEquals(12345L, result.startedAt());
    Assertions.assertEquals(0L, result.finishedAt());
  }

  @Test
  public void testPullJobStatusSkipsJobOwnedByAnotherExecutor() throws IOException {
    // The jobs are run by the job executor on another server, so this server must neither query
    // their status (the local executor can't find them) nor touch the job entities, no matter how
    // long they have not been updated.
    Instant longAgo = Instant.now().minus(30, ChronoUnit.DAYS);
    JobEntity freshJob =
        newJobEntity("local-job-other-1", JobHandle.Status.QUEUED, Instant.now(), null);
    JobEntity staleJob =
        newJobEntity("local-job-other-2", JobHandle.Status.STARTED, longAgo, longAgo);
    mockListActiveJobs(freshJob, staleJob);
    when(jobExecutor.ownsJob(any())).thenReturn(false);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(jobExecutor, never()).getJobExecutionInfo(any());
    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
  }

  @Test
  public void testPullJobStatusSettlesUnansweredCancellationOfJobOwnedByAnotherExecutor()
      throws IOException {
    // The job was cancelled an hour ago, far longer than a live owner takes to answer, so its
    // owner has likely exited, e.g. the server running it restarted.
    Instant queuedAt = Instant.now().minus(2, ChronoUnit.HOURS);
    Instant cancelledAt = Instant.now().minus(1, ChronoUnit.HOURS);
    JobEntity job =
        newJobEntity("local-job-gone-1", JobHandle.Status.CANCELLING, queuedAt, cancelledAt);
    mockListActiveJobs(job);
    when(jobExecutor.ownsJob(any())).thenReturn(false);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    stubEntityStoreUpdateToApply(job, job);

    long beforePull = System.currentTimeMillis();
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity settled = captureUpdatedJobEntity(job, job);
    Assertions.assertEquals(JobHandle.Status.CANCELLED, settled.status());
    Assertions.assertTrue(settled.finishedAt() >= beforePull);
    Assertions.assertEquals(job.auditInfo().createTime(), settled.auditInfo().createTime());
    // The job is not run by this server, so its executor is never asked about it.
    verify(jobExecutor, never()).getJobExecutionInfo(any());
    verify(jobExecutor, never()).cancelJob(any());
  }

  @Test
  public void testPullJobStatusSettlesCancellationOnlyAfterTimeout() throws IOException {
    // The timeout is three pull intervals. A job cancelled just within it is left to its owner, one
    // cancelled just beyond it is settled.
    long timeoutInMs = 3 * config.get(Configs.JOB_STATUS_PULL_INTERVAL_IN_MS);
    Instant longAgo = Instant.now().minus(30, ChronoUnit.DAYS);
    JobEntity withinTimeout =
        newJobEntity(
            "local-job-other-1",
            JobHandle.Status.CANCELLING,
            longAgo,
            Instant.now().minusMillis(timeoutInMs).plusSeconds(10));
    JobEntity beyondTimeout =
        newJobEntity(
            "local-job-other-2",
            JobHandle.Status.CANCELLING,
            longAgo,
            Instant.now().minusMillis(timeoutInMs).minusSeconds(10));
    mockListActiveJobs(withinTimeout, beyondTimeout);
    when(jobExecutor.ownsJob(any())).thenReturn(false);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    stubEntityStoreUpdateToApply(beyondTimeout, beyondTimeout);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(entityStore, never())
        .update(
            eq(NameIdentifierUtil.ofJob(metalake, withinTimeout.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any());
    Assertions.assertEquals(
        JobHandle.Status.CANCELLED, captureUpdatedJobEntity(beyondTimeout, beyondTimeout).status());
  }

  @Test
  public void testPullJobStatusContinuesAfterFailingToSettleCancellation() throws IOException {
    // Failing to settle one job must not stop settling the others.
    Instant longAgo = Instant.now().minus(1, ChronoUnit.HOURS);
    JobEntity failingJob =
        newJobEntity("local-job-gone-1", JobHandle.Status.CANCELLING, longAgo, longAgo);
    JobEntity otherJob =
        newJobEntity("local-job-gone-2", JobHandle.Status.CANCELLING, longAgo, longAgo);
    mockListActiveJobs(failingJob, otherJob);
    when(jobExecutor.ownsJob(any())).thenReturn(false);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    when(entityStore.update(
            eq(NameIdentifierUtil.ofJob(metalake, failingJob.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any()))
        .thenThrow(new IOException("store error"));
    stubEntityStoreUpdateToApply(otherJob, otherJob);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    Assertions.assertEquals(
        JobHandle.Status.CANCELLED, captureUpdatedJobEntity(otherJob, otherJob).status());
  }

  @Test
  public void testPullJobStatusContinuesAfterFailingToCheckNodeLocalJobState() throws IOException {
    // The job executor fails to tell whether its job state is node local for the first job, which
    // must not stop settling the next one.
    Instant longAgo = Instant.now().minus(1, ChronoUnit.HOURS);
    JobEntity failingJob =
        newJobEntity("local-job-gone-1", JobHandle.Status.CANCELLING, longAgo, longAgo);
    JobEntity otherJob =
        newJobEntity("local-job-gone-2", JobHandle.Status.CANCELLING, longAgo, longAgo);
    mockListActiveJobs(failingJob, otherJob);
    when(jobExecutor.ownsJob(any())).thenReturn(false);
    when(jobExecutor.isJobStateNodeLocal())
        .thenThrow(new AbstractMethodError("isJobStateNodeLocal"))
        .thenReturn(true);
    stubEntityStoreUpdateToApply(otherJob, otherJob);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(entityStore, never())
        .update(
            eq(NameIdentifierUtil.ofJob(metalake, failingJob.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any());
    Assertions.assertEquals(
        JobHandle.Status.CANCELLED, captureUpdatedJobEntity(otherJob, otherJob).status());
  }

  @Test
  public void testPullJobStatusWaitsForOwnerToAnswerCancellation() throws IOException {
    // The job was cancelled just now, so its owner may still answer it. A job owned by another
    // server that is not cancelling is skipped however long it has not been updated.
    Instant longAgo = Instant.now().minus(30, ChronoUnit.DAYS);
    JobEntity recentlyCancelled =
        newJobEntity("local-job-other-1", JobHandle.Status.CANCELLING, longAgo, Instant.now());
    JobEntity notCancelled =
        newJobEntity("local-job-other-2", JobHandle.Status.STARTED, longAgo, longAgo);
    mockListActiveJobs(recentlyCancelled, notCancelled);
    when(jobExecutor.ownsJob(any())).thenReturn(false);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
  }

  @Test
  public void testPullJobStatusDoesNotSettleCancellationOfNonNodeLocalExecutor()
      throws IOException {
    // Any server can track the jobs of an external job executor, so a cancelling job is left to
    // the job executor however long it takes.
    Instant longAgo = Instant.now().minus(30, ChronoUnit.DAYS);
    JobEntity job = newJobEntity("external-job-1", JobHandle.Status.CANCELLING, longAgo, longAgo);
    mockListActiveJobs(job);
    when(jobExecutor.ownsJob(any())).thenReturn(false);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
  }

  @Test
  public void testPullJobStatusDoesNotSettleCancellationAnsweredConcurrently() throws IOException {
    // listJobs() observes an unanswered cancellation, but the owner records the job as CANCELLED
    // before entityStore.update() re-fetches it, so the recorded job is kept as it is.
    Instant longAgo = Instant.now().minus(1, ChronoUnit.HOURS);
    JobEntity staleSnapshot =
        newJobEntity("local-job-other-1", JobHandle.Status.CANCELLING, longAgo, longAgo);
    JobEntity answered =
        newJobEntity(
            staleSnapshot.id(),
            staleSnapshot.jobExecutionId(),
            JobHandle.Status.CANCELLED,
            longAgo,
            Instant.now());
    mockListActiveJobs(staleSnapshot);
    when(jobExecutor.ownsJob(any())).thenReturn(false);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    stubEntityStoreUpdateToApply(answered);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    Assertions.assertSame(answered, captureUpdatedJobEntity(answered));
  }

  @Test
  public void testPullJobStatusSkipsCancellationSettledConcurrentlyByAnotherServer()
      throws IOException {
    // Another server settles the first job between this server's read and write, so the write
    // conflicts. The other jobs are still settled, and the next poll sees the first job as finished
    // and leaves it as it is.
    Instant longAgo = Instant.now().minus(1, ChronoUnit.HOURS);
    JobEntity conflictedJob =
        newJobEntity("local-job-gone-1", JobHandle.Status.CANCELLING, longAgo, longAgo);
    JobEntity otherJob =
        newJobEntity("local-job-gone-2", JobHandle.Status.CANCELLING, longAgo, longAgo);
    mockListActiveJobs(conflictedJob, otherJob);
    when(jobExecutor.ownsJob(any())).thenReturn(false);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    when(entityStore.update(
            eq(NameIdentifierUtil.ofJob(metalake, conflictedJob.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any()))
        .thenThrow(new OptimisticLockException("job changed"));
    stubEntityStoreUpdateToApply(otherJob, otherJob);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    Assertions.assertEquals(
        JobHandle.Status.CANCELLED, captureUpdatedJobEntity(otherJob, otherJob).status());

    JobEntity settledByOther =
        newJobEntity(
            conflictedJob.id(),
            conflictedJob.jobExecutionId(),
            JobHandle.Status.CANCELLED,
            longAgo,
            Instant.now());
    mockListActiveJobs(settledByOther);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(entityStore, times(1))
        .update(
            eq(NameIdentifierUtil.ofJob(metalake, conflictedJob.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any());
  }

  @Test
  public void testPullJobStatusSettlesUnansweredCancellationWithoutLastModifiedTime()
      throws IOException {
    // The job has no last modified time, so how long it has been cancelling is taken from when it
    // was created.
    JobEntity job =
        newJobEntity(
            "local-job-gone-1",
            JobHandle.Status.CANCELLING,
            Instant.now().minus(1, ChronoUnit.HOURS),
            null);
    mockListActiveJobs(job);
    when(jobExecutor.ownsJob(any())).thenReturn(false);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    stubEntityStoreUpdateToApply(job, job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    Assertions.assertEquals(JobHandle.Status.CANCELLED, captureUpdatedJobEntity(job, job).status());
  }

  @Test
  public void testPullJobStatusCancelsOwnedJobMarkedCancellingByAnotherServer() throws IOException {
    // A STARTED job marked as CANCELLING by another server is cancelled by its owner, and stays
    // CANCELLING until the process exits, so there's nothing to update.
    JobEntity startedJob =
        newJobEntity("local-job-mine-1", JobHandle.Status.CANCELLING, Instant.now(), null);
    mockListActiveJobs(startedJob);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    when(jobExecutor.getJobExecutionInfo(startedJob.jobExecutionId()))
        .thenReturn(
            JobExecutionInfo.of(JobHandle.Status.STARTED),
            JobExecutionInfo.of(JobHandle.Status.CANCELLING));
    stubEntityStoreUpdateToApply(startedJob);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(jobExecutor, times(1)).cancelJob(startedJob.jobExecutionId());
    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());

    // A QUEUED job marked as CANCELLING by another server is cancelled right away.
    Mockito.clearInvocations(entityStore, jobExecutor);
    JobEntity queuedJob =
        newJobEntity("local-job-mine-2", JobHandle.Status.CANCELLING, Instant.now(), null);
    mockListActiveJobs(queuedJob);
    when(jobExecutor.getJobExecutionInfo(queuedJob.jobExecutionId()))
        .thenReturn(
            JobExecutionInfo.of(JobHandle.Status.QUEUED),
            JobExecutionInfo.of(JobHandle.Status.CANCELLED));
    stubEntityStoreUpdateToApply(queuedJob);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(jobExecutor, times(1)).cancelJob(queuedJob.jobExecutionId());
    JobEntity cancelled = captureUpdatedJobEntity(queuedJob);
    Assertions.assertEquals(JobHandle.Status.CANCELLED, cancelled.status());
    Assertions.assertTrue(cancelled.finishedAt() > 0);
  }

  @Test
  public void testPullJobStatusLogsFailuresOncePerPoll() throws IOException {
    List<JobEntity> jobs = new ArrayList<>();
    for (int i = 0; i < 7; i++) {
      jobs.add(newJobEntity("execution-" + i, JobHandle.Status.STARTED, Instant.now(), null));
    }
    mockListActiveJobs(jobs.toArray(new JobEntity[0]));
    // The backend of the job executor is unreachable, the job executor fails every job but one.
    RuntimeException unreachable = new RuntimeException("API server unreachable");
    when(jobExecutor.getJobExecutionInfo(any())).thenThrow(unreachable);
    doReturn(JobExecutionInfo.of(JobHandle.Status.STARTED))
        .when(jobExecutor)
        .getJobExecutionInfo(jobs.get(6).jobExecutionId());
    stubEntityStoreUpdateToApply(jobs.get(6));

    List<LogEvent> events = captureLogs(() -> jobManager.pullAndUpdateJobStatus());

    // Each job is logged at DEBUG, and the poll at WARN once, with the first failure.
    Assertions.assertEquals(
        6,
        events.stream()
            .filter(
                event ->
                    Level.DEBUG.equals(event.getLevel())
                        && event.getThrown() == unreachable
                        && event
                            .getMessage()
                            .getFormattedMessage()
                            .startsWith("Failed to pull or update the status of job "))
            .count());
    List<LogEvent> warnings =
        events.stream().filter(event -> event.getLevel().isMoreSpecificThan(Level.WARN)).toList();
    Assertions.assertEquals(1, warnings.size());
    LogEvent warning = warnings.get(0);
    Assertions.assertEquals(Level.WARN, warning.getLevel());
    Assertions.assertSame(unreachable, warning.getThrown());
    String message = warning.getMessage().getFormattedMessage();
    Assertions.assertTrue(
        message.contains("6 of 7 active jobs under metalake " + metalake), message);
    Assertions.assertTrue(
        message.contains(
            jobs.subList(0, 5).stream()
                .map(JobEntity::name)
                .collect(Collectors.toList())
                .toString()),
        message);
  }

  @Test
  public void testPullJobStatusKeepsCancellingWhenOwnerFailsToCancel() throws IOException {
    JobEntity job =
        newJobEntity("local-job-mine-1", JobHandle.Status.CANCELLING, Instant.now(), null);
    mockListActiveJobs(job);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.STARTED));
    doThrow(new RuntimeException("cancel failed")).when(jobExecutor).cancelJob(any());
    stubEntityStoreUpdateToApply(job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    // Nothing changes, and the next poll retries the cancellation.
    verify(jobExecutor, times(1)).cancelJob(job.jobExecutionId());
    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
  }

  @Test
  public void testPullJobStatusDoesNotRepeatAcknowledgedCancellation() throws IOException {
    // Once the runner acknowledges the intent, monitor its asynchronous cancellation instead
    // of issuing the same request on every pull.
    JobEntity job =
        newJobEntity("external-job-1", JobHandle.Status.CANCELLING, Instant.now(), null);
    mockListActiveJobs(job);
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.CANCELLING));
    stubEntityStoreUpdateToApply(job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(jobExecutor, never()).cancelJob(any());
    // The acknowledged CANCELLING status is unchanged, so nothing is written.
    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
  }

  @Test
  public void testPullJobStatusDoesNotCancelFinishedJobMarkedCancelling() throws IOException {
    // The job finished before its owner noticed the cancellation request.
    JobEntity job =
        newJobEntity("local-job-mine-1", JobHandle.Status.CANCELLING, Instant.now(), null);
    mockListActiveJobs(job);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    stubEntityStoreUpdateToApply(job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(jobExecutor, never()).cancelJob(any());
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, captureUpdatedJobEntity(job).status());
  }

  @Test
  public void testCancelJobOwnedByAnotherExecutor() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobEntity job =
        newJobEntity("local-job-other-1", JobHandle.Status.STARTED, Instant.now(), null);
    doReturn(job).when(jobManager).getJob(metalake, job.name(), false);
    when(jobExecutor.ownsJob(job.jobExecutionId())).thenReturn(false);
    stubEntityStoreUpdateToApply(job);

    // The job runs on another server, so only mark it as CANCELLING for its owner to cancel.
    JobEntity cancellingJob = jobManager.cancelJob(metalake, job.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, cancellingJob.status());
    verify(jobExecutor, never()).cancelJob(any());
  }

  @Test
  public void testCancelJobBeingSubmitted() throws IOException {
    JobEntity job =
        newJobEntity(
            JobManager.pendingSubmissionExecutionId(1L),
            JobHandle.Status.QUEUED,
            Instant.now(),
            null);
    when(jobManager.getJob(metalake, job.name(), false)).thenReturn(job);
    stubEntityStoreUpdateToApply(job);

    // The job has no execution yet, so it's only marked as CANCELLING, and the server submitting it
    // cancels the execution once it's submitted.
    JobEntity cancelling = jobManager.cancelJob(metalake, job.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, cancelling.status());
    Assertions.assertEquals(job.jobExecutionId(), cancelling.jobExecutionId());
    verify(jobExecutor, never()).ownsJob(any());
    verify(jobExecutor, never()).cancelJob(any());
  }

  @Test
  public void testCancelJobWhoseSubmissionIsRecordedConcurrently() throws IOException {
    JobEntity job =
        newJobEntity(
            JobManager.pendingSubmissionExecutionId(1L),
            JobHandle.Status.QUEUED,
            Instant.now(),
            null);
    when(jobManager.getJob(metalake, job.name(), false)).thenReturn(job);
    // The submission is recorded after the job is read, while it's still QUEUED, so the server
    // submitting it won't cancel it.
    JobEntity submitted = withExecutionId(job, "submitted_execution");
    when(jobExecutor.getJobExecutionInfo("submitted_execution"))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.CANCELLING));
    stubEntityStoreUpdateToApply(submitted);

    JobEntity cancelling = jobManager.cancelJob(metalake, job.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, cancelling.status());
    Assertions.assertEquals("submitted_execution", cancelling.jobExecutionId());
    verify(jobExecutor, times(1)).cancelJob("submitted_execution");

    // An execution that is already gone is settled as CANCELLED by the refresh after cancel.
    doThrow(new NoSuchJobException("gone")).when(jobExecutor).cancelJob("submitted_execution");
    doThrow(new NoSuchJobException("gone"))
        .when(jobExecutor)
        .getJobExecutionInfo("submitted_execution");
    Assertions.assertEquals(
        JobHandle.Status.CANCELLED, jobManager.cancelJob(metalake, job.name()).status());

    // Nobody would cancel the execution again, so a failure to cancel it is reported.
    RuntimeException cancelFailure = new RuntimeException("executor unavailable");
    doThrow(cancelFailure).when(jobExecutor).cancelJob("submitted_execution");
    RuntimeException failure =
        Assertions.assertThrows(
            RuntimeException.class, () -> jobManager.cancelJob(metalake, job.name()));
    Assertions.assertSame(cancelFailure, failure.getCause());
    Assertions.assertTrue(failure.getMessage().contains("submitted_execution"));
    Assertions.assertTrue(failure.getMessage().contains("The status pull will retry"));

    // A repeated request retries the durable cancellation without resetting its metadata.
    Mockito.clearInvocations(jobExecutor);
    when(jobManager.getJob(metalake, job.name(), false))
        .thenReturn(withStatus(submitted, JobHandle.Status.CANCELLING));
    Assertions.assertThrows(
        RuntimeException.class, () -> jobManager.cancelJob(metalake, job.name()));
    verify(jobExecutor, times(1)).cancelJob("submitted_execution");
  }

  @Test
  public void testGetJobOutputOfJobBeingSubmitted() {
    JobEntity job =
        newJobEntity(
            JobManager.pendingSubmissionExecutionId(1L),
            JobHandle.Status.QUEUED,
            Instant.now(),
            null);
    doReturn(job).when(jobManager).getJob(metalake, job.name(), false);
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);
    Assertions.assertDoesNotThrow(
        () -> {
          when(entityStore.get(
                  NameIdentifierUtil.ofJob(metalake, job.name()),
                  Entity.EntityType.JOB,
                  JobEntity.class))
              .thenReturn(job);
        });

    JobEntity withOutput = jobManager.getJob(metalake, job.name(), true, null, null);
    Assertions.assertSame(job, withOutput);
    verify(jobExecutor, never()).getJobStdout(any(), anyInt(), anyInt());
    verify(jobExecutor, never()).getJobStderr(any(), anyInt(), anyInt());
  }

  @Test
  public void testPullJobStatusLeavesRecentSubmissionToSubmitter() throws IOException {
    JobEntity job =
        newJobEntity(
            JobManager.pendingSubmissionExecutionId(1L),
            JobHandle.Status.QUEUED,
            Instant.now(),
            null);
    mockListActiveJobs(job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
    verify(jobExecutor, never()).ownsJob(any());
    verify(jobExecutor, never()).getJobExecutionInfo(any());
    verify(jobExecutor, never()).findSubmittedJob(any(), any());
  }

  @Test
  public void testPullJobStatusRecordsExecutionFoundForUnansweredSubmission() throws IOException {
    JobEntity job = pendingSubmissionBeyondTimeout(JobHandle.Status.QUEUED);
    mockListActiveJobs(job);
    ArgumentCaptor<JobContext> context = ArgumentCaptor.forClass(JobContext.class);
    ArgumentCaptor<JobTemplate> template = ArgumentCaptor.forClass(JobTemplate.class);
    when(jobExecutor.findSubmittedJob(context.capture(), template.capture()))
        .thenReturn(Optional.of("found_execution"));
    stubEntityStoreUpdateToApply(job, job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    // The job executor is the source of truth: the execution it has is recorded and tracked.
    JobEntity recorded = captureUpdatedJobEntity(job, job);
    Assertions.assertEquals("found_execution", recorded.jobExecutionId());
    Assertions.assertEquals(JobHandle.Status.QUEUED, recorded.status());
    // It's looked up with the same context and runtime job template as the submission.
    Assertions.assertEquals(job.id(), context.getValue().jobId());
    Assertions.assertEquals(metalake, context.getValue().metalake());
    Assertions.assertEquals(jobManager.jobStagingDir(job.id()), context.getValue().stagingDir());
    Assertions.assertEquals("shell_job", template.getValue().name());
    verify(jobExecutor, never()).cancelJob(any());
  }

  @Test
  public void testPullJobStatusCancelsExecutionFoundForCancelledSubmission() throws IOException {
    JobEntity job = pendingSubmissionBeyondTimeout(JobHandle.Status.CANCELLING);
    mockListActiveJobs(job);
    when(jobExecutor.findSubmittedJob(any(), any())).thenReturn(Optional.of("found_execution"));
    stubEntityStoreUpdateToApply(job, job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity recorded = captureUpdatedJobEntity(job, job);
    Assertions.assertEquals("found_execution", recorded.jobExecutionId());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, recorded.status());
    verify(jobExecutor, times(1)).cancelJob("found_execution");
  }

  @Test
  public void testPullJobStatusSettlesUnansweredSubmissionWithoutExecution() throws IOException {
    for (JobHandle.Status status : List.of(JobHandle.Status.QUEUED, JobHandle.Status.CANCELLING)) {
      Mockito.clearInvocations(entityStore, jobExecutor);
      JobEntity job = pendingSubmissionBeyondTimeout(status);
      mockListActiveJobs(job);
      when(jobExecutor.findSubmittedJob(any(), any())).thenReturn(Optional.empty());
      stubEntityStoreUpdateToApply(job, job);

      long beforePull = System.currentTimeMillis();
      Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

      JobEntity settled = captureUpdatedJobEntity(job, job);
      Assertions.assertEquals(
          status == JobHandle.Status.CANCELLING
              ? JobHandle.Status.CANCELLED
              : JobHandle.Status.FAILED,
          settled.status());
      Assertions.assertTrue(settled.finishedAt() >= beforePull);
      verify(jobExecutor, never()).getJobExecutionInfo(any());
      verify(jobExecutor, never()).cancelJob(any());
    }
  }

  @Test
  public void testPullJobStatusDoesNotSettleSubmissionRecordedConcurrently() throws IOException {
    JobEntity job = pendingSubmissionBeyondTimeout(JobHandle.Status.QUEUED);
    mockListActiveJobs(job);
    when(jobExecutor.findSubmittedJob(any(), any())).thenReturn(Optional.empty());
    // The submitting server recorded the submission after the job was listed.
    JobEntity submitted = withExecutionId(job, "submitted_execution");
    stubEntityStoreUpdateToApply(job, submitted);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    Assertions.assertSame(submitted, captureUpdatedJobEntity(job, submitted));
  }

  @Test
  public void testPullJobStatusRetriesSubmissionLookupFailure() throws IOException {
    JobEntity job = pendingSubmissionBeyondTimeout(JobHandle.Status.QUEUED);
    JobEntity other = newJobEntity("other_execution", JobHandle.Status.QUEUED, Instant.now(), null);
    mockListActiveJobs(job, other);
    when(jobExecutor.findSubmittedJob(any(), any()))
        .thenThrow(new RuntimeException("executor unreachable"));
    when(jobExecutor.getJobExecutionInfo("other_execution"))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.STARTED));
    stubEntityStoreUpdateToApply(other, other);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    // The job is left for the next pull, and the other jobs are still pulled.
    verify(entityStore, never())
        .update(
            eq(NameIdentifierUtil.ofJob(metalake, job.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any());
    Assertions.assertEquals(
        JobHandle.Status.STARTED, captureUpdatedJobEntity(other, other).status());
  }

  private JobEntity pendingSubmissionBeyondTimeout(JobHandle.Status status) {
    long timeoutInMs = 3 * config.get(Configs.JOB_STATUS_PULL_INTERVAL_IN_MS);
    long id = idGenerator.nextId();
    JobEntity job =
        newJobEntity(
            id,
            JobManager.pendingSubmissionExecutionId(id),
            status,
            Instant.now().minusMillis(timeoutInMs).minusSeconds(10),
            null);
    ShellJobTemplate runtimeTemplate =
        ShellJobTemplate.builder().withName("shell_job").withExecutable("/bin/echo").build();
    String runtimeJobTemplate;
    try {
      runtimeJobTemplate =
          JsonUtils.anyFieldMapper()
              .writeValueAsString(
                  DTOConverters.toDTO(runtimeTemplate, DTOConverters.toDTO(job.auditInfo())));
    } catch (JsonProcessingException e) {
      throw new RuntimeException(e);
    }
    return copyOf(job).withRuntimeJobTemplate(runtimeJobTemplate).build();
  }

  private static JobEntity withExecutionId(JobEntity job, String jobExecutionId) {
    return copyOf(job).withJobExecutionId(jobExecutionId).build();
  }

  @Test
  public void testCancelJobNotFoundInOwnedExecutor() throws IOException {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);

    JobEntity job = newJobEntity("local-job-mine-1", JobHandle.Status.STARTED, Instant.now(), null);
    doReturn(job).when(jobManager).getJob(metalake, job.name(), false);
    doThrow(new NoSuchJobException("lost")).when(jobExecutor).cancelJob(job.jobExecutionId());
    doThrow(new NoSuchJobException("lost"))
        .when(jobExecutor)
        .getJobExecutionInfo(job.jobExecutionId());
    stubEntityStoreUpdateToApply(job);

    // The refresh after cancel settles a job lost by the executor as CANCELLED right away.
    JobEntity cancelledJob = jobManager.cancelJob(metalake, job.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLED, cancelledJob.status());
    Assertions.assertTrue(cancelledJob.finishedAt() > 0);
  }

  @Test
  public void testPullJobStatusAcrossServersWithLocalJobExecutors() throws Exception {
    // Reproduces the multi-node deployment: two servers share the same metadata store, and each
    // has its own local job executor. The server that didn't run the job must not mark it FAILED.
    File stagingRoot = Files.createTempDirectory("gravitino-test-multi-node-job").toFile();
    File jobStagingDir = new File(stagingRoot, "job");
    Assertions.assertTrue(jobStagingDir.mkdirs());
    Map<String, String> executorConfigs =
        ImmutableMap.of(LocalJobExecutorConfigs.STAGING_DIR, stagingRoot.getAbsolutePath());
    LocalJobExecutor ownerExecutor = new LocalJobExecutor();
    LocalJobExecutor otherExecutor = new LocalJobExecutor();
    ownerExecutor.initialize(executorConfigs);
    otherExecutor.initialize(executorConfigs);
    JobManager ownerManager =
        Mockito.spy(new JobManager(config, entityStore, idGenerator, ownerExecutor));
    JobManager otherManager =
        Mockito.spy(new JobManager(config, entityStore, idGenerator, otherExecutor));

    try {
      JobTemplate jobTemplate =
          new JobTemplateResolver(newShellJobTemplateEntity("shell_job", "echo"))
              .resolve(Collections.emptyMap());
      String executionId =
          ownerExecutor.submitJob(new JobContext(1L, metalake, jobStagingDir), jobTemplate);
      Awaitility.await()
          .atMost(1, TimeUnit.MINUTES)
          .until(() -> ownerExecutor.getJobStatus(executionId) == JobHandle.Status.SUCCEEDED);

      JobEntity job =
          newJobEntity(
              idGenerator.nextId(), executionId, JobHandle.Status.QUEUED, Instant.now(), null);
      mockedMetalake
          .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
          .thenReturn(ImmutableList.of(metalake));
      doReturn(ImmutableList.of(job)).when(otherManager).listJobs(metalake, Optional.empty());
      doReturn(ImmutableList.of(job)).when(ownerManager).listJobs(metalake, Optional.empty());
      stubEntityStoreUpdateToApply(job);

      otherManager.pullAndUpdateJobStatus();
      verify(entityStore, never())
          .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());

      ownerManager.pullAndUpdateJobStatus();
      Assertions.assertEquals(JobHandle.Status.SUCCEEDED, captureUpdatedJobEntity(job).status());
    } finally {
      ownerManager.close();
      otherManager.close();
      FileUtils.deleteDirectory(stagingRoot);
    }
  }

  @Test
  public void testCleanUpStagingDirsExpiresStaleActiveJobs() throws IOException {
    // Active jobs that have not been updated for the whole retention time are left behind, e.g. by
    // a server that exited while running them. They are marked as finished, and kept for another
    // retention time before being cleaned up.
    Instant longAgo = Instant.now().minus(30, ChronoUnit.DAYS);
    JobEntity queuedJob = newJobEntity("local-job-gone-1", JobHandle.Status.QUEUED, longAgo, null);
    JobEntity startedJob =
        newJobEntity("local-job-gone-2", JobHandle.Status.STARTED, longAgo, longAgo);
    JobEntity cancellingJob =
        newJobEntity("local-job-gone-3", JobHandle.Status.CANCELLING, longAgo, longAgo);
    JobEntity activeJob =
        newJobEntity("local-job-mine-1", JobHandle.Status.STARTED, longAgo, Instant.now());
    mockListActiveJobs(queuedJob, startedJob, cancellingJob, activeJob);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    for (JobEntity job : ImmutableList.of(queuedJob, startedJob, cancellingJob, activeJob)) {
      stubEntityStoreUpdateToApply(job, job);
    }
    File jobStagingDir = jobManager.jobStagingDir(startedJob.id());
    Assertions.assertTrue(jobStagingDir.mkdirs());

    long beforeCleanUp = System.currentTimeMillis();
    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());

    Assertions.assertEquals(
        JobHandle.Status.FAILED, captureUpdatedJobEntity(queuedJob, queuedJob).status());
    JobEntity expiredStartedJob = captureUpdatedJobEntity(startedJob, startedJob);
    Assertions.assertEquals(JobHandle.Status.FAILED, expiredStartedJob.status());
    Assertions.assertEquals(startedJob.startedAt(), expiredStartedJob.startedAt());
    // The expire time is used as the finished time, so the job is kept for another retention time.
    Assertions.assertTrue(expiredStartedJob.finishedAt() >= beforeCleanUp);
    Assertions.assertEquals(
        JobHandle.Status.CANCELLED, captureUpdatedJobEntity(cancellingJob, cancellingJob).status());
    verify(entityStore, never()).delete(any(), any());
    Assertions.assertTrue(jobStagingDir.exists());

    // A job updated recently is still active, so it's not expired.
    verify(entityStore, never())
        .update(
            eq(NameIdentifierUtil.ofJob(metalake, activeJob.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any());
  }

  @Test
  public void testCleanUpStagingDirsDoesNotExpireJobOfNonNodeLocalExecutor() throws IOException {
    // Any server can track the jobs of an external job executor, so they are never considered left
    // behind, no matter how long their status has not changed.
    Instant longAgo = Instant.now().minus(30, ChronoUnit.DAYS);
    JobEntity job = newJobEntity("external-job-1", JobHandle.Status.STARTED, longAgo, longAgo);
    mockListActiveJobs(job);

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());

    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
    verify(entityStore, never()).delete(any(), any());
  }

  @Test
  public void testCleanUpStagingDirsDoesNotExpireJobUpdatedConcurrently() throws IOException {
    // listJobs() observes a stale job, but it is updated before entityStore.update() re-fetches
    // it, so it's still active and must be kept.
    Instant longAgo = Instant.now().minus(30, ChronoUnit.DAYS);
    JobEntity staleSnapshot =
        newJobEntity("local-job-other-1", JobHandle.Status.STARTED, longAgo, longAgo);
    JobEntity latestUpdated =
        newJobEntity(
            staleSnapshot.id(),
            staleSnapshot.jobExecutionId(),
            JobHandle.Status.STARTED,
            longAgo,
            Instant.now());
    mockListActiveJobs(staleSnapshot);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    stubEntityStoreUpdateToApply(latestUpdated);

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());

    Assertions.assertSame(latestUpdated, captureUpdatedJobEntity(latestUpdated));
    verify(entityStore, never()).delete(any(), any());
  }

  @Test
  public void testCleanUpStagingDirsContinuesAfterFailingToExpireJob() throws IOException {
    Instant longAgo = Instant.now().minus(30, ChronoUnit.DAYS);
    JobEntity failingJob =
        newJobEntity("local-job-gone-1", JobHandle.Status.STARTED, longAgo, longAgo);
    JobEntity otherJob =
        newJobEntity("local-job-gone-2", JobHandle.Status.STARTED, longAgo, longAgo);
    mockListActiveJobs(failingJob, otherJob);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    when(entityStore.update(
            eq(NameIdentifierUtil.ofJob(metalake, failingJob.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any()))
        .thenThrow(new IOException("store error"));
    stubEntityStoreUpdateToApply(otherJob, otherJob);

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());

    Assertions.assertEquals(
        JobHandle.Status.FAILED, captureUpdatedJobEntity(otherJob, otherJob).status());
  }

  /** Conflicts preserve files without stopping this cleanup batch or its next scheduled run. */
  @Test
  public void testCleanUpStagingDirsContinuesAfterOccConflict() throws IOException {
    JobEntity conflicted = expiredJob();
    JobEntity other = expiredJob();
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));
    when(jobManager.listJobs(metalake, Optional.empty()))
        .thenReturn(ImmutableList.of(conflicted, other), ImmutableList.of(conflicted));
    NameIdentifier conflictedIdent = NameIdentifierUtil.ofJob(metalake, conflicted.name());
    NameIdentifier otherIdent = NameIdentifierUtil.ofJob(metalake, other.name());
    when(entityStore.delete(conflictedIdent, Entity.EntityType.JOB))
        .thenThrow(new OptimisticLockException("job changed"))
        .thenReturn(true);
    when(entityStore.delete(otherIdent, Entity.EntityType.JOB)).thenReturn(true);
    File conflictedDir = jobManager.jobStagingDir(conflicted.id());
    File otherDir = jobManager.jobStagingDir(other.id());
    Assertions.assertTrue(conflictedDir.mkdirs());
    Assertions.assertTrue(otherDir.mkdirs());
    File artifact = new File(conflictedDir, "artifact");
    Assertions.assertTrue(artifact.createNewFile());

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());
    Assertions.assertTrue(artifact.isFile());
    Assertions.assertFalse(otherDir.exists());
    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());
    Assertions.assertFalse(conflictedDir.exists());
    verify(entityStore, times(2)).delete(conflictedIdent, Entity.EntityType.JOB);
    verify(entityStore, times(1)).delete(otherIdent, Entity.EntityType.JOB);
  }

  /** A failure to list the metalakes is logged and does not stop later status polls. */
  @Test
  public void testPullJobStatusContinuesAfterFailingToListMetalakes() throws IOException {
    JobEntity job = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenThrow(new RuntimeException("Failed to list in-use metalakes"))
        .thenReturn(ImmutableList.of(metalake));
    doReturn(ImmutableList.of(job)).when(jobManager).listJobs(metalake, Optional.empty());
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    stubEntityStoreUpdateToApply(job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());
    verify(jobExecutor, never()).getJobExecutionInfo(any());

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, captureUpdatedJobEntity(job).status());
  }

  /** A metalake disabled after being listed as in use only skips the status poll of itself. */
  @Test
  public void testPullJobStatusContinuesAfterFailingOnOneMetalake() throws IOException {
    String disabledMetalake = "disabled_metalake";
    JobEntity job = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(disabledMetalake, metalake));
    doThrow(new MetalakeNotInUseException("Metalake %s is not in use", disabledMetalake))
        .when(jobManager)
        .listJobs(disabledMetalake, Optional.empty());
    doReturn(ImmutableList.of(job)).when(jobManager).listJobs(metalake, Optional.empty());
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    stubEntityStoreUpdateToApply(job, job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, captureUpdatedJobEntity(job, job).status());
  }

  /** An Error on one metalake, such as a LinkageError from a plugin, only skips that metalake. */
  @Test
  public void testPullJobStatusContinuesAfterErrorOnOneMetalake() throws IOException {
    String brokenMetalake = "broken_metalake";
    JobEntity job = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(brokenMetalake, metalake));
    doThrow(new NoClassDefFoundError("org/example/MissingClass"))
        .when(jobManager)
        .listJobs(brokenMetalake, Optional.empty());
    doReturn(ImmutableList.of(job)).when(jobManager).listJobs(metalake, Optional.empty());
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    stubEntityStoreUpdateToApply(job, job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, captureUpdatedJobEntity(job, job).status());
  }

  /** A failure checking the owner of one job does not stop the status pull of the others. */
  @Test
  public void testPullJobStatusContinuesAfterFailingToCheckJobOwner() throws IOException {
    JobEntity failingJob = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    JobEntity otherJob = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    mockListActiveJobs(failingJob, otherJob);
    when(jobExecutor.ownsJob(failingJob.jobExecutionId()))
        .thenThrow(new AbstractMethodError("ownsJob"));
    when(jobExecutor.getJobExecutionInfo(otherJob.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    stubEntityStoreUpdateToApply(otherJob, otherJob);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(jobExecutor, never()).getJobExecutionInfo(failingJob.jobExecutionId());
    Assertions.assertEquals(
        JobHandle.Status.SUCCEEDED, captureUpdatedJobEntity(otherJob, otherJob).status());
  }

  /** An Error expiring a stale job still lets the expired jobs found before it be deleted. */
  @Test
  public void testCleanUpStagingDirsContinuesAfterErrorExpiringJob() throws IOException {
    Instant longAgo = Instant.now().minus(30, ChronoUnit.DAYS);
    JobEntity expired = expiredJob();
    JobEntity stale = newJobEntity("local-job-gone-1", JobHandle.Status.STARTED, longAgo, longAgo);
    mockListActiveJobs(expired, stale);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(true);
    when(entityStore.update(
            eq(NameIdentifierUtil.ofJob(metalake, stale.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any()))
        .thenThrow(new NoClassDefFoundError("org/example/MissingClass"));
    NameIdentifier expiredIdent = NameIdentifierUtil.ofJob(metalake, expired.name());
    when(entityStore.delete(expiredIdent, Entity.EntityType.JOB)).thenReturn(true);
    File expiredDir = jobManager.jobStagingDir(expired.id());
    Assertions.assertTrue(expiredDir.mkdirs());

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());

    Assertions.assertFalse(expiredDir.exists());
    verify(entityStore, times(1)).delete(expiredIdent, Entity.EntityType.JOB);
  }

  /** A failure checking the job executor still lets the expired jobs found before be deleted. */
  @Test
  public void testCleanUpStagingDirsContinuesAfterFailingToCheckJobExecutor() throws IOException {
    Instant longAgo = Instant.now().minus(30, ChronoUnit.DAYS);
    JobEntity expired = expiredJob();
    JobEntity active = newJobEntity("local-job-gone-1", JobHandle.Status.STARTED, longAgo, longAgo);
    mockListActiveJobs(expired, active);
    when(jobExecutor.isJobStateNodeLocal())
        .thenThrow(new AbstractMethodError("isJobStateNodeLocal"));
    NameIdentifier expiredIdent = NameIdentifierUtil.ofJob(metalake, expired.name());
    when(entityStore.delete(expiredIdent, Entity.EntityType.JOB)).thenReturn(true);
    File expiredDir = jobManager.jobStagingDir(expired.id());
    Assertions.assertTrue(expiredDir.mkdirs());

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());

    Assertions.assertFalse(expiredDir.exists());
    verify(entityStore, times(1)).delete(expiredIdent, Entity.EntityType.JOB);
  }

  /** An Error deleting one expired job does not stop the cleanup of the others. */
  @Test
  public void testCleanUpStagingDirsContinuesAfterErrorDeletingJob() throws IOException {
    JobEntity failing = expiredJob();
    JobEntity other = expiredJob();
    mockListActiveJobs(failing, other);
    NameIdentifier failingIdent = NameIdentifierUtil.ofJob(metalake, failing.name());
    NameIdentifier otherIdent = NameIdentifierUtil.ofJob(metalake, other.name());
    when(entityStore.delete(failingIdent, Entity.EntityType.JOB))
        .thenThrow(new NoClassDefFoundError("org/example/MissingClass"));
    when(entityStore.delete(otherIdent, Entity.EntityType.JOB)).thenReturn(true);
    File otherDir = jobManager.jobStagingDir(other.id());
    Assertions.assertTrue(otherDir.mkdirs());

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());

    Assertions.assertFalse(otherDir.exists());
    verify(entityStore, times(1)).delete(otherIdent, Entity.EntityType.JOB);
  }

  /** A failure to list the metalakes is logged and does not stop later cleanup runs. */
  @Test
  public void testCleanUpStagingDirsContinuesAfterFailingToListMetalakes() throws IOException {
    JobEntity job = expiredJob();
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenThrow(new RuntimeException("Failed to list in-use metalakes"))
        .thenReturn(ImmutableList.of(metalake));
    doReturn(ImmutableList.of(job)).when(jobManager).listJobs(metalake, Optional.empty());
    NameIdentifier jobIdent = NameIdentifierUtil.ofJob(metalake, job.name());
    when(entityStore.delete(jobIdent, Entity.EntityType.JOB)).thenReturn(true);
    File jobDir = jobManager.jobStagingDir(job.id());
    Assertions.assertTrue(jobDir.mkdirs());

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());
    Assertions.assertTrue(jobDir.exists());
    verify(entityStore, never()).delete(any(), any());

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());
    Assertions.assertFalse(jobDir.exists());
    verify(entityStore, times(1)).delete(jobIdent, Entity.EntityType.JOB);
  }

  /** A store failure while listing the jobs of one metalake only skips the cleanup of itself. */
  @Test
  public void testCleanUpStagingDirsContinuesAfterFailingOnOneMetalake() throws IOException {
    String failingMetalake = "failing_metalake";
    JobEntity job = expiredJob();
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(failingMetalake, metalake));
    doThrow(new RuntimeException(new IOException("store error")))
        .when(jobManager)
        .listJobs(failingMetalake, Optional.empty());
    doReturn(ImmutableList.of(job)).when(jobManager).listJobs(metalake, Optional.empty());
    NameIdentifier jobIdent = NameIdentifierUtil.ofJob(metalake, job.name());
    when(entityStore.delete(jobIdent, Entity.EntityType.JOB)).thenReturn(true);
    File jobDir = jobManager.jobStagingDir(job.id());
    Assertions.assertTrue(jobDir.mkdirs());

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());

    Assertions.assertFalse(jobDir.exists());
    verify(entityStore, times(1)).delete(jobIdent, Entity.EntityType.JOB);
  }

  /** An unexpected failure deleting one expired job does not stop the cleanup of the others. */
  @Test
  public void testCleanUpStagingDirsContinuesAfterFailingToDeleteJob() throws IOException {
    JobEntity failing = expiredJob();
    JobEntity other = expiredJob();
    doReturn(ImmutableList.of(failing, other))
        .when(jobManager)
        .listJobs(metalake, Optional.empty());
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));
    NameIdentifier failingIdent = NameIdentifierUtil.ofJob(metalake, failing.name());
    NameIdentifier otherIdent = NameIdentifierUtil.ofJob(metalake, other.name());
    when(entityStore.delete(failingIdent, Entity.EntityType.JOB))
        .thenThrow(new RuntimeException("store error"));
    when(entityStore.delete(otherIdent, Entity.EntityType.JOB)).thenReturn(true);
    File failingDir = jobManager.jobStagingDir(failing.id());
    File otherDir = jobManager.jobStagingDir(other.id());
    Assertions.assertTrue(failingDir.mkdirs());
    Assertions.assertTrue(otherDir.mkdirs());

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());

    Assertions.assertTrue(failingDir.exists());
    Assertions.assertFalse(otherDir.exists());
    verify(entityStore, times(1)).delete(failingIdent, Entity.EntityType.JOB);
    verify(entityStore, times(1)).delete(otherIdent, Entity.EntityType.JOB);
  }

  @Test
  public void testCleanUpStagingDirsDeletesLegacyStagingDirOfRenamedTemplate() throws IOException {
    // The job ran from template "shell_job" before an upgrade, in the legacy layout, and the
    // template was renamed afterwards, so the job now reports the new name.
    JobEntity job = expiredJob();
    JobEntity renamedJob =
        JobEntity.builder()
            .withId(job.id())
            .withJobExecutionId(job.jobExecutionId())
            .withNamespace(job.namespace())
            .withJobTemplateName("renamed_shell_job")
            .withStartedAt(job.startedAt())
            .withFinishedAt(job.finishedAt())
            .withStatus(job.status())
            .withAuditInfo(job.auditInfo())
            .build();
    mockListActiveJobs(renamedJob);
    when(entityStore.delete(NameIdentifierUtil.ofJob(metalake, job.name()), Entity.EntityType.JOB))
        .thenReturn(true);
    File legacyDir = new File(testStagingDir, metalake + "/shell_job/" + job.name());
    Assertions.assertTrue(legacyDir.mkdirs());
    Assertions.assertTrue(new File(legacyDir, "output.log").createNewFile());
    File otherJobDir = new File(testStagingDir, metalake + "/shell_job/job-" + (job.id() + 1));
    Assertions.assertTrue(otherJobDir.mkdirs());

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());

    Assertions.assertFalse(legacyDir.exists());
    Assertions.assertTrue(otherJobDir.isDirectory());
  }

  @Test
  public void testDeleteJobTemplateDeletesLegacyStagingDirOfRenamedMetalake() throws IOException {
    // The job ran in the legacy layout under the metalake's former name.
    JobEntity job = expiredJob();
    doReturn(Collections.singletonList(job)).when(jobManager).listJobs(metalake, Optional.of("t"));
    doReturn(true)
        .when(entityStore)
        .delete(NameIdentifierUtil.ofJobTemplate(metalake, "t"), Entity.EntityType.JOB_TEMPLATE);
    File legacyDir = new File(testStagingDir, "old_metalake_name/t/" + job.name());
    Assertions.assertTrue(legacyDir.mkdirs());

    Assertions.assertTrue(jobManager.deleteJobTemplate(metalake, "t"));

    Assertions.assertFalse(legacyDir.exists());
    // Only the job's own directory is deleted, never the template or metalake directory.
    Assertions.assertTrue(legacyDir.getParentFile().isDirectory());
  }

  @Test
  public void testDeleteJobStagingDirPrefersCurrentLayout() throws IOException {
    JobEntity job = expiredJob();
    doReturn(Collections.singletonList(job)).when(jobManager).listJobs(metalake, Optional.of("t"));
    doReturn(true)
        .when(entityStore)
        .delete(NameIdentifierUtil.ofJobTemplate(metalake, "t"), Entity.EntityType.JOB_TEMPLATE);
    File jobStagingDir = jobManager.jobStagingDir(job.id());
    Assertions.assertTrue(jobStagingDir.mkdirs());

    Assertions.assertTrue(jobManager.deleteJobTemplate(metalake, "t"));

    Assertions.assertFalse(jobStagingDir.exists());
    verify(jobManager, never()).findLegacyJobStagingDirs(job.id());
  }

  @Test
  public void testFindLegacyJobStagingDirs() throws IOException {
    long jobId = idGenerator.nextId();
    String jobDirName = JobHandle.JOB_ID_PREFIX + jobId;
    File stagingDir = new File(testStagingDir).getAbsoluteFile();
    File legacyDir = new File(stagingDir, metalake + "/shell_job/" + jobDirName);
    Assertions.assertTrue(legacyDir.mkdirs());

    // Not the job's directory: a file of the same name, a directory at the wrong depth, a hidden
    // top-level directory and the directory of the current layout.
    File sameNameFile = new File(stagingDir, metalake + "/other_job/" + jobDirName);
    Assertions.assertTrue(sameNameFile.getParentFile().mkdirs());
    Assertions.assertTrue(sameNameFile.createNewFile());
    Assertions.assertTrue(new File(stagingDir, metalake + "/" + jobDirName).mkdirs());
    Assertions.assertTrue(new File(stagingDir, ".job-output-index/x/" + jobDirName).mkdirs());
    Assertions.assertTrue(jobManager.jobStagingDir(jobId).mkdirs());
    Assertions.assertTrue(
        new File(jobManager.jobStagingDir(jobId).getParentFile(), "x/" + jobDirName).mkdirs());
    Assertions.assertTrue(new File(stagingDir, "a_file").createNewFile());

    // Symbolic links are never followed, so nothing outside the staging directory is found.
    File outsideDir = Files.createTempDirectory("gravitino-test-outside-staging").toFile();
    try {
      Assertions.assertTrue(new File(outsideDir, "t/" + jobDirName).mkdirs());
      Files.createSymbolicLink(
          new File(stagingDir, "linked_metalake").toPath(), outsideDir.toPath());
      Assertions.assertTrue(new File(stagingDir, "metalake_2").mkdirs());
      Files.createSymbolicLink(
          new File(stagingDir, "metalake_2/linked_template").toPath(),
          new File(outsideDir, "t").toPath());
      File linkedJobTemplateDir = new File(stagingDir, metalake + "/linked_job");
      Assertions.assertTrue(linkedJobTemplateDir.mkdirs());
      Files.createSymbolicLink(
          new File(linkedJobTemplateDir, jobDirName).toPath(),
          new File(outsideDir, "t/" + jobDirName).toPath());
    } catch (IOException e) {
      FileUtils.deleteDirectory(outsideDir);
      throw e;
    }

    try {
      Assertions.assertEquals(
          ImmutableList.of(legacyDir.getAbsolutePath()),
          jobManager.findLegacyJobStagingDirs(jobId).stream()
              .map(File::getAbsolutePath)
              .collect(Collectors.toList()));
      Assertions.assertTrue(
          jobManager.findLegacyJobStagingDirs(idGenerator.nextId()).isEmpty(),
          "No directory of an unknown job");
    } finally {
      FileUtils.deleteDirectory(outsideDir);
    }
  }

  @Test
  public void testCleanUpStagingDirsDeletesLegacyStagingDirOfNestedTemplateName()
      throws IOException {
    // Template names may contain '/', which the legacy layout put in the path as is, so the job
    // directory is nested deeper. The template was never renamed: this is an upgraded job.
    JobEntity job = expiredJob();
    JobEntity nestedTemplateJob =
        JobEntity.builder()
            .withId(job.id())
            .withJobExecutionId(job.jobExecutionId())
            .withNamespace(job.namespace())
            .withJobTemplateName("team/etl")
            .withStartedAt(job.startedAt())
            .withFinishedAt(job.finishedAt())
            .withStatus(job.status())
            .withAuditInfo(job.auditInfo())
            .build();
    mockListActiveJobs(nestedTemplateJob);
    when(entityStore.delete(NameIdentifierUtil.ofJob(metalake, job.name()), Entity.EntityType.JOB))
        .thenReturn(true);
    File legacyDir = new File(testStagingDir, metalake + "/team/etl/" + job.name());
    Assertions.assertTrue(legacyDir.mkdirs());

    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());

    Assertions.assertFalse(legacyDir.exists());
  }

  @Test
  public void testFindLegacyJobStagingDirsOfNestedTemplateNames() throws IOException {
    long jobId = idGenerator.nextId();
    String jobDirName = JobHandle.JOB_ID_PREFIX + jobId;
    File stagingDir = new File(testStagingDir).getAbsoluteFile();
    File nestedDir = new File(stagingDir, metalake + "/team/etl/" + jobDirName);
    Assertions.assertTrue(nestedDir.mkdirs());
    File deeplyNestedDir = new File(stagingDir, metalake + "/a/b/c/d/" + jobDirName);
    Assertions.assertTrue(deeplyNestedDir.mkdirs());

    // The staging directory of another job is not descended into: a directory of its own files
    // named like this job is not this job's staging directory.
    File otherJobDir =
        new File(
            stagingDir,
            metalake
                + "/shell_job/"
                + JobHandle.JOB_ID_PREFIX
                + (jobId + 1)
                + File.separator
                + jobDirName);
    Assertions.assertTrue(otherJobDir.mkdirs());

    // A template name nested deeper than the lookup goes keeps its directory.
    StringBuilder tooDeepPath = new StringBuilder(metalake);
    for (int i = 0; i < 20; i++) {
      tooDeepPath.append(File.separator).append("d").append(i);
    }
    File tooDeepDir = new File(stagingDir, tooDeepPath + File.separator + jobDirName);
    Assertions.assertTrue(tooDeepDir.mkdirs());

    Assertions.assertEquals(
        ImmutableSet.of(nestedDir.getAbsolutePath(), deeplyNestedDir.getAbsolutePath()),
        jobManager.findLegacyJobStagingDirs(jobId).stream()
            .map(File::getAbsolutePath)
            .collect(Collectors.toSet()));
  }

  @Test
  public void testFindLegacyJobStagingDirsSkipsUnreadableDirectory() throws IOException {
    long jobId = idGenerator.nextId();
    File stagingDir = new File(testStagingDir);
    File legacyDir =
        new File(stagingDir, metalake + "/shell_job/" + JobHandle.JOB_ID_PREFIX + jobId);
    Assertions.assertTrue(legacyDir.mkdirs());
    // E.g. "lost+found" when the staging directory is the root of a file system.
    File unreadableDir = new File(stagingDir, "lost+found");
    Assertions.assertTrue(unreadableDir.mkdirs());
    Assertions.assertTrue(unreadableDir.setReadable(false, false));

    try {
      Assertions.assertEquals(
          ImmutableList.of(legacyDir.getAbsolutePath()),
          jobManager.findLegacyJobStagingDirs(jobId).stream()
              .map(File::getAbsolutePath)
              .collect(Collectors.toList()));
    } finally {
      Assertions.assertTrue(unreadableDir.setReadable(true, false));
    }
  }

  @Test
  public void testCleanUpStagingDirs() throws IOException, InterruptedException {
    JobEntity job = newJobEntity("shell_job", JobHandle.Status.STARTED);
    BaseMetalake mockMetalake =
        BaseMetalake.builder()
            .withName(metalake)
            .withId(idGenerator.nextId())
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    when(entityStore.list(Namespace.empty(), BaseMetalake.class, Entity.EntityType.METALAKE))
        .thenReturn(ImmutableList.of(mockMetalake));

    // Mock MetalakeManager.listInUseMetalakes to return the test metalake
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));

    when(jobManager.listJobs(metalake, Optional.empty())).thenReturn(ImmutableList.of(job));
    Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());
    verify(entityStore, never()).delete(any(), any());

    JobEntity finishedJob = newJobEntity("shell_job", JobHandle.Status.SUCCEEDED);
    when(jobManager.listJobs(metalake, Optional.empty())).thenReturn(ImmutableList.of(finishedJob));

    Awaitility.await()
        .atMost(3, TimeUnit.SECONDS)
        .until(
            () -> {
              Assertions.assertDoesNotThrow(() -> jobManager.cleanUpStagingDirs());
              try {
                verify(entityStore, times(1)).delete(any(), any());
                return true;
              } catch (Throwable e) {
                return false;
              }
            });
  }

  @Test
  public void testUpdateShellJobTemplateEntity() {
    String jobTemplateName = "old_shell_job";
    String jobTemplateComment = "An old shell job template";
    JobTemplateEntity oldJobTemplateEntity =
        newShellJobTemplateEntity(jobTemplateName, jobTemplateComment);

    // Update name and comment
    String newJobTemplateName = "new_shell_job";
    String newJobTemplateComment = "A new shell job template";
    JobTemplateChange rename = JobTemplateChange.rename(newJobTemplateName);
    JobTemplateChange updateComment = JobTemplateChange.updateComment(newJobTemplateComment);

    JobTemplateEntity newJobTemplateEntity =
        jobManager.updateJobTemplateEntity(
            oldJobTemplateEntity.nameIdentifier(), oldJobTemplateEntity, rename, updateComment);

    Assertions.assertEquals(oldJobTemplateEntity.id(), newJobTemplateEntity.id());
    Assertions.assertEquals(newJobTemplateName, newJobTemplateEntity.name());
    Assertions.assertEquals(oldJobTemplateEntity.namespace(), newJobTemplateEntity.namespace());
    Assertions.assertEquals(newJobTemplateComment, newJobTemplateEntity.comment());
    Assertions.assertEquals(
        oldJobTemplateEntity.templateContent(), newJobTemplateEntity.templateContent());

    // Update the executable of the shell job template
    JobTemplateChange updateShellTemplate =
        JobTemplateChange.updateTemplate(
            JobTemplateChange.ShellTemplateUpdate.builder().withNewExecutable("/bin/ls").build());

    newJobTemplateEntity =
        jobManager.updateJobTemplateEntity(
            oldJobTemplateEntity.nameIdentifier(), oldJobTemplateEntity, updateShellTemplate);
    Assertions.assertEquals(oldJobTemplateEntity.id(), newJobTemplateEntity.id());
    Assertions.assertEquals(oldJobTemplateEntity.name(), newJobTemplateEntity.name());
    Assertions.assertEquals(oldJobTemplateEntity.namespace(), newJobTemplateEntity.namespace());
    Assertions.assertEquals(oldJobTemplateEntity.comment(), newJobTemplateEntity.comment());
    Assertions.assertNotEquals(
        oldJobTemplateEntity.templateContent(), newJobTemplateEntity.templateContent());
    JobTemplateEntity.TemplateContent oldContent = oldJobTemplateEntity.templateContent();
    JobTemplateEntity.TemplateContent newContent = newJobTemplateEntity.templateContent();
    Assertions.assertEquals(oldContent.jobType(), newContent.jobType());
    Assertions.assertEquals("/bin/ls", newContent.executable());
    Assertions.assertEquals(oldContent.arguments(), newContent.arguments());
    Assertions.assertEquals(oldContent.environments(), newContent.environments());
    Assertions.assertEquals(oldContent.customFields(), newContent.customFields());

    // Update the arguments, environments, custom fields of the shell job template
    JobTemplateChange updateShellTemplate2 =
        JobTemplateChange.updateTemplate(
            JobTemplateChange.ShellTemplateUpdate.builder()
                .withNewArguments(ImmutableList.of("arg1", "arg2"))
                .withNewEnvironments(Collections.singletonMap("env1", "value1"))
                .withNewCustomFields(Collections.singletonMap("field1", "value1"))
                .build());
    newJobTemplateEntity =
        jobManager.updateJobTemplateEntity(
            oldJobTemplateEntity.nameIdentifier(), oldJobTemplateEntity, updateShellTemplate2);

    JobTemplateEntity.TemplateContent newContent2 = newJobTemplateEntity.templateContent();
    Assertions.assertEquals(oldContent.jobType(), newContent2.jobType());
    Assertions.assertEquals(oldContent.executable(), newContent2.executable());
    Assertions.assertEquals(ImmutableList.of("arg1", "arg2"), newContent2.arguments());
    Assertions.assertEquals(Collections.singletonMap("env1", "value1"), newContent2.environments());
    Assertions.assertEquals(
        Collections.singletonMap("field1", "value1"), newContent2.customFields());
    Assertions.assertEquals(oldContent.scripts(), newContent2.scripts());

    // Update the scripts of the shell job template
    JobTemplateChange updateShellTemplate3 =
        JobTemplateChange.updateTemplate(
            JobTemplateChange.ShellTemplateUpdate.builder()
                .withNewScripts(ImmutableList.of("echo Hello", "echo World"))
                .build());
    newJobTemplateEntity =
        jobManager.updateJobTemplateEntity(
            oldJobTemplateEntity.nameIdentifier(), oldJobTemplateEntity, updateShellTemplate3);

    JobTemplateEntity.TemplateContent newContent3 = newJobTemplateEntity.templateContent();
    Assertions.assertEquals(oldContent.jobType(), newContent3.jobType());
    Assertions.assertEquals(oldContent.executable(), newContent3.executable());
    Assertions.assertEquals(oldContent.arguments(), newContent3.arguments());
    Assertions.assertEquals(oldContent.environments(), newContent3.environments());
    Assertions.assertEquals(oldContent.customFields(), newContent3.customFields());
    Assertions.assertEquals(ImmutableList.of("echo Hello", "echo World"), newContent3.scripts());

    // Update with no changes
    JobTemplateChange noChange =
        JobTemplateChange.updateTemplate(JobTemplateChange.ShellTemplateUpdate.builder().build());
    newJobTemplateEntity =
        jobManager.updateJobTemplateEntity(
            oldJobTemplateEntity.nameIdentifier(), oldJobTemplateEntity, noChange);
    Assertions.assertEquals(
        oldJobTemplateEntity.templateContent(), newJobTemplateEntity.templateContent());

    // Update job template with SparkJobTemplateChange should throw IllegalArgumentException
    JobTemplateChange invalidChange =
        JobTemplateChange.updateTemplate(JobTemplateChange.SparkTemplateUpdate.builder().build());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            jobManager.updateJobTemplateEntity(
                oldJobTemplateEntity.nameIdentifier(), oldJobTemplateEntity, invalidChange));
  }

  @Test
  public void testUpdateSparkJobTemplateEntity() {
    String jobTemplateName = "old_spark_job";
    String jobTemplateComment = "An old spark job template";
    JobTemplateEntity oldJobTemplateEntity =
        newSparkJobTemplateEntity(jobTemplateName, jobTemplateComment);

    // Update the executable and class name of the spark job template
    JobTemplateChange updateSparkTemplate =
        JobTemplateChange.updateTemplate(
            JobTemplateChange.SparkTemplateUpdate.builder()
                .withNewExecutable("file:/new/path/to/spark-examples.jar")
                .withNewClassName("org.apache.spark.examples.SparkWordCount")
                .build());
    JobTemplateEntity newJobTemplateEntity =
        jobManager.updateJobTemplateEntity(
            oldJobTemplateEntity.nameIdentifier(), oldJobTemplateEntity, updateSparkTemplate);
    Assertions.assertEquals(oldJobTemplateEntity.id(), newJobTemplateEntity.id());
    Assertions.assertEquals(oldJobTemplateEntity.name(), newJobTemplateEntity.name());
    Assertions.assertEquals(oldJobTemplateEntity.namespace(), newJobTemplateEntity.namespace());
    Assertions.assertEquals(oldJobTemplateEntity.comment(), newJobTemplateEntity.comment());
    Assertions.assertNotEquals(
        oldJobTemplateEntity.templateContent(), newJobTemplateEntity.templateContent());
    JobTemplateEntity.TemplateContent oldContent = oldJobTemplateEntity.templateContent();
    JobTemplateEntity.TemplateContent newContent = newJobTemplateEntity.templateContent();
    Assertions.assertEquals(oldContent.jobType(), newContent.jobType());
    Assertions.assertEquals("file:/new/path/to/spark-examples.jar", newContent.executable());
    Assertions.assertEquals("org.apache.spark.examples.SparkWordCount", newContent.className());
    Assertions.assertEquals(oldContent.arguments(), newContent.arguments());
    Assertions.assertEquals(oldContent.environments(), newContent.environments());
    Assertions.assertEquals(oldContent.customFields(), newContent.customFields());
    Assertions.assertEquals(oldContent.jars(), newContent.jars());
    Assertions.assertEquals(oldContent.files(), newContent.files());
    Assertions.assertEquals(oldContent.archives(), newContent.archives());
    Assertions.assertEquals(oldContent.configs(), newContent.configs());

    // Update the arguments, environments, custom fields of the spark job template
    JobTemplateChange updateSparkTemplate2 =
        JobTemplateChange.updateTemplate(
            JobTemplateChange.SparkTemplateUpdate.builder()
                .withNewArguments(ImmutableList.of("arg1", "arg2"))
                .withNewEnvironments(Collections.singletonMap("env1", "value1"))
                .withNewCustomFields(Collections.singletonMap("field1", "value1"))
                .build());
    newJobTemplateEntity =
        jobManager.updateJobTemplateEntity(
            oldJobTemplateEntity.nameIdentifier(), oldJobTemplateEntity, updateSparkTemplate2);
    JobTemplateEntity.TemplateContent newContent2 = newJobTemplateEntity.templateContent();
    Assertions.assertEquals(oldContent.jobType(), newContent2.jobType());
    Assertions.assertEquals(oldContent.executable(), newContent2.executable());
    Assertions.assertEquals(oldContent.className(), newContent2.className());
    Assertions.assertEquals(ImmutableList.of("arg1", "arg2"), newContent2.arguments());
    Assertions.assertEquals(Collections.singletonMap("env1", "value1"), newContent2.environments());
    Assertions.assertEquals(
        Collections.singletonMap("field1", "value1"), newContent2.customFields());
    Assertions.assertEquals(oldContent.jars(), newContent2.jars());
    Assertions.assertEquals(oldContent.files(), newContent2.files());
    Assertions.assertEquals(oldContent.archives(), newContent2.archives());
    Assertions.assertEquals(oldContent.configs(), newContent2.configs());

    // Update the jars, files, archives, configs of the spark job template
    JobTemplateChange updateSparkTemplate3 =
        JobTemplateChange.updateTemplate(
            JobTemplateChange.SparkTemplateUpdate.builder()
                .withNewJars(ImmutableList.of("file:/new/path/to/jar1 ", "file:/new/path/to/jar2"))
                .withNewFiles(
                    ImmutableList.of("file:/new/path/to/file1", "file:/new/path/to/file2"))
                .withNewArchives(
                    ImmutableList.of("file:/new/path/to/archive1", "file:/new/path/to/archive2"))
                .withNewConfigs(Collections.singletonMap("spark.executor.memory", "4g"))
                .build());
    newJobTemplateEntity =
        jobManager.updateJobTemplateEntity(
            oldJobTemplateEntity.nameIdentifier(), oldJobTemplateEntity, updateSparkTemplate3);
    JobTemplateEntity.TemplateContent newContent3 = newJobTemplateEntity.templateContent();
    Assertions.assertEquals(oldContent.jobType(), newContent3.jobType());
    Assertions.assertEquals(oldContent.executable(), newContent3.executable());
    Assertions.assertEquals(oldContent.className(), newContent3.className());
    Assertions.assertEquals(oldContent.arguments(), newContent3.arguments());
    Assertions.assertEquals(oldContent.environments(), newContent3.environments());
    Assertions.assertEquals(oldContent.customFields(), newContent3.customFields());
    Assertions.assertEquals(
        ImmutableList.of("file:/new/path/to/jar1 ", "file:/new/path/to/jar2"), newContent3.jars());
    Assertions.assertEquals(
        ImmutableList.of("file:/new/path/to/file1", "file:/new/path/to/file2"),
        newContent3.files());
    Assertions.assertEquals(
        ImmutableList.of("file:/new/path/to/archive1", "file:/new/path/to/archive2"),
        newContent3.archives());
    Assertions.assertEquals(
        Collections.singletonMap("spark.executor.memory", "4g"), newContent3.configs());

    // Update with no changes
    JobTemplateChange noChange =
        JobTemplateChange.updateTemplate(JobTemplateChange.SparkTemplateUpdate.builder().build());
    newJobTemplateEntity =
        jobManager.updateJobTemplateEntity(
            oldJobTemplateEntity.nameIdentifier(), oldJobTemplateEntity, noChange);
    Assertions.assertEquals(
        oldJobTemplateEntity.templateContent(), newJobTemplateEntity.templateContent());

    // Update job template with ShellJobTemplateChange should throw IllegalArgumentException
    JobTemplateChange invalidChange =
        JobTemplateChange.updateTemplate(JobTemplateChange.ShellTemplateUpdate.builder().build());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            jobManager.updateJobTemplateEntity(
                oldJobTemplateEntity.nameIdentifier(), oldJobTemplateEntity, invalidChange));
  }

  private void assertStatusPollingContinues(RuntimeException failure) throws IOException {
    JobEntity conflictedJob = newJobEntity("shell_job", JobHandle.Status.QUEUED);
    JobEntity survivingJob = newJobEntity("shell_job", JobHandle.Status.QUEUED);

    BaseMetalake mockMetalake =
        BaseMetalake.builder()
            .withName(metalake)
            .withId(idGenerator.nextId())
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    when(entityStore.list(Namespace.empty(), BaseMetalake.class, Entity.EntityType.METALAKE))
        .thenReturn(ImmutableList.of(mockMetalake));
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));

    when(jobManager.listJobs(metalake, Optional.empty()))
        .thenReturn(ImmutableList.of(conflictedJob, survivingJob));
    when(jobExecutor.getJobExecutionInfo(conflictedJob.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    when(jobExecutor.getJobExecutionInfo(survivingJob.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));

    // A losing CAS must not stop this batch or future scheduled polls.
    NameIdentifier conflictedJobIdent = NameIdentifierUtil.ofJob(metalake, conflictedJob.name());
    NameIdentifier survivingJobIdent = NameIdentifierUtil.ofJob(metalake, survivingJob.name());
    when(entityStore.update(
            eq(conflictedJobIdent), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenThrow(failure);
    when(entityStore.update(
            eq(survivingJobIdent), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenAnswer(
            invocation -> {
              Function<JobEntity, JobEntity> updater = invocation.getArgument(3);
              return updater.apply(survivingJob);
            });

    // Both polls process the other job even when this job keeps conflicting.
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(entityStore, times(2))
        .update(eq(conflictedJobIdent), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
    verify(entityStore, times(2))
        .update(eq(survivingJobIdent), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
  }

  private JobTemplateEntity newShellJobTemplateEntity(String name, String comment) {
    ShellJobTemplate shellJobTemplate =
        ShellJobTemplate.builder()
            .withName(name)
            .withComment(comment)
            .withExecutable("/bin/echo")
            .build();

    Random rand = new Random();
    return JobTemplateEntity.builder()
        .withId(rand.nextLong())
        .withName(name)
        .withNamespace(NamespaceUtil.ofJobTemplate(metalake))
        .withTemplateContent(JobTemplateEntity.TemplateContent.fromJobTemplate(shellJobTemplate))
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
        .build();
  }

  private JobTemplateEntity newShellJobTemplateEntity(String name, List<String> arguments) {
    return toJobTemplateEntity(
        ShellJobTemplate.builder()
            .withName(name)
            .withExecutable("/bin/echo")
            .withArguments(arguments)
            .build());
  }

  private JobTemplateEntity toJobTemplateEntity(JobTemplate jobTemplate) {
    return JobTemplateEntity.builder()
        .withId(new Random().nextLong())
        .withName(jobTemplate.name())
        .withNamespace(NamespaceUtil.ofJobTemplate(metalake))
        .withTemplateContent(JobTemplateEntity.TemplateContent.fromJobTemplate(jobTemplate))
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
        .build();
  }

  private JobTemplateEntity newSparkJobTemplateEntity(String name, String comment) {
    SparkJobTemplate sparkJobTemplate =
        SparkJobTemplate.builder()
            .withName(name)
            .withComment(comment)
            .withClassName("org.apache.spark.examples.SparkPi")
            .withExecutable("file:/path/to/spark-examples.jar")
            .build();

    Random rand = new Random();
    return JobTemplateEntity.builder()
        .withId(rand.nextLong())
        .withName(name)
        .withNamespace(NamespaceUtil.ofJobTemplate(metalake))
        .withTemplateContent(JobTemplateEntity.TemplateContent.fromJobTemplate(sparkJobTemplate))
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
        .build();
  }

  private JobEntity expiredJob() {
    long id = idGenerator.nextId();
    return JobEntity.builder()
        .withId(id)
        .withJobExecutionId(Long.toString(id))
        .withNamespace(NamespaceUtil.ofJob(metalake))
        .withJobTemplateName("shell_job")
        .withStartedAt(1L)
        .withFinishedAt(2L)
        .withStatus(JobHandle.Status.SUCCEEDED)
        .withAuditInfo(AuditInfo.EMPTY)
        .build();
  }

  @Test
  public void testPullJobStatusUsesExecutorReportedTimestamps() throws IOException {
    // The job starts and finishes between two polls, so it is never observed as STARTED. The
    // times reported by the job executor are recorded instead of the poll time.
    Instant queuedAt = Instant.now().minusSeconds(60);
    JobEntity job = newJobEntity("job-execution-1", JobHandle.Status.QUEUED, queuedAt, null);
    mockListActiveJobs(job);
    Instant startedAt = queuedAt.plusSeconds(1);
    Instant finishedAt = queuedAt.plusSeconds(2);
    doReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.SUCCEEDED)
                .withStartedAt(startedAt)
                .withFinishedAt(finishedAt)
                .build())
        .when(jobExecutor)
        .getJobExecutionInfo(job.jobExecutionId());
    stubEntityStoreUpdateToApply(job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity updatedJob = captureUpdatedJobEntity(job);
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, updatedJob.status());
    Assertions.assertEquals(startedAt.toEpochMilli(), updatedJob.startedAt());
    Assertions.assertEquals(finishedAt.toEpochMilli(), updatedJob.finishedAt());
  }

  @Test
  public void testPullJobStatusReportedStartedAtReplacesPolledTime() throws IOException {
    // An earlier poll recorded its own time as the started time, as the job executor didn't report
    // one at that time. The time reported later replaces it.
    Instant queuedAt = Instant.now().minusSeconds(60);
    JobEntity job =
        JobEntity.builder()
            .withId(idGenerator.nextId())
            .withJobExecutionId("job-execution-1")
            .withNamespace(NamespaceUtil.ofJob(metalake))
            .withJobTemplateName("shell_job")
            .withStatus(JobHandle.Status.STARTED)
            .withStartedAt(queuedAt.plusSeconds(30).toEpochMilli())
            .withFinishedAt(0L)
            .withAuditInfo(AuditInfo.builder().withCreator("test").withCreateTime(queuedAt).build())
            .build();
    mockListActiveJobs(job);
    Instant startedAt = queuedAt.plusSeconds(1);
    doReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.STARTED)
                .withStartedAt(startedAt)
                .build())
        .when(jobExecutor)
        .getJobExecutionInfo(job.jobExecutionId());
    stubEntityStoreUpdateToApply(job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    // The job is updated even though its status doesn't change.
    JobEntity updatedJob = captureUpdatedJobEntity(job);
    Assertions.assertEquals(JobHandle.Status.STARTED, updatedJob.status());
    Assertions.assertEquals(startedAt.toEpochMilli(), updatedJob.startedAt());
    Assertions.assertEquals(0L, updatedJob.finishedAt());
  }

  @Test
  public void testPullJobStatusSkipsUpdateWhenNothingChanges() throws IOException {
    Instant queuedAt = Instant.now().minusSeconds(60);
    Instant startedAt = queuedAt.plusSeconds(1);
    JobEntity job =
        JobEntity.builder()
            .withId(idGenerator.nextId())
            .withJobExecutionId("job-execution-1")
            .withNamespace(NamespaceUtil.ofJob(metalake))
            .withJobTemplateName("shell_job")
            .withStatus(JobHandle.Status.STARTED)
            .withStartedAt(startedAt.toEpochMilli())
            .withFinishedAt(0L)
            .withAuditInfo(AuditInfo.builder().withCreator("test").withCreateTime(queuedAt).build())
            .build();
    mockListActiveJobs(job);
    doReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.STARTED)
                .withStartedAt(startedAt)
                .build())
        .when(jobExecutor)
        .getJobExecutionInfo(job.jobExecutionId());

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
  }

  @Test
  public void testPullJobStatusIgnoresInconsistentReportedTimestamps() throws IOException {
    Instant queuedAt = Instant.now().minusSeconds(60);

    // A queued job has no started time, so a reported one is ignored and nothing changes.
    JobEntity queuedJob = newJobEntity("job-execution-1", JobHandle.Status.QUEUED, queuedAt, null);
    mockListActiveJobs(queuedJob);
    doReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.QUEUED)
                .withStartedAt(queuedAt.plusSeconds(1))
                .build())
        .when(jobExecutor)
        .getJobExecutionInfo(queuedJob.jobExecutionId());
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());
    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());

    // A running job has no finished time, so a reported one is ignored.
    JobEntity startingJob =
        newJobEntity("job-execution-2", JobHandle.Status.QUEUED, queuedAt, null);
    mockListActiveJobs(startingJob);
    Instant startedAt = queuedAt.plusSeconds(1);
    doReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.STARTED)
                .withStartedAt(startedAt)
                .withFinishedAt(queuedAt.plusSeconds(2))
                .build())
        .when(jobExecutor)
        .getJobExecutionInfo(startingJob.jobExecutionId());
    stubEntityStoreUpdateToApply(startingJob);
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity startedJob = captureUpdatedJobEntity(startingJob);
    Assertions.assertEquals(JobHandle.Status.STARTED, startedJob.status());
    Assertions.assertEquals(startedAt.toEpochMilli(), startedJob.startedAt());
    Assertions.assertEquals(0L, startedJob.finishedAt());
  }

  @Test
  public void testPullJobStatusCorrectsReportedTimestamps() throws IOException {
    Instant queuedAt = Instant.now().minusSeconds(60);

    // The clock of the job runner is behind, so the job is reported to start and finish before it
    // was queued. Both times are raised to the queued time.
    JobEntity skewedJob = newJobEntity("job-execution-1", JobHandle.Status.QUEUED, queuedAt, null);
    mockListActiveJobs(skewedJob);
    doReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.SUCCEEDED)
                .withStartedAt(queuedAt.minusSeconds(2))
                .withFinishedAt(queuedAt.minusSeconds(1))
                .build())
        .when(jobExecutor)
        .getJobExecutionInfo(skewedJob.jobExecutionId());
    stubEntityStoreUpdateToApply(skewedJob);
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity correctedJob = captureUpdatedJobEntity(skewedJob);
    Assertions.assertEquals(queuedAt.toEpochMilli(), correctedJob.startedAt());
    Assertions.assertEquals(queuedAt.toEpochMilli(), correctedJob.finishedAt());

    // The job is reported to finish before it started. The started time is dropped, while the
    // finished time is kept for the cleanup of the finished job.
    Mockito.clearInvocations(entityStore);
    JobEntity invalidJob = newJobEntity("job-execution-2", JobHandle.Status.QUEUED, queuedAt, null);
    mockListActiveJobs(invalidJob);
    Instant finishedAt = queuedAt.plusSeconds(1);
    doReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.FAILED)
                .withStartedAt(queuedAt.plusSeconds(2))
                .withFinishedAt(finishedAt)
                .build())
        .when(jobExecutor)
        .getJobExecutionInfo(invalidJob.jobExecutionId());
    stubEntityStoreUpdateToApply(invalidJob);
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity failedJob = captureUpdatedJobEntity(invalidJob);
    Assertions.assertEquals(JobHandle.Status.FAILED, failedJob.status());
    Assertions.assertEquals(0L, failedJob.startedAt());
    Assertions.assertEquals(finishedAt.toEpochMilli(), failedJob.finishedAt());
  }

  @Test
  public void testPullJobStatusDropsPolledStartedAtLaterThanReportedFinishedAt()
      throws IOException {
    // An earlier poll recorded its own time as the started time, and the job runner, whose clock
    // is behind, reports the job finished before that. The recorded started time can't be right,
    // so it is dropped, while the finished time is kept for the cleanup of the finished job.
    Instant queuedAt = Instant.now().minusSeconds(60);
    JobEntity job =
        newStartedJobEntity("job-execution-1", queuedAt, queuedAt.plusSeconds(30).toEpochMilli());
    mockListActiveJobs(job);
    Instant finishedAt = queuedAt.plusSeconds(10);
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.SUCCEEDED)
                .withFinishedAt(finishedAt)
                .build());
    stubEntityStoreUpdateToApply(job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity updatedJob = captureUpdatedJobEntity(job);
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, updatedJob.status());
    Assertions.assertEquals(0L, updatedJob.startedAt());
    Assertions.assertEquals(finishedAt.toEpochMilli(), updatedJob.finishedAt());
  }

  @Test
  public void testPullJobStatusKeepsCancellingJobUntilItFinishes() throws IOException {
    // A CANCELLING job is only updated once it finishes, even if the job executor reports a
    // started time for it before that.
    Instant queuedAt = Instant.now().minusSeconds(60);
    JobEntity job = newJobEntity("external-job-1", JobHandle.Status.CANCELLING, queuedAt, null);
    mockListActiveJobs(job);
    Instant startedAt = queuedAt.plusSeconds(1);
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.STARTED)
                .withStartedAt(startedAt)
                .build());

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());
    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());

    // Once the job is cancelled, it is updated with the started time as well.
    Instant finishedAt = queuedAt.plusSeconds(2);
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.CANCELLED)
                .withStartedAt(startedAt)
                .withFinishedAt(finishedAt)
                .build());
    stubEntityStoreUpdateToApply(job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity cancelledJob = captureUpdatedJobEntity(job);
    Assertions.assertEquals(JobHandle.Status.CANCELLED, cancelledJob.status());
    Assertions.assertEquals(startedAt.toEpochMilli(), cancelledJob.startedAt());
    Assertions.assertEquals(finishedAt.toEpochMilli(), cancelledJob.finishedAt());
  }

  @Test
  public void testPullJobStatusIgnoresUnusableReportedTimestamps() throws IOException {
    // Times that don't fit in epoch milliseconds, or are far in the future, are dropped instead of
    // failing the status pull, and the time of the pull is used for the finished job instead.
    Instant queuedAt = Instant.now().minusSeconds(60);
    JobEntity job = newJobEntity("job-execution-1", JobHandle.Status.QUEUED, queuedAt, null);
    mockListActiveJobs(job);
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.SUCCEEDED)
                .withStartedAt(Instant.now().plus(Duration.ofDays(365)))
                .withFinishedAt(Instant.MAX)
                .build());
    stubEntityStoreUpdateToApply(job);

    Instant pulledAfter = Instant.now();
    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    JobEntity updatedJob = captureUpdatedJobEntity(job);
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, updatedJob.status());
    Assertions.assertEquals(0L, updatedJob.startedAt());
    Assertions.assertTrue(updatedJob.finishedAt() >= pulledAfter.toEpochMilli());
    Assertions.assertTrue(updatedJob.finishedAt() <= Instant.now().toEpochMilli());
  }

  @Test
  public void testPullJobStatusContinuesAfterFailingToUpdateAJob() throws IOException {
    // A failure on one job must not stop the status pull of the others, or escape the scheduled
    // task, which would cancel all its later runs.
    Instant queuedAt = Instant.now().minusSeconds(60);
    JobEntity failingJob = newJobEntity("job-execution-1", JobHandle.Status.QUEUED, queuedAt, null);
    JobEntity job = newJobEntity("job-execution-2", JobHandle.Status.QUEUED, queuedAt, null);
    mockListActiveJobs(failingJob, job);
    when(jobExecutor.getJobExecutionInfo(any()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    when(entityStore.update(
            eq(NameIdentifierUtil.ofJob(metalake, failingJob.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any()))
        .thenThrow(new RuntimeException("update failed"));
    stubEntityStoreUpdateToApply(job, job);

    Assertions.assertDoesNotThrow(() -> jobManager.pullAndUpdateJobStatus());

    verify(entityStore)
        .update(
            eq(NameIdentifierUtil.ofJob(metalake, job.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any());
  }

  private JobEntity newStartedJobEntity(String executionId, Instant queuedAt, long startedAt) {
    return JobEntity.builder()
        .withId(idGenerator.nextId())
        .withJobExecutionId(executionId)
        .withNamespace(NamespaceUtil.ofJob(metalake))
        .withJobTemplateName("shell_job")
        .withStatus(JobHandle.Status.STARTED)
        .withStartedAt(startedAt)
        .withFinishedAt(0L)
        .withAuditInfo(AuditInfo.builder().withCreator("test").withCreateTime(queuedAt).build())
        .build();
  }

  private JobEntity newJobEntity(String templateName, JobHandle.Status status) {
    Random rand = new Random();
    return JobEntity.builder()
        .withId(rand.nextLong())
        .withJobExecutionId(rand.nextLong() + "")
        .withNamespace(NamespaceUtil.ofJob(metalake))
        .withJobTemplateName(templateName)
        .withStartedAt(System.currentTimeMillis())
        .withFinishedAt(System.currentTimeMillis())
        .withStatus(status)
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
        .build();
  }

  private static List<LogEvent> captureLogs(Runnable action) {
    LoggerContext context =
        (LoggerContext) LogManager.getContext(JobManager.class.getClassLoader(), false);
    var logger = context.getLogger(JobManager.class.getName());
    LogCollector collector = new LogCollector();
    collector.start();
    // Attach to this logger without replacing its configuration or its existing appenders.
    synchronized (logger) {
      Level previous = logger.getLevel();
      logger.addAppender(collector);
      logger.setLevel(Level.DEBUG);
      try {
        action.run();
      } finally {
        logger.removeAppender(collector);
        logger.setLevel(previous);
        collector.stop();
      }
    }
    return List.copyOf(collector.events);
  }

  private void mockListActiveJobs(JobEntity... jobs) {
    mockedMetalake
        .when(() -> MetalakeManager.listInUseMetalakes(entityStore))
        .thenReturn(ImmutableList.of(metalake));
    doReturn(ImmutableList.copyOf(jobs)).when(jobManager).listJobs(metalake, Optional.empty());
  }

  private JobEntity newJobEntity(
      String executionId,
      JobHandle.Status status,
      Instant createTime,
      @Nullable Instant lastModifiedTime) {
    return newJobEntity(idGenerator.nextId(), executionId, status, createTime, lastModifiedTime);
  }

  private JobEntity newJobEntity(
      long id,
      String executionId,
      JobHandle.Status status,
      Instant createTime,
      @Nullable Instant lastModifiedTime) {
    return JobEntity.builder()
        .withId(id)
        .withJobExecutionId(executionId)
        .withNamespace(NamespaceUtil.ofJob(metalake))
        .withJobTemplateName("shell_job")
        .withStatus(status)
        .withStartedAt(0L)
        .withFinishedAt(0L)
        .withAuditInfo(
            AuditInfo.builder()
                .withCreator("test")
                .withCreateTime(createTime)
                .withLastModifier(lastModifiedTime == null ? null : "modifier")
                .withLastModifiedTime(lastModifiedTime)
                .build())
        .build();
  }

  // cancelJob/pullAndUpdateJobStatus now go through entityStore.update(), which re-fetches the
  // latest entity and applies an updater function internally. Since entityStore is a full mock,
  // this stubs that re-fetch to hand back the given entity, mirroring what the real
  // JobMetaService.updateJob would read from storage.
  @SuppressWarnings("unchecked")
  private void stubEntityStoreUpdateToApply(JobEntity latestJobEntity) throws IOException {
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenAnswer(
            invocation -> {
              Function<JobEntity, JobEntity> updater = invocation.getArgument(3);
              return updater.apply(latestJobEntity);
            });
  }

  // runJob registers the job with entityStore.put() and then records its submission with
  // entityStore.update(). This stubs that update to apply to the job registered last, mirroring
  // what the real JobMetaService.updateJob would read from storage.
  @SuppressWarnings("unchecked")
  private void stubEntityStoreUpdateToApplyToRegisteredJob() throws IOException {
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenAnswer(
            invocation -> {
              Function<JobEntity, JobEntity> updater = invocation.getArgument(3);
              JobEntity registeredJob = lastRegisteredJob();
              return registeredJob == null ? null : updater.apply(registeredJob);
            });
  }

  private void assertNoJobStagingDir() {
    File jobRunsDir = jobManager.jobStagingDir(0L).getParentFile();
    Assertions.assertTrue(jobRunsDir.isDirectory(), "The job staging directory was never created");
    Assertions.assertArrayEquals(new String[0], jobRunsDir.list());
  }

  private static JobEntity withStatus(JobEntity job, JobHandle.Status status) {
    return copyOf(job).withStatus(status).build();
  }

  private static JobEntity.Builder copyOf(JobEntity job) {
    return JobEntity.builder()
        .withId(job.id())
        .withJobExecutionId(job.jobExecutionId())
        .withNamespace(job.namespace())
        .withJobTemplateName(job.jobTemplateName())
        .withStatus(job.status())
        .withStartedAt(job.startedAt())
        .withFinishedAt(job.finishedAt())
        .withAuditInfo(job.auditInfo())
        .withRuntimeJobTemplate(job.runtimeJobTemplate());
  }

  @Nullable
  private JobEntity lastRegisteredJob() {
    JobEntity registeredJob = null;
    for (Invocation invocation : Mockito.mockingDetails(entityStore).getInvocations()) {
      if (invocation.getMethod().getName().equals("put")
          && invocation.getArgument(0) instanceof JobEntity) {
        registeredJob = invocation.getArgument(0);
      }
    }
    return registeredJob;
  }

  @SuppressWarnings("unchecked")
  private JobEntity captureUpdatedJobEntity(JobEntity latestJobEntity) throws IOException {
    ArgumentCaptor<Function<JobEntity, JobEntity>> captor = ArgumentCaptor.forClass(Function.class);
    verify(entityStore, times(1))
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), captor.capture());
    return captor.getValue().apply(latestJobEntity);
  }

  @SuppressWarnings("unchecked")
  private void stubEntityStoreUpdateToApply(JobEntity job, JobEntity latestJobEntity)
      throws IOException {
    when(entityStore.update(
            eq(NameIdentifierUtil.ofJob(metalake, job.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any()))
        .thenAnswer(
            invocation -> {
              Function<JobEntity, JobEntity> updater = invocation.getArgument(3);
              return updater.apply(latestJobEntity);
            });
  }

  @SuppressWarnings("unchecked")
  private JobEntity captureUpdatedJobEntity(JobEntity job, JobEntity latestJobEntity)
      throws IOException {
    ArgumentCaptor<Function<JobEntity, JobEntity>> captor = ArgumentCaptor.forClass(Function.class);
    verify(entityStore, times(1))
        .update(
            eq(NameIdentifierUtil.ofJob(metalake, job.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            captor.capture());
    return captor.getValue().apply(latestJobEntity);
  }

  @Test
  public void testCloseShouldShutdownExecutorsWhenJobExecutorCloseFails() throws IOException {
    JobExecutor failingJobExecutor = Mockito.mock(JobExecutor.class);
    doThrow(new IOException("close failed")).when(failingJobExecutor).close();

    JobManager manager = new JobManager(config, entityStore, idGenerator, failingJobExecutor);
    try {
      Assertions.assertThrows(IOException.class, manager::close);
      Assertions.assertTrue(manager.statusPullExecutor.isShutdown());
      Assertions.assertTrue(manager.cleanUpExecutor.isShutdown());
    } finally {
      manager.statusPullExecutor.shutdownNow();
      manager.cleanUpExecutor.shutdownNow();
    }
  }

  @Test
  public void testUnknownSubmissionOutcomeKeepsRecoveryRecord() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    when(jobExecutor.submitJob(any(), any()))
        .thenThrow(
            new RuntimeException("runner accepted execution but response and cleanup failed"));
    Assertions.assertThrows(
        RuntimeException.class,
        () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    verify(entityStore, never()).delete(any(), eq(Entity.EntityType.JOB));
  }

  @Test
  public void testUnknownSubmissionOutcomeOfJobGoneIsNotRetried() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    RuntimeException executorFailure = new RuntimeException("runner response lost");
    when(jobExecutor.submitJob(any(), any())).thenThrow(executorFailure);
    // The job is gone before its cancellation is recorded, e.g. its metalake was dropped.
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenThrow(new NoSuchEntityException("Job was deleted"));

    RuntimeException failure =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertSame(executorFailure, failure.getCause());
    // A gone job is not a failure to record the cancellation.
    Assertions.assertEquals(0, failure.getSuppressed().length);
    // Only a conflict is retried.
    verify(entityStore, times(1))
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
    verify(entityStore, never()).delete(any(), eq(Entity.EntityType.JOB));
  }

  @Test
  public void testRunJobDeletesJobWhenExecutorCannotFindSubmissions() throws Exception {
    // A job executor that doesn't implement findSubmittedJob() can't help recover an execution
    // the failed submission may have left, so the job is removed as before.
    RuntimeException executorFailure = new IllegalStateException("runner response lost");
    JobExecutor executor =
        new JobExecutor() {
          @Override
          public void initialize(Map<String, String> configs) {}

          @Override
          public String submitJob(JobContext context, JobTemplate jobTemplate) {
            throw executorFailure;
          }

          @Override
          public JobExecutionInfo getJobExecutionInfo(String jobId) {
            throw new NoSuchJobException("No job %s", jobId);
          }

          @Override
          public void cancelJob(String jobId) {}

          @Override
          public void close() {}
        };
    JobManager manager = Mockito.spy(new JobManager(config, entityStore, idGenerator, executor));
    try {
      JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
      doReturn(template).when(manager).getJobTemplate(metalake, template.name());

      RuntimeException failure =
          Assertions.assertThrows(
              RuntimeException.class,
              () -> manager.runJob(metalake, template.name(), Collections.emptyMap()));
      Assertions.assertSame(executorFailure, failure.getCause());
      Assertions.assertFalse(failure.getMessage().contains("unknown"), failure.getMessage());
      verify(entityStore, times(1))
          .delete(
              NameIdentifierUtil.ofJob(metalake, lastRegisteredJob().name()),
              Entity.EntityType.JOB);
      verify(entityStore, never())
          .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
    } finally {
      manager.statusPullExecutor.shutdownNow();
      manager.cleanUpExecutor.shutdownNow();
    }
  }

  @Test
  public void testPendingCancellationRecoversAfterTransientFailure() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    when(jobExecutor.submitJob(any(), any())).thenReturn("shared_execution");
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenAnswer(
            invocation -> {
              Function<JobEntity, JobEntity> updater = invocation.getArgument(3);
              return updater.apply(withStatus(lastRegisteredJob(), JobHandle.Status.CANCELLING));
            });
    doThrow(new RuntimeException("transient runner outage"))
        .doNothing()
        .when(jobExecutor)
        .cancelJob("shared_execution");
    JobEntity recorded = jobManager.runJob(metalake, template.name(), Collections.emptyMap());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, recorded.status());
    mockListActiveJobs(recorded);
    when(jobExecutor.isJobStateNodeLocal()).thenReturn(false);
    when(jobExecutor.getJobExecutionInfo("shared_execution"))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.STARTED));
    jobManager.pullAndUpdateJobStatus();
    jobManager.pullAndUpdateJobStatus();
    verify(jobExecutor, Mockito.atLeast(2)).cancelJob("shared_execution");
  }

  @Test
  public void testRunJobPersistsOwnerBeforeExecutorSubmission() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    OwnerDispatcher owners = Mockito.mock(OwnerDispatcher.class);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "internalOwnerDispatcher", owners, true);
    when(jobExecutor.submitJob(any(), any())).thenReturn("execution-with-owner");
    jobManager.runJob(metalake, template.name(), Collections.emptyMap());
    InOrder order = Mockito.inOrder(entityStore, owners, jobExecutor);
    order.verify(entityStore).put(any(JobEntity.class), eq(false));
    order.verify(owners).setOwner(eq(metalake), any(), any(), any());
    order.verify(jobExecutor).submitJob(any(), any());
  }

  @Test
  public void testOwnerRegistrationFailureNeverSubmitsJob() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    OwnerDispatcher owners = Mockito.mock(OwnerDispatcher.class);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "internalOwnerDispatcher", owners, true);
    RuntimeException failure = new RuntimeException("owner write failed");
    doThrow(failure).when(owners).setOwner(any(), any(), any(), any());
    Assertions.assertSame(
        failure,
        Assertions.assertThrows(
            RuntimeException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap())));
    verify(jobExecutor, never()).submitJob(any(), any());
    verify(entityStore).delete(any(), eq(Entity.EntityType.JOB));
    assertNoJobStagingDir();
  }

  @Test
  public void testUnknownSubmissionRetainsRegistrationWhenCancellationWriteConflicts()
      throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    RuntimeException submitFailure = new RuntimeException("response lost");
    when(jobExecutor.submitJob(any(), any())).thenThrow(submitFailure);
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenThrow(new OptimisticLockException("concurrent metadata update"));
    RuntimeException failure =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertSame(submitFailure, failure.getCause());
    verify(entityStore, times(3))
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
    verify(entityStore, never()).delete(any(), eq(Entity.EntityType.JOB));
    Assertions.assertTrue(jobManager.jobStagingDir(lastRegisteredJob().id()).isDirectory());
  }

  @Test
  public void testUnknownSubmissionRetainsOriginalFailureWhenStoreIsUnavailable() throws Exception {
    JobTemplateEntity template = newShellJobTemplateEntity("shell_job", "A shell job template");
    doReturn(template).when(jobManager).getJobTemplate(metalake, template.name());
    RuntimeException submitFailure = new RuntimeException("response lost");
    IOException storeFailure = new IOException("store unavailable");
    when(jobExecutor.submitJob(any(), any())).thenThrow(submitFailure);
    when(entityStore.update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any()))
        .thenThrow(storeFailure);
    RuntimeException failure =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> jobManager.runJob(metalake, template.name(), Collections.emptyMap()));
    Assertions.assertSame(submitFailure, failure.getCause());
    Assertions.assertSame(storeFailure, failure.getSuppressed()[0]);
    verify(entityStore, times(1))
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
    verify(entityStore, never()).delete(any(), eq(Entity.EntityType.JOB));
  }

  @Test
  public void testCancelJobRefreshesTerminalStatusAndTimestamps() throws Exception {
    allowMetalakeCheck();

    Instant queuedAt = Instant.now().minusSeconds(30);
    Instant startedAt = queuedAt.plusSeconds(2);
    Instant finishedAt = queuedAt.plusSeconds(10);

    // Owned job whose executor reports CANCELLED immediately after cancelJob().
    assertCancelRefreshesToTerminalStatus(
        "exec-cancel-immediate", JobHandle.Status.CANCELLED, queuedAt, startedAt, finishedAt, true);

    // Job that finished on its own right before cancelJob() landed keeps its finished status.
    assertCancelRefreshesToTerminalStatus(
        "exec-finished-first", JobHandle.Status.SUCCEEDED, queuedAt, startedAt, finishedAt, false);

    // Repeated cancelJob() on an already-CANCELLING job skips writing while still CANCELLING,
    // and persists CANCELLED once the executor reports it.
    Mockito.clearInvocations(entityStore, jobExecutor);
    JobEntity cancellingJob =
        newJobEntity("exec-repeat-cancel", JobHandle.Status.CANCELLING, queuedAt, queuedAt);
    AtomicReference<JobEntity> storedCancelling = stubStatefulEntityStoreUpdate(cancellingJob);
    doReturn(cancellingJob).when(jobManager).getJob(metalake, cancellingJob.name(), false);
    when(jobExecutor.getJobExecutionInfo(cancellingJob.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.CANCELLING));

    JobEntity stillCancelling = jobManager.cancelJob(metalake, cancellingJob.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, stillCancelling.status());
    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());

    when(jobExecutor.getJobExecutionInfo(cancellingJob.jobExecutionId()))
        .thenReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.CANCELLED)
                .withFinishedAt(finishedAt)
                .build());
    JobEntity nowCancelled = jobManager.cancelJob(metalake, cancellingJob.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLED, nowCancelled.status());
    Assertions.assertEquals(finishedAt.toEpochMilli(), nowCancelled.finishedAt());
    Assertions.assertEquals(JobHandle.Status.CANCELLED, storedCancelling.get().status());
  }

  @Test
  public void testCancelJobDoesNotRepeatCancelWhenExecutorStillReportsActive() throws IOException {
    allowMetalakeCheck();

    // An async executor may still report STARTED right after cancelJob() returns; the refresh
    // must neither invoke jobExecutor.cancelJob() a second time nor rewrite the CANCELLING entity.
    JobEntity job =
        newJobEntity("exec-async-cancel", JobHandle.Status.STARTED, Instant.now(), null);
    stubStatefulEntityStoreUpdate(job);
    doReturn(job).when(jobManager).getJob(metalake, job.name(), false);
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.STARTED));

    JobEntity result = jobManager.cancelJob(metalake, job.name());
    Assertions.assertEquals(JobHandle.Status.CANCELLING, result.status());
    verify(jobExecutor, times(1)).cancelJob(job.jobExecutionId());
    verify(jobExecutor, times(1)).getJobExecutionInfo(job.jobExecutionId());
    verify(entityStore, times(1))
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
  }

  @Test
  public void testCancelJobKeepsCancellingWhenRefreshFails() throws IOException {
    allowMetalakeCheck();

    JobEntity job =
        newJobEntity("exec-refresh-fail", JobHandle.Status.STARTED, Instant.now(), null);
    stubStatefulEntityStoreUpdate(job);
    doReturn(job).when(jobManager).getJob(metalake, job.name(), false);
    RuntimeException queryFailure = new RuntimeException("executor unreachable");
    when(jobExecutor.getJobExecutionInfo(job.jobExecutionId())).thenThrow(queryFailure);

    AtomicReference<JobEntity> result = new AtomicReference<>();
    List<LogEvent> logs = captureLogs(() -> result.set(jobManager.cancelJob(metalake, job.name())));

    Assertions.assertEquals(JobHandle.Status.CANCELLING, result.get().status());
    assertRefreshFailureWarned(logs, job.name(), queryFailure);
  }

  @Test
  public void testDeleteJobTemplateRefreshesActiveJobsAndDeletesWhenAllFinished() throws Exception {
    allowMetalakeCheck();

    Instant queuedAt = Instant.now().minusSeconds(30);
    Instant startedAt = queuedAt.plusSeconds(1);
    Instant finishedAt = queuedAt.plusSeconds(5);
    JobEntity alreadyFinished =
        newJobEntity("exec-done", JobHandle.Status.SUCCEEDED, queuedAt, null);
    JobEntity startedJob = newJobEntity("exec-started", JobHandle.Status.STARTED, queuedAt, null);
    JobEntity cancellingJob =
        newJobEntity("exec-cancelling", JobHandle.Status.CANCELLING, queuedAt, null);

    doReturn(ImmutableList.of(alreadyFinished, startedJob, cancellingJob))
        .when(jobManager)
        .listJobs(metalake, Optional.of("shell_job"));
    AtomicReference<JobEntity> storedStarted = stubStatefulEntityStoreUpdate(startedJob);
    AtomicReference<JobEntity> storedCancelling = stubStatefulEntityStoreUpdate(cancellingJob);
    when(jobExecutor.getJobExecutionInfo(startedJob.jobExecutionId()))
        .thenAnswer(
            invocation -> {
              assertTreeLockNotHeld();
              return JobExecutionInfo.builder()
                  .withStatus(JobHandle.Status.SUCCEEDED)
                  .withStartedAt(startedAt)
                  .withFinishedAt(finishedAt)
                  .build();
            });
    when(jobExecutor.getJobExecutionInfo(cancellingJob.jobExecutionId()))
        .thenReturn(
            JobExecutionInfo.builder()
                .withStatus(JobHandle.Status.CANCELLED)
                .withFinishedAt(finishedAt)
                .build());
    doReturn(true)
        .when(entityStore)
        .delete(
            NameIdentifierUtil.ofJobTemplate(metalake, "shell_job"),
            Entity.EntityType.JOB_TEMPLATE);

    Assertions.assertTrue(jobManager.deleteJobTemplate(metalake, "shell_job"));

    verify(jobExecutor, never()).getJobExecutionInfo(alreadyFinished.jobExecutionId());
    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, storedStarted.get().status());
    Assertions.assertEquals(startedAt.toEpochMilli(), storedStarted.get().startedAt());
    Assertions.assertEquals(finishedAt.toEpochMilli(), storedStarted.get().finishedAt());
    Assertions.assertEquals(JobHandle.Status.CANCELLED, storedCancelling.get().status());
    Assertions.assertEquals(finishedAt.toEpochMilli(), storedCancelling.get().finishedAt());
    verify(entityStore, times(1))
        .delete(
            NameIdentifierUtil.ofJobTemplate(metalake, "shell_job"),
            Entity.EntityType.JOB_TEMPLATE);
  }

  @Test
  public void testDeleteJobTemplateStopsAtFirstStillActiveJob() throws IOException {
    allowMetalakeCheck();

    Instant queuedAt = Instant.now().minusSeconds(30);
    JobEntity firstFinished = newJobEntity("exec-1", JobHandle.Status.STARTED, queuedAt, null);
    JobEntity stillRunning =
        newStartedJobEntity("exec-2", queuedAt, queuedAt.plusSeconds(1).toEpochMilli());
    JobEntity unvisited = newJobEntity("exec-3", JobHandle.Status.STARTED, queuedAt, null);

    doReturn(ImmutableList.of(firstFinished, stillRunning, unvisited))
        .when(jobManager)
        .listJobs(metalake, Optional.of("shell_job"));
    AtomicReference<JobEntity> storedFirst = stubStatefulEntityStoreUpdate(firstFinished);
    when(jobExecutor.getJobExecutionInfo(firstFinished.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.SUCCEEDED));
    when(jobExecutor.getJobExecutionInfo(stillRunning.jobExecutionId()))
        .thenReturn(JobExecutionInfo.of(JobHandle.Status.STARTED));

    Assertions.assertThrows(
        InUseException.class, () -> jobManager.deleteJobTemplate(metalake, "shell_job"));

    Assertions.assertEquals(JobHandle.Status.SUCCEEDED, storedFirst.get().status());
    verify(jobExecutor, times(1)).getJobExecutionInfo(stillRunning.jobExecutionId());
    verify(entityStore, never())
        .update(
            eq(NameIdentifierUtil.ofJob(metalake, stillRunning.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any());
    verify(jobExecutor, never()).getJobExecutionInfo(unvisited.jobExecutionId());
    verify(entityStore, never()).delete(any(), eq(Entity.EntityType.JOB_TEMPLATE));
  }

  @Test
  public void testDeleteJobTemplateSkipsPendingAndUnownedJobsAndHandlesRefreshFailure()
      throws IOException {
    allowMetalakeCheck();

    Instant queuedAt = Instant.now().minusSeconds(10);

    // Pending submission is skipped without querying ownsJob() or getJobExecutionInfo().
    JobEntity pendingJob =
        newJobEntity(
            1L,
            JobManager.pendingSubmissionExecutionId(1L),
            JobHandle.Status.QUEUED,
            queuedAt,
            null);
    doReturn(ImmutableList.of(pendingJob))
        .when(jobManager)
        .listJobs(metalake, Optional.of("shell_job"));
    Assertions.assertThrows(
        InUseException.class, () -> jobManager.deleteJobTemplate(metalake, "shell_job"));
    verify(jobExecutor, never()).ownsJob(any());
    verify(jobExecutor, never()).getJobExecutionInfo(any());

    // Job owned by another server is skipped without querying getJobExecutionInfo().
    JobEntity unownedJob =
        newJobEntity("local-job-other-1", JobHandle.Status.STARTED, queuedAt, null);
    when(jobExecutor.ownsJob(unownedJob.jobExecutionId())).thenReturn(false);
    doReturn(ImmutableList.of(unownedJob))
        .when(jobManager)
        .listJobs(metalake, Optional.of("shell_job"));
    Assertions.assertThrows(
        InUseException.class, () -> jobManager.deleteJobTemplate(metalake, "shell_job"));
    verify(jobExecutor, never()).getJobExecutionInfo(unownedJob.jobExecutionId());

    // Executor query failure is logged, keeps the stored active status, and fails with
    // InUseException.
    JobEntity failingJob = newJobEntity("exec-failing", JobHandle.Status.STARTED, queuedAt, null);
    when(jobExecutor.ownsJob(failingJob.jobExecutionId())).thenReturn(true);
    RuntimeException queryFailure = new RuntimeException("runner unavailable");
    when(jobExecutor.getJobExecutionInfo(failingJob.jobExecutionId())).thenThrow(queryFailure);
    doReturn(ImmutableList.of(failingJob))
        .when(jobManager)
        .listJobs(metalake, Optional.of("shell_job"));

    List<LogEvent> logs =
        captureLogs(
            () ->
                Assertions.assertThrows(
                    InUseException.class,
                    () -> jobManager.deleteJobTemplate(metalake, "shell_job")));
    assertRefreshFailureWarned(logs, failingJob.name(), queryFailure);
    verify(entityStore, never()).delete(any(), eq(Entity.EntityType.JOB_TEMPLATE));
  }

  @Test
  public void testGetJobAndListJobsDoNotRefreshStatus() throws IOException {
    allowMetalakeCheck();

    JobEntity activeJob =
        newJobEntity("exec-active", JobHandle.Status.STARTED, Instant.now(), null);
    when(entityStore.get(
            NameIdentifierUtil.ofJob(metalake, activeJob.name()),
            Entity.EntityType.JOB,
            JobEntity.class))
        .thenReturn(activeJob);
    when(entityStore.list(NamespaceUtil.ofJob(metalake), JobEntity.class, Entity.EntityType.JOB))
        .thenReturn(ImmutableList.of(activeJob));
    when(jobExecutor.getJobStdout(eq(activeJob.jobExecutionId()), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(jobExecutor.getJobStderr(eq(activeJob.jobExecutionId()), anyInt(), anyInt()))
        .thenReturn(Collections.emptyList());

    Assertions.assertEquals(
        JobHandle.Status.STARTED, jobManager.getJob(metalake, activeJob.name(), false).status());
    Assertions.assertEquals(
        JobHandle.Status.STARTED, jobManager.getJob(metalake, activeJob.name(), true).status());
    Assertions.assertEquals(
        ImmutableList.of(activeJob), jobManager.listJobs(metalake, Optional.empty()));
    verify(jobExecutor, never()).getJobExecutionInfo(any());
    verify(entityStore, never())
        .update(any(), eq(JobEntity.class), eq(Entity.EntityType.JOB), any());
  }

  private void allowMetalakeCheck() {
    mockedMetalake
        .when(() -> MetalakeManager.checkMetalake(metalakeIdent, entityStore))
        .thenAnswer(a -> null);
  }

  private void assertCancelRefreshesToTerminalStatus(
      String executionId,
      JobHandle.Status observedStatus,
      Instant queuedAt,
      Instant startedAt,
      Instant finishedAt,
      boolean verifyNoTreeLock)
      throws IOException {
    JobEntity runningJob = newJobEntity(executionId, JobHandle.Status.STARTED, queuedAt, null);
    AtomicReference<JobEntity> stored = stubStatefulEntityStoreUpdate(runningJob);
    doReturn(runningJob).when(jobManager).getJob(metalake, runningJob.name(), false);
    when(jobExecutor.getJobExecutionInfo(runningJob.jobExecutionId()))
        .thenAnswer(
            invocation -> {
              if (verifyNoTreeLock) {
                assertTreeLockNotHeld();
              }
              return JobExecutionInfo.builder()
                  .withStatus(observedStatus)
                  .withStartedAt(startedAt)
                  .withFinishedAt(finishedAt)
                  .build();
            });

    JobEntity refreshed = jobManager.cancelJob(metalake, runningJob.name());
    Assertions.assertEquals(observedStatus, refreshed.status());
    Assertions.assertEquals(startedAt.toEpochMilli(), refreshed.startedAt());
    Assertions.assertEquals(finishedAt.toEpochMilli(), refreshed.finishedAt());
    Assertions.assertEquals(observedStatus, stored.get().status());
  }

  private static void assertRefreshFailureWarned(
      List<LogEvent> logs, String jobName, Throwable failure) {
    Assertions.assertTrue(
        logs.stream()
            .anyMatch(
                event ->
                    Level.WARN.equals(event.getLevel())
                        && event.getThrown() == failure
                        && event.getMessage().getFormattedMessage().contains(jobName)),
        "Expected a warning log for the failed refresh");
  }

  @SuppressWarnings("unchecked")
  private AtomicReference<JobEntity> stubStatefulEntityStoreUpdate(JobEntity initialJob)
      throws IOException {
    AtomicReference<JobEntity> current = new AtomicReference<>(initialJob);
    when(entityStore.update(
            eq(NameIdentifierUtil.ofJob(metalake, initialJob.name())),
            eq(JobEntity.class),
            eq(Entity.EntityType.JOB),
            any()))
        .thenAnswer(
            invocation -> {
              Function<JobEntity, JobEntity> updater = invocation.getArgument(3);
              JobEntity updated = updater.apply(current.get());
              current.set(updated);
              return updated;
            });
    return current;
  }

  // Any held tree lock holds at least a READ lock on the root, so acquiring the root WRITE lock
  // from another thread only succeeds when the calling thread holds no tree lock at all.
  private static void assertTreeLockNotHeld() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Assertions.assertTrue(
          executor
              .submit(() -> TreeLockUtils.doWithRootTreeLock(LockType.WRITE, () -> true))
              .get(5, TimeUnit.SECONDS));
    } finally {
      executor.shutdownNow();
    }
  }
}
