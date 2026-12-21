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

import static org.apache.gravitino.metalake.MetalakeManager.checkMetalake;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.OwnerDispatcher;
import org.apache.gravitino.connector.job.JobContext;
import org.apache.gravitino.connector.job.JobExecutionInfo;
import org.apache.gravitino.connector.job.JobExecutor;
import org.apache.gravitino.connector.job.JobSubmissionRejectedException;
import org.apache.gravitino.dto.job.JobTemplateDTO;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.exceptions.InUseException;
import org.apache.gravitino.exceptions.JobTemplateAlreadyExistsException;
import org.apache.gravitino.exceptions.MetalakeNotInUseException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchJobException;
import org.apache.gravitino.exceptions.NoSuchJobTemplateException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NonEmptyEntityException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.lock.TreeLockUtils;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.JobEntity;
import org.apache.gravitino.meta.JobTemplateEntity;
import org.apache.gravitino.metalake.MetalakeManager;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class JobManager implements JobOperationDispatcher {

  private static final Logger LOG = LoggerFactory.getLogger(JobManager.class);

  // How far a time reported by the job executor may be ahead of Gravitino's clock. It tolerates the
  // clock of the job runner being ahead, while dropping obviously invalid times.
  private static final Duration MAX_REPORTED_TIME_AHEAD = Duration.ofDays(1);

  // A job's staging directory is <stagingDir>/job-runs/job-<id>, derived from the job id alone:
  // template and metalake names can change after the job runs, so a path built from them can't be
  // rebuilt at cleanup time. The name contains '-', which metalake names can't, so it never
  // collides with a metalake directory of the legacy <stagingDir>/<metalake>/<template>/job-<id>
  // layout.
  private static final String JOB_RUNS_DIR_NAME = "job-runs";

  private static final Pattern JOB_DIR_PATTERN =
      Pattern.compile(Pattern.quote(JobHandle.JOB_ID_PREFIX) + "\\d+");

  // Bounds how deep a legacy staging directory is looked up below a job template's first path
  // element. A template name nested deeper than this keeps its directory, which is better than
  // walking an unrelated directory tree an operator put in the staging directory.
  private static final int LEGACY_JOB_STAGING_DIR_MAX_DEPTH = 16;

  private static final long JOB_STAGING_DIR_CLEANUP_MIN_TIME_IN_MS = 600 * 1000L; // 10 minute

  private static final long JOB_STATUS_PULL_MIN_INTERVAL_IN_MS = 60 * 1000L; // 1 minute

  // A live owner of a node local job cancels it at its next status pull, and records it as
  // CANCELLED at the pull after the process exits, so it answers a cancellation within about two
  // pull intervals plus the time the process takes to exit. A job still CANCELLING after this many
  // pull intervals is considered left behind by an owner that has exited. This assumes all servers
  // use the same pull interval and have their clocks in sync, and that a cancelled process exits
  // within one pull interval, i.e. gravitino.jobExecutor.local.cancelForceKillDelayInMs is shorter
  // than it, which holds for the recommended intervals of 1 minute or more. Otherwise a job may be
  // marked as CANCELLED while its process is still exiting, after its owner has already asked it to
  // stop.
  private static final int CANCELLATION_TIMEOUT_IN_PULL_INTERVALS = 3;

  // How many of the jobs whose status pull failed are named in the log of a poll.
  private static final int MAX_LOGGED_FAILED_JOBS = 5;

  // A job is registered with this placeholder execution id before it is handed to the job
  // executor, and gets the real one once the submission returns. The placeholder is unique per job,
  // as the execution id is part of a unique key, and is never handed to the job executor.
  private static final String PENDING_SUBMISSION_EXECUTION_ID_PREFIX = "pending-submission:";

  // A submission normally returns in seconds. A job whose submission is still not recorded after
  // this many pull intervals is considered left behind, e.g. by a server that exited while
  // submitting it, and is reconciled with the job executor.
  private static final int SUBMISSION_TIMEOUT_IN_PULL_INTERVALS = 3;

  private static final int SUBMISSION_WRITE_MAX_ATTEMPTS = 3;

  private final EntityStore entityStore;

  private final File stagingDir;

  private final JobExecutor jobExecutor;

  private final IdGenerator idGenerator;

  private final long jobStagingDirKeepTimeInMs;

  private final int jobOutputMaxLines;

  private final int jobOutputMaxBytes;

  private final long cancellationTimeoutInMs;

  private final long submissionTimeoutInMs;

  // Whether the job executor implements findSubmittedJob(), so a job whose submission outcome is
  // unknown can be recovered rather than removed.
  private final boolean findsSubmittedJobs;

  // The ids of the jobs this server is submitting. The status pull of this server leaves them to
  // their submission however long it takes, only the other servers settle them once it times out.
  private final Set<Long> jobsBeingSubmitted = ConcurrentHashMap.newKeySet();

  @VisibleForTesting final ScheduledExecutorService cleanUpExecutor;

  @VisibleForTesting final ScheduledExecutorService statusPullExecutor;

  public JobManager(Config config, EntityStore entityStore, IdGenerator idGenerator) {
    this(config, entityStore, idGenerator, JobExecutorFactory.create(config));
  }

  @VisibleForTesting
  JobManager(
      Config config, EntityStore entityStore, IdGenerator idGenerator, JobExecutor jobExecutor) {
    this.entityStore = entityStore;
    this.jobExecutor = jobExecutor;
    this.findsSubmittedJobs =
        JobExecutorFactory.implementsMethod(
            jobExecutor.getClass(), "findSubmittedJob", JobContext.class, JobTemplate.class);
    this.idGenerator = idGenerator;

    String stagingDirPath = config.get(Configs.JOB_STAGING_DIR);
    this.stagingDir = new File(stagingDirPath);
    if (stagingDir.exists()) {
      if (!stagingDir.isDirectory()) {
        throw new IllegalArgumentException(
            String.format("Staging directory %s exists but is not a directory", stagingDirPath));
      }

      if (!(stagingDir.canExecute() && stagingDir.canRead() && stagingDir.canWrite())) {
        throw new IllegalArgumentException(
            String.format("Staging directory %s is not accessible", stagingDirPath));
      }
    } else {
      try {
        Files.createDirectories(stagingDir.toPath());
      } catch (IOException e) {
        throw new IllegalArgumentException(
            String.format("Failed to create staging directory %s", stagingDirPath), e);
      }
    }

    this.jobStagingDirKeepTimeInMs = config.get(Configs.JOB_STAGING_DIR_KEEP_TIME_IN_MS);
    if (jobStagingDirKeepTimeInMs < JOB_STAGING_DIR_CLEANUP_MIN_TIME_IN_MS) {
      LOG.warn(
          "The job staging directory keep time is set to {} ms, the number is too small, "
              + "which will cause frequent cleanup, please set it to a value larger than {} if "
              + "you're not using it to do the test.",
          jobStagingDirKeepTimeInMs,
          JOB_STAGING_DIR_CLEANUP_MIN_TIME_IN_MS);
    }

    this.jobOutputMaxLines = config.get(Configs.JOB_OUTPUT_MAX_LINES);
    this.jobOutputMaxBytes = config.get(Configs.JOB_OUTPUT_MAX_BYTES);

    this.cleanUpExecutor =
        Executors.newSingleThreadScheduledExecutor(
            runnable -> {
              Thread thread = new Thread(runnable, "job-staging-dir-cleanup");
              thread.setDaemon(true);
              return thread;
            });
    long scheduleInterval = jobStagingDirKeepTimeInMs / 10;
    Preconditions.checkArgument(
        scheduleInterval != 0,
        "The schedule interval for "
            + "job staging directory cleanup cannot be zero, please set the job staging directory "
            + "keep time to a value larger than %s ms",
        JOB_STAGING_DIR_CLEANUP_MIN_TIME_IN_MS);

    cleanUpExecutor.scheduleAtFixedRate(
        this::cleanUpStagingDirs, scheduleInterval, scheduleInterval, TimeUnit.MILLISECONDS);

    long jobStatusPullIntervalInMs = config.get(Configs.JOB_STATUS_PULL_INTERVAL_IN_MS);
    if (jobStatusPullIntervalInMs < JOB_STATUS_PULL_MIN_INTERVAL_IN_MS) {
      LOG.warn(
          "The job status pull interval is set to {} ms, the number is too small, "
              + "which will cause frequent job status pull from external job executor, please set "
              + "it to a value larger than {} if you're not using it to do the test.",
          jobStatusPullIntervalInMs,
          JOB_STATUS_PULL_MIN_INTERVAL_IN_MS);
    }
    this.cancellationTimeoutInMs =
        jobStatusPullIntervalInMs * CANCELLATION_TIMEOUT_IN_PULL_INTERVALS;
    this.submissionTimeoutInMs = jobStatusPullIntervalInMs * SUBMISSION_TIMEOUT_IN_PULL_INTERVALS;
    this.statusPullExecutor =
        Executors.newSingleThreadScheduledExecutor(
            runnable -> {
              Thread thread = new Thread(runnable, "job-status-pull");
              thread.setDaemon(true);
              return thread;
            });
    statusPullExecutor.scheduleAtFixedRate(
        this::pullAndUpdateJobStatus,
        jobStatusPullIntervalInMs,
        jobStatusPullIntervalInMs,
        TimeUnit.MILLISECONDS);
  }

  @Override
  public List<JobTemplateEntity> listJobTemplates(String metalake) {
    checkMetalake(NameIdentifierUtil.ofMetalake(metalake), entityStore);

    Namespace jobTemplateNs = NamespaceUtil.ofJobTemplate(metalake);
    return TreeLockUtils.doWithTreeLock(
        NameIdentifier.of(jobTemplateNs.levels()),
        LockType.READ,
        () -> {
          try {
            return entityStore.list(
                jobTemplateNs, JobTemplateEntity.class, Entity.EntityType.JOB_TEMPLATE);
          } catch (IOException ioe) {
            throw new RuntimeException(ioe);
          }
        });
  }

  @Override
  public void registerJobTemplate(String metalake, JobTemplateEntity jobTemplateEntity)
      throws JobTemplateAlreadyExistsException {
    checkMetalake(NameIdentifierUtil.ofMetalake(metalake), entityStore);
    // Fail on malformed placeholders now rather than on every job run.
    JobTemplateResolver.validate(jobTemplateEntity);

    NameIdentifier jobTemplateIdent =
        NameIdentifierUtil.ofJobTemplate(metalake, jobTemplateEntity.name());
    TreeLockUtils.doWithTreeLock(
        jobTemplateIdent,
        LockType.WRITE,
        () -> {
          try {
            entityStore.put(jobTemplateEntity, false /* overwrite */);
            return null;
          } catch (EntityAlreadyExistsException e) {
            throw new JobTemplateAlreadyExistsException(
                "Job template with name %s under metalake %s already exists",
                jobTemplateEntity.name(), metalake);
          } catch (NoSuchEntityException e) {
            throw new NoSuchMetalakeException(e, "Metalake %s does not exist", metalake);
          } catch (IOException ioe) {
            throw new RuntimeException(ioe);
          }
        });
  }

  @Override
  public JobTemplateEntity getJobTemplate(String metalake, String jobTemplateName)
      throws NoSuchJobTemplateException {
    checkMetalake(NameIdentifierUtil.ofMetalake(metalake), entityStore);

    NameIdentifier jobTemplateIdent = NameIdentifierUtil.ofJobTemplate(metalake, jobTemplateName);
    return TreeLockUtils.doWithTreeLock(
        jobTemplateIdent,
        LockType.READ,
        () -> {
          try {
            return entityStore.get(
                jobTemplateIdent, Entity.EntityType.JOB_TEMPLATE, JobTemplateEntity.class);
          } catch (NoSuchEntityException e) {
            throw new NoSuchJobTemplateException(
                "Job template with name %s under metalake %s does not exist",
                jobTemplateName, metalake);
          } catch (IOException ioe) {
            throw new RuntimeException(ioe);
          }
        });
  }

  @Override
  public boolean deleteJobTemplate(String metalake, String jobTemplateName) throws InUseException {
    checkMetalake(NameIdentifierUtil.ofMetalake(metalake), entityStore);

    List<JobEntity> jobs;
    try {
      jobs = listJobs(metalake, Optional.of(jobTemplateName));
    } catch (NoSuchJobTemplateException e) {
      // If the job template does not exist, we can safely return false.
      return false;
    }

    // A job the status pull still records as active may have ended since, e.g. a cancelled one, so
    // its current status is checked first. Checking stops at the first job that is still active,
    // as the job template can't be deleted anyway.
    boolean hasActiveJobs = false;
    for (JobEntity job : jobs) {
      if (!isFinishedStatus(refreshJobStatus(metalake, job).status())) {
        hasActiveJobs = true;
        break;
      }
    }
    if (hasActiveJobs) {
      throw new InUseException(
          "Job template %s under metalake %s has active jobs associated with it",
          jobTemplateName, metalake);
    }

    // Delete the job template entity as well as all the jobs associated with it.
    boolean deleted =
        TreeLockUtils.doWithTreeLock(
            NameIdentifier.of(NamespaceUtil.ofJobTemplate(metalake).levels()),
            LockType.WRITE,
            () -> {
              try {
                return entityStore.delete(
                    NameIdentifierUtil.ofJobTemplate(metalake, jobTemplateName),
                    Entity.EntityType.JOB_TEMPLATE);
              } catch (NonEmptyEntityException e) {
                throw new InUseException(
                    "Job template %s under metalake %s has active jobs associated with it",
                    jobTemplateName, metalake);
              } catch (IOException ioe) {
                throw new RuntimeException(ioe);
              }
            });
    if (!deleted) {
      return false;
    }

    // Only remove directories belonging to the observed jobs. A same-name template can be
    // recreated after the metadata transaction commits, so a legacy template directory is not ours
    // to delete.
    for (JobEntity job : jobs) {
      try {
        deleteJobStagingDir(job);
      } catch (IOException e) {
        LOG.error("Failed to delete the staging directory of job {}", job.name(), e);
      }
    }

    return true;
  }

  @Override
  public JobTemplateEntity alterJobTemplate(
      String metalake, String jobTemplateName, JobTemplateChange... changes)
      throws NoSuchJobTemplateException,
          JobTemplateAlreadyExistsException,
          IllegalArgumentException {
    checkMetalake(NameIdentifierUtil.ofMetalake(metalake), entityStore);

    Optional<String> newName =
        Arrays.stream(changes)
            .filter(c -> c instanceof JobTemplateChange.RenameJobTemplate)
            .map(c -> ((JobTemplateChange.RenameJobTemplate) c).getNewName())
            .reduce((first, second) -> second);

    NameIdentifier jobTemplateIdent = NameIdentifierUtil.ofJobTemplate(metalake, jobTemplateName);
    return TreeLockUtils.doWithTreeLock(
        jobTemplateIdent,
        LockType.READ, // Use READ lock because the update method in JobTemplateMetaService will
        // handle the update transactionally and update with a new version number. So we don't
        // have to use a WRITE lock here.
        () -> {
          try {
            return entityStore.update(
                jobTemplateIdent,
                JobTemplateEntity.class,
                Entity.EntityType.JOB_TEMPLATE,
                jobTemplateEntity ->
                    updateJobTemplateEntity(jobTemplateIdent, jobTemplateEntity, changes));
          } catch (NoSuchEntityException e) {
            throw new NoSuchJobTemplateException(
                "Job template with name %s under metalake %s does not exist",
                jobTemplateName, metalake);
          } catch (IOException ioe) {
            throw new RuntimeException(ioe);
          } catch (EntityAlreadyExistsException e) {
            // If the EntityAlreadyExistsException is thrown, it means the new name already exists.
            // So there should be a rename change, and the new name should be present.
            String conflictName =
                newName.orElseThrow(
                    () ->
                        new IllegalStateException(
                            "Job template already exists without a rename change", e));
            throw new JobTemplateAlreadyExistsException(
                e,
                "Failed to rename job template %s to %s under metalake %s, a job template named "
                    + "%s already exists",
                jobTemplateName,
                conflictName,
                metalake,
                conflictName);
          }
        });
  }

  @Override
  public List<JobEntity> listJobs(String metalake, Optional<String> jobTemplateName)
      throws NoSuchJobTemplateException {
    checkMetalake(NameIdentifierUtil.ofMetalake(metalake), entityStore);

    Namespace jobNs = NamespaceUtil.ofJob(metalake);
    return TreeLockUtils.doWithTreeLock(
        NameIdentifier.of(jobNs.levels()),
        LockType.READ,
        () -> {
          try {
            // If jobTemplateName is present, check if the job template exists, will throw an
            // exception if the job template does not exist.
            jobTemplateName.ifPresent(s -> getJobTemplate(metalake, s));

            List<JobEntity> jobEntities;
            if (jobTemplateName.isPresent()) {
              NameIdentifier jobTemplateIdent =
                  NameIdentifierUtil.ofJobTemplate(metalake, jobTemplateName.get());

              // If jobTemplateName is present, we need to list the jobs associated with the job.
              // Using a mock namespace from job template identifier to get the jobs associated
              // with job template.
              String[] elements =
                  ArrayUtils.add(jobTemplateIdent.namespace().levels(), jobTemplateIdent.name());
              Namespace jobTemplateIdentNs = Namespace.of(elements);

              // Lock the job template to ensure no concurrent modifications/deletions
              jobEntities =
                  TreeLockUtils.doWithTreeLock(
                      jobTemplateIdent,
                      LockType.READ,
                      () ->
                          // List all the jobs associated with the job template
                          entityStore.list(
                              jobTemplateIdentNs, JobEntity.class, Entity.EntityType.JOB));
            } else {
              jobEntities = entityStore.list(jobNs, JobEntity.class, Entity.EntityType.JOB);
            }
            return jobEntities;

          } catch (IOException ioe) {
            throw new RuntimeException(ioe);
          }
        });
  }

  @Override
  public JobEntity getJob(
      String metalake, String jobId, boolean includeOutput, Integer maxLines, Integer maxBytes)
      throws NoSuchJobException {
    checkMetalake(NameIdentifierUtil.ofMetalake(metalake), entityStore);

    NameIdentifier jobIdent = NameIdentifierUtil.ofJob(metalake, jobId);
    JobEntity entity =
        TreeLockUtils.doWithTreeLock(
            jobIdent,
            LockType.READ,
            () -> {
              try {
                return entityStore.get(jobIdent, Entity.EntityType.JOB, JobEntity.class);
              } catch (NoSuchEntityException e) {
                throw new NoSuchJobException(
                    "Job with ID %s under metalake %s does not exist", jobId, metalake);
              } catch (IOException ioe) {
                throw new RuntimeException(ioe);
              }
            });

    // The status pull may not have recorded the current status of the job yet, e.g. a job that
    // was cancelled or has finished since the last pull.
    entity = refreshJobStatus(metalake, entity);

    // A job whose submission is not recorded yet has no execution, so no output either.
    if (!includeOutput || isPendingSubmission(entity)) {
      return entity;
    }

    // maxLines/maxBytes are only meaningful (and only validated) when output is actually
    // requested - per the documented contract, they're ignored entirely when includeOutput is
    // false, so an invalid value must not fail a plain getJob call that never uses them.
    Preconditions.checkArgument(
        maxLines == null || maxLines > 0, "maxLines must be positive if specified");
    Preconditions.checkArgument(
        maxBytes == null || maxBytes > 0, "maxBytes must be positive if specified");

    // A caller-specified maxLines/maxBytes can only narrow the globally configured cap, never
    // widen it - the global configuration remains a hard upper bound on the response size.
    int effectiveMaxLines = clampToGlobalMax(maxLines, jobOutputMaxLines);
    int effectiveMaxBytes = clampToGlobalMax(maxBytes, jobOutputMaxBytes);

    // The job entity's existence was already confirmed above via the entity store, which is the
    // durable source of truth. The executor's own bookkeeping for a job's output is best-effort
    // and can legitimately be unavailable while the entity still exists (e.g. LocalJobExecutor
    // can't reach the output of a job that ran on a server not sharing its staging directory),
    // so JobExecutor#getJobStdout/getJobStderr report a job unknown to the executor as
    // empty output rather than an error - it never means "job does not exist" at this point.
    List<String> stdout =
        jobExecutor.getJobStdout(entity.jobExecutionId(), effectiveMaxLines, effectiveMaxBytes);
    List<String> stderr =
        jobExecutor.getJobStderr(entity.jobExecutionId(), effectiveMaxLines, effectiveMaxBytes);
    if (stdout.isEmpty() && stderr.isEmpty() && LOG.isDebugEnabled()) {
      LOG.debug(
          "No output available for job {} under metalake {} - either it produced none, or the "
              + "job executor no longer has a record of it",
          jobId,
          metalake);
    }
    return entity.withOutput(stdout, stderr);
  }

  // A caller-specified value can only narrow the globally configured cap, never widen it -
  // null means "use the global default", and any non-null value is clamped to at most that
  // default so the global configuration always remains a hard upper bound.
  private static int clampToGlobalMax(Integer requested, int globalMax) {
    return requested == null ? globalMax : Math.min(requested, globalMax);
  }

  @Override
  public JobEntity runJob(String metalake, String jobTemplateName, Map<String, String> jobConf)
      throws NoSuchJobTemplateException {
    checkMetalake(NameIdentifierUtil.ofMetalake(metalake), entityStore);

    // Check if the job template exists, will throw NoSuchJobTemplateException if it does not exist.
    JobTemplateEntity jobTemplateEntity = getJobTemplate(metalake, jobTemplateName);

    // Reject a job with missing parameters before creating anything for it.
    JobTemplateResolver jobTemplateResolver = new JobTemplateResolver(jobTemplateEntity);
    jobTemplateResolver.checkJobConf(jobConf);

    // Create staging directory.
    long jobId = idGenerator.nextId();
    File jobStagingDir = jobStagingDir(jobId);
    try {
      Files.createDirectories(jobStagingDir.toPath());
    } catch (IOException e) {
      throw new RuntimeException(
          String.format("Failed to create staging directory %s for job %s", jobStagingDir, jobId),
          e);
    }

    // Create a JobTemplate by replacing the template parameters with the jobConf values. Its
    // resources are kept as URIs, the job executor decides how to handle them.
    JobTemplate jobTemplate;
    try {
      jobTemplate = jobTemplateResolver.resolve(jobConf);
    } catch (RuntimeException e) {
      deleteStagingDirOfUnsubmittedJob(jobStagingDir, jobId);
      throw e;
    }

    // Serialize the resolved (placeholder-replaced) job template so callers can later see exactly
    // what was submitted for execution, not just the original template. This is done before
    // submission so that a serialization failure never leaves a job running on the executor
    // without a corresponding JobEntity.
    JobTemplateDTO runtimeJobTemplateDTO =
        DTOConverters.toDTO(jobTemplate, DTOConverters.toDTO(jobTemplateEntity.auditInfo()));
    String runtimeJobTemplateJson;
    try {
      runtimeJobTemplateJson = JsonUtils.anyFieldMapper().writeValueAsString(runtimeJobTemplateDTO);
    } catch (JsonProcessingException e) {
      deleteStagingDirOfUnsubmittedJob(jobStagingDir, jobId);
      throw new RuntimeException("Failed to serialize the runtime job template", e);
    }

    // The job is queued once it is registered. Take the time before the submission, so that it is
    // never later than the time the job executor reports the job started, which can happen right
    // after the job is submitted.
    Instant queuedAt = Instant.now();

    // Register the job before handing it to the job executor, so that an execution is never left
    // running without a job, e.g. when the server exits right after the submission. Until the
    // submission is recorded, the job carries a placeholder execution id, and the status pull
    // settles it if the submission is not recorded in time.
    JobEntity pendingJobEntity =
        JobEntity.builder()
            .withId(jobId)
            .withJobExecutionId(pendingSubmissionExecutionId(jobId))
            .withJobTemplateName(jobTemplateName)
            .withStatus(JobHandle.Status.QUEUED)
            .withNamespace(NamespaceUtil.ofJob(metalake))
            .withAuditInfo(
                AuditInfo.builder()
                    .withCreator(PrincipalUtils.getCurrentPrincipal().getName())
                    .withCreateTime(queuedAt)
                    .build())
            // A newly submitted job is queued, not started or finished yet.
            .withStartedAt(0L)
            .withFinishedAt(0L)
            .withRuntimeJobTemplate(runtimeJobTemplateJson)
            .build();

    jobsBeingSubmitted.add(jobId);
    try {
      return registerAndSubmit(metalake, pendingJobEntity, jobTemplate, jobStagingDir);
    } finally {
      jobsBeingSubmitted.remove(jobId);
    }
  }

  private JobEntity registerAndSubmit(
      String metalake, JobEntity pendingJobEntity, JobTemplate jobTemplate, File jobStagingDir) {
    long jobId = pendingJobEntity.id();
    String jobTemplateName = pendingJobEntity.jobTemplateName();
    try {
      entityStore.put(pendingJobEntity, false /* overwrite */);
    } catch (NoSuchEntityException e) {
      deleteStagingDirOfUnsubmittedJob(jobStagingDir, jobId);
      throw new NoSuchJobTemplateException(
          e,
          "Job template with name %s under metalake %s does not exist",
          jobTemplateName,
          metalake);
    } catch (RuntimeException e) {
      // Nothing is submitted yet, so a conflict is reported as is and the caller can retry.
      deleteStagingDirOfUnsubmittedJob(jobStagingDir, jobId);
      throw e;
    } catch (IOException e) {
      deleteStagingDirOfUnsubmittedJob(jobStagingDir, jobId);
      throw new RuntimeException("Failed to register the job entity " + pendingJobEntity, e);
    }

    // Ownership must be durable before the external submission: recovery does not run the
    // original request's post hook. A failure here has no external side effect to recover.
    try {
      OwnerDispatcher owners = GravitinoEnv.getInstance().internalOwnerDispatcher();
      if (owners != null) {
        owners.setOwner(
            metalake,
            NameIdentifierUtil.toMetadataObject(
                pendingJobEntity.nameIdentifier(), Entity.EntityType.JOB),
            PrincipalUtils.getCurrentUserName(),
            Owner.Type.USER);
      }
    } catch (RuntimeException e) {
      deleteUnsubmittedJob(metalake, pendingJobEntity, jobStagingDir, e);
      throw e;
    }

    // Submit the job template to the job executor
    String jobExecutionId;
    try {
      jobExecutionId =
          jobExecutor.submitJob(new JobContext(jobId, metalake, jobStagingDir), jobTemplate);
    } catch (IllegalArgumentException | JobSubmissionRejectedException e) {
      // The job executor rejects the job because it cannot be launched, for example, a required
      // configuration is missing. Rethrow it as is so the caller gets the original reason.
      deleteUnsubmittedJob(metalake, pendingJobEntity, jobStagingDir, e);
      throw e;
    } catch (Exception e) {
      if (!findsSubmittedJobs) {
        // The job executor can't find an execution the submission may have left, so the
        // registration couldn't recover it. The job executor removes what it created instead.
        RuntimeException failure =
            new RuntimeException(
                String.format(
                    "Failed to submit job %s of job template %s for execution: %s",
                    pendingJobEntity.name(), jobTemplateName, e.getMessage()),
                e);
        deleteUnsubmittedJob(metalake, pendingJobEntity, jobStagingDir, failure);
        throw failure;
      }

      RuntimeException failure =
          new RuntimeException(
              String.format(
                  "Failed to submit job %s of job template %s for execution: %s. The outcome is"
                      + " unknown, so the job is kept and cancelled, and any execution found for it"
                      + " in the job executor is cancelled too. Check the job before retrying",
                  pendingJobEntity.name(), jobTemplateName, e.getMessage()),
              e);
      // A failed request is not proof that nothing was submitted. Keep the recovery anchor
      // and persist cancellation before returning the failure. Never replay the submission.
      markFailedSubmissionForCancellation(metalake, pendingJobEntity, null, failure);
      throw failure;
    }

    return recordSubmission(metalake, pendingJobEntity, jobExecutionId);
  }

  // Persists the cancellation of a job whose submission failed. The execution id, if the job
  // executor returned one, is recorded along with it, so the status pull keeps cancelling that
  // execution rather than settling the job when a lookup doesn't find it.
  private void markFailedSubmissionForCancellation(
      String metalake, JobEntity job, @Nullable String jobExecutionId, Exception failure) {
    NameIdentifier jobIdent = NameIdentifierUtil.ofJob(metalake, job.name());
    String execution =
        jobExecutionId == null
            ? "an execution of job id " + job.id()
            : "execution " + jobExecutionId;
    for (int attempt = 1; attempt <= SUBMISSION_WRITE_MAX_ATTEMPTS; attempt++) {
      try {
        TreeLockUtils.doWithTreeLock(
            jobIdent,
            LockType.WRITE,
            () ->
                entityStore.update(
                    jobIdent,
                    JobEntity.class,
                    Entity.EntityType.JOB,
                    latest ->
                        toCancellingJobEntity(
                            jobExecutionId == null
                                ? latest
                                : withSubmittedExecution(latest, jobExecutionId))));
        return;
      } catch (OptimisticLockException e) {
        failure.addSuppressed(e);
      } catch (NoSuchEntityException e) {
        // E.g. its metalake was dropped. Nothing is left to recover the execution with.
        LOG.error(
            "Job {} under metalake {} failed to be submitted or recorded and no longer exists, so"
                + " its cancellation can't be retried. Check the job executor for {}",
            job.name(),
            metalake,
            execution,
            failure);
        return;
      } catch (Exception e) {
        failure.addSuppressed(e);
        break;
      }
    }
    // The registration is still retained if the store cannot record the cancellation. Recovery
    // can at least track a found execution instead of leaving it unknown to Gravitino.
    LOG.error(
        "Job {} under metalake {} failed to be submitted or recorded and its cancellation could"
            + " not be recorded. The job registration is retained; check the job and {} before"
            + " retrying",
        job.name(),
        metalake,
        execution,
        failure);
  }

  private JobEntity recordSubmission(
      String metalake, JobEntity pendingJobEntity, String jobExecutionId) {
    NameIdentifier jobIdent = NameIdentifierUtil.ofJob(metalake, pendingJobEntity.name());
    Exception failure = null;
    JobEntity recorded = null;
    // entityStore.update() re-reads the job, so a conflict with a concurrent write, e.g. a
    // cancellation, succeeds when retried. The retries are bounded, a job that still can't be
    // recorded is settled by the status pull.
    for (int attempt = 1; attempt <= SUBMISSION_WRITE_MAX_ATTEMPTS; attempt++) {
      try {
        recorded =
            TreeLockUtils.doWithTreeLock(
                jobIdent,
                LockType.WRITE,
                () ->
                    entityStore.update(
                        jobIdent,
                        JobEntity.class,
                        Entity.EntityType.JOB,
                        latest -> withSubmittedExecution(latest, jobExecutionId)));
        break;
      } catch (OptimisticLockException e) {
        if (failure == null) {
          failure = e;
        } else if (failure != e) {
          failure.addSuppressed(e);
        }
      } catch (Exception e) {
        // The job is gone, e.g. its metalake was dropped, or the store failed.
        if (failure != null && failure != e) {
          e.addSuppressed(failure);
        }
        failure = e;
        break;
      }
    }

    if (recorded != null && jobExecutionId.equals(recorded.jobExecutionId())) {
      if (recorded.status() == JobHandle.Status.CANCELLING) {
        // The job was cancelled while it was being submitted, before it could be cancelled in the
        // job executor.
        cancelSubmittedExecution(recorded, jobExecutionId, null);
      }
      return recorded;
    }

    // The submission could not be recorded, or another server settled the job as its submission
    // took too long. Cancellation is asynchronous and cannot undo work that already finished, so
    // request it best-effort, but do not expose a retryable conflict after submitting an execution.
    String reason;
    if (recorded == null) {
      reason = "the submission could not be recorded";
    } else {
      String settledAs =
          isPendingSubmission(recorded)
              ? "marked it as " + recorded.status()
              : "recorded execution " + recorded.jobExecutionId() + " for it";
      reason =
          String.format(
              "another Gravitino server %s, as its submission took longer than %d ms. Make sure"
                  + " the job executor submits a job within three"
                  + " gravitino.job.statusPullIntervalInMs, and that all servers use the same"
                  + " interval and have their clocks in sync",
              settledAs, submissionTimeoutInMs);
    }
    RuntimeException registrationFailure =
        new RuntimeException(
            String.format(
                "Failed to register job %s after submitting execution %s: %s. Cancellation was"
                    + " attempted but the execution may already have run. Check the execution"
                    + " before retrying",
                pendingJobEntity.name(), jobExecutionId, reason),
            failure);
    LOG.warn(
        "Job {} was submitted as execution {} but {}, cancelling the execution",
        pendingJobEntity.name(),
        jobExecutionId,
        reason,
        failure);
    if (recorded == null && !(failure instanceof NoSuchEntityException)) {
      // The registration still anchors recovery even when recording the id conflicted. Persist
      // the cancellation intent with the known execution id, so a failed immediate cancellation is
      // retried even if the job executor can't look up the submission.
      markFailedSubmissionForCancellation(
          metalake, pendingJobEntity, jobExecutionId, registrationFailure);
    }
    cancelSubmittedExecution(pendingJobEntity, jobExecutionId, registrationFailure);
    throw registrationFailure;
  }

  // Records the execution of a job whose submission is still pending. A job whose submission was
  // settled by the status pull in the meantime, which keeps the placeholder execution id, is left
  // as is.
  private JobEntity withSubmittedExecution(JobEntity latestJobEntity, String jobExecutionId) {
    if (!isPendingSubmission(latestJobEntity) || isFinishedStatus(latestJobEntity.status())) {
      return latestJobEntity;
    }

    return JobEntity.builder()
        .withId(latestJobEntity.id())
        .withJobExecutionId(jobExecutionId)
        .withJobTemplateName(latestJobEntity.jobTemplateName())
        // The job stays QUEUED, or CANCELLING if it was cancelled while being submitted.
        .withStatus(latestJobEntity.status())
        .withNamespace(latestJobEntity.namespace())
        .withAuditInfo(latestJobEntity.auditInfo())
        .withStartedAt(latestJobEntity.startedAt())
        .withFinishedAt(latestJobEntity.finishedAt())
        .withRuntimeJobTemplate(latestJobEntity.runtimeJobTemplate())
        .build();
  }

  private void cancelSubmittedExecution(
      JobEntity job, String jobExecutionId, @Nullable Exception failure) {
    try {
      jobExecutor.cancelJob(jobExecutionId);
    } catch (NoSuchJobException e) {
      // Both the server submitting the job and the one reconciling it may cancel the execution.
      LOG.info("The execution {} of job {} is already gone", jobExecutionId, job.name());
    } catch (Exception cancelFailure) {
      LOG.error(
          "Failed to cancel the execution {} of job {}", jobExecutionId, job.name(), cancelFailure);
      if (failure != null) {
        failure.addSuppressed(cancelFailure);
      }
    }
  }

  // Only used when no execution was submitted, including owner-registration failure, or when the
  // job executor can't look up submissions. Never remove this recovery anchor for a submission
  // whose outcome is unknown if findSubmittedJob() could recover its execution.
  private void deleteUnsubmittedJob(
      String metalake, JobEntity pendingJobEntity, File jobStagingDir, Exception failure) {
    try {
      entityStore.delete(
          NameIdentifierUtil.ofJob(metalake, pendingJobEntity.name()), Entity.EntityType.JOB);
    } catch (Exception e) {
      failure.addSuppressed(e);
      LOG.warn(
          "Failed to delete unsubmitted job {}, settling its registration as FAILED",
          pendingJobEntity.name(),
          e);
      try {
        updateJobEntity(
            metalake,
            pendingJobEntity,
            latest ->
                toUpdatedStatusJobEntity(latest, JobExecutionInfo.of(JobHandle.Status.FAILED)));
      } catch (RuntimeException settleFailure) {
        failure.addSuppressed(settleFailure);
        LOG.warn(
            "Failed to settle unsubmitted job {}; its registration is retained",
            pendingJobEntity.name(),
            settleFailure);
      }
    }
    deleteStagingDirOfUnsubmittedJob(jobStagingDir, pendingJobEntity.id());
  }

  @VisibleForTesting
  static String pendingSubmissionExecutionId(long jobId) {
    return PENDING_SUBMISSION_EXECUTION_ID_PREFIX + jobId;
  }

  private static boolean isPendingSubmission(JobEntity job) {
    return job.jobExecutionId() != null
        && job.jobExecutionId().startsWith(PENDING_SUBMISSION_EXECUTION_ID_PREFIX);
  }

  @Override
  public JobEntity cancelJob(String metalake, String jobId) throws NoSuchJobException {
    checkMetalake(NameIdentifierUtil.ofMetalake(metalake), entityStore);

    // Retrieve the job entity, will throw NoSuchJobException if the job does not exist.
    JobEntity jobEntity = getJob(metalake, jobId, false);

    if (jobEntity.status() == JobHandle.Status.CANCELLED
        || jobEntity.status() == JobHandle.Status.SUCCEEDED
        || jobEntity.status() == JobHandle.Status.FAILED) {
      // Never change a terminal job or request its cancellation again.
      return jobEntity;
    }

    // Cancel the job using the job executor if this server owns the job. Otherwise, the job runs
    // on another server, so only mark it as CANCELLING below, and the owning server cancels it
    // when it pulls the job status next time. A job whose submission is not recorded yet is only
    // marked as CANCELLING, and its execution is cancelled once the submission is recorded.
    if (isPendingSubmission(jobEntity)) {
      LOG.info(
          "Job {} under metalake {} is being submitted, marking it as CANCELLING for its execution "
              + "to be cancelled once it is submitted",
          jobId,
          metalake);
    } else if (jobExecutor.ownsJob(jobEntity.jobExecutionId())) {
      try {
        jobExecutor.cancelJob(jobEntity.jobExecutionId());
      } catch (NoSuchJobException e) {
        // The job is lost by the job executor, mark it as CANCELLING and the status pull will
        // settle it as CANCELLED.
        LOG.warn(
            "Job {} with execution id {} under metalake {} is not found in the job executor, "
                + "marking it as CANCELLING",
            jobId,
            jobEntity.jobExecutionId(),
            metalake);
      } catch (Exception e) {
        throw new RuntimeException(
            String.format("Failed to cancel job with ID %s under metalake %s", jobId, metalake), e);
      }
    } else {
      LOG.info(
          "Job {} with execution id {} under metalake {} is owned by another job executor "
              + "instance, marking it as CANCELLING for the owner to cancel it",
          jobId,
          jobEntity.jobExecutionId(),
          metalake);
    }

    if (jobEntity.status() == JobHandle.Status.CANCELLING) {
      // The cancellation above is retried, but its durable intent and timeout must not be reset.
      return refreshJobStatus(metalake, jobEntity);
    }

    // Update the job status to CANCELING
    JobEntity cancellingJobEntity =
        TreeLockUtils.doWithTreeLock(
            NameIdentifierUtil.ofJob(metalake, jobId),
            LockType.WRITE,
            () -> {
              try {
                // entityStore.update() re-fetches the latest entity itself right before applying
                // the updater, rather than reusing the snapshot taken before the (potentially
                // slow) external cancel call above - a concurrent status poll could have persisted
                // a real startedAt/finishedAt in that gap, and carrying forward the stale snapshot
                // would clobber it back to the sentinel.
                return entityStore.update(
                    NameIdentifierUtil.ofJob(metalake, jobId),
                    JobEntity.class,
                    Entity.EntityType.JOB,
                    this::toCancellingJobEntity);
              } catch (NoSuchEntityException e) {
                throw new NoSuchJobException(
                    "Job with ID %s under metalake %s does not exist, this could be due to the job "
                        + "not existing or being deleted concurrently.",
                    jobId, metalake);
              } catch (IOException e) {
                throw new RuntimeException(
                    String.format(
                        "Failed to update job entity for job %s to CANCELING status", jobId),
                    e);
              }
            });

    // The submission was recorded after the job was read above, so the server submitting it has
    // seen it QUEUED and won't cancel it. Cancel it here, as nobody else would cancel it in a job
    // executor whose job state is not node local.
    if (isPendingSubmission(jobEntity)
        && !isPendingSubmission(cancellingJobEntity)
        && cancellingJobEntity.status() == JobHandle.Status.CANCELLING
        && jobExecutor.ownsJob(cancellingJobEntity.jobExecutionId())) {
      try {
        jobExecutor.cancelJob(cancellingJobEntity.jobExecutionId());
      } catch (NoSuchJobException e) {
        // The status pull settles it as CANCELLED.
        LOG.info(
            "The execution {} of job {} is already gone",
            cancellingJobEntity.jobExecutionId(),
            jobId);
      } catch (Exception e) {
        // The intent is durable, so the status pull retries this cancellation after a failure.
        throw new RuntimeException(
            String.format(
                "Job %s under metalake %s is marked as CANCELLING, but failed to cancel its"
                    + " execution %s, which was submitted meanwhile. The status pull will retry"
                    + " the cancellation; the cancel request can also be retried",
                jobId, metalake, cancellingJobEntity.jobExecutionId()),
            e);
      }
    }
    // The job executor may have ended the job already, e.g. a job that wasn't started yet, so the
    // job is reported as cancelled at once rather than after the next status pull.
    return refreshJobStatus(metalake, cancellingJobEntity);
  }

  private JobEntity toCancellingJobEntity(JobEntity latestJobEntity) {
    // The external cancel call happens before this locked update, so a concurrent status poll
    // can persist a terminal status (or another cancelJob() call can already have moved the job
    // to CANCELLING) in the gap between the pre-cancel snapshot and this re-fetch. Never regress
    // the latest entity out of a terminal state, or overwrite an already-CANCELLING one.
    if (isFinishedStatus(latestJobEntity.status())
        || latestJobEntity.status() == JobHandle.Status.CANCELLING) {
      return latestJobEntity;
    }

    return JobEntity.builder()
        .withId(latestJobEntity.id())
        .withJobExecutionId(latestJobEntity.jobExecutionId())
        .withJobTemplateName(latestJobEntity.jobTemplateName())
        .withStatus(JobHandle.Status.CANCELLING)
        .withNamespace(latestJobEntity.namespace())
        .withAuditInfo(
            AuditInfo.builder()
                .withCreator(latestJobEntity.auditInfo().creator())
                .withCreateTime(latestJobEntity.auditInfo().createTime())
                .withLastModifier(PrincipalUtils.getCurrentPrincipal().getName())
                .withLastModifiedTime(Instant.now())
                .build())
        // CANCELLING is not a terminal state; carry forward whatever startedAt/finishedAt the
        // job already had.
        .withStartedAt(latestJobEntity.startedAt())
        .withFinishedAt(latestJobEntity.finishedAt())
        // The runtime job template is fixed at job creation and never changes.
        .withRuntimeJobTemplate(latestJobEntity.runtimeJobTemplate())
        .build();
  }

  @Override
  public void close() throws IOException {
    try {
      jobExecutor.close();
    } finally {
      statusPullExecutor.shutdownNow();
      cleanUpExecutor.shutdownNow();
    }
  }

  @VisibleForTesting
  void pullAndUpdateJobStatus() {
    forEachInUseMetalake("job status pull", this::pullAndUpdateJobStatus);
  }

  @VisibleForTesting
  void cleanUpStagingDirs() {
    forEachInUseMetalake("job staging directory cleanup", this::cleanUpStagingDirs);
  }

  @VisibleForTesting
  JobTemplateEntity updateJobTemplateEntity(
      NameIdentifier jobTemplateIdent,
      JobTemplateEntity jobTemplateEntity,
      JobTemplateChange... changes) {
    String newName = jobTemplateEntity.name();
    String newComment = jobTemplateEntity.comment();
    JobTemplateEntity.Builder newTemplateBuilder = JobTemplateEntity.builder();
    JobTemplateEntity.TemplateContent.TemplateContentBuilder newTemplateContentBuilder =
        JobTemplateEntity.TemplateContent.builder()
            .withJobType(jobTemplateEntity.templateContent().jobType())
            .withExecutable(jobTemplateEntity.templateContent().executable())
            .withArguments(jobTemplateEntity.templateContent().arguments())
            .withEnvironments(jobTemplateEntity.templateContent().environments())
            .withCustomFields(jobTemplateEntity.templateContent().customFields())
            .withScripts(jobTemplateEntity.templateContent().scripts())
            .withClassName(jobTemplateEntity.templateContent().className())
            .withJars(jobTemplateEntity.templateContent().jars())
            .withFiles(jobTemplateEntity.templateContent().files())
            .withArchives(jobTemplateEntity.templateContent().archives())
            .withConfigs(jobTemplateEntity.templateContent().configs());

    for (JobTemplateChange change : changes) {
      if (change instanceof JobTemplateChange.RenameJobTemplate) {
        newName = ((JobTemplateChange.RenameJobTemplate) change).getNewName();

      } else if (change instanceof JobTemplateChange.UpdateJobTemplateComment) {
        newComment = ((JobTemplateChange.UpdateJobTemplateComment) change).getNewComment();

      } else if (change instanceof JobTemplateChange.UpdateJobTemplate) {
        JobTemplateEntity.TemplateContent oldTemplateContent = jobTemplateEntity.templateContent();
        JobTemplateChange.TemplateUpdate templateUpdate =
            ((JobTemplateChange.UpdateJobTemplate) change).getTemplateUpdate();
        newTemplateContentBuilder
            .withJobType(oldTemplateContent.jobType())
            .withExecutable(
                updatedValue(
                    oldTemplateContent.executable(),
                    Optional.ofNullable(templateUpdate.getNewExecutable())))
            .withArguments(
                updatedValue(
                    oldTemplateContent.arguments(),
                    Optional.ofNullable(templateUpdate.getNewArguments())))
            .withEnvironments(
                updatedValue(
                    oldTemplateContent.environments(),
                    Optional.ofNullable(templateUpdate.getNewEnvironments())))
            .withCustomFields(
                updatedValue(
                    oldTemplateContent.customFields(),
                    Optional.ofNullable(templateUpdate.getNewCustomFields())));

        if (templateUpdate instanceof JobTemplateChange.ShellTemplateUpdate) {
          Preconditions.checkArgument(
              jobTemplateEntity.templateContent().jobType() == JobTemplate.JobType.SHELL,
              "Job template %s is not a shell job template, cannot update to shell template",
              jobTemplateIdent.name());

          JobTemplateChange.ShellTemplateUpdate shellUpdate =
              (JobTemplateChange.ShellTemplateUpdate) templateUpdate;
          newTemplateContentBuilder.withScripts(
              updatedValue(
                  oldTemplateContent.scripts(), Optional.ofNullable(shellUpdate.getNewScripts())));

        } else if (templateUpdate instanceof JobTemplateChange.SparkTemplateUpdate) {
          Preconditions.checkArgument(
              jobTemplateEntity.templateContent().jobType() == JobTemplate.JobType.SPARK,
              "Job template %s is not a spark job template, cannot update to spark template",
              jobTemplateIdent.name());

          JobTemplateChange.SparkTemplateUpdate sparkUpdate =
              (JobTemplateChange.SparkTemplateUpdate) templateUpdate;
          newTemplateContentBuilder
              .withClassName(
                  updatedValue(
                      oldTemplateContent.className(),
                      Optional.ofNullable(sparkUpdate.getNewClassName())))
              .withJars(
                  updatedValue(
                      oldTemplateContent.jars(), Optional.ofNullable(sparkUpdate.getNewJars())))
              .withFiles(
                  updatedValue(
                      oldTemplateContent.files(), Optional.ofNullable(sparkUpdate.getNewFiles())))
              .withArchives(
                  updatedValue(
                      oldTemplateContent.archives(),
                      Optional.ofNullable(sparkUpdate.getNewArchives())))
              .withConfigs(
                  updatedValue(
                      oldTemplateContent.configs(),
                      Optional.ofNullable(sparkUpdate.getNewConfigs())));

        } else {
          throw new IllegalArgumentException("Unsupported template update: " + templateUpdate);
        }

      } else {
        throw new IllegalArgumentException("Unsupported job template change: " + change);
      }
    }

    JobTemplateEntity newJobTemplateEntity =
        newTemplateBuilder
            .withId(jobTemplateEntity.id())
            .withName(newName)
            .withComment(newComment)
            .withNamespace(jobTemplateIdent.namespace())
            .withTemplateContent(newTemplateContentBuilder.build())
            .withAuditInfo(
                AuditInfo.builder()
                    .withCreator(jobTemplateEntity.auditInfo().creator())
                    .withCreateTime(jobTemplateEntity.auditInfo().createTime())
                    .withLastModifier(PrincipalUtils.getCurrentPrincipal().getName())
                    .withLastModifiedTime(Instant.now())
                    .build())
            .build();
    // Fail on malformed placeholders in the updated template.
    JobTemplateResolver.validate(newJobTemplateEntity);
    return newJobTemplateEntity;
  }

  @VisibleForTesting
  File jobStagingDir(long jobId) {
    return new File(new File(stagingDir, JOB_RUNS_DIR_NAME), JobHandle.JOB_ID_PREFIX + jobId);
  }

  /**
   * Finds the staging directory of a job submitted by an earlier Gravitino version, which used the
   * {@code <stagingDir>/<metalake>/<template>/job-<id>} layout. It's looked up by the job id rather
   * than rebuilt from the current names, because the template or metalake may have been renamed
   * since the job ran. The job id is unique, so there is at most one match in practice. Called only
   * for a job without a directory in the current layout, which after an upgrade are the jobs of the
   * earlier version until they expire.
   */
  @VisibleForTesting
  List<File> findLegacyJobStagingDirs(long jobId) throws IOException {
    String jobDirName = JobHandle.JOB_ID_PREFIX + jobId;
    List<File> legacyJobStagingDirs = new ArrayList<>();
    try (DirectoryStream<Path> metalakeDirs = Files.newDirectoryStream(stagingDir.toPath())) {
      for (Path metalakeDir : metalakeDirs) {
        String name = metalakeDir.getFileName().toString();
        // Metalake names can't start with '.', so hidden entries, e.g. the job output index
        // directory, are not metalake directories. Symbolic links are never followed, so nothing
        // outside the staging directory can be deleted.
        if (name.equals(JOB_RUNS_DIR_NAME)
            || name.startsWith(".")
            || !Files.isDirectory(metalakeDir, LinkOption.NOFOLLOW_LINKS)) {
          continue;
        }

        // An unreadable directory, e.g. "lost+found" when the staging directory is the root of a
        // file system, must not prevent finding the job under the other directories.
        try (DirectoryStream<Path> templateDirs = Files.newDirectoryStream(metalakeDir)) {
          for (Path templateDir : templateDirs) {
            if (Files.isDirectory(templateDir, LinkOption.NOFOLLOW_LINKS)) {
              collectLegacyJobStagingDirs(
                  templateDir, jobDirName, LEGACY_JOB_STAGING_DIR_MAX_DEPTH, legacyJobStagingDirs);
            }
          }
        } catch (IOException | DirectoryIteratorException e) {
          LOG.warn(
              "Failed to look up the legacy staging directory of job {} under {}, skip it",
              jobDirName,
              metalakeDir,
              e);
        }
      }
    }
    return legacyJobStagingDirs;
  }

  // The legacy layout put the template name in the path as is, and a template name may contain
  // '/', so the job directory can be nested deeper than <metalake>/<template>/job-<id>, e.g. under
  // a template named "team/etl". The staging directory of another job is never descended into: its
  // contents are that job's own files.
  private static void collectLegacyJobStagingDirs(
      Path dir, String jobDirName, int remainingDepth, List<File> legacyJobStagingDirs)
      throws IOException {
    try (DirectoryStream<Path> children = Files.newDirectoryStream(dir)) {
      for (Path child : children) {
        if (!Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS)) {
          continue;
        }

        String name = child.getFileName().toString();
        if (name.equals(jobDirName)) {
          legacyJobStagingDirs.add(child.toFile());
        } else if (remainingDepth > 0 && !JOB_DIR_PATTERN.matcher(name).matches()) {
          collectLegacyJobStagingDirs(child, jobDirName, remainingDepth - 1, legacyJobStagingDirs);
        }
      }
    }
  }

  private void deleteJobStagingDir(JobEntity job) throws IOException {
    File jobStagingDir = jobStagingDir(job.id());
    if (jobStagingDir.exists()) {
      FileUtils.deleteDirectory(jobStagingDir);
      LOG.info("Deleted job staging directory {} for job {}", jobStagingDir, job.name());
      return;
    }

    for (File legacyJobStagingDir : findLegacyJobStagingDirs(job.id())) {
      FileUtils.deleteDirectory(legacyJobStagingDir);
      LOG.info(
          "Deleted legacy job staging directory {} for job {}", legacyJobStagingDir, job.name());
    }
  }

  private void deleteStagingDirOfUnsubmittedJob(File jobStagingDir, long jobId) {
    // The job is not tracked by any job entity, so the periodic cleanup will never remove its
    // staging directory. A cleanup failure must not mask the original submission failure.
    try {
      FileUtils.deleteDirectory(jobStagingDir);
    } catch (IOException e) {
      LOG.warn(
          "Failed to delete staging directory {} of job {} whose submission failed",
          jobStagingDir,
          jobId,
          e);
    }
  }

  private <T> T updatedValue(T currentValue, Optional<T> newValue) {
    return newValue.orElse(currentValue);
  }

  // Runs a scheduled task on every in-use metalake. Anything escaping a scheduled task, including
  // an Error such as a LinkageError from a job executor plugin, would cancel all its later runs,
  // so a failure is logged and only skips the metalake it affects.
  private void forEachInUseMetalake(String task, Consumer<String> action) {
    List<String> metalakes;
    try {
      metalakes = MetalakeManager.listInUseMetalakes(entityStore);
    } catch (Throwable t) {
      LOG.error("Failed to list the in-use metalakes for the {}", task, t);
      return;
    }

    for (String metalake : metalakes) {
      try {
        action.accept(metalake);
      } catch (MetalakeNotInUseException | NoSuchMetalakeException e) {
        // The metalake was disabled or dropped after it was listed as in use, which is an expected
        // race, so it is logged without the stack trace.
        LOG.warn("Skipped the {} for metalake {}: {}", task, metalake, e.getMessage());
      } catch (Throwable t) {
        LOG.error("The {} failed for metalake {}", task, metalake, t);
      }
    }
  }

  private void pullAndUpdateJobStatus(String metalake) {
    // This unnecessarily lists all the jobs, we need to improve the code to only list the
    // active jobs.
    List<JobEntity> activeJobs =
        listJobs(metalake, Optional.empty()).stream()
            .filter(
                job ->
                    job.status() == JobHandle.Status.QUEUED
                        || job.status() == JobHandle.Status.STARTED
                        || job.status() == JobHandle.Status.CANCELLING)
            .toList();

    // A job whose status can't be pulled or updated is kept unchanged, and retried in the next
    // poll. While the job executor fails, for example while its backend is unreachable, every job
    // fails the same way on every poll, so the failures are logged once per poll.
    long now = System.currentTimeMillis();
    List<String> failedJobs = new ArrayList<>();
    Throwable firstFailure = null;
    for (JobEntity job : activeJobs) {
      // A failure on one job must never stop the status pull of the others.
      try {
        // A job whose submission is not recorded yet has no execution to query. It is left to the
        // server submitting it, unless another server is submitting it and doesn't record it in
        // time, e.g. because that server has exited.
        if (isPendingSubmission(job)) {
          if (!jobsBeingSubmitted.contains(job.id()) && isSubmissionUnanswered(job, now)) {
            reconcilePendingSubmission(metalake, job, now);
          }
          continue;
        }

        // Only the job executor instance owning the job can query its status. The jobs owned by
        // other servers are skipped, except a node local job whose cancellation its owner has not
        // answered in time: the owner has likely exited, e.g. the server restarted, so nobody else
        // would ever settle it. The other jobs left behind by a server that has exited are settled
        // by cleanUpStagingDirs() once they expire.
        if (jobExecutor.ownsJob(job.jobExecutionId())) {
          pullAndUpdateOwnedJobStatus(metalake, job, true);
        } else if (jobExecutor.isJobStateNodeLocal() && isCancellationUnanswered(job, now)) {
          settleUnansweredCancellation(metalake, job, now);
        }
      } catch (Throwable t) {
        LOG.debug(
            "Failed to pull or update the status of job {} with execution id {} under metalake {}",
            job.name(),
            job.jobExecutionId(),
            metalake,
            t);
        failedJobs.add(job.name());
        firstFailure = firstFailure == null ? t : firstFailure;
      }
    }

    if (firstFailure != null) {
      LOG.warn(
          "Failed to pull or update the status of {} of {} active jobs under metalake {}, for"
              + " example {}, retrying in the next poll. The first failure:",
          failedJobs.size(),
          activeJobs.size(),
          metalake,
          failedJobs.subList(0, Math.min(failedJobs.size(), MAX_LOGGED_FAILED_JOBS)),
          firstFailure);
    }
  }

  // Refreshes the status of an active job from the job executor, for a request that needs its
  // current status rather than the one recorded by the last status pull. Only a job this server
  // owns is refreshed, the others keep their recorded status until the owner pulls it. A failure to
  // refresh the job keeps its recorded status too, so it never fails the request.
  private JobEntity refreshJobStatus(String metalake, JobEntity job) {
    if (isFinishedStatus(job.status()) || isPendingSubmission(job)) {
      return job;
    }

    try {
      if (!jobExecutor.ownsJob(job.jobExecutionId())) {
        return job;
      }
      return pullAndUpdateOwnedJobStatus(metalake, job, false);
    } catch (RuntimeException e) {
      // While the job executor fails, e.g. while its backend is unreachable, every request fails
      // to refresh its job the same way, so the stack trace is only logged at debug level.
      LOG.warn(
          "Failed to refresh the status of job {} with execution id {} under metalake {}, "
              + "keeping its recorded status {}: {}",
          job.name(),
          job.jobExecutionId(),
          metalake,
          job.status(),
          e.toString());
      LOG.debug("Failed to refresh the status of job {}", job.name(), e);
      return job;
    }
  }

  // Updates a job this server owns with the execution info reported by the job executor, and
  // returns the job as recorded afterward. A job that can't be updated, e.g. because of a
  // concurrent update, is returned as given. A CANCELLING job that the job executor still runs is
  // cancelled again if retryCancellation is set, which only the status pull does, so that reading a
  // job never cancels it.
  private JobEntity pullAndUpdateOwnedJobStatus(
      String metalake, JobEntity job, boolean retryCancellation) {
    JobExecutionInfo observed;
    try {
      observed = jobExecutor.getJobExecutionInfo(job.jobExecutionId());
      // CANCELLING is a durable intent, including for shared runners. Retry until the runner
      // acknowledges cancellation or reports a terminal result. An acknowledged asynchronous
      // cancellation is left alone while it reports CANCELLING.
      if (retryCancellation
          && job.status() == JobHandle.Status.CANCELLING
          && (observed.status() == JobHandle.Status.QUEUED
              || observed.status() == JobHandle.Status.STARTED)) {
        observed = cancelOwnedJob(metalake, job);
      }
      observed = sanitizeExecutionInfo(job, observed);
    } catch (NoSuchJobException e) {
      // If the job is not found in the external job executor, we assume the job is
      // FAILED if it is not in CANCELLING status, otherwise we assume it is CANCELLED.
      observed =
          JobExecutionInfo.of(
              job.status() == JobHandle.Status.CANCELLING
                  ? JobHandle.Status.CANCELLED
                  : JobHandle.Status.FAILED);
      LOG.warn(
          "Job {} with execution id {} under metalake {} is not found in the "
              + "external job executor, marking it as {}. This could be due to the job "
              + "being deleted by the external job executor. Please check the external job "
              + "executor to know more details.",
          job.name(),
          job.jobExecutionId(),
          metalake,
          observed.status());
    }

    // Besides the status, the job executor may report the timestamps of the job later than its
    // status, so the job is also updated when only its timestamps change. The job is not written
    // at all when nothing changes.
    if (!changesJob(job, observed)) {
      return job;
    }

    // Update the job entity with new status. entityStore.update() re-fetches the
    // latest entity itself right before applying the updater, so the transition below
    // is derived from latestJobEntity - the state as of right before the write - rather
    // than the possibly-stale `job` snapshot taken by listJobs() above. A concurrent
    // writer (e.g. cancelJob(), or another poll run) may have already moved the job to
    // a terminal state, into CANCELLING, or recorded a real startedAt/finishedAt in the
    // gap between that snapshot and this point; the updater must not regress any of
    // that using the stale snapshot's view of the world.
    JobExecutionInfo finalObserved = observed;
    Optional<JobEntity> updated =
        updateJobEntity(
            metalake,
            job,
            latestJobEntity -> toUpdatedStatusJobEntity(latestJobEntity, finalObserved));
    updated.ifPresent(
        updatedJob ->
            LOG.info(
                "Updated the job {} with execution id {} status to {}",
                job.name(),
                job.jobExecutionId(),
                updatedJob.status()));
    return updated.orElse(job);
  }

  private JobExecutionInfo cancelOwnedJob(String metalake, JobEntity job) {
    LOG.info(
        "Cancelling job {} with execution id {} under metalake {} as it is marked as CANCELLING",
        job.name(),
        job.jobExecutionId(),
        metalake);
    jobExecutor.cancelJob(job.jobExecutionId());
    return jobExecutor.getJobExecutionInfo(job.jobExecutionId());
  }

  // Drops or corrects the timestamps reported by the job executor that are unusable, or
  // inconsistent
  // with the status or with each other. A faulty job executor never fails the status pull. The
  // corrections are only logged at debug level, as the same report is corrected on every pull.
  private JobExecutionInfo sanitizeExecutionInfo(JobEntity job, JobExecutionInfo observed) {
    Instant startedAt = usableTime(job, "started", observed.startedAt());
    Instant finishedAt = usableTime(job, "finished", observed.finishedAt());

    if (startedAt != null && observed.status() == JobHandle.Status.QUEUED) {
      LOG.debug(
          "Job {} with execution id {} is reported as QUEUED with a started time {}, ignoring "
              + "the started time",
          job.name(),
          job.jobExecutionId(),
          startedAt);
      startedAt = null;
    }
    if (finishedAt != null && !isFinishedStatus(observed.status())) {
      LOG.debug(
          "Job {} with execution id {} is reported as {} with a finished time {}, ignoring the "
              + "finished time",
          job.name(),
          job.jobExecutionId(),
          observed.status(),
          finishedAt);
      finishedAt = null;
    }

    startedAt = notBeforeQueuedAt(job, "started", startedAt);
    finishedAt = notBeforeQueuedAt(job, "finished", finishedAt);

    if (startedAt != null && finishedAt != null && finishedAt.isBefore(startedAt)) {
      // The finished time is kept, as the cleanup of finished jobs relies on it.
      LOG.debug(
          "Job {} with execution id {} is reported to finish at {} before it started at {}, "
              + "ignoring the started time",
          job.name(),
          job.jobExecutionId(),
          finishedAt,
          startedAt);
      startedAt = null;
    }

    return observed.toBuilder().withStartedAt(startedAt).withFinishedAt(finishedAt).build();
  }

  // A reported time is stored in epoch milliseconds, so a time that doesn't fit is dropped. So is a
  // time far in the future, e.g. a sentinel like Instant.MAX, which would otherwise keep a finished
  // job from ever being cleaned up.
  @Nullable
  private static Instant usableTime(JobEntity job, String event, @Nullable Instant reportedTime) {
    if (reportedTime == null) {
      return null;
    }
    boolean usable;
    try {
      reportedTime.toEpochMilli();
      usable = !reportedTime.isAfter(Instant.now().plus(MAX_REPORTED_TIME_AHEAD));
    } catch (ArithmeticException e) {
      usable = false;
    }
    if (!usable) {
      LOG.debug(
          "Job {} with execution id {} is reported to be {} at an unusable time {}, ignoring it",
          job.name(),
          job.jobExecutionId(),
          event,
          reportedTime);
      return null;
    }
    return reportedTime;
  }

  // The job executor may run on another host whose clock is behind Gravitino's, so a reported time
  // can be earlier than when Gravitino queued the job. Such a time is raised to the queued time.
  @Nullable
  private Instant notBeforeQueuedAt(JobEntity job, String event, @Nullable Instant reportedTime) {
    Instant queuedAt = job.auditInfo() == null ? null : job.auditInfo().createTime();
    if (reportedTime == null || queuedAt == null || !reportedTime.isBefore(queuedAt)) {
      return reportedTime;
    }
    LOG.debug(
        "Job {} with execution id {} is reported to be {} at {}, before it was queued at {}, "
            + "using the queued time instead",
        job.name(),
        job.jobExecutionId(),
        event,
        reportedTime,
        queuedAt);
    return queuedAt;
  }

  // Whether applying the observed execution info changes the recorded status or timestamps of the
  // job. It is derived by the same logic as the update, so a value that the update corrects is not
  // seen as a change on every poll.
  private boolean changesJob(JobEntity job, JobExecutionInfo observed) {
    JobEntity updated = toUpdatedStatusJobEntity(job, observed);
    return updated.status() != job.status()
        || timeInMs(updated.startedAt()) != timeInMs(job.startedAt())
        || timeInMs(updated.finishedAt()) != timeInMs(job.finishedAt());
  }

  private JobEntity toUpdatedStatusJobEntity(JobEntity latestJobEntity, JobExecutionInfo observed) {
    JobHandle.Status currentStatus = latestJobEntity.status();
    JobHandle.Status observedStatus = observed.status();

    // Never regress a job out of a terminal state, and never move a CANCELLING job back to a
    // non-terminal state - both would only be possible here because the executor status was
    // observed against a stale snapshot of the job.
    if (isFinishedStatus(currentStatus)
        || (currentStatus == JobHandle.Status.CANCELLING && !isFinishedStatus(observedStatus))) {
      return latestJobEntity;
    }

    long startedAt = resolveStartedAt(latestJobEntity, observed);
    long finishedAt = resolveFinishedAt(latestJobEntity, observed);
    if (startedAt > 0 && finishedAt > 0 && finishedAt < startedAt) {
      // The started time recorded by an earlier poll is later than the finished time reported by
      // the job executor, so it can't be right. The finished time is kept, as the cleanup of
      // finished jobs relies on it.
      LOG.debug(
          "Dropping the started time of job {} as it is later than its finished time",
          latestJobEntity.name());
      startedAt = 0L;
    }

    return JobEntity.builder()
        .withId(latestJobEntity.id())
        .withJobExecutionId(latestJobEntity.jobExecutionId())
        .withJobTemplateName(latestJobEntity.jobTemplateName())
        .withStatus(observedStatus)
        .withNamespace(latestJobEntity.namespace())
        .withAuditInfo(
            AuditInfo.builder()
                .withCreator(latestJobEntity.auditInfo().creator())
                .withCreateTime(latestJobEntity.auditInfo().createTime())
                .withLastModifier(PrincipalUtils.getCurrentPrincipal().getName())
                .withLastModifiedTime(Instant.now())
                .build())
        .withStartedAt(startedAt)
        .withFinishedAt(finishedAt)
        // The runtime job template is fixed at job creation and never changes.
        .withRuntimeJobTemplate(latestJobEntity.runtimeJobTemplate())
        .build();
  }

  private static long resolveStartedAt(JobEntity latestJobEntity, JobExecutionInfo observed) {
    // The time reported by the job executor is when the job actually started, so it also replaces
    // a time recorded by an earlier poll.
    if (observed.startedAt() != null) {
      return observed.startedAt().toEpochMilli();
    }

    // The job executor doesn't report when the job started. Only a directly-observed STARTED
    // transition is then trustworthy evidence of when a job started. SUCCEEDED/FAILED do not prove
    // the job ever reached STARTED: FAILED in particular can be reached directly from QUEUED (e.g.
    // NoSuchJobException from the executor), and even for SUCCEEDED, backfilling startedAt from
    // the queued time would understate queue latency and overstate execution duration in any
    // derived metric. So startedAt is left unset unless a STARTED transition was actually
    // observed, and it is only stamped on the first STARTED observation.
    long recordedStartedAt = timeInMs(latestJobEntity.startedAt());
    if (observed.status() == JobHandle.Status.STARTED && recordedStartedAt <= 0) {
      return Instant.now().toEpochMilli();
    }
    return recordedStartedAt;
  }

  private static long resolveFinishedAt(JobEntity latestJobEntity, JobExecutionInfo observed) {
    long recordedFinishedAt = timeInMs(latestJobEntity.finishedAt());
    if (!isFinishedStatus(observed.status())) {
      return recordedFinishedAt;
    }
    if (observed.finishedAt() != null) {
      return observed.finishedAt().toEpochMilli();
    }

    // The job executor doesn't report when the job finished. Preserve an already-recorded
    // finishedAt (e.g. stamped by a concurrent writer) instead of overwriting it with a later
    // poll's timestamp.
    return recordedFinishedAt > 0 ? recordedFinishedAt : Instant.now().toEpochMilli();
  }

  private Optional<JobEntity> updateJobEntity(
      String metalake, JobEntity job, Function<JobEntity, JobEntity> updater) {
    try {
      return Optional.of(
          TreeLockUtils.doWithTreeLock(
              NameIdentifierUtil.ofJob(metalake, job.name()),
              LockType.WRITE,
              () -> {
                try {
                  return entityStore.update(
                      NameIdentifierUtil.ofJob(metalake, job.name()),
                      JobEntity.class,
                      Entity.EntityType.JOB,
                      updater);
                } catch (IOException e) {
                  throw new RuntimeException(
                      String.format("Failed to update job entity %s", job.name()), e);
                }
              }));
    } catch (OptimisticLockException e) {
      // A later poll re-reads both executor state and metadata. Never stop the scheduled
      // task or replay external submission/cancellation because a metadata write conflicted.
      LOG.info(
          "Job {} under metalake {} could not be updated because of a concurrent operation; deferring status update",
          job.name(),
          metalake);
      return Optional.empty();
    } catch (NoSuchEntityException e) {
      // The job could have been deleted concurrently (e.g. by legacy-timeline cleanup)
      // in the gap between the listJobs() snapshot above and this update. Skip it rather
      // than letting the exception escape this scheduled task, which would silently
      // cancel all future status-pull runs (ScheduledExecutorService semantics).
      LOG.warn(
          "Job {} under metalake {} no longer exists, skipping the update. This could be due "
              + "to the job being deleted concurrently.",
          job.name(),
          metalake);
      return Optional.empty();
    }
  }

  private void cleanUpStagingDirs(String metalake) {
    long now = System.currentTimeMillis();
    List<JobEntity> expiredJobs = new ArrayList<>();
    for (JobEntity job : listJobs(metalake, Optional.empty())) {
      if (isFinishedStatus(job.status())) {
        if (job.finishedAt() > 0 && job.finishedAt() + jobStagingDirKeepTimeInMs < now) {
          expiredJobs.add(job);
        }
      } else {
        // The state of a node local job is lost when the Gravitino server running it exits, so
        // an active job that has not been updated for the whole retention time is considered
        // left behind. Mark it as finished, and it is cleaned up once it expires as a finished
        // job. Jobs of other job executors can be tracked by any server, so they never expire.
        try {
          if (jobExecutor.isJobStateNodeLocal() && isStaleActiveJob(job, now)) {
            expireStaleActiveJob(metalake, job, now);
          }
        } catch (Throwable t) {
          LOG.error("Failed to expire job {} under metalake {}", job.name(), metalake, t);
        }
      }
    }

    expiredJobs.forEach(
        job -> {
          try {
            entityStore.delete(
                NameIdentifierUtil.ofJob(metalake, job.name()), Entity.EntityType.JOB);
            deleteJobStagingDir(job);
          } catch (OptimisticLockException e) {
            // Keep files when deletion conflicts or times out on a lock. The next cleanup run
            // re-reads the job and checks retention eligibility again; other jobs in this batch
            // can still be processed.
            LOG.info(
                "Job {} under metalake {} could not be deleted because of a concurrent operation; deferring cleanup",
                job.name(),
                metalake);
          } catch (Throwable t) {
            LOG.error(
                "Failed to delete job and staging directory for job {} under metalake {}",
                job.name(),
                metalake,
                t);
          }
        });
  }

  private void expireStaleActiveJob(String metalake, JobEntity job, long now) {
    AtomicBoolean expired = new AtomicBoolean(false);
    updateJobEntity(
            metalake,
            job,
            latestJobEntity -> {
              // The job may have been updated since the listJobs() snapshot.
              if (!isStaleActiveJob(latestJobEntity, now)) {
                return latestJobEntity;
              }
              expired.set(true);
              // The expired job gets the current time as its finished time, so it's kept for
              // another retention time like any other finished job before being cleaned up.
              return toUpdatedStatusJobEntity(
                  latestJobEntity,
                  JobExecutionInfo.of(
                      latestJobEntity.status() == JobHandle.Status.CANCELLING
                          ? JobHandle.Status.CANCELLED
                          : JobHandle.Status.FAILED));
            })
        .filter(expiredJob -> expired.get())
        .ifPresent(
            expiredJob ->
                LOG.warn(
                    "Job {} with execution id {} under metalake {} has not been updated for more "
                        + "than {} ms, marking it as {}. This could be due to the Gravitino server "
                        + "running the job having exited.",
                    job.name(),
                    job.jobExecutionId(),
                    metalake,
                    jobStagingDirKeepTimeInMs,
                    expiredJob.status()));
  }

  private boolean isStaleActiveJob(JobEntity job, long now) {
    return !isFinishedStatus(job.status())
        && lastUpdatedTimeInMs(job) + jobStagingDirKeepTimeInMs < now;
  }

  private void settleUnansweredCancellation(String metalake, JobEntity job, long now) {
    AtomicBoolean settled = new AtomicBoolean(false);
    updateJobEntity(
            metalake,
            job,
            latestJobEntity -> {
              // The owner may have answered the cancellation since the listJobs() snapshot.
              if (!isCancellationUnanswered(latestJobEntity, now)) {
                return latestJobEntity;
              }
              settled.set(true);
              return toUpdatedStatusJobEntity(
                  latestJobEntity, JobExecutionInfo.of(JobHandle.Status.CANCELLED));
            })
        .filter(settledJob -> settled.get())
        .ifPresent(
            settledJob ->
                LOG.warn(
                    "Job {} with execution id {} under metalake {} has been cancelling for more "
                        + "than {} ms without its owner answering, marking it as {}. This could be "
                        + "due to the Gravitino server running the job having exited.",
                    job.name(),
                    job.jobExecutionId(),
                    metalake,
                    cancellationTimeoutInMs,
                    settledJob.status()));
  }

  // Settles a job whose submission was not recorded in time, with the job executor as the source of
  // truth: an execution found for the job is recorded, so the job is tracked like any other one.
  // Otherwise the job is marked as FAILED, or CANCELLED if it was cancelled. If the submission
  // returns after that, the server submitting the job cancels the execution.
  private void reconcilePendingSubmission(String metalake, JobEntity job, long now) {
    Optional<String> found = findSubmittedExecution(metalake, job);
    AtomicBoolean settled = new AtomicBoolean(false);
    Optional<JobEntity> settledJob =
        updateJobEntity(
                metalake,
                job,
                latestJobEntity -> {
                  // The submission may have been recorded since the listJobs() snapshot.
                  if (!isPendingSubmission(latestJobEntity)
                      || isFinishedStatus(latestJobEntity.status())
                      || !isSubmissionUnanswered(latestJobEntity, now)) {
                    return latestJobEntity;
                  }
                  settled.set(true);
                  if (found.isPresent()) {
                    return withSubmittedExecution(latestJobEntity, found.get());
                  }
                  return toUpdatedStatusJobEntity(
                      latestJobEntity,
                      JobExecutionInfo.of(
                          latestJobEntity.status() == JobHandle.Status.CANCELLING
                              ? JobHandle.Status.CANCELLED
                              : JobHandle.Status.FAILED));
                })
            .filter(updated -> settled.get());
    if (settledJob.isEmpty()) {
      return;
    }

    JobEntity updated = settledJob.get();
    if (found.isPresent()) {
      LOG.warn(
          "The submission of job {} under metalake {} was not recorded within {} ms, found its "
              + "execution {} in the job executor and recorded it",
          job.name(),
          metalake,
          submissionTimeoutInMs,
          found.get());
      if (updated.status() == JobHandle.Status.CANCELLING) {
        cancelSubmittedExecution(updated, found.get(), null);
      }
    } else {
      LOG.warn(
          "The submission of job {} under metalake {} was not recorded within {} ms and the job "
              + "executor has no execution of it, marking it as {}. This could be due to the "
              + "Gravitino server submitting the job having exited.",
          job.name(),
          metalake,
          submissionTimeoutInMs,
          updated.status());
    }
  }

  private Optional<String> findSubmittedExecution(String metalake, JobEntity job) {
    if (job.runtimeJobTemplate() == null) {
      return Optional.empty();
    }
    JobTemplate jobTemplate =
        DTOConverters.fromDTO(
            DTOConverters.fromRuntimeJobTemplateJson(job.runtimeJobTemplate(), job.name()));
    Optional<String> found =
        jobExecutor.findSubmittedJob(
            new JobContext(job.id(), metalake, jobStagingDir(job.id())), jobTemplate);
    return Objects.requireNonNull(found, "findSubmittedJob must return an Optional");
  }

  private boolean isSubmissionUnanswered(JobEntity job, long now) {
    return now - lastUpdatedTimeInMs(job) > submissionTimeoutInMs;
  }

  private boolean isCancellationUnanswered(JobEntity job, long now) {
    return job.status() == JobHandle.Status.CANCELLING
        && now - lastUpdatedTimeInMs(job) > cancellationTimeoutInMs;
  }

  private static long lastUpdatedTimeInMs(JobEntity job) {
    AuditInfo auditInfo = job.auditInfo();
    Instant lastUpdatedTime =
        auditInfo.lastModifiedTime() != null
            ? auditInfo.lastModifiedTime()
            : auditInfo.createTime();
    return lastUpdatedTime == null ? 0L : lastUpdatedTime.toEpochMilli();
  }

  private static boolean isFinishedStatus(JobHandle.Status status) {
    return status == JobHandle.Status.SUCCEEDED
        || status == JobHandle.Status.FAILED
        || status == JobHandle.Status.CANCELLED;
  }

  private static long timeInMs(@Nullable Long time) {
    return time == null ? 0L : time;
  }
}
