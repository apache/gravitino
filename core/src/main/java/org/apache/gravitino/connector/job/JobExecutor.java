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

package org.apache.gravitino.connector.job;

import java.io.Closeable;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.annotation.DeveloperApi;
import org.apache.gravitino.exceptions.NoSuchJobException;
import org.apache.gravitino.job.JobHandle;
import org.apache.gravitino.job.JobTemplate;

/**
 * The JobExecutor interface defines the API for executing jobs in a specific Job runner, for
 * example, Airflow, local runner, etc. The developer can implement this interface to adapt to the
 * specific job runner. The Gravitino core will use this interface to submit jobs, get job status,
 * etc.
 */
@DeveloperApi
public interface JobExecutor extends Closeable {

  /**
   * Initialize the job executor with the given configurations.
   *
   * @param configs A map of configuration key-value pairs.
   */
  void initialize(Map<String, String> configs);

  /**
   * Submit a job to the external job runner.
   *
   * <p>The returned job identifier is unique in the external job runner, and can be used to track
   * the job status or cancel it later. It must not start with {@code pending-submission:}, which
   * Gravitino reserves for a job being submitted.
   *
   * <p>Throw {@link IllegalArgumentException} for invalid input, or {@link
   * JobSubmissionRejectedException} for a confirmed rejection that left no execution. Gravitino
   * removes the registration for these failures. Any other exception means that the outcome is
   * unknown, for example when the response of the job runner was lost:
   *
   * <ul>
   *   <li>If the job executor implements {@link #findSubmittedJob(JobContext, JobTemplate)},
   *       Gravitino retains the registration, marks the job as cancelling, and uses that method to
   *       find and cancel any execution once the job runner is available again. Do not classify a
   *       lost response as a confirmed rejection.
   *   <li>Otherwise Gravitino can't find such an execution, so it removes the registration. The job
   *       executor must remove what it may have created before throwing.
   * </ul>
   *
   * <p>Gravitino registers the job before calling this method. On a deployment with several
   * Gravitino servers, the registration-to-recording phase should finish within three {@code
   * gravitino.job.statusPullIntervalInMs}: otherwise another server may settle the job, see {@link
   * #findSubmittedJob(JobContext, JobTemplate)}, and the server submitting it then cancels the
   * returned execution and fails the request.
   *
   * <p>The placeholders in the job template have already been replaced with the actual values, but
   * its resources, that is its executable, scripts, jars, files and archives, are still the URIs
   * given in the template. The job executor decides how to handle them: fetch them to the Gravitino
   * server, for example with {@link JobResourceUtils#localizeJobTemplate} into {@link
   * JobContext#stagingDir()}, or pass the URIs on to the external job runner.
   *
   * <p>The default implementation localizes the job template into {@link JobContext#stagingDir()}
   * and delegates to {@link #submitJob(JobTemplate)}, so a job executor that implements only that
   * method keeps receiving local paths.
   *
   * @param context The context of the job run.
   * @param jobTemplate The runtime job template, whose resources are URIs.
   * @return A unique identifier for the submitted job.
   */
  default String submitJob(JobContext context, JobTemplate jobTemplate) {
    JobTemplate localized;
    try {
      localized = JobResourceUtils.localizeJobTemplate(jobTemplate, context.stagingDir());
    } catch (IllegalArgumentException e) {
      throw e;
    } catch (RuntimeException e) {
      throw new JobSubmissionRejectedException("Failed to localize the job before submission", e);
    }
    return submitJob(localized);
  }

  /**
   * Submit a job whose resources have already been fetched to the Gravitino server.
   *
   * <p>Gravitino calls {@link #submitJob(JobContext, JobTemplate)}, whose default implementation
   * localizes the job template and calls this method. A job executor must implement one of the two
   * methods.
   *
   * @param jobTemplate The runtime job template, whose resources are paths of local files.
   * @return A unique identifier for the submitted job.
   * @throws UnsupportedOperationException if the job executor implements {@link
   *     #submitJob(JobContext, JobTemplate)} instead.
   * @deprecated Implement {@link #submitJob(JobContext, JobTemplate)} instead, which lets the job
   *     executor decide how to handle the job resources. This method will be removed in a future
   *     release.
   */
  @Deprecated
  default String submitJob(JobTemplate jobTemplate) {
    throw new UnsupportedOperationException(
        getClass().getName() + " doesn't support submitJob(JobTemplate)");
  }

  /**
   * Find the execution of a job that was submitted to this job executor, but whose execution id
   * Gravitino didn't record, for example because the Gravitino server submitting it exited right
   * after the submission.
   *
   * <p>Gravitino registers a job before submitting it, and records the execution id that {@link
   * #submitJob(JobContext, JobTemplate)} returns afterwards. If another Gravitino server doesn't
   * record it within three {@code gravitino.job.statusPullIntervalInMs}, Gravitino calls this
   * method and settles the job by the result:
   *
   * <ul>
   *   <li>An execution id is recorded, and the job is tracked like any other one. It must be the
   *       same string as {@link #submitJob(JobContext, JobTemplate)} returns for the job: if that
   *       submission returns later with another one, the server submitting the job cancels that
   *       execution as an unrecorded one.
   *   <li>Empty means that the job has no execution. The job is marked as {@link
   *       JobHandle.Status#FAILED}, or {@link JobHandle.Status#CANCELLED} if it is being cancelled.
   *       Only return empty when the job runner confirms that it has no execution of the job,
   *       unless the job executor can't look up an execution at all, see the default implementation
   *       below.
   *   <li>An exception means that the lookup failed. The job stays as it is, and the lookup is
   *       retried in the next status pull.
   * </ul>
   *
   * <p>The submission may still be running on the server submitting the job, for example when it
   * takes longer than expected, so this method may be called while {@link #submitJob(JobContext,
   * JobTemplate)} is running for the same job, possibly in another process. If no execution is
   * found then, the job is marked as failed, and the execution that the submission returns is
   * cancelled.
   *
   * <p>The default implementation returns empty, for a job executor that can't look up an
   * execution, or whose job state is lost with the server submitting the job. Such a job executor
   * must not leave an execution behind when {@link #submitJob(JobContext, JobTemplate)} throws, see
   * there. A job executor that can look up an execution by {@link JobContext#jobId()} should
   * implement this method, so Gravitino recovers the jobs whose submission outcome is unknown.
   *
   * @param context The context of the job, with the same job id and metalake as the submission. Its
   *     staging directory is the one of the calling server, which may not exist, rather than the
   *     one the job was submitted with.
   * @param jobTemplate The runtime job template recovered from the stored job, whose resources are
   *     URIs. Credentials in its arguments may be masked, so don't rely on the original credential
   *     values to find the execution.
   * @return The unique identifier of the execution of the job, or empty if there is none.
   */
  default Optional<String> findSubmittedJob(JobContext context, JobTemplate jobTemplate) {
    return Optional.empty();
  }

  /**
   * Get a snapshot of the job's execution state by its unique identifier, including its status and
   * when the job actually started and finished. The implementors should query the external job
   * runner to get the job state, and map the status to the values in {@link JobHandle.Status}.
   *
   * <p>Gravitino pulls the job state periodically, so a job may go through several statuses between
   * two pulls, for example, from {@link JobHandle.Status#QUEUED} straight to {@link
   * JobHandle.Status#SUCCEEDED}. The timestamps are attributes of the job, not of a particular
   * status: once the job has started, the started time must be reported in every later snapshot,
   * including the terminal ones. Once reported, a timestamp should not change.
   *
   * <ul>
   *   <li>The started time is null if the job hasn't started executing, or if it is unknown to the
   *       job executor.
   *   <li>The finished time is only set for a terminal status, and is null if it is unknown to the
   *       job executor.
   * </ul>
   *
   * <p>If the job runner can't tell when a job started or finished, leave the time null. Gravitino
   * then falls back to the time it observes the job running or finished, which can be off by up to
   * the job status pull interval. A job that starts and finishes between two pulls is never
   * observed running, so it has no started time in that case.
   *
   * @param jobId The unique identifier of the job.
   * @return The execution snapshot of the job.
   * @throws NoSuchJobException If the job with the given identifier does not exist.
   */
  JobExecutionInfo getJobExecutionInfo(String jobId) throws NoSuchJobException;

  /**
   * Get the status of a job by its unique identifier. It is a shortcut of {@link
   * #getJobExecutionInfo(String)} that only returns the status.
   *
   * @param jobId The unique identifier of the job.
   * @return The status of the job.
   * @throws NoSuchJobException If the job with the given identifier does not exist.
   */
  default JobHandle.Status getJobStatus(String jobId) throws NoSuchJobException {
    return getJobExecutionInfo(jobId).status();
  }

  /**
   * Cancel a job by its unique identifier. The job runner should stop the job if it is currently
   * running. If the job is already completed, it should return directly without any error. If the
   * job does not exist, it should throw a {@link NoSuchJobException}.
   *
   * <p>This method should not be blocked on the job cancellation, it should return immediately, and
   * Gravitino can further query the job status to check if the job is cancelled successfully.
   *
   * <p>Gravitino may repeat this call after a failure, or while the runner still reports {@link
   * JobHandle.Status#QUEUED} or {@link JobHandle.Status#STARTED}. Cancellation must be idempotent.
   * Report {@link JobHandle.Status#CANCELLING} once asynchronous cancellation is acknowledged, so
   * Gravitino can monitor it without reissuing the request.
   *
   * @param jobId The unique identifier of the job to cancel.
   * @throws NoSuchJobException If the job with the given identifier does not exist.
   */
  void cancelJob(String jobId) throws NoSuchJobException;

  /**
   * Whether the job with the given identifier is owned by this job executor instance, which means
   * this instance is able to query and cancel it.
   *
   * <p>In a multi-node deployment every Gravitino server has its own job executor instance, and all
   * of them see the same jobs from the shared metadata store. Gravitino only queries the status of,
   * or cancels, a job through the executor instance that owns it. The default implementation
   * returns {@code true}, which fits job executors backed by an external job runner that any
   * Gravitino server can reach.
   *
   * @param jobId The unique identifier of the job.
   * @return {@code true} if this executor instance owns the job, {@code false} otherwise.
   */
  default boolean ownsJob(String jobId) {
    return true;
  }

  /**
   * Whether the job state is only kept by the executor instance that owns the job, for example the
   * processes launched on the local node. If so, only the owning instance can cancel the job, so a
   * cancellation requested on another Gravitino server is carried out by the owner when it pulls
   * the job status.
   *
   * <p>The default implementation returns {@code false}.
   *
   * @return {@code true} if the job state is local to the owning executor instance, {@code false}
   *     otherwise.
   */
  default boolean isJobStateNodeLocal() {
    return false;
  }

  /**
   * Get the captured standard output of the job, as a list of lines.
   *
   * <p>The default implementation returns an empty list, so implementors that don't support output
   * retrieval don't need to override this method. Unlike {@link
   * #getJobExecutionInfo(String)}/{@link #cancelJob(String)}, this method never throws for a job
   * the executor doesn't (or no longer) know about - the job entity itself may still exist even
   * after the executor's own bookkeeping for its output has expired or been lost (e.g. when it's
   * only kept in memory and the server restarts, or kept on storage this server can't reach), so
   * "unknown to this executor" is reported as empty output, not as an error.
   *
   * @param jobId The unique identifier of the job.
   * @param maxLines The maximum number of (most recent) lines to return, resolved by the caller
   *     from the {@code gravitino.job.outputMaxLines} configuration.
   * @param maxBytes The maximum number of (most recent) bytes to return, resolved by the caller
   *     from the {@code gravitino.job.outputMaxBytes} configuration. Bounds the response size
   *     regardless of how the content is shaped. An implementation should also bound the bytes it
   *     reads from the underlying output when it can, but may not, for example when the output can
   *     only be read by lines.
   * @return the stdout lines of the job, or an empty list if not available.
   */
  default List<String> getJobStdout(String jobId, int maxLines, int maxBytes) {
    return Collections.emptyList();
  }

  /**
   * Get the captured standard error output of the job, as a list of lines.
   *
   * <p>The default implementation returns an empty list, so implementors that don't support output
   * retrieval don't need to override this method. Unlike {@link
   * #getJobExecutionInfo(String)}/{@link #cancelJob(String)}, this method never throws for a job
   * the executor doesn't (or no longer) know about - the job entity itself may still exist even
   * after the executor's own bookkeeping for its output has expired or been lost (e.g. when it's
   * only kept in memory and the server restarts, or kept on storage this server can't reach), so
   * "unknown to this executor" is reported as empty output, not as an error.
   *
   * @param jobId The unique identifier of the job.
   * @param maxLines The maximum number of (most recent) lines to return, resolved by the caller
   *     from the {@code gravitino.job.outputMaxLines} configuration.
   * @param maxBytes The maximum number of (most recent) bytes to return, resolved by the caller
   *     from the {@code gravitino.job.outputMaxBytes} configuration. Bounds the response size
   *     regardless of how the content is shaped. An implementation should also bound the bytes it
   *     reads from the underlying output when it can, but may not, for example when the output can
   *     only be read by lines.
   * @return the stderr lines of the job, or an empty list if not available.
   */
  default List<String> getJobStderr(String jobId, int maxLines, int maxBytes) {
    return Collections.emptyList();
  }
}
