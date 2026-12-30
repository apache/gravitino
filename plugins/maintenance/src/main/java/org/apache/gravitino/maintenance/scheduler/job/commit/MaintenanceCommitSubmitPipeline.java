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
package org.apache.gravitino.maintenance.scheduler.job.commit;

import com.google.common.base.Preconditions;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.maintenance.MaintenanceActionManager;
import org.apache.gravitino.maintenance.MaintenanceJobManager;
import org.apache.gravitino.maintenance.model.OccupancyClaim;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec.Task;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpecFactory;
import org.apache.gravitino.maintenance.scheduler.MaintenanceTaskIds;
import org.apache.gravitino.maintenance.scheduler.job.IcebergEmptySnapshotSkip;
import org.apache.gravitino.maintenance.scheduler.job.MaintenanceJobConfBuilder;
import org.apache.gravitino.maintenance.storage.service.TableMaintenanceActionMetaService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Commit-pool control-plane submit (§5.2.3): consume schedule-time {@link MaintenanceJobSpec} →
 * abort if any step still occupies the soft slot or is inside {@code minIntervalMs} → soft-slot
 * claim for every chain policy → {@link MaintenanceJobManager#submitAndBind} for one chained Spark
 * job.
 *
 * <p>Chain collection, the first cooldown filter, auth consistency, and task_data assembly happen
 * at schedule (see {@link CommitJobPlanner}). Submit rechecks cooldown with the schedule-time
 * {@link Task#getMinIntervalMs()} against the latest finished action: a maintenance rewrite can
 * insert this row while the action is still in flight, before that finish exists, and the row is
 * only picked after that finish. A task without a schedule-time interval, such as one queued before
 * the interval was recorded, takes the policy default instead. The caller always deletes the
 * one-shot {@code commit-job} row after this method returns.
 *
 * <p>Compaction, rewrite manifests, and snapshot expiry are dropped before the soft-slot claim when
 * {@code loadTable} reports {@code current-snapshot-id=none}. The Spark job still rechecks HEAD.
 */
public final class MaintenanceCommitSubmitPipeline {

  private static final Logger LOG = LoggerFactory.getLogger(MaintenanceCommitSubmitPipeline.class);

  private final MaintenanceActionManager actionManager;
  private final TableMaintenanceActionMetaService actionMetaService;
  private final MaintenanceJobManager jobManager;
  private final MaintenanceJobConfBuilder jobConfBuilder;
  private final TableDispatcher tableDispatcher;
  private final long claimTimeoutMs;
  private final Function<Long, Long> defaultMinIntervalMs;

  /**
   * @param actionManager occupancy and cooldown checks
   * @param actionMetaService soft-slot claim
   * @param jobManager runJob + bind (and orphan cancel)
   * @param jobConfBuilder resolves schedule-time conf-key refs before submit
   * @param tableDispatcher catalog {@code loadTable} used to skip empty-snapshot tasks
   * @param claimTimeoutMs unbound claim TTL
   * @param defaultMinIntervalMs maps a policy id to its default {@code minIntervalMs}, used for a
   *     task that has none; returns {@code null} when the policy no longer exists
   */
  public MaintenanceCommitSubmitPipeline(
      MaintenanceActionManager actionManager,
      TableMaintenanceActionMetaService actionMetaService,
      MaintenanceJobManager jobManager,
      MaintenanceJobConfBuilder jobConfBuilder,
      TableDispatcher tableDispatcher,
      long claimTimeoutMs,
      Function<Long, Long> defaultMinIntervalMs) {
    this.actionManager = Preconditions.checkNotNull(actionManager);
    this.actionMetaService = Preconditions.checkNotNull(actionMetaService);
    this.jobManager = Preconditions.checkNotNull(jobManager);
    this.jobConfBuilder = Preconditions.checkNotNull(jobConfBuilder);
    this.tableDispatcher = Preconditions.checkNotNull(tableDispatcher);
    Preconditions.checkArgument(claimTimeoutMs > 0, "claimTimeoutMs must be positive");
    this.claimTimeoutMs = claimTimeoutMs;
    this.defaultMinIntervalMs = Preconditions.checkNotNull(defaultMinIntervalMs);
  }

  /**
   * Runs one commit-job pick for {@code instanceId} ({@code table:{table_id}}).
   *
   * @param instanceId db-scheduler commit-job instance id
   * @param spec schedule-time payload; required
   */
  public void submit(String instanceId, @Nullable MaintenanceJobSpec spec) {
    Optional<Long> parsed = MaintenanceTaskIds.parseCommitTable(instanceId);
    if (parsed.isEmpty()) {
      LOG.warn("Skipping commit-job submit for unparseable instance id {}", instanceId);
      return;
    }
    long tableId = parsed.get();
    if (tableId <= 0) {
      LOG.warn("Skipping commit-job submit for non-positive table id {}", instanceId);
      return;
    }
    if (spec == null || !spec.isValid()) {
      LOG.warn(
          "Skipping commit-job submit for table {} with missing/invalid task_data spec", tableId);
      return;
    }
    if (spec.getTasks().stream().anyMatch(task -> task.getTableId() != tableId)) {
      LOG.warn(
          "Skipping commit-job submit for instance {} whose spec tableIds are {}",
          instanceId,
          spec.tableIds());
      return;
    }

    Map<Long, Long> minIntervals = resolveMinIntervals(tableId, spec);
    if (minIntervals == null) {
      return;
    }

    // Design §5.2.3: any remaining type still occupied or inside minIntervalMs → stop.
    // Cooldown uses the schedule-time interval baked into the task, or the policy default when the
    // task has none, checked against a fresh read.
    for (Task task : spec.getTasks()) {
      if (actionManager.isOccupied(tableId, task.getPolicyType())) {
        LOG.info(
            "Skipping commit-job submit for table {} (type {} policy {} still occupied)",
            tableId,
            task.getPolicyType(),
            task.getPolicyId());
        return;
      }
      if (actionManager.isCoolingDown(
          tableId, task.getPolicyId(), minIntervals.get(task.getPolicyId()))) {
        LOG.info(
            "Skipping commit-job submit for table {} (type {} policy {} within minIntervalMs)",
            tableId,
            task.getPolicyType(),
            task.getPolicyId());
        return;
      }
    }

    spec = IcebergEmptySnapshotSkip.dropEmptySnapshotTasks(spec, tableDispatcher);
    if (spec.getTasks().isEmpty()) {
      LOG.info(
          "Skipping commit-job submit for table {} (no current snapshot; nothing to do)", tableId);
      return;
    }

    Map<Long, String> policyTypes = new LinkedHashMap<>();
    for (Task task : spec.getTasks()) {
      policyTypes.put(task.getPolicyId(), task.getPolicyType());
    }
    Optional<List<OccupancyClaim>> claims =
        actionMetaService.tryAcquireInFlightBatch(tableId, policyTypes, claimTimeoutMs);
    if (claims.isEmpty()) {
      LOG.info(
          "Skipping commit-job submit for table {} (lost soft-slot race on chain policies {})",
          tableId,
          policyTypes.keySet());
      return;
    }

    Map<String, String> jobConf;
    try {
      jobConf = jobConfBuilder.resolveForSubmit(MaintenanceJobSpecFactory.jobConfForSpec(spec));
    } catch (RuntimeException e) {
      actionMetaService.deleteClaims(claims.get());
      LOG.warn(
          "Skipping commit-job submit for table {}: invalid task_data: {}", tableId, e.toString());
      return;
    }

    Optional<Long> jobId = jobManager.submitAndBind(spec.metalake(), jobConf, claims.get());
    if (jobId.isPresent()) {
      LOG.info(
          "Submitted commit-job for table {} as job {} (chain={}, policies={})",
          tableId,
          jobId.get(),
          spec.getTasks().stream().map(Task::getPolicyType).collect(Collectors.toList()),
          policyTypes.keySet());
    }
  }

  /**
   * Resolves each task's {@code minIntervalMs}, falling back to the policy default for a task that
   * has none.
   *
   * @return policy id to interval in milliseconds, or {@code null} when a task's policy no longer
   *     exists, in which case the caller skips the submit
   */
  @Nullable
  private Map<Long, Long> resolveMinIntervals(long tableId, MaintenanceJobSpec spec) {
    Map<Long, Long> minIntervals = new LinkedHashMap<>();
    for (Task task : spec.getTasks()) {
      Long minIntervalMs = task.getMinIntervalMs();
      if (minIntervalMs == null) {
        minIntervalMs = defaultMinIntervalMs.apply(task.getPolicyId());
      }
      if (minIntervalMs == null) {
        LOG.warn(
            "Skipping commit-job submit for table {}: policy {} no longer exists",
            tableId,
            task.getPolicyId());
        return null;
      }
      minIntervals.put(task.getPolicyId(), minIntervalMs);
    }
    return minIntervals;
  }
}
