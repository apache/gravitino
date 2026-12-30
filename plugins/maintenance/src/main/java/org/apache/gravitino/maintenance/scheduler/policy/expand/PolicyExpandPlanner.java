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
package org.apache.gravitino.maintenance.scheduler.policy.expand;

import com.google.common.base.Preconditions;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.maintenance.MaintenanceActionManager;
import org.apache.gravitino.maintenance.model.TableCandidate;
import org.apache.gravitino.maintenance.policy.MaintenancePolicyDefinitions;
import org.apache.gravitino.maintenance.scheduler.job.cron.CronJobClient;
import org.apache.gravitino.maintenance.scheduler.policy.NearestPolicyTableEnumerator;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.storage.relational.service.PolicyMetaService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Plans one {@code policy-expand} pick (§5.2.1): decide whether the lease stays, enumerate
 * nearest-policy tables, and schedule {@code cron-job} rows via {@link CronJobClient}.
 *
 * <p>Parallel to {@code CronJobPlanner} / {@code CommitJobPlanner}. Expand planning runs at pick
 * time (unlike cron/commit, which plan at schedule). Does not submit Spark.
 */
public final class PolicyExpandPlanner {

  private static final Logger LOG = LoggerFactory.getLogger(PolicyExpandPlanner.class);

  private final NearestPolicyTableEnumerator tableEnumerator;
  private final CronJobClient cronJobClient;
  private final MaintenanceActionManager actionManager;
  private final int scheduleBatchSize;
  private final PolicyMetaService policyMetaService;

  /**
   * @param tableEnumerator lists attached table ids
   * @param cronJobClient writes cron-job rows
   * @param actionManager decides whether a maintenance action can start
   * @param scheduleBatchSize max cron-jobs per expand pick
   * @param policyMetaService policy lookup
   */
  public PolicyExpandPlanner(
      NearestPolicyTableEnumerator tableEnumerator,
      CronJobClient cronJobClient,
      MaintenanceActionManager actionManager,
      int scheduleBatchSize,
      PolicyMetaService policyMetaService) {
    this.tableEnumerator = Preconditions.checkNotNull(tableEnumerator);
    this.cronJobClient = Preconditions.checkNotNull(cronJobClient);
    this.actionManager = Preconditions.checkNotNull(actionManager);
    this.scheduleBatchSize = scheduleBatchSize;
    this.policyMetaService = Preconditions.checkNotNull(policyMetaService);
  }

  /**
   * Plans one expand pick for {@code policyId}.
   *
   * <p>This due pick still writes {@code cron-job} rows. If the cron has no later fire, the expand
   * row is deleted afterwards. The policy itself is left unchanged.
   *
   * @param policyId expand task instance id
   * @return next due time when the expand row should stay, or empty to delete the row
   */
  public Optional<Instant> plan(long policyId) {
    PolicyEntity policy = policyMetaService.getPolicyById(policyId);
    if (policy == null) {
      LOG.info("Removing expand row for missing policy {}", policyId);
      return Optional.empty();
    }
    if (!policy.enabled() || !MaintenancePolicyDefinitions.isMaintenance(policy.content())) {
      LOG.info(
          "Removing expand row for policy {} (enabled={}, maintenance={})",
          policyId,
          policy.enabled(),
          MaintenancePolicyDefinitions.isMaintenance(policy.content()));
      return Optional.empty();
    }
    if (StringUtils.isBlank(MaintenancePolicyDefinitions.timeTrigger(policy.content()))) {
      LOG.info("Removing expand row for policy {} without timeTrigger", policyId);
      return Optional.empty();
    }

    // Expand / cron has no minIntervalMs; overlap is blocked by in-flight / already-queued only.
    // Schedule this due pick before computing the next fire, so a finite cron still expands its
    // last occurrence.
    List<TableCandidate> toSchedule =
        tableEnumerator.listTableIds(policy, scheduleBatchSize, actionManager, cronJobClient);
    int scheduled = cronJobClient.scheduleNow(policy, toSchedule, scheduleBatchSize);

    // Expand picks only compute the next due. Cron checks belong to create, alter, and startup.
    // No later fire, or a cron/time zone that cannot be scheduled, deletes only the expand row.
    final Instant nextDue;
    try {
      nextDue =
          PolicyExpandClient.nextExecution(
              MaintenancePolicyDefinitions.timeTrigger(policy.content()),
              MaintenancePolicyDefinitions.timeZone(policy.content()));
    } catch (RuntimeException e) {
      LOG.warn(
          "Removing expand row for policy {} after this pick; timeTrigger has no next execution: {}",
          policyId,
          e.toString());
      return Optional.empty();
    }

    LOG.info(
        "Expanded policy {}: scheduled {} cron-job rows for {} tables (type={}); next expand due {}",
        policyId,
        scheduled,
        toSchedule.size(),
        policy.policyType(),
        nextDue);
    return Optional.of(nextDue);
  }
}
