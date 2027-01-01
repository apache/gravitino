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
package org.apache.gravitino.maintenance.storage.mapper;

import java.util.List;
import javax.annotation.Nullable;
import org.apache.gravitino.maintenance.storage.po.TableMaintenanceActionPO;
import org.apache.ibatis.annotations.DeleteProvider;
import org.apache.ibatis.annotations.InsertProvider;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.SelectProvider;
import org.apache.ibatis.annotations.UpdateProvider;

/** MyBatis mapper for {@code table_maintenance_action}. */
public interface TableMaintenanceActionMapper {

  /** Name of the backing table. */
  String TABLE_NAME = "table_maintenance_action";

  /**
   * Terminal statuses that TMS treats as finished immediately. When the job system records {@code
   * CANCELLED} or {@code FAILED}, the table-policy slot is released without waiting for {@code
   * claimTimeoutMs}. {@code CANCELLING} is not included because the job system has not recorded a
   * terminal result yet.
   */
  String FAILED_OR_CANCELLED_JOB_RUN_STATUSES = "'CANCELLED', 'FAILED'";

  /**
   * Job statuses that must not write maintenance metrics or finish. {@code CANCELLING} is included
   * because cancellation has already been requested; {@code SUCCEEDED} is omitted so a succeeded
   * job can still report during the occupancy grace period.
   */
  String CALLBACK_REFUSED_JOB_RUN_STATUSES = "'CANCELLING', 'CANCELLED', 'FAILED'";

  /**
   * Inserts an unbound occupancy claim and fills in the generated action id.
   *
   * @param actionMeta row to insert
   */
  @InsertProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "insertAction")
  @Options(useGeneratedKeys = true, keyProperty = "actionMeta.actionId", keyColumn = "action_id")
  void insertAction(@Param("actionMeta") TableMaintenanceActionPO actionMeta);

  /**
   * Inserts unbound occupancy claims for a commit chain in one statement.
   *
   * @param tableId table entity id
   * @param actions claim rows in chain order
   */
  @InsertProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "insertActions")
  void insertActions(
      @Param("tableId") long tableId, @Param("actions") List<TableMaintenanceActionPO> actions);

  /**
   * Closes an unbound claim older than the claim timeout.
   *
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs unbound claim TTL in milliseconds
   * @return number of rows closed
   */
  @UpdateProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "reclaimExpiredUnbound")
  int reclaimExpiredUnbound(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs);

  /**
   * Closes the open row for the table and policy type when its bound job is {@code CANCELLED} or
   * {@code FAILED}, or reached {@code SUCCEEDED} at least {@code claimTimeoutMs} ago.
   *
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs grace period after a {@code SUCCEEDED} job before its slot is released
   * @return number of rows closed
   */
  @UpdateProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "reclaimTerminalJobAction")
  int reclaimTerminalJobAction(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs);

  /**
   * Returns the open row for the table and policy type while its bound job is still running, or
   * reached {@code SUCCEEDED} less than {@code claimTimeoutMs} ago. A {@code CANCELLED} or {@code
   * FAILED} job does not occupy.
   *
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs grace period after a {@code SUCCEEDED} job before its slot is released
   * @return the open row bound to a live or recently succeeded job, or null
   */
  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectActiveBoundByTableAndPolicyType")
  TableMaintenanceActionPO selectActiveBoundByTableAndPolicyType(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs);

  /**
   * Returns the open unbound claim for the table and policy.
   *
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return the unbound claim, or null
   */
  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectUnboundByTableAndPolicy")
  TableMaintenanceActionPO selectUnboundByTableAndPolicy(
      @Param("tableId") long tableId, @Param("policyId") long policyId);

  /**
   * Returns the open unbound claims for the table, across all policies.
   *
   * @param tableId table entity id
   * @return unbound claims
   */
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectUnboundByTableId")
  List<TableMaintenanceActionPO> selectUnboundByTableId(@Param("tableId") long tableId);

  /**
   * Returns the unbound claim for the table and policy type while it is within its TTL.
   *
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs unbound claim TTL in milliseconds
   * @return the live unbound claim, or null
   */
  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectLiveUnboundByTableAndPolicyType")
  TableMaintenanceActionPO selectLiveUnboundByTableAndPolicyType(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs);

  /**
   * Binds a job run id to an unbound claim, fenced by the claim lease start.
   *
   * @param actionId action row id
   * @param jobId job run id
   * @param expectedCreatedAt claim lease start observed at acquire time
   * @return number of rows updated
   */
  @UpdateProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "bindJobId")
  int bindJobId(
      @Param("actionId") long actionId,
      @Param("jobId") long jobId,
      @Param("expectedCreatedAt") long expectedCreatedAt);

  /**
   * Returns the action row with the given id.
   *
   * @param actionId action row id
   * @return the action row, or null
   */
  @Nullable
  @SelectProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "selectById")
  TableMaintenanceActionPO selectById(@Param("actionId") long actionId);

  /**
   * Returns the action rows bound to the job run.
   *
   * @param jobId job run id
   * @return action rows; one job may cover multiple tables
   */
  @SelectProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "selectByJobId")
  List<TableMaintenanceActionPO> selectByJobId(@Param("jobId") long jobId);

  /**
   * Returns the action row bound to the job run for the table.
   *
   * @param jobId job run id
   * @param tableId table entity id
   * @return the action row, or null
   */
  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectByJobIdAndTableId")
  TableMaintenanceActionPO selectByJobIdAndTableId(
      @Param("jobId") long jobId, @Param("tableId") long tableId);

  /**
   * Returns the action row bound to the job run for the table and policy.
   *
   * @param jobId job run id
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return the action row, or null
   */
  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectByJobIdAndTableIdAndPolicyId")
  TableMaintenanceActionPO selectByJobIdAndTableIdAndPolicyId(
      @Param("jobId") long jobId, @Param("tableId") long tableId, @Param("policyId") long policyId);

  /**
   * Returns the open bound action only while its job can still accept metrics and finish writes.
   *
   * @param actionId action row id
   * @return the writable action row, or null
   */
  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectWritableBoundAction")
  TableMaintenanceActionPO selectWritableBoundAction(@Param("actionId") long actionId);

  /**
   * Sets the before-metrics pointer on a bound open row, only if not yet set and the bound job
   * still accepts callback writes.
   *
   * @param actionId action row id
   * @param beforeMetricsId id of the S0 snapshot metrics row
   * @return number of rows updated
   */
  @UpdateProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "updateBeforeMetrics")
  int updateBeforeMetrics(
      @Param("actionId") long actionId, @Param("beforeMetricsId") long beforeMetricsId);

  /**
   * Sets the after-metrics pointer on a bound open row, only if not yet set and the bound job still
   * accepts callback writes.
   *
   * @param actionId action row id
   * @param afterMetricsId id of the S1 snapshot metrics row
   * @return number of rows updated
   */
  @UpdateProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "updateAfterMetrics")
  int updateAfterMetrics(
      @Param("actionId") long actionId, @Param("afterMetricsId") long afterMetricsId);

  /**
   * Releases the occupancy slot of a bound action row whose job still accepts callback writes, and
   * records its result.
   *
   * @param actionId action row id
   * @param status result of the action, or null if not reported
   * @param error failure reason, or null
   * @return number of rows updated
   */
  @UpdateProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "markFinished")
  int markFinished(
      @Param("actionId") long actionId,
      @Param("status") @Nullable String status,
      @Param("error") @Nullable String error);

  /**
   * Deletes the action row with the given id.
   *
   * @param actionId action row id
   * @return number of rows deleted
   */
  @DeleteProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "deleteById")
  int deleteById(@Param("actionId") long actionId);

  /**
   * Deletes an unbound claim only while its lease start still matches.
   *
   * @param actionId action row id
   * @param expectedCreatedAt claim lease start observed at acquire time
   * @return number of rows deleted
   */
  @DeleteProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "deleteUnboundClaim")
  int deleteUnboundClaim(
      @Param("actionId") long actionId, @Param("expectedCreatedAt") long expectedCreatedAt);

  /**
   * Deletes the action rows bound to the job run.
   *
   * @param jobId job run id
   * @return number of rows deleted
   */
  @DeleteProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "deleteByJobId")
  int deleteByJobId(@Param("jobId") long jobId);

  /**
   * Returns the open rows for the table and policy.
   *
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return open rows
   */
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectInFlightByTableAndPolicy")
  List<TableMaintenanceActionPO> selectInFlightByTableAndPolicy(
      @Param("tableId") long tableId, @Param("policyId") long policyId);

  /**
   * Returns the latest finish time among completed rows for the table and policy.
   *
   * @param tableId table entity id
   * @param policyId policy entity id
   * @param minIntervalMs cooldown length in milliseconds
   * @return number of completed rows that finished within the cooldown
   */
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectFinishedWithinCooldown")
  long selectFinishedWithinCooldown(
      @Param("tableId") long tableId,
      @Param("policyId") long policyId,
      @Param("minIntervalMs") long minIntervalMs);
}
