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

  String TABLE_NAME = "table_maintenance_action";

  /**
   * SQL list of {@code job_run_meta.job_run_status} values after which a job can no longer call
   * back into the action API. Matches the terminal states of {@code JobHandle.Status}; {@code
   * CANCELLING} is not terminal because the driver may still be shutting down.
   */
  String TERMINAL_JOB_RUN_STATUSES = "'CANCELLED', 'FAILED', 'SUCCEEDED'";

  @InsertProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "insertAction")
  @Options(useGeneratedKeys = true, keyProperty = "actionMeta.actionId", keyColumn = "action_id")
  void insertAction(@Param("actionMeta") TableMaintenanceActionPO actionMeta);

  @InsertProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "insertActions")
  void insertActions(@Param("tableId") long tableId, @Param("policyIds") List<Long> policyIds);

  @UpdateProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "reclaimExpiredUnbound")
  int reclaimExpiredUnbound(
      @Param("tableId") long tableId,
      @Param("policyId") long policyId,
      @Param("claimTimeoutMs") long claimTimeoutMs);

  /**
   * Closes the open row for the table and policy when its bound job is in a terminal state.
   *
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return number of rows closed
   */
  @UpdateProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "reclaimTerminalJobAction")
  int reclaimTerminalJobAction(@Param("tableId") long tableId, @Param("policyId") long policyId);

  /**
   * Returns the open row for the table and policy while its bound job has not reached a terminal
   * state.
   *
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return the open row bound to a live job, or null
   */
  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectActiveBoundByTableAndPolicy")
  TableMaintenanceActionPO selectActiveBoundByTableAndPolicy(
      @Param("tableId") long tableId, @Param("policyId") long policyId);

  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectUnboundByTableAndPolicy")
  TableMaintenanceActionPO selectUnboundByTableAndPolicy(
      @Param("tableId") long tableId, @Param("policyId") long policyId);

  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectUnboundByTableId")
  List<TableMaintenanceActionPO> selectUnboundByTableId(@Param("tableId") long tableId);

  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectLiveUnboundByTableAndPolicy")
  TableMaintenanceActionPO selectLiveUnboundByTableAndPolicy(
      @Param("tableId") long tableId,
      @Param("policyId") long policyId,
      @Param("claimTimeoutMs") long claimTimeoutMs);

  @UpdateProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "bindJobId")
  int bindJobId(
      @Param("actionId") long actionId,
      @Param("jobId") long jobId,
      @Param("expectedCreatedAt") long expectedCreatedAt);

  @Nullable
  @SelectProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "selectById")
  TableMaintenanceActionPO selectById(@Param("actionId") long actionId);

  @SelectProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "selectByJobId")
  List<TableMaintenanceActionPO> selectByJobId(@Param("jobId") long jobId);

  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectByJobIdAndTableId")
  TableMaintenanceActionPO selectByJobIdAndTableId(
      @Param("jobId") long jobId, @Param("tableId") long tableId);

  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectByJobIdAndTableIdAndPolicyId")
  TableMaintenanceActionPO selectByJobIdAndTableIdAndPolicyId(
      @Param("jobId") long jobId, @Param("tableId") long tableId, @Param("policyId") long policyId);

  @UpdateProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "updateBeforeMetrics")
  int updateBeforeMetrics(
      @Param("actionId") long actionId, @Param("beforeMetricsId") long beforeMetricsId);

  @UpdateProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "updateAfterMetrics")
  int updateAfterMetrics(
      @Param("actionId") long actionId, @Param("afterMetricsId") long afterMetricsId);

  @UpdateProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "markFinished")
  int markFinished(@Param("actionId") long actionId, @Param("finishedAt") long finishedAt);

  @DeleteProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "deleteById")
  int deleteById(@Param("actionId") long actionId);

  @DeleteProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "deleteUnboundClaim")
  int deleteUnboundClaim(
      @Param("actionId") long actionId, @Param("expectedCreatedAt") long expectedCreatedAt);

  @DeleteProvider(type = TableMaintenanceActionSQLProviderFactory.class, method = "deleteByJobId")
  int deleteByJobId(@Param("jobId") long jobId);

  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectInFlightByTableAndPolicy")
  List<TableMaintenanceActionPO> selectInFlightByTableAndPolicy(
      @Param("tableId") long tableId, @Param("policyId") long policyId);

  @Nullable
  @SelectProvider(
      type = TableMaintenanceActionSQLProviderFactory.class,
      method = "selectMaxFinishedAt")
  Long selectMaxFinishedAt(@Param("tableId") long tableId, @Param("policyId") long policyId);
}
