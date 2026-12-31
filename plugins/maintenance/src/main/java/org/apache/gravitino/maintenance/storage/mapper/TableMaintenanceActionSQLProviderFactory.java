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

import com.google.common.collect.ImmutableMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.maintenance.storage.mapper.provider.base.TableMaintenanceActionBaseSQLProvider;
import org.apache.gravitino.maintenance.storage.mapper.provider.h2.TableMaintenanceActionH2Provider;
import org.apache.gravitino.maintenance.storage.mapper.provider.postgresql.TableMaintenanceActionPostgreSQLProvider;
import org.apache.gravitino.maintenance.storage.po.TableMaintenanceActionPO;
import org.apache.gravitino.storage.relational.JDBCBackend.JDBCBackendType;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.ibatis.annotations.Param;

/** SQL provider factory for {@link TableMaintenanceActionMapper}. */
public class TableMaintenanceActionSQLProviderFactory {

  private static final TableMaintenanceActionBaseSQLProvider MYSQL_PROVIDER =
      new TableMaintenanceActionBaseSQLProvider();
  private static final TableMaintenanceActionBaseSQLProvider H2_PROVIDER =
      new TableMaintenanceActionH2Provider();
  private static final TableMaintenanceActionBaseSQLProvider POSTGRESQL_PROVIDER =
      new TableMaintenanceActionPostgreSQLProvider();
  private static final Map<JDBCBackendType, TableMaintenanceActionBaseSQLProvider> PROVIDER_MAP =
      ImmutableMap.of(
          JDBCBackendType.MYSQL,
          MYSQL_PROVIDER,
          JDBCBackendType.H2,
          H2_PROVIDER,
          JDBCBackendType.POSTGRESQL,
          POSTGRESQL_PROVIDER);

  private TableMaintenanceActionSQLProviderFactory() {}

  /**
   * @param actionMeta row to insert
   * @return INSERT statement
   */
  public static String insertAction(@Param("actionMeta") TableMaintenanceActionPO actionMeta) {
    return getProvider().insertAction(actionMeta);
  }

  /**
   * @param tableId table entity id
   * @param actions claim rows in chain order
   * @return multi-row INSERT statement
   */
  public static String insertActions(
      @Param("tableId") long tableId, @Param("actions") List<TableMaintenanceActionPO> actions) {
    return getProvider().insertActions(tableId, actions);
  }

  /**
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs unbound claim TTL in milliseconds
   * @return UPDATE statement
   */
  public static String reclaimExpiredUnbound(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs) {
    return getProvider().reclaimExpiredUnbound(tableId, policyType, claimTimeoutMs);
  }

  /**
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs grace period after a {@code SUCCEEDED} job before its slot is released
   * @return UPDATE statement that closes an open row bound to a gone job
   */
  public static String reclaimTerminalJobAction(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs) {
    return getProvider().reclaimTerminalJobAction(tableId, policyType, claimTimeoutMs);
  }

  /**
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs grace period after a {@code SUCCEEDED} job before its slot is released
   * @return SELECT statement for an open row bound to a job that still occupies the slot
   */
  public static String selectActiveBoundByTableAndPolicyType(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs) {
    return getProvider().selectActiveBoundByTableAndPolicyType(tableId, policyType, claimTimeoutMs);
  }

  /**
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return SELECT statement
   */
  public static String selectUnboundByTableAndPolicy(
      @Param("tableId") long tableId, @Param("policyId") long policyId) {
    return getProvider().selectUnboundByTableAndPolicy(tableId, policyId);
  }

  /**
   * @param tableId table entity id
   * @return SELECT statement for unbound in-flight rows on the table
   */
  public static String selectUnboundByTableId(@Param("tableId") long tableId) {
    return getProvider().selectUnboundByTableId(tableId);
  }

  /**
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs unbound claim TTL in milliseconds
   * @return SELECT statement
   */
  public static String selectLiveUnboundByTableAndPolicyType(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs) {
    return getProvider().selectLiveUnboundByTableAndPolicyType(tableId, policyType, claimTimeoutMs);
  }

  /**
   * @param actionId action id
   * @param jobId job run id
   * @param expectedCreatedAt claim lease start observed at acquire time
   * @return UPDATE statement
   */
  public static String bindJobId(
      @Param("actionId") long actionId,
      @Param("jobId") long jobId,
      @Param("expectedCreatedAt") long expectedCreatedAt) {
    return getProvider().bindJobId(actionId, jobId, expectedCreatedAt);
  }

  /**
   * @param actionId action id
   * @return SELECT statement
   */
  public static String selectById(@Param("actionId") long actionId) {
    return getProvider().selectById(actionId);
  }

  /**
   * @param jobId job run id
   * @return SELECT statement
   */
  public static String selectByJobId(@Param("jobId") long jobId) {
    return getProvider().selectByJobId(jobId);
  }

  /**
   * @param jobId job run id
   * @param tableId table entity id
   * @return SELECT statement
   */
  public static String selectByJobIdAndTableId(
      @Param("jobId") long jobId, @Param("tableId") long tableId) {
    return getProvider().selectByJobIdAndTableId(jobId, tableId);
  }

  /**
   * @param jobId job run id
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return SELECT statement
   */
  public static String selectByJobIdAndTableIdAndPolicyId(
      @Param("jobId") long jobId,
      @Param("tableId") long tableId,
      @Param("policyId") long policyId) {
    return getProvider().selectByJobIdAndTableIdAndPolicyId(jobId, tableId, policyId);
  }

  /**
   * @param actionId action id
   * @param beforeMetricsId S0 metrics row id
   * @return UPDATE statement
   */
  public static String updateBeforeMetrics(
      @Param("actionId") long actionId, @Param("beforeMetricsId") long beforeMetricsId) {
    return getProvider().updateBeforeMetrics(actionId, beforeMetricsId);
  }

  /**
   * @param actionId action id
   * @return SELECT statement
   */
  public static String selectWritableBoundAction(@Param("actionId") long actionId) {
    return getProvider().selectWritableBoundAction(actionId);
  }

  /**
   * @param actionId action id
   * @param afterMetricsId S1 metrics row id
   * @return UPDATE statement
   */
  public static String updateAfterMetrics(
      @Param("actionId") long actionId, @Param("afterMetricsId") long afterMetricsId) {
    return getProvider().updateAfterMetrics(actionId, afterMetricsId);
  }

  /**
   * @param actionId action id
   * @param status result of the action, or null if not reported
   * @param error failure reason, or null
   * @return UPDATE statement
   */
  public static String markFinished(
      @Param("actionId") long actionId,
      @Param("status") @Nullable String status,
      @Param("error") @Nullable String error) {
    return getProvider().markFinished(actionId, status, error);
  }

  /**
   * @param actionId action id
   * @return DELETE statement
   */
  public static String deleteById(@Param("actionId") long actionId) {
    return getProvider().deleteById(actionId);
  }

  /**
   * @param actionId action id
   * @param expectedCreatedAt claim lease start
   * @return DELETE statement
   */
  public static String deleteUnboundClaim(
      @Param("actionId") long actionId, @Param("expectedCreatedAt") long expectedCreatedAt) {
    return getProvider().deleteUnboundClaim(actionId, expectedCreatedAt);
  }

  /**
   * @param jobId job run id
   * @return DELETE statement
   */
  public static String deleteByJobId(@Param("jobId") long jobId) {
    return getProvider().deleteByJobId(jobId);
  }

  /**
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return SELECT statement
   */
  public static String selectInFlightByTableAndPolicy(
      @Param("tableId") long tableId, @Param("policyId") long policyId) {
    return getProvider().selectInFlightByTableAndPolicy(tableId, policyId);
  }

  /**
   * @param tableId table entity id
   * @param policyId policy entity id
   * @param minIntervalMs cooldown length in milliseconds
   * @return SELECT statement counting completed rows inside the cooldown
   */
  public static String selectFinishedWithinCooldown(
      @Param("tableId") long tableId,
      @Param("policyId") long policyId,
      @Param("minIntervalMs") long minIntervalMs) {
    return getProvider().selectFinishedWithinCooldown(tableId, policyId, minIntervalMs);
  }

  static TableMaintenanceActionBaseSQLProvider getProvider() {
    String databaseId =
        SqlSessionFactoryHelper.getInstance()
            .getSqlSessionFactory()
            .getConfiguration()
            .getDatabaseId();
    return PROVIDER_MAP.get(JDBCBackendType.fromString(databaseId));
  }
}
