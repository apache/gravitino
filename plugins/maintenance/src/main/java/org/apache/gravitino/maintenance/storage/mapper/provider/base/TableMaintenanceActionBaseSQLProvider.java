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
package org.apache.gravitino.maintenance.storage.mapper.provider.base;

import static org.apache.gravitino.maintenance.storage.mapper.TableMaintenanceActionMapper.CALLBACK_REFUSED_JOB_RUN_STATUSES;
import static org.apache.gravitino.maintenance.storage.mapper.TableMaintenanceActionMapper.FAILED_OR_CANCELLED_JOB_RUN_STATUSES;
import static org.apache.gravitino.maintenance.storage.mapper.TableMaintenanceActionMapper.TABLE_NAME;

import java.util.List;
import javax.annotation.Nullable;
import org.apache.gravitino.maintenance.storage.po.TableMaintenanceActionPO;
import org.apache.gravitino.storage.relational.mapper.JobMetaMapper;
import org.apache.gravitino.storage.relational.mapper.provider.DatabaseTimeSQL;
import org.apache.ibatis.annotations.Param;

/** Portable SQL for {@code table_maintenance_action} (MySQL / H2 {@code MODE=MYSQL}). */
public class TableMaintenanceActionBaseSQLProvider {

  /**
   * @return SQL expression for the database clock in epoch millis
   */
  protected String currentTimeMillisExpr() {
    return DatabaseTimeSQL.MYSQL;
  }

  /**
   * Inserts an unbound occupancy claim before {@code runJob}. {@code finished_at = 0} holds the
   * exclusive soft slot (same pattern as {@code deleted_at}); {@code created_at} is the claim lease
   * start from the database clock.
   *
   * @param actionMeta row to insert ({@code createdAt} is ignored; DB time is used)
   * @return INSERT statement
   */
  public String insertAction(@Param("actionMeta") TableMaintenanceActionPO actionMeta) {
    return "INSERT INTO "
        + TABLE_NAME
        + " (table_id, policy_id, policy_type, created_at, finished_at)"
        + " VALUES (#{actionMeta.tableId}, #{actionMeta.policyId}, #{actionMeta.policyType}, "
        + currentTimeMillisExpr()
        + ", 0)";
  }

  /**
   * Inserts unbound occupancy claims for a commit chain in one statement. Each {@code (table_id,
   * policy_id, finished_at=0)} and {@code (table_id, policy_type, finished_at=0)} must be free or
   * the unique index rejects the whole batch.
   *
   * @param tableId table entity id (shared by all chain members)
   * @param actions claim rows in chain order; each row carries {@code policyId} and {@code
   *     policyType}
   * @return multi-row INSERT statement
   */
  public String insertActions(
      @Param("tableId") long tableId, @Param("actions") List<TableMaintenanceActionPO> actions) {
    String now = currentTimeMillisExpr();
    return "<script>"
        + "INSERT INTO "
        + TABLE_NAME
        + " (table_id, policy_id, policy_type, created_at, finished_at) VALUES "
        + "<foreach item='action' collection='actions' separator=','>"
        + "(#{tableId}, #{action.policyId}, #{action.policyType}, "
        + now
        + ", 0)"
        + "</foreach>"
        + "</script>";
  }

  /**
   * Abandons an expired unbound soft slot by setting {@code finished_at} to the database clock.
   * Callers then {@code INSERT} a new in-flight row (new {@code action_id}). Lease age uses the
   * database clock so multi-node TTL does not depend on JVM skew.
   *
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs unbound claim TTL in milliseconds
   * @return UPDATE statement
   */
  public String reclaimExpiredUnbound(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs) {
    String now = currentTimeMillisExpr();
    return "UPDATE "
        + TABLE_NAME
        + " SET finished_at = "
        + now
        + " WHERE table_id = #{tableId} AND policy_type = #{policyType}"
        + " AND job_id IS NULL AND finished_at = 0"
        + " AND created_at <= ("
        + now
        + ") - #{claimTimeoutMs}";
  }

  /**
   * Closes an open row whose bound Gravitino job is gone, by setting {@code finished_at} to the
   * database clock. See {@link #boundToTerminalJob()} for the exact rule. Spark normally closes the
   * row through the finish callback; a cancelled or crashed driver never reaches it, so without
   * this the soft slot stays occupied forever. No metrics pointers are written. The row is
   * retained, and callers then {@code INSERT} a new in-flight row.
   *
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs grace period after a {@code SUCCEEDED} job, a soft-deleted job, or an
   *     unbound claim before its slot is released
   * @return UPDATE statement
   */
  public String reclaimTerminalJobAction(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs) {
    return "UPDATE "
        + TABLE_NAME
        + " SET finished_at = "
        + currentTimeMillisExpr()
        + " WHERE table_id = #{tableId} AND policy_type = #{policyType}"
        + " AND finished_at = 0 AND "
        + boundToTerminalJob();
  }

  /**
   * Returns the open row for {@code (table_id, policy_type)} only while its bound job can still
   * call back: the job is not {@code CANCELLED} or {@code FAILED}, and a {@code SUCCEEDED} job
   * finished less than {@code claimTimeoutMs} ago. This is the read-only counterpart of {@link
   * #reclaimTerminalJobAction}.
   *
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs grace period after a {@code SUCCEEDED} job before its slot is released
   * @return SELECT statement
   */
  public String selectActiveBoundByTableAndPolicyType(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs) {
    return selectColumns()
        + " WHERE table_id = #{tableId} AND policy_type = #{policyType}"
        + " AND job_id IS NOT NULL AND finished_at = 0 AND NOT ("
        + boundToTerminalJob()
        + ")";
  }

  /**
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return SELECT statement for the unbound claim row
   */
  public String selectUnboundByTableAndPolicy(
      @Param("tableId") long tableId, @Param("policyId") long policyId) {
    return selectColumns()
        + " WHERE table_id = #{tableId} AND policy_id = #{policyId}"
        + " AND job_id IS NULL AND finished_at = 0";
  }

  /**
   * Unbound in-flight claims for a table (any policy).
   *
   * @param tableId table entity id
   * @return SELECT statement
   */
  public String selectUnboundByTableId(@Param("tableId") long tableId) {
    return selectColumns() + " WHERE table_id = #{tableId} AND job_id IS NULL AND finished_at = 0";
  }

  /**
   * Live unbound claim still within TTL on the database clock.
   *
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs unbound claim TTL in milliseconds
   * @return SELECT statement
   */
  public String selectLiveUnboundByTableAndPolicyType(
      @Param("tableId") long tableId,
      @Param("policyType") String policyType,
      @Param("claimTimeoutMs") long claimTimeoutMs) {
    return selectColumns()
        + " WHERE table_id = #{tableId} AND policy_type = #{policyType}"
        + " AND job_id IS NULL AND finished_at = 0"
        + " AND created_at > ("
        + currentTimeMillisExpr()
        + ") - #{claimTimeoutMs}";
  }

  /**
   * Binds the Gravitino job run id after {@code runJob}. Keeps {@code finished_at = 0} so the soft
   * slot covers the whole run. {@code expectedCreatedAt} fences against a concurrent abandon that
   * closed this row and inserted a new {@code action_id}.
   *
   * @param actionId action row id
   * @param jobId {@code job_run_meta.job_run_id}
   * @param expectedCreatedAt claim lease start observed at acquire time
   * @return UPDATE statement
   */
  public String bindJobId(
      @Param("actionId") long actionId,
      @Param("jobId") long jobId,
      @Param("expectedCreatedAt") long expectedCreatedAt) {
    return "UPDATE "
        + TABLE_NAME
        + " SET job_id = #{jobId}"
        + " WHERE action_id = #{actionId} AND job_id IS NULL AND finished_at = 0"
        + " AND created_at = #{expectedCreatedAt}";
  }

  /**
   * @param actionId action row id
   * @return SELECT statement
   */
  public String selectById(@Param("actionId") long actionId) {
    return selectColumns() + " WHERE action_id = #{actionId}";
  }

  /**
   * @param jobId Gravitino job run id
   * @return SELECT statement (one job may cover multiple tables)
   */
  public String selectByJobId(@Param("jobId") long jobId) {
    return selectColumns() + " WHERE job_id = #{jobId}";
  }

  /**
   * @param jobId Gravitino job run id
   * @param tableId table entity id
   * @return SELECT statement
   */
  public String selectByJobIdAndTableId(
      @Param("jobId") long jobId, @Param("tableId") long tableId) {
    return selectColumns() + " WHERE job_id = #{jobId} AND table_id = #{tableId}";
  }

  /**
   * @param jobId Gravitino job run id
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return SELECT statement
   */
  public String selectByJobIdAndTableIdAndPolicyId(
      @Param("jobId") long jobId,
      @Param("tableId") long tableId,
      @Param("policyId") long policyId) {
    return selectColumns()
        + " WHERE job_id = #{jobId} AND table_id = #{tableId} AND policy_id = #{policyId}";
  }

  /**
   * Sets {@code before_metrics_id} when {@code S0} is sampled ({@code IS NULL} first write).
   * Requires the soft slot to be bound ({@code job_id IS NOT NULL}) so unbound TTL cannot abandon
   * the row after a successful metrics write. The bound job must still accept callback writes.
   *
   * @param actionId action row id
   * @param beforeMetricsId {@code table_snapshot_metrics.metrics_id} for the S0 sample
   * @return UPDATE statement
   */
  public String updateBeforeMetrics(
      @Param("actionId") long actionId, @Param("beforeMetricsId") long beforeMetricsId) {
    return "UPDATE "
        + TABLE_NAME
        + " SET before_metrics_id = #{beforeMetricsId}"
        + " WHERE action_id = #{actionId}"
        + " AND job_id IS NOT NULL AND before_metrics_id IS NULL AND finished_at = 0 AND "
        + boundJobAcceptsCallback();
  }

  /**
   * Sets {@code after_metrics_id} when {@code S1} is sampled ({@code IS NULL} first write) while
   * the soft slot is still open, bound, and the job still accepts callback writes.
   *
   * @param actionId action row id
   * @param afterMetricsId {@code table_snapshot_metrics.metrics_id} for the S1 sample
   * @return UPDATE statement
   */
  public String updateAfterMetrics(
      @Param("actionId") long actionId, @Param("afterMetricsId") long afterMetricsId) {
    return "UPDATE "
        + TABLE_NAME
        + " SET after_metrics_id = #{afterMetricsId}"
        + " WHERE action_id = #{actionId}"
        + " AND job_id IS NOT NULL AND after_metrics_id IS NULL AND finished_at = 0 AND "
        + boundJobAcceptsCallback();
  }

  /**
   * Releases the soft slot for one bound action row, setting {@code finished_at} to the database
   * clock and recording the result, but only while the bound job still accepts callback writes.
   * Does not write metrics pointers; S0/S1 use {@link #updateBeforeMetrics} / {@link
   * #updateAfterMetrics}.
   *
   * <p>Only one in-flight row exists per {@code (table_id, policy_type)} ({@code finished_at = 0}),
   * so a policy change cannot start a second job of the same type. Finish timestamps can still
   * collide across two completed rows of that pair in the same millisecond.
   *
   * @param actionId action row id
   * @param status result of the action, or null if not reported
   * @param error failure reason, or null
   * @return UPDATE statement
   */
  public String markFinished(
      @Param("actionId") long actionId,
      @Param("status") @Nullable String status,
      @Param("error") @Nullable String error) {
    return "UPDATE "
        + TABLE_NAME
        + " SET finished_at = "
        + currentTimeMillisExpr()
        + ", status = #{status,jdbcType=VARCHAR}, error = #{error,jdbcType=VARCHAR}"
        + " WHERE action_id = #{actionId} AND job_id IS NOT NULL AND finished_at = 0 AND "
        + boundJobAcceptsCallback();
  }

  /**
   * Returns the open bound action only while its job can still accept metrics and finish writes.
   *
   * @param actionId action row id
   * @return SELECT statement
   */
  public String selectWritableBoundAction(@Param("actionId") long actionId) {
    return selectColumns()
        + " WHERE action_id = #{actionId} AND job_id IS NOT NULL AND finished_at = 0 AND "
        + boundJobAcceptsCallback();
  }

  /**
   * @param actionId action row id
   * @return DELETE statement
   */
  public String deleteById(@Param("actionId") long actionId) {
    return "DELETE FROM " + TABLE_NAME + " WHERE action_id = #{actionId}";
  }

  /**
   * Deletes an unbound claim only when the lease {@code created_at} still matches. A concurrent
   * abandon that closed this row leaves the new owner's {@code action_id} intact.
   *
   * @param actionId action row id
   * @param expectedCreatedAt claim lease start observed at acquire time
   * @return DELETE statement
   */
  public String deleteUnboundClaim(
      @Param("actionId") long actionId, @Param("expectedCreatedAt") long expectedCreatedAt) {
    return "DELETE FROM "
        + TABLE_NAME
        + " WHERE action_id = #{actionId} AND job_id IS NULL AND finished_at = 0"
        + " AND created_at = #{expectedCreatedAt}";
  }

  /**
   * @param jobId Gravitino job run id
   * @return DELETE statement
   */
  public String deleteByJobId(@Param("jobId") long jobId) {
    return "DELETE FROM " + TABLE_NAME + " WHERE job_id = #{jobId}";
  }

  /**
   * Returns the open row ({@code finished_at = 0}) for {@code (table_id, policy_id)}, if any.
   *
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return SELECT statement
   */
  public String selectInFlightByTableAndPolicy(
      @Param("tableId") long tableId, @Param("policyId") long policyId) {
    return selectColumns()
        + " WHERE table_id = #{tableId} AND policy_id = #{policyId} AND finished_at = 0";
  }

  /**
   * Counts completed rows for {@code (table_id, policy_id)} that finished within the last {@code
   * minIntervalMs}, measured on the database clock. A non-zero count means the cooldown is active.
   *
   * @param tableId table entity id
   * @param policyId policy entity id
   * @param minIntervalMs cooldown length in milliseconds
   * @return SELECT statement
   */
  public String selectFinishedWithinCooldown(
      @Param("tableId") long tableId,
      @Param("policyId") long policyId,
      @Param("minIntervalMs") long minIntervalMs) {
    return "SELECT COUNT(*) FROM "
        + TABLE_NAME
        + " WHERE table_id = #{tableId} AND policy_id = #{policyId}"
        + " AND finished_at > 0 AND finished_at > ("
        + currentTimeMillisExpr()
        + ") - #{minIntervalMs}";
  }

  /**
   * Predicate on {@code table_maintenance_action.job_id}: the bound job is gone for good, so its
   * driver can no longer call back. The job counts as gone when it is:
   *
   * <ul>
   *   <li>{@code CANCELLED} or {@code FAILED}: the job system has already recorded the run as
   *       finished, so TMS releases the slot at once;
   *   <li>{@code SUCCEEDED} and finished at least {@code claimTimeoutMs} ago; a succeeded job
   *       without a finish time counts as finished long ago;
   *   <li>soft-deleted, for example by a template or metalake drop, and deleted at least {@code
   *       claimTimeoutMs} ago; a running driver of such a job may outlive the grace period;
   *   <li>missing from {@code job_run_meta} altogether; there is no timestamp to start the grace
   *       from, so it counts as gone at once.
   * </ul>
   *
   * <p>An unbound claim ({@code job_id IS NULL}) never matches. The SQL uses the {@code
   * claimTimeoutMs} parameter, so callers must bind it.
   *
   * @return predicate on {@code job_id}
   */
  private String boundToTerminalJob() {
    String now = currentTimeMillisExpr();
    return "(job_id IS NOT NULL AND ("
        + "job_id IN (SELECT job_run_id FROM "
        + JobMetaMapper.TABLE_NAME
        + " WHERE deleted_at = 0 AND job_run_status IN ("
        + FAILED_OR_CANCELLED_JOB_RUN_STATUSES
        + "))"
        + " OR job_id IN (SELECT job_run_id FROM "
        + JobMetaMapper.TABLE_NAME
        + " WHERE deleted_at = 0 AND job_run_status = 'SUCCEEDED'"
        + " AND COALESCE(job_finished_at, 0) <= ("
        + now
        + ") - #{claimTimeoutMs})"
        + " OR job_id IN (SELECT job_run_id FROM "
        + JobMetaMapper.TABLE_NAME
        + " WHERE deleted_at > 0 AND deleted_at <= ("
        + now
        + ") - #{claimTimeoutMs})"
        + " OR NOT EXISTS (SELECT 1 FROM "
        + JobMetaMapper.TABLE_NAME
        + " jr WHERE jr.job_run_id = "
        + TABLE_NAME
        + ".job_id)))";
  }

  /**
   * Predicate: the bound job still accepts Spark callback writes. Missing, soft-deleted, {@code
   * CANCELLING}, {@code CANCELLED}, and {@code FAILED} jobs do not match.
   *
   * @return predicate on {@code job_id}
   */
  private String boundJobAcceptsCallback() {
    return "job_id IN (SELECT job_run_id FROM "
        + JobMetaMapper.TABLE_NAME
        + " WHERE deleted_at = 0 AND job_run_status NOT IN ("
        + CALLBACK_REFUSED_JOB_RUN_STATUSES
        + "))";
  }

  private static String selectColumns() {
    return "SELECT action_id AS actionId, job_id AS jobId, table_id AS tableId, policy_id AS policyId,"
        + " policy_type AS policyType, before_metrics_id AS beforeMetricsId,"
        + " after_metrics_id AS afterMetricsId, created_at AS createdAt, finished_at AS finishedAt,"
        + " status, error"
        + " FROM "
        + TABLE_NAME;
  }
}
