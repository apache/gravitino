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
package org.apache.gravitino.maintenance.storage.service;

import static org.apache.gravitino.metrics.source.MetricsSource.GRAVITINO_RELATIONAL_STORE_METRIC_NAME;

import com.google.common.base.Preconditions;
import java.sql.SQLIntegrityConstraintViolationException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.maintenance.dto.MaintenanceActionStatus;
import org.apache.gravitino.maintenance.model.OccupancyClaim;
import org.apache.gravitino.maintenance.storage.mapper.TableMaintenanceActionMapper;
import org.apache.gravitino.maintenance.storage.po.TableMaintenanceActionPO;
import org.apache.gravitino.metrics.Monitored;
import org.apache.gravitino.storage.relational.utils.SessionUtils;

/** DAO service for {@code table_maintenance_action}. */
public class TableMaintenanceActionMetaService {

  /** Maximum stored length of an action error, equal to the length of the {@code error} column. */
  public static final int MAX_ERROR_LENGTH = 2048;

  /**
   * Number of attempts for a finish-time write that collides with an existing completed row on the
   * same {@code finished_at} millisecond. The database clock advances between attempts.
   */
  private static final int FINISHED_AT_ATTEMPTS = 3;

  private static final TableMaintenanceActionMetaService INSTANCE =
      new TableMaintenanceActionMetaService();

  private TableMaintenanceActionMetaService() {}

  /**
   * @return singleton service instance
   */
  public static TableMaintenanceActionMetaService getInstance() {
    return INSTANCE;
  }

  /**
   * Tries to acquire an unbound occupancy claim before {@code runJob}.
   *
   * <ol>
   *   <li>Close a row bound to a job that reached a terminal state at least {@code claimTimeoutMs}
   *       ago, and abandon an expired unbound row, by setting {@code finished_at} to the database
   *       clock (rows are retained; soft slot freed)
   *   <li>{@code INSERT} a new row with {@code finished_at = 0} and DB {@code created_at}; unique
   *       conflict means lost race
   * </ol>
   *
   * <p>{@code finished_at = 0} is the soft exclusive slot (like {@code deleted_at}); it stays until
   * {@link #markFinished}. {@code created_at} is the unbound claim lease start from the database
   * clock so multi-node TTL does not depend on JVM skew. TTL abandon never reuses {@code
   * action_id}; Spark must be injected with the new id.
   *
   * <p><b>Submit contract:</b> {@link #bindJobId} only fences the DB bind. It cannot undo a {@code
   * runJob} that already succeeded. {@link
   * org.apache.gravitino.maintenance.MaintenanceActionManager} / submit follow-ups must cancel
   * orphaned Spark work when bind fails so a crash between submit and bind cannot leave dual
   * runners.
   *
   * @param tableId table entity id
   * @param policyId policy entity id
   * @param policyType policy type snapshot stored on the claim
   * @param claimTimeoutMs unbound claim TTL
   * @return claim ({@code action_id} + DB {@code created_at}) when acquired, empty when another
   *     live claim or open run holds the slot
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "tryAcquireTableMaintenanceAction")
  public Optional<OccupancyClaim> tryAcquireInFlight(
      long tableId, long policyId, String policyType, long claimTimeoutMs) {
    Preconditions.checkArgument(claimTimeoutMs > 0, "claimTimeoutMs must be positive");
    Preconditions.checkArgument(StringUtils.isNotBlank(policyType), "policyType must not be blank");
    try {
      retryOnFinishedAtCollision(
          () -> {
            SessionUtils.doWithCommit(
                TableMaintenanceActionMapper.class,
                mapper -> {
                  mapper.reclaimTerminalJobAction(tableId, policyType.trim(), claimTimeoutMs);
                  mapper.reclaimExpiredUnbound(tableId, policyType.trim(), claimTimeoutMs);
                });
            return null;
          });
    } catch (RuntimeException e) {
      if (isUniqueViolation(e)) {
        // Another close kept colliding on finished_at; treat the slot as busy for this attempt.
        return Optional.empty();
      }
      throw e;
    }

    TableMaintenanceActionPO live =
        SessionUtils.getWithoutCommit(
            TableMaintenanceActionMapper.class,
            mapper ->
                mapper.selectLiveUnboundByTableAndPolicyType(
                    tableId, policyType.trim(), claimTimeoutMs));
    if (live != null) {
      return Optional.empty();
    }

    TableMaintenanceActionPO actionMeta =
        TableMaintenanceActionPO.builder()
            .withTableId(tableId)
            .withPolicyId(policyId)
            .withPolicyType(policyType.trim())
            .withFinishedAt(0L)
            .build();
    try {
      SessionUtils.doWithCommit(
          TableMaintenanceActionMapper.class, mapper -> mapper.insertAction(actionMeta));
    } catch (RuntimeException e) {
      if (isUniqueViolation(e)) {
        return Optional.empty();
      }
      throw e;
    }
    TableMaintenanceActionPO inserted =
        SessionUtils.getWithoutCommit(
            TableMaintenanceActionMapper.class, mapper -> mapper.selectById(actionMeta.actionId()));
    return Optional.of(new OccupancyClaim(inserted.actionId(), inserted.createdAt()));
  }

  /**
   * Tries to acquire unbound soft slots for every entry in {@code policyTypes} in one transaction
   * (commit-chain submit).
   *
   * <p>Expired unbound rows are abandoned ({@code finished_at = now}) first; every policy is then
   * inserted with a single multi-row {@code INSERT} (new {@code action_id}s). Any live slot or
   * unique conflict aborts the transaction so the caller never holds a partial chain.
   *
   * <p>Claim order follows {@code policyTypes} iteration order. Pass a {@link LinkedHashMap} when
   * that order must match the commit-chain task order.
   *
   * @param tableId table entity id
   * @param policyTypes policy id to policy type snapshot
   * @param claimTimeoutMs unbound claim TTL
   * @return one {@link OccupancyClaim} per map entry, or empty when the chain cannot be claimed
   *     atomically
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "tryAcquireTableMaintenanceActionBatch")
  public Optional<List<OccupancyClaim>> tryAcquireInFlightBatch(
      long tableId, Map<Long, String> policyTypes, long claimTimeoutMs) {
    Preconditions.checkArgument(claimTimeoutMs > 0, "claimTimeoutMs must be positive");
    Map<Long, String> normalized = normalizePolicyTypes(policyTypes);
    try {
      return Optional.of(
          retryOnFinishedAtCollision(
              () ->
                  SessionUtils.doWithCommitAndFetchResult(
                      TableMaintenanceActionMapper.class,
                      mapper ->
                          acquireBatchInTransaction(mapper, tableId, normalized, claimTimeoutMs))));
    } catch (SoftSlotBusyException e) {
      return Optional.empty();
    } catch (RuntimeException e) {
      if (isUniqueViolation(e)) {
        return Optional.empty();
      }
      throw e;
    }
  }

  private static List<OccupancyClaim> acquireBatchInTransaction(
      TableMaintenanceActionMapper mapper,
      long tableId,
      Map<Long, String> policyTypes,
      long claimTimeoutMs) {
    List<TableMaintenanceActionPO> actions = new ArrayList<>(policyTypes.size());
    for (Map.Entry<Long, String> entry : policyTypes.entrySet()) {
      long policyId = entry.getKey();
      String policyType = entry.getValue();
      mapper.reclaimTerminalJobAction(tableId, policyType, claimTimeoutMs);
      mapper.reclaimExpiredUnbound(tableId, policyType, claimTimeoutMs);
      TableMaintenanceActionPO live =
          mapper.selectLiveUnboundByTableAndPolicyType(tableId, policyType, claimTimeoutMs);
      if (live != null) {
        throw new SoftSlotBusyException();
      }
      actions.add(
          TableMaintenanceActionPO.builder()
              .withTableId(tableId)
              .withPolicyId(policyId)
              .withPolicyType(entry.getValue())
              .withFinishedAt(0L)
              .build());
    }
    mapper.insertActions(tableId, actions);
    List<OccupancyClaim> claims = new ArrayList<>(policyTypes.size());
    for (long policyId : policyTypes.keySet()) {
      TableMaintenanceActionPO unbound = mapper.selectUnboundByTableAndPolicy(tableId, policyId);
      claims.add(new OccupancyClaim(unbound.actionId(), unbound.createdAt()));
    }
    return claims;
  }

  private static Map<Long, String> normalizePolicyTypes(Map<Long, String> policyTypes) {
    Preconditions.checkArgument(
        policyTypes != null && !policyTypes.isEmpty(), "policyTypes must not be empty");
    Map<Long, String> normalized = new LinkedHashMap<>();
    Set<String> seenTypes = new HashSet<>();
    for (Map.Entry<Long, String> entry : policyTypes.entrySet()) {
      Long policyId = entry.getKey();
      String policyType = entry.getValue();
      Preconditions.checkArgument(policyId != null, "policyId must not be null");
      Preconditions.checkArgument(
          StringUtils.isNotBlank(policyType), "policyType must not be blank");
      String trimmed = policyType.trim();
      Preconditions.checkArgument(
          seenTypes.add(trimmed), "policyTypes must not contain duplicate type %s", trimmed);
      normalized.put(policyId, trimmed);
    }
    return normalized;
  }

  /**
   * Binds {@code job_run_meta.job_run_id} after a successful {@code runJob}. Does not release the
   * soft slot ({@code finished_at} stays {@code 0} until {@link #markFinished}).
   *
   * <p>Pass the {@link OccupancyClaim} from acquire / reclaim as-is. Do not re-read {@code
   * created_at} from the row: after another node reclaims, that would observe the new fence and
   * defeat reclaim fencing. The CAS matches zero rows for a stale claim.
   *
   * <p>Idempotent when the row is already bound to the same {@code jobId} and still in-flight
   * (Spark may lazy-bind before submit-side bind). Still fails when the claim was reclaimed or
   * bound to a different job.
   *
   * <p>This CAS does <em>not</em> prevent duplicate Spark submissions if {@code runJob} already
   * ran; see {@link #tryAcquireInFlight} submit contract.
   *
   * @param claim claim returned by {@link #tryAcquireInFlight}
   * @param jobId Gravitino job run id
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "bindTableMaintenanceActionJobId")
  public void bindJobId(OccupancyClaim claim, long jobId) {
    Preconditions.checkNotNull(claim, "claim must not be null");
    int updated =
        SessionUtils.doWithCommitAndFetchResult(
            TableMaintenanceActionMapper.class,
            mapper -> mapper.bindJobId(claim.actionId(), jobId, claim.createdAt()));
    if (updated == 1) {
      return;
    }
    TableMaintenanceActionPO current = getById(claim.actionId());
    if (current != null
        && Objects.equals(current.jobId(), jobId)
        && current.finishedAt() != null
        && current.finishedAt() == 0L) {
      return;
    }
    throw new IllegalStateException(
        String.format(
            "expected to bind job_id on exactly one in-flight action, updated=%s", updated));
  }

  /**
   * Binds the same Gravitino job run id to every claim from {@link #tryAcquireInFlightBatch} in one
   * transaction (commit-chain submit).
   *
   * <p>Idempotent per claim when the row is already bound to {@code jobId} and still in-flight
   * (Spark may lazy-bind before submit-side bind), matching {@link #bindJobId}.
   *
   * @param claims claims returned by batch acquire
   * @param jobId Gravitino job run id
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "bindTableMaintenanceActionJobIds")
  public void bindJobIds(List<OccupancyClaim> claims, long jobId) {
    Preconditions.checkArgument(claims != null && !claims.isEmpty(), "claims must not be empty");
    SessionUtils.doWithCommit(
        TableMaintenanceActionMapper.class,
        mapper -> {
          for (OccupancyClaim claim : claims) {
            Preconditions.checkNotNull(claim, "claim must not be null");
            int updated = mapper.bindJobId(claim.actionId(), jobId, claim.createdAt());
            if (updated == 1) {
              continue;
            }
            TableMaintenanceActionPO current = mapper.selectById(claim.actionId());
            Preconditions.checkState(
                current != null
                    && Objects.equals(current.jobId(), jobId)
                    && current.finishedAt() != null
                    && current.finishedAt() == 0L,
                "expected to bind job_id on claim id=%s, updated=%s",
                claim.actionId(),
                updated);
          }
        });
  }

  /**
   * Releases unbound claims after a failed submit. Each delete is fenced on {@code (action_id,
   * created_at)} so a concurrent abandon's new soft slot is not removed.
   *
   * @param claims claims to release
   */
  public void deleteClaims(List<OccupancyClaim> claims) {
    if (claims == null || claims.isEmpty()) {
      return;
    }
    for (OccupancyClaim claim : claims) {
      if (claim == null) {
        continue;
      }
      deleteUnboundClaim(claim);
    }
  }

  /**
   * @param actionId action row id
   * @return action row or null
   */
  @Nullable
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getTableMaintenanceActionById")
  public TableMaintenanceActionPO getById(long actionId) {
    return SessionUtils.getWithoutCommit(
        TableMaintenanceActionMapper.class, mapper -> mapper.selectById(actionId));
  }

  /**
   * Lists all action rows bound to a Gravitino job run. One Spark job may cover multiple tables, so
   * the same {@code job_id} can appear on more than one row.
   *
   * @param jobId Gravitino job run id
   * @return bound action rows (empty when none)
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listTableMaintenanceActionsByJobId")
  public List<TableMaintenanceActionPO> listByJobId(long jobId) {
    List<TableMaintenanceActionPO> rows =
        SessionUtils.getWithoutCommit(
            TableMaintenanceActionMapper.class, mapper -> mapper.selectByJobId(jobId));
    return rows == null ? Collections.emptyList() : rows;
  }

  /**
   * @param jobId Gravitino job run id
   * @param tableId table entity id
   * @return action row for that job/table or null
   */
  @Nullable
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getTableMaintenanceActionByJobIdAndTableId")
  public TableMaintenanceActionPO getByJobIdAndTableId(long jobId, long tableId) {
    return SessionUtils.getWithoutCommit(
        TableMaintenanceActionMapper.class,
        mapper -> mapper.selectByJobIdAndTableId(jobId, tableId));
  }

  /**
   * @param jobId Gravitino job run id
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return action row for that job/table/policy or null
   */
  @Nullable
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getTableMaintenanceActionByJobIdAndTableIdAndPolicyId")
  public TableMaintenanceActionPO getByJobIdAndTableIdAndPolicyId(
      long jobId, long tableId, long policyId) {
    return SessionUtils.getWithoutCommit(
        TableMaintenanceActionMapper.class,
        mapper -> mapper.selectByJobIdAndTableIdAndPolicyId(jobId, tableId, policyId));
  }

  /**
   * Returns the open bound action only while its job can still accept metrics and finish writes.
   *
   * @param actionId action row id
   * @return the writable action row, or null
   */
  @Nullable
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getWritableBoundTableMaintenanceAction")
  public TableMaintenanceActionPO getWritableBoundAction(long actionId) {
    return SessionUtils.getWithoutCommit(
        TableMaintenanceActionMapper.class, mapper -> mapper.selectWritableBoundAction(actionId));
  }

  /**
   * Records the S0 metrics row id for a bound in-flight action.
   *
   * <p>Requires {@code job_id IS NOT NULL}, {@code finished_at = 0}, and a job that still accepts
   * callback writes. Safe to retry with the same {@code beforeMetricsId}. A different metrics id on
   * an already-set row fails.
   *
   * @param actionId action row id
   * @param beforeMetricsId {@code table_snapshot_metrics.metrics_id} for S0
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "recordTableMaintenanceActionBeforeMetrics")
  public void recordBeforeMetrics(long actionId, long beforeMetricsId) {
    int updated =
        SessionUtils.doWithCommitAndFetchResult(
            TableMaintenanceActionMapper.class,
            mapper -> mapper.updateBeforeMetrics(actionId, beforeMetricsId));
    if (updated == 1) {
      return;
    }
    TableMaintenanceActionPO current = getById(actionId);
    if (current != null
        && current.beforeMetricsId() != null
        && current.beforeMetricsId() == beforeMetricsId
        && current.finishedAt() != null
        && current.finishedAt() == 0L) {
      return;
    }
    refuseIfJobNoLongerAcceptsWrites(actionId, current);
    Preconditions.checkState(
        current != null
            && current.jobId() != null
            && current.finishedAt() != null
            && current.finishedAt() == 0L,
        "expected a bound unfinished action for action_id=%s",
        actionId);
    Preconditions.checkState(
        current.beforeMetricsId() != null && current.beforeMetricsId() == beforeMetricsId,
        "before_metrics_id already set to %s, refusing %s",
        current.beforeMetricsId(),
        beforeMetricsId);
  }

  /**
   * Records the S1 metrics row id for a bound in-flight action.
   *
   * <p>Safe to retry with the same {@code afterMetricsId}. A different metrics id on an already-set
   * row fails.
   *
   * @param actionId action row id
   * @param afterMetricsId {@code table_snapshot_metrics.metrics_id} for S1
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "recordTableMaintenanceActionAfterMetrics")
  public void recordAfterMetrics(long actionId, long afterMetricsId) {
    int updated =
        SessionUtils.doWithCommitAndFetchResult(
            TableMaintenanceActionMapper.class,
            mapper -> mapper.updateAfterMetrics(actionId, afterMetricsId));
    if (updated == 1) {
      return;
    }
    TableMaintenanceActionPO current = getById(actionId);
    if (current != null
        && current.afterMetricsId() != null
        && current.afterMetricsId() == afterMetricsId
        && current.finishedAt() != null
        && current.finishedAt() == 0L) {
      return;
    }
    refuseIfJobNoLongerAcceptsWrites(actionId, current);
    Preconditions.checkState(
        current != null
            && current.jobId() != null
            && current.finishedAt() != null
            && current.finishedAt() == 0L,
        "expected a bound unfinished action for action_id=%s",
        actionId);
    Preconditions.checkState(
        current.afterMetricsId() != null && current.afterMetricsId() == afterMetricsId,
        "after_metrics_id already set to %s, refusing %s",
        current.afterMetricsId(),
        afterMetricsId);
  }

  /**
   * Same as {@link #markFinished(long, MaintenanceActionStatus, String)} without a reported result.
   *
   * @param actionId action row id
   */
  public void markFinished(long actionId) {
    markFinished(actionId, null, null);
  }

  /**
   * Marks one bound in-flight action finished by {@code action_id}, setting {@code finished_at} to
   * the database clock.
   *
   * <p>{@code UNIQUE(table_id, policy_id, finished_at)} and {@code UNIQUE(table_id, policy_type,
   * finished_at)} exist so {@code finished_at = 0} is a single soft slot per table and type (like
   * {@code deleted_at}). Those indexes also reject two completed rows of one pair with the same
   * millisecond, so a collision is retried a few times before the error is raised.
   *
   * <p>Does not write metrics pointers; call {@link #recordBeforeMetrics} / {@link
   * #recordAfterMetrics} separately when sampling. Safe to retry when the row is already finished.
   * Refuses a new finish while the bound job is {@code CANCELLING}, {@code CANCELLED}, or {@code
   * FAILED}.
   *
   * <p>The first finish keeps its result. An {@code error} longer than {@link #MAX_ERROR_LENGTH} is
   * truncated.
   *
   * @param actionId action row id
   * @param status result of the action, or null if not reported
   * @param error one-line failure reason, or null
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "markTableMaintenanceActionFinished")
  public void markFinished(
      long actionId, @Nullable MaintenanceActionStatus status, @Nullable String error) {
    String statusName = status == null ? null : status.name();
    String storedError = truncateError(error);
    int updated =
        retryOnFinishedAtCollision(
            () ->
                SessionUtils.doWithCommitAndFetchResult(
                    TableMaintenanceActionMapper.class,
                    mapper -> mapper.markFinished(actionId, statusName, storedError)));
    if (updated == 1) {
      return;
    }
    TableMaintenanceActionPO current = getById(actionId);
    if (current != null && current.finishedAt() != null && current.finishedAt() > 0L) {
      return;
    }
    refuseIfJobNoLongerAcceptsWrites(actionId, current);
    Preconditions.checkState(
        current != null && current.finishedAt() != null && current.finishedAt() > 0L,
        "expected finished action for action_id=%s, updated=%s",
        actionId,
        updated);
  }

  @Nullable
  private static String truncateError(@Nullable String error) {
    if (error == null || error.length() <= MAX_ERROR_LENGTH) {
      return error;
    }
    // Do not cut a surrogate pair in half: databases reject the resulting invalid character.
    int end =
        Character.isHighSurrogate(error.charAt(MAX_ERROR_LENGTH - 1))
            ? MAX_ERROR_LENGTH - 1
            : MAX_ERROR_LENGTH;
    return error.substring(0, end);
  }

  private void refuseIfJobNoLongerAcceptsWrites(
      long actionId, @Nullable TableMaintenanceActionPO current) {
    if (current != null
        && current.jobId() != null
        && current.finishedAt() != null
        && current.finishedAt() == 0L
        && getWritableBoundAction(actionId) == null) {
      throw new NoSuchEntityException(
          "maintenance action action_id=%s cannot accept writes while its job is CANCELLING,"
              + " CANCELLED, or FAILED",
          actionId);
    }
  }

  /**
   * Deletes the {@code table_maintenance_action} row. Does not delete {@code
   * table_snapshot_metrics}; metrics are retained for TTL/N cleanup.
   *
   * @param actionId action row id
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteTableMaintenanceActionById")
  public void deleteById(long actionId) {
    SessionUtils.doWithCommit(
        TableMaintenanceActionMapper.class, mapper -> mapper.deleteById(actionId));
  }

  /**
   * Releases an unbound occupancy claim when submit / bind fails.
   *
   * <p>Deletes only when {@code (action_id, created_at)} still match and the row is unbound. A
   * concurrent abandon that closed this row leaves the successor soft slot intact (returns {@code
   * false}).
   *
   * @param claim claim returned by {@link #tryAcquireInFlight}
   * @return {@code true} when this claim lease was deleted
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteUnboundTableMaintenanceActionClaim")
  public boolean deleteUnboundClaim(OccupancyClaim claim) {
    Preconditions.checkNotNull(claim, "claim must not be null");
    int deleted =
        SessionUtils.doWithCommitAndFetchResult(
            TableMaintenanceActionMapper.class,
            mapper -> mapper.deleteUnboundClaim(claim.actionId(), claim.createdAt()));
    return deleted == 1;
  }

  /**
   * Deletes the {@code table_maintenance_action} row keyed by job run id. Does not delete metrics.
   *
   * @param jobId Gravitino job run id
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteTableMaintenanceActionByJobId")
  public void deleteByJobId(long jobId) {
    SessionUtils.doWithCommit(
        TableMaintenanceActionMapper.class, mapper -> mapper.deleteByJobId(jobId));
  }

  /**
   * @param tableId table entity id
   * @param policyId policy entity id
   * @return open rows with {@code finished_at = 0} (at most one per table/policy; may include a
   *     terminal job not yet marked finished)
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listInFlightTableMaintenanceActions")
  public List<TableMaintenanceActionPO> listInFlight(long tableId, long policyId) {
    List<TableMaintenanceActionPO> open =
        SessionUtils.getWithoutCommit(
            TableMaintenanceActionMapper.class,
            mapper -> mapper.selectInFlightByTableAndPolicy(tableId, policyId));
    return open == null ? Collections.emptyList() : open;
  }

  /**
   * Whether an open row is bound to a Gravitino job that still occupies the soft slot. A {@code
   * CANCELLED} or {@code FAILED} job does not occupy. A {@code SUCCEEDED} job that did not close
   * its row occupies until {@code claimTimeoutMs} after finish. The next acquire closes a stale
   * row. This is a pure read.
   *
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs grace period after a {@code SUCCEEDED} job before its slot is released
   * @return true when a bound row still waits on a live job or on the succeeded-job grace period
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "hasActiveBoundTableMaintenanceAction")
  public boolean hasActiveBoundAction(long tableId, String policyType, long claimTimeoutMs) {
    Preconditions.checkArgument(claimTimeoutMs > 0, "claimTimeoutMs must be positive");
    Preconditions.checkArgument(StringUtils.isNotBlank(policyType), "policyType must not be blank");
    TableMaintenanceActionPO active =
        SessionUtils.getWithoutCommit(
            TableMaintenanceActionMapper.class,
            mapper ->
                mapper.selectActiveBoundByTableAndPolicyType(
                    tableId, policyType.trim(), claimTimeoutMs));
    return active != null;
  }

  /**
   * Whether an unbound claim is still within TTL on the <strong>database</strong> clock.
   *
   * <p>Must not be evaluated with {@code System.currentTimeMillis()} against {@code created_at}:
   * acquire/reclaim already use DB time, and JVM skew would disagree with that lease.
   *
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @param claimTimeoutMs unbound claim TTL
   * @return true when a live unbound claim holds the soft slot
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "hasLiveUnboundTableMaintenanceAction")
  public boolean hasLiveUnboundClaim(long tableId, String policyType, long claimTimeoutMs) {
    Preconditions.checkArgument(claimTimeoutMs > 0, "claimTimeoutMs must be positive");
    Preconditions.checkArgument(StringUtils.isNotBlank(policyType), "policyType must not be blank");
    TableMaintenanceActionPO live =
        SessionUtils.getWithoutCommit(
            TableMaintenanceActionMapper.class,
            mapper ->
                mapper.selectLiveUnboundByTableAndPolicyType(
                    tableId, policyType.trim(), claimTimeoutMs));
    return live != null;
  }

  /**
   * Whether a completed action of the table and policy finished within the last {@code
   * minIntervalMs}. Both sides of the comparison use the database clock, so JVM skew between
   * servers does not affect the cooldown.
   *
   * @param tableId table entity id
   * @param policyId policy entity id
   * @param minIntervalMs cooldown length in milliseconds
   * @return true when the cooldown is still active
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "hasFinishedWithinTableMaintenanceAction")
  public boolean hasFinishedWithin(long tableId, long policyId, long minIntervalMs) {
    Preconditions.checkArgument(minIntervalMs > 0, "minIntervalMs must be positive");
    long count =
        SessionUtils.getWithoutCommit(
            TableMaintenanceActionMapper.class,
            mapper -> mapper.selectFinishedWithinCooldown(tableId, policyId, minIntervalMs));
    return count > 0;
  }

  /**
   * Runs a write that sets {@code finished_at} and retries it when another completed row of the
   * same pair already has the same millisecond. Each retry runs on a later database clock reading.
   *
   * @param action the write to run
   * @return the result of the first attempt that does not collide
   * @throws RuntimeException the collision when every attempt collides, or any other failure
   */
  private static <T> T retryOnFinishedAtCollision(Supplier<T> action) {
    for (int attempt = 1; ; attempt++) {
      try {
        return action.get();
      } catch (RuntimeException e) {
        if (!isUniqueViolation(e) || attempt >= FINISHED_AT_ATTEMPTS) {
          throw e;
        }
      }
    }
  }

  private static boolean isUniqueViolation(Throwable throwable) {
    for (Throwable t = throwable; t != null; t = t.getCause()) {
      if (t instanceof SQLIntegrityConstraintViolationException) {
        return true;
      }
      String message = t.getMessage();
      if (message != null) {
        String lower = message.toLowerCase(Locale.ROOT);
        if (lower.contains("unique") || lower.contains("duplicate")) {
          return true;
        }
      }
    }
    return false;
  }

  /** Thrown inside a batch-acquire transaction to roll back when any soft slot is busy. */
  private static final class SoftSlotBusyException extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }
}
