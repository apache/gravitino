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
package org.apache.gravitino.maintenance;

import com.google.common.base.Preconditions;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.maintenance.storage.service.TableMaintenanceActionMetaService;

/**
 * Decides whether a maintenance action for one table and policy can start.
 *
 * <p>Reads {@code table_maintenance_action} through {@link TableMaintenanceActionMetaService}.
 * Unbound rows ({@code job_id} null, {@code finished_at = 0}) occupy the soft slot while still
 * within TTL on the database clock. Bound rows stay occupied until Spark closes them via
 * before/after metrics with {@code ?finish=true}, or until the bound Gravitino job is {@code
 * CANCELLED} or {@code FAILED}. A {@code SUCCEEDED} job that did not close its row still occupies
 * until {@code claimTimeoutMs} after finish; {@link
 * TableMaintenanceActionMetaService#tryAcquireInFlight} then closes it. {@code CANCELLING} still
 * occupies, because the job system has not recorded a terminal result yet. Cooldown is measured on
 * the database clock. This manager only reads, and it does not acquire or release the slot.
 */
public final class MaintenanceActionManager {

  private static final TableMaintenanceActionMetaService ACTION_SERVICE =
      TableMaintenanceActionMetaService.getInstance();

  private static volatile MaintenanceActionManager instance;

  private final TableMaintenanceActionMetaService actionMetaService;
  private final long claimTimeoutMs;

  /**
   * Returns the shared action manager for the server process.
   *
   * @return singleton manager
   */
  public static MaintenanceActionManager getInstance() {
    if (instance == null) {
      synchronized (MaintenanceActionManager.class) {
        if (instance == null) {
          long claimTimeoutMs =
              TableMaintenanceConfig.from(GravitinoEnv.getInstance().config()).claimTimeoutMs();
          instance = new MaintenanceActionManager(ACTION_SERVICE, claimTimeoutMs);
        }
      }
    }
    return instance;
  }

  /**
   * Test / override constructor. Production code should use {@link #getInstance()}.
   *
   * @param actionMetaService maintenance action store
   * @param claimTimeoutMs unbound claim TTL
   */
  public MaintenanceActionManager(
      TableMaintenanceActionMetaService actionMetaService, long claimTimeoutMs) {
    Preconditions.checkArgument(claimTimeoutMs > 0, "claimTimeoutMs must be positive");
    this.actionMetaService = Preconditions.checkNotNull(actionMetaService);
    this.claimTimeoutMs = claimTimeoutMs;
  }

  /**
   * Test / override constructor with the default claim timeout.
   *
   * @param actionMetaService maintenance action store
   */
  public MaintenanceActionManager(TableMaintenanceActionMetaService actionMetaService) {
    this(actionMetaService, TableMaintenanceConfig.DEFAULT_CLAIM_TIMEOUT_MS);
  }

  /**
   * @param tableId table entity id
   * @param policyType policy type that holds the soft slot
   * @return true when an open row of this table and type is a live unbound claim, is bound to a job
   *     that is not {@code CANCELLED} or {@code FAILED}, or is bound to a {@code SUCCEEDED} job
   *     that finished less than {@code claimTimeoutMs} ago. Occupancy follows the type so a policy
   *     change cannot start a second job of the same type.
   */
  public boolean isOccupied(long tableId, String policyType) {
    Preconditions.checkArgument(StringUtils.isNotBlank(policyType), "policyType must not be blank");
    return actionMetaService.hasLiveUnboundClaim(tableId, policyType, claimTimeoutMs)
        || actionMetaService.hasActiveBoundAction(tableId, policyType, claimTimeoutMs);
  }

  /**
   * @param tableId table entity id
   * @param policyId policy entity id
   * @param minIntervalMs resolved minimum interval
   * @return true when a completed action of the table and policy finished inside the cooldown
   *     window, measured on the database clock
   */
  public boolean isCoolingDown(long tableId, long policyId, long minIntervalMs) {
    if (minIntervalMs <= 0) {
      return false;
    }
    return actionMetaService.hasFinishedWithin(tableId, policyId, minIntervalMs);
  }

  /**
   * @param tableId table entity id
   * @param policyId policy entity id used for the cooldown lookup
   * @param policyType policy type that holds the soft slot
   * @param minIntervalMs resolved minimum interval
   * @return true when the soft slot for this table and type is free and the policy cooldown has
   *     elapsed
   */
  public boolean canStart(long tableId, long policyId, String policyType, long minIntervalMs) {
    return !isOccupied(tableId, policyType) && !isCoolingDown(tableId, policyId, minIntervalMs);
  }
}
