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
package org.apache.gravitino.maintenance.dto.requests;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import javax.annotation.Nullable;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import org.apache.gravitino.maintenance.dto.MaintenanceActionStatus;
import org.apache.gravitino.rest.RESTRequest;

/**
 * Closes the soft slot for one table/policy bound to a maintenance job without writing snapshot
 * metrics.
 *
 * <p>Use when a maintenance type does not sample metrics, or when metrics were already reported and
 * only occupancy release remains. Iceberg snapshot ids stay on {@code table_snapshot_metrics}; this
 * request does not carry them.
 *
 * <p>{@code status} is the result of this action. It is optional, so a request without it closes
 * the slot and leaves the result unreported.
 */
@Getter
@EqualsAndHashCode
public class MaintenanceActionFinishRequest implements RESTRequest {

  @JsonProperty("tableId")
  private final Long tableId;

  @JsonProperty("policyId")
  private final Long policyId;

  @Nullable
  @JsonProperty("status")
  private final MaintenanceActionStatus status;

  @Nullable
  @JsonProperty("error")
  private final String error;

  /** Default constructor for Jackson. */
  public MaintenanceActionFinishRequest() {
    this(null, null);
  }

  /**
   * Creates a finish request that does not report a result.
   *
   * @param tableId table entity id bound to the job
   * @param policyId policy entity id bound to the job
   */
  public MaintenanceActionFinishRequest(Long tableId, Long policyId) {
    this(tableId, policyId, null, null);
  }

  /**
   * Creates a finish request that reports the result of the action.
   *
   * @param tableId table entity id bound to the job
   * @param policyId policy entity id bound to the job
   * @param status result of the action, or null if unknown
   * @param error one-line failure reason, allowed only when {@code status} is {@code FAILED}
   */
  public MaintenanceActionFinishRequest(
      Long tableId,
      Long policyId,
      @Nullable MaintenanceActionStatus status,
      @Nullable String error) {
    this.tableId = tableId;
    this.policyId = policyId;
    this.status = status;
    this.error = error;
  }

  @Override
  public void validate() throws IllegalArgumentException {
    Preconditions.checkArgument(tableId != null && tableId > 0, "tableId must be a positive long");
    Preconditions.checkArgument(
        policyId != null && policyId > 0, "policyId must be a positive long");
    Preconditions.checkArgument(
        error == null || status == MaintenanceActionStatus.FAILED,
        "error can only be set when status is FAILED");
  }
}
