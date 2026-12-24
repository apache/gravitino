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
package org.apache.gravitino.maintenance.jobs.iceberg;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.json.JsonUtils;

/**
 * Table-side metrics bound to a snapshot id. Used for both TMS S0 (before) and S1 (after)
 * reporting.
 */
public final class TableSnapshotMetrics {

  @Nullable private final Long snapshotId;
  private final String metricsJson;

  /**
   * @param snapshotId Iceberg snapshot id for this sample, or {@code null} when HEAD is empty
   * @param metricsJson metrics payload JSON
   */
  public TableSnapshotMetrics(@Nullable Long snapshotId, String metricsJson) {
    this.snapshotId = snapshotId;
    this.metricsJson = metricsJson;
  }

  /**
   * @param snapshotId Iceberg snapshot id for this sample, or {@code null} when HEAD is empty
   * @param metrics metrics payload
   * @return sample with metrics serialized to JSON
   */
  public static TableSnapshotMetrics of(@Nullable Long snapshotId, Map<String, Object> metrics) {
    return new TableSnapshotMetrics(snapshotId, toJson(metrics));
  }

  /**
   * @return Iceberg snapshot id for this sample, or {@code null} when HEAD is empty
   */
  @Nullable
  public Long snapshotId() {
    return snapshotId;
  }

  /**
   * @return metrics payload JSON
   */
  public String metricsJson() {
    return metricsJson;
  }

  private static String toJson(Map<String, Object> metrics) {
    try {
      return JsonUtils.anyFieldMapper().writeValueAsString(metrics);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize metrics JSON", e);
    }
  }
}
