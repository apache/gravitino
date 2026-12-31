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

import org.apache.gravitino.maintenance.storage.mapper.TableMaintenanceActionMapper;
import org.apache.gravitino.maintenance.storage.mapper.TableSnapshotMetricsMapper;
import org.apache.gravitino.maintenance.storage.po.TableSnapshotMetricsPO;
import org.apache.gravitino.storage.relational.mapper.JobMetaMapper;
import org.apache.ibatis.annotations.Param;

/** Portable SQL for {@code table_snapshot_metrics}. */
public class TableSnapshotMetricsBaseSQLProvider {

  /**
   * @param metricsMeta metrics row
   * @return INSERT statement
   */
  public String insertMetrics(@Param("metricsMeta") TableSnapshotMetricsPO metricsMeta) {
    return "INSERT INTO "
        + TableSnapshotMetricsMapper.TABLE_NAME
        + " (table_id, policy_id, policy_type, snapshot_id, metrics_value, created_at)"
        + " VALUES (#{metricsMeta.tableId}, #{metricsMeta.policyId}, #{metricsMeta.policyType},"
        + " #{metricsMeta.snapshotId}, #{metricsMeta.metricsValue}, #{metricsMeta.createdAt})";
  }

  /**
   * Inserts a metrics row only while {@code actionId} is still a bound in-flight action whose job
   * accepts callback writes.
   *
   * @param metricsMeta metrics row
   * @param actionId maintenance action id
   * @return INSERT statement
   */
  public String insertMetricsIfWritable(
      @Param("metricsMeta") TableSnapshotMetricsPO metricsMeta, @Param("actionId") long actionId) {
    return "INSERT INTO "
        + TableSnapshotMetricsMapper.TABLE_NAME
        + " (table_id, policy_id, policy_type, snapshot_id, metrics_value, created_at)"
        + " SELECT #{metricsMeta.tableId}, #{metricsMeta.policyId}, #{metricsMeta.policyType},"
        + " #{metricsMeta.snapshotId}, #{metricsMeta.metricsValue}, #{metricsMeta.createdAt} FROM "
        + TableMaintenanceActionMapper.TABLE_NAME
        + " WHERE action_id = #{actionId} AND table_id = #{metricsMeta.tableId}"
        + " AND policy_id = #{metricsMeta.policyId} AND job_id IS NOT NULL AND finished_at = 0"
        + " AND job_id IN (SELECT job_run_id FROM "
        + JobMetaMapper.TABLE_NAME
        + " WHERE deleted_at = 0 AND job_run_status NOT IN ("
        + CALLBACK_REFUSED_JOB_RUN_STATUSES
        + "))";
  }

  /**
   * @param metricsId metrics row id
   * @return SELECT statement
   */
  public String selectById(@Param("metricsId") long metricsId) {
    return "SELECT metrics_id AS metricsId, table_id AS tableId, policy_id AS policyId,"
        + " policy_type AS policyType, snapshot_id AS snapshotId, metrics_value AS metricsValue,"
        + " created_at AS createdAt FROM "
        + TableSnapshotMetricsMapper.TABLE_NAME
        + " WHERE metrics_id = #{metricsId}";
  }
}
