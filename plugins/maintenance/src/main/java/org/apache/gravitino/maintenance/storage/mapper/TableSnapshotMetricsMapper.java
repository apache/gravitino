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

import javax.annotation.Nullable;
import org.apache.gravitino.maintenance.storage.po.TableSnapshotMetricsPO;
import org.apache.ibatis.annotations.InsertProvider;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.SelectProvider;

/** MyBatis mapper for {@code table_snapshot_metrics}. */
public interface TableSnapshotMetricsMapper {

  /** Name of the backing table. */
  String TABLE_NAME = "table_snapshot_metrics";

  /**
   * Inserts a snapshot metrics row and fills in the generated metrics id.
   *
   * @param metricsMeta row to insert
   */
  @InsertProvider(type = TableSnapshotMetricsSQLProviderFactory.class, method = "insertMetrics")
  @Options(useGeneratedKeys = true, keyProperty = "metricsMeta.metricsId", keyColumn = "metrics_id")
  void insertMetrics(@Param("metricsMeta") TableSnapshotMetricsPO metricsMeta);

  /**
   * Inserts a snapshot metrics row only while the bound action's job still accepts callback writes.
   *
   * @param metricsMeta row to insert
   * @param actionId maintenance action id that must still be writable
   * @return number of rows inserted
   */
  @InsertProvider(
      type = TableSnapshotMetricsSQLProviderFactory.class,
      method = "insertMetricsIfWritable")
  @Options(useGeneratedKeys = true, keyProperty = "metricsMeta.metricsId", keyColumn = "metrics_id")
  int insertMetricsIfWritable(
      @Param("metricsMeta") TableSnapshotMetricsPO metricsMeta, @Param("actionId") long actionId);

  /**
   * Returns the snapshot metrics row with the given id.
   *
   * @param metricsId metrics row id
   * @return the metrics row, or null
   */
  @Nullable
  @SelectProvider(type = TableSnapshotMetricsSQLProviderFactory.class, method = "selectById")
  TableSnapshotMetricsPO selectById(@Param("metricsId") long metricsId);
}
