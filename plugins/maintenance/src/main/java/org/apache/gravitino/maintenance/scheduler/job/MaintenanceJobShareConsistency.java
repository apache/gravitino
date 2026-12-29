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
package org.apache.gravitino.maintenance.scheduler.job;

import com.google.common.base.Preconditions;
import java.util.List;
import org.apache.gravitino.Config;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpecFactory;
import org.apache.gravitino.meta.PolicyEntity;

/**
 * Whether maintenance policies or queued specs can share one Spark job.
 *
 * <p>Commit-chain and cron snapshot-expiry merge both call {@link #canShare}. Sharing requires the
 * same effective auth and matching non-resource {@code spark_conf} keys and values. Resource keys
 * may differ.
 */
public final class MaintenanceJobShareConsistency {

  private MaintenanceJobShareConsistency() {}

  /**
   * Whether every policy can share one Spark job after auth overlay and {@code spark_conf} build.
   *
   * @param gravitinoConfig server config used for auth overlay
   * @param policies policies that would share one maintenance job
   * @param catalogName Spark catalog alias used when building {@code spark_conf}
   * @param specFactory factory that builds each policy {@code spark_conf}
   * @return true when auth and non-resource {@code spark_conf} both agree
   */
  public static boolean canShare(
      Config gravitinoConfig,
      List<PolicyEntity> policies,
      String catalogName,
      MaintenanceJobSpecFactory specFactory) {
    Preconditions.checkNotNull(gravitinoConfig, "gravitinoConfig");
    Preconditions.checkNotNull(policies, "policies");
    Preconditions.checkNotNull(specFactory, "specFactory");
    return MaintenanceAuthConsistency.hasSameAuth(gravitinoConfig, policies)
        && specFactory.hasCompatibleSparkConf(policies, catalogName);
  }

  /**
   * Whether two schedule snapshots can share one Spark job.
   *
   * @param gravitinoConfig server config used for auth overlay
   * @param left schedule snapshot
   * @param right schedule snapshot
   * @return true when auth and non-resource {@code spark_conf} both agree
   */
  public static boolean canShare(
      Config gravitinoConfig, MaintenanceJobSpec left, MaintenanceJobSpec right) {
    Preconditions.checkNotNull(gravitinoConfig, "gravitinoConfig");
    Preconditions.checkNotNull(left, "left");
    Preconditions.checkNotNull(right, "right");
    return MaintenanceAuthConsistency.hasSameAuth(gravitinoConfig, left, right)
        && MaintenanceJobSpecFactory.compatibleSparkConf(left.getSparkConf(), right.getSparkConf());
  }
}
