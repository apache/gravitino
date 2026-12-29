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

import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Config;
import org.apache.gravitino.maintenance.policy.MaintenanceAuthConfigs;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpecFactory;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.utils.NamespaceUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestMaintenanceJobShareConsistency {

  @Test
  void testCanShareSpecsRequiresAuthAndSparkConf() {
    Config config = new Config(false) {};
    MaintenanceJobSpec left =
        spec("{\"auth_type\":\"none\"}", "{\"spark.sql.shuffle.partitions\":\"7\"}");
    MaintenanceJobSpec same =
        spec("{\"auth_type\":\"none\"}", "{\"spark.sql.shuffle.partitions\":\"7\"}");
    MaintenanceJobSpec sparkMismatch =
        spec("{\"auth_type\":\"none\"}", "{\"spark.sql.shuffle.partitions\":\"11\"}");
    MaintenanceJobSpec authMismatch =
        spec("{\"auth_type\":\"simple\"}", "{\"spark.sql.shuffle.partitions\":\"7\"}");
    Assertions.assertTrue(MaintenanceJobShareConsistency.canShare(config, left, same));
    Assertions.assertFalse(MaintenanceJobShareConsistency.canShare(config, left, sparkMismatch));
    Assertions.assertFalse(MaintenanceJobShareConsistency.canShare(config, left, authMismatch));
  }

  @Test
  void testCanSharePoliciesRequiresAuthAndSparkConf() {
    Config config = configWithUri();
    MaintenanceJobSpecFactory factory = new MaintenanceJobSpecFactory(config);
    PolicyEntity compaction =
        policy(
            1L,
            Map.of(
                "catalog_type",
                "rest",
                "catalog_uri",
                "http://localhost:9001/iceberg",
                "warehouse_location",
                "iceberg",
                "spark.sql.shuffle.partitions",
                "7"),
            Map.of("auth_type", "none"));
    PolicyEntity expireSameSpark =
        expire(
            2L,
            Map.of(
                "catalog_type",
                "rest",
                "catalog_uri",
                "http://localhost:9001/iceberg",
                "warehouse_location",
                "iceberg",
                "spark.sql.shuffle.partitions",
                "7"),
            Map.of("auth_type", "none"));
    PolicyEntity expireSparkMismatch =
        expire(
            3L,
            Map.of(
                "catalog_type",
                "rest",
                "catalog_uri",
                "http://localhost:9001/iceberg",
                "warehouse_location",
                "iceberg",
                "spark.sql.shuffle.partitions",
                "11"),
            Map.of("auth_type", "none"));
    PolicyEntity expireAuthMismatch =
        expire(
            4L,
            Map.of(
                "catalog_type",
                "rest",
                "catalog_uri",
                "http://localhost:9001/iceberg",
                "warehouse_location",
                "iceberg",
                "spark.sql.shuffle.partitions",
                "7"),
            Map.of("auth_type", "simple", "username", "u"));
    Assertions.assertTrue(
        MaintenanceJobShareConsistency.canShare(
            config, List.of(compaction, expireSameSpark), "iceberg", factory));
    Assertions.assertFalse(
        MaintenanceJobShareConsistency.canShare(
            config, List.of(compaction, expireSparkMismatch), "iceberg", factory));
    Assertions.assertFalse(
        MaintenanceJobShareConsistency.canShare(
            config, List.of(compaction, expireAuthMismatch), "iceberg", factory));
  }

  private static MaintenanceJobSpec spec(String updaterOptions, String sparkConf) {
    return new MaintenanceJobSpec(List.of(), updaterOptions, sparkConf);
  }

  private static Config configWithUri() {
    Config config = new Config(false) {};
    config.loadFromMap(
        Map.of(
            MaintenanceAuthConfigs.GRAVITINO_MAINTENANCE_GRAVITINO_AUTH_URI.getKey(),
            "http://localhost:8090"),
        t -> true);
    return config;
  }

  private static PolicyEntity policy(
      long id, Map<String, String> jobOptions, Map<String, String> updaterOptions) {
    return PolicyEntity.builder()
        .withId(id)
        .withName("p-" + id)
        .withNamespace(NamespaceUtil.ofPolicy("ml"))
        .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
        .withContent(
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE,
                IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
                IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT,
                IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT,
                IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM,
                "binpack",
                "",
                Map.of(),
                null,
                true,
                null,
                jobOptions,
                updaterOptions))
        .withEnabled(true)
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.EPOCH).build())
        .build();
  }

  private static PolicyEntity expire(
      long id, Map<String, String> jobOptions, Map<String, String> updaterOptions) {
    return PolicyEntity.builder()
        .withId(id)
        .withName("e-" + id)
        .withNamespace(NamespaceUtil.ofPolicy("ml"))
        .withPolicyType(Policy.BuiltInType.ICEBERG_SNAPSHOT_EXPIRATION)
        .withEnabled(true)
        .withContent(
            PolicyContents.icebergSnapshotExpiration(
                7L, 10L, true, null, true, null, jobOptions, updaterOptions))
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.EPOCH).build())
        .build();
  }
}
