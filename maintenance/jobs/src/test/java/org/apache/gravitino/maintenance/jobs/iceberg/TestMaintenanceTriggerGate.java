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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContents;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link MaintenanceTriggerGate}. */
public class TestMaintenanceTriggerGate {

  @Test
  public void testExpireAndOrphanAlwaysMaintain() {
    assertTrue(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_SNAPSHOT_EXPIRATION, new HashMap<>(), "{}"));
    Map<String, Object> skip = new HashMap<>();
    skip.put("trigger-expr", "false");
    assertTrue(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_ORPHAN_FILE_REMOVAL, skip, null));
  }

  @Test
  public void testCompactionUsesEnqueueRules() {
    Map<String, Object> rules = new HashMap<>();
    rules.put("trigger-expr", "custom-data-file-mse >= minDataFileMse");
    rules.put("minDataFileMse", 10);
    String mse = IcebergDataCompactionContent.DATA_FILE_MSE_METRIC;
    String dels = IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC;
    String dataFiles = IcebergDataCompactionContent.REWRITE_FILE_NUMBER_METRIC;
    String dataSize = IcebergDataCompactionContent.REWRITE_TOTAL_SIZE_METRIC;
    assertFalse(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_COMPACTION,
            rules,
            compactionMetricsJson(mse, 5, dels, 0, dataFiles, 5, dataSize, 0)));
    assertTrue(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_COMPACTION,
            rules,
            compactionMetricsJson(mse, 11, dels, 0, dataFiles, 5, dataSize, 0)));
  }

  @Test
  public void testDefaultCompactionRequiresMinInputFiles() {
    String highMse = String.valueOf(IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE);
    long target = IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES;
    assertFalse(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_COMPACTION,
            new HashMap<>(),
            defaultCompactionMetricsJson(highMse, 0, 1, target)));
    assertTrue(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_COMPACTION,
            new HashMap<>(),
            defaultCompactionMetricsJson(highMse, 0, 5, target)));
  }

  @Test
  public void testPartitionedCompactionRequiresOneDuePartition() {
    Map<String, Object> oneSmallFile = compactionMetricsMap(highMse(), 0L, 1L, targetSize());
    Map<String, Object> anotherSmallFile = compactionMetricsMap(highMse(), 0L, 1L, targetSize());
    assertFalse(
        MaintenanceTriggerGate.shouldMaintainAnyPartition(
            new HashMap<>(), List.of(oneSmallFile, anotherSmallFile)));

    Map<String, Object> duePartition = compactionMetricsMap(highMse(), 0L, 5L, targetSize());
    assertTrue(
        MaintenanceTriggerGate.shouldMaintainAnyPartition(
            new HashMap<>(), List.of(oneSmallFile, duePartition)));
    assertFalse(MaintenanceTriggerGate.shouldMaintainAnyPartition(new HashMap<>(), List.of()));
    assertFalse(MaintenanceTriggerGate.shouldMaintainAnyPartition(new HashMap<>(), null));
    assertFalse(MaintenanceTriggerGate.partitionMatches(new HashMap<>(), oneSmallFile));
    assertTrue(MaintenanceTriggerGate.partitionMatches(new HashMap<>(), duePartition));
  }

  @Test
  public void testRewriteAllForcesCompaction() {
    Map<String, Object> rules =
        PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
                Map.of(IcebergDataCompactionContent.REWRITE_ALL_OPTION, "true"))
            .rules();
    assertTrue(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_COMPACTION,
            rules,
            defaultCompactionMetricsJson("0", 0, 1, 0)));
  }

  @Test
  public void testDefaultCompactionTriggersWhenDataFileSizeExceedsTarget() {
    String highMse = String.valueOf(IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE);
    long target = IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES;
    assertTrue(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_COMPACTION,
            new HashMap<>(),
            defaultCompactionMetricsJson(highMse, 0, 3, target + 1)));
  }

  @Test
  public void testManifestRewriteThresholdAndRules() {
    String metric = IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC;
    assertFalse(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_REWRITE_MANIFESTS,
            new HashMap<>(),
            "{\"" + metric + "\":99}"));
    assertTrue(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_REWRITE_MANIFESTS,
            new HashMap<>(),
            "{\"" + metric + "\":100}"));

    Map<String, Object> rules = new HashMap<>();
    rules.put("trigger-expr", "custom-manifest-number >= manifest_count_threshold");
    rules.put("manifest_count_threshold", 10);
    assertFalse(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_REWRITE_MANIFESTS, rules, "{\"" + metric + "\":5}"));
    assertTrue(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_REWRITE_MANIFESTS, rules, "{\"" + metric + "\":10}"));
  }

  @Test
  public void testMissingMetricsSkipAndUnsupportedThrows() {
    assertFalse(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_COMPACTION, new HashMap<>(), "{}"));
    assertFalse(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_REWRITE_MANIFESTS, new HashMap<>(), "{}"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            MaintenanceTriggerGate.shouldMaintain(
                Policy.BuiltInType.CUSTOM, new HashMap<>(), "{}"));
  }

  @Test
  public void testMalformedTriggerExprSkipsNotThrows() {
    Map<String, Object> rules = new HashMap<>();
    rules.put("trigger-expr", "(((( broken");
    String metrics =
        defaultCompactionMetricsJson(
            "15", 2, 5, IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES);
    assertFalse(
        MaintenanceTriggerGate.shouldMaintain(
            Policy.BuiltInType.ICEBERG_COMPACTION, rules, metrics));
  }

  private static String highMse() {
    return String.valueOf(IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE);
  }

  private static long targetSize() {
    return IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES;
  }

  private static Map<String, Object> compactionMetricsMap(
      String mse, long deleteFiles, long dataFiles, long dataFileSize) {
    Map<String, Object> metrics = new HashMap<>();
    metrics.put(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC, Double.parseDouble(mse));
    metrics.put(IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC, deleteFiles);
    metrics.put(IcebergDataCompactionContent.REWRITE_FILE_NUMBER_METRIC, dataFiles);
    metrics.put(IcebergDataCompactionContent.REWRITE_TOTAL_SIZE_METRIC, dataFileSize);
    return metrics;
  }

  private static String defaultCompactionMetricsJson(
      String mse, long deleteFiles, long dataFiles, long dataFileSize) {
    return compactionMetricsJson(
        IcebergDataCompactionContent.DATA_FILE_MSE_METRIC,
        mse,
        IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC,
        deleteFiles,
        IcebergDataCompactionContent.REWRITE_FILE_NUMBER_METRIC,
        dataFiles,
        IcebergDataCompactionContent.REWRITE_TOTAL_SIZE_METRIC,
        dataFileSize);
  }

  private static String compactionMetricsJson(
      String mseKey,
      Object mse,
      String deleteKey,
      long deleteFiles,
      String dataFileKey,
      long dataFiles,
      String dataSizeKey,
      long dataFileSize) {
    return "{\""
        + mseKey
        + "\":"
        + mse
        + ",\""
        + deleteKey
        + "\":"
        + deleteFiles
        + ",\""
        + dataFileKey
        + "\":"
        + dataFiles
        + ",\""
        + dataSizeKey
        + "\":"
        + dataFileSize
        + "}";
  }
}
