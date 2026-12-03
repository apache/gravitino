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
package org.apache.gravitino.policy;

import java.util.List;
import java.util.stream.Collectors;
import org.apache.gravitino.policy.IcebergMaintenanceMetricDisplays.Spec;
import org.apache.gravitino.policy.IcebergMaintenanceMetricDisplays.ValueKind;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestIcebergMaintenanceMetricDisplays {

  @Test
  void compactionLabelsAndVisibility() {
    Assertions.assertEquals(
        "Files",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergDataCompactionContent.FILE_NUMBER_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Small files",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergDataCompactionContent.SMALL_FILE_NUMBER_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Average file size",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergDataCompactionContent.AVG_FILE_SIZE_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Total size",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergDataCompactionContent.TOTAL_FILE_SIZE_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Delete files",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Fragmentation",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergDataCompactionContent.DATA_MSE_RATIO_METRIC, false)
            .orElse(null));

    Spec rawMse =
        IcebergMaintenanceMetricDisplays.find(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC)
            .orElseThrow(AssertionError::new);
    Assertions.assertFalse(rawMse.visibleOnHistoryPage());

    List<String> visibleKeys =
        IcebergMaintenanceMetricDisplays.visibleSpecsFor(Policy.BuiltInType.ICEBERG_COMPACTION)
            .stream()
            .map(Spec::metricKey)
            .collect(Collectors.toList());
    Assertions.assertFalse(visibleKeys.contains(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC));
    Assertions.assertTrue(visibleKeys.contains(IcebergDataCompactionContent.DATA_MSE_RATIO_METRIC));
    Assertions.assertTrue(
        visibleKeys.contains(IcebergDataCompactionContent.SMALL_FILE_NUMBER_METRIC));
  }

  @Test
  void manifestAndSnapshotLabels() {
    Assertions.assertEquals(
        "Manifests",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Average manifest size",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergRewriteManifestsContent.AVG_MANIFEST_SIZE_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Manifests rewritten",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergRewriteManifestsContent.REWRITTEN_MANIFEST_NUMBER_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Spec ID",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergRewriteManifestsContent.MANIFEST_SPEC_ID_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Partition fields",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergRewriteManifestsContent.MANIFEST_PARTITION_SPEC_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Snapshots",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergSnapshotExpirationContent.SNAPSHOT_NUMBER_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Snapshots expired",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergSnapshotExpirationContent.EXPIRED_SNAPSHOT_NUMBER_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Space reclaimed",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergSnapshotExpirationContent.EXPIRED_FILE_SIZE_METRIC, false)
            .orElse(null));
  }

  @Test
  void orphanDryRunLabels() {
    Assertions.assertEquals(
        "Orphan files removed",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergOrphanFileRemovalContent.REMOVED_FILE_NUMBER_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Orphan files found",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergOrphanFileRemovalContent.REMOVED_FILE_NUMBER_METRIC, true)
            .orElse(null));
    Assertions.assertEquals(
        "Space reclaimed",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergOrphanFileRemovalContent.REMOVED_FILE_SIZE_METRIC, false)
            .orElse(null));
    Assertions.assertEquals(
        "Space that would be reclaimed",
        IcebergMaintenanceMetricDisplays.displayName(
                IcebergOrphanFileRemovalContent.REMOVED_FILE_SIZE_METRIC, true)
            .orElse(null));
  }

  @Test
  void formatsBytesWithBinaryUnits() {
    Assertions.assertEquals("0 B", IcebergMaintenanceMetricDisplays.formatBytes(0));
    Assertions.assertEquals("512 B", IcebergMaintenanceMetricDisplays.formatBytes(512));
    Assertions.assertEquals("1 KiB", IcebergMaintenanceMetricDisplays.formatBytes(1024));
    Assertions.assertEquals(
        "32 MiB", IcebergMaintenanceMetricDisplays.formatBytes(32L * 1024 * 1024));
    Assertions.assertEquals(
        "128 MiB", IcebergMaintenanceMetricDisplays.formatBytes(128L * 1024 * 1024));
    Assertions.assertEquals(
        "1.5 GiB", IcebergMaintenanceMetricDisplays.formatBytes(1.5d * 1024 * 1024 * 1024));
    Assertions.assertEquals(
        "128 MiB",
        IcebergMaintenanceMetricDisplays.formatValue(
            IcebergDataCompactionContent.AVG_FILE_SIZE_METRIC, 134217728L));
    Assertions.assertEquals(
        ValueKind.BYTES,
        IcebergMaintenanceMetricDisplays.find(IcebergDataCompactionContent.TOTAL_FILE_SIZE_METRIC)
            .orElseThrow(AssertionError::new)
            .valueKind());
  }

  @Test
  void formatsFragmentationAndCounts() {
    Assertions.assertEquals(
        "2.1× threshold", IcebergMaintenanceMetricDisplays.formatFragmentationRatio(2.1d));
    Assertions.assertEquals(
        "2.1× threshold",
        IcebergMaintenanceMetricDisplays.formatValue(
            IcebergDataCompactionContent.DATA_MSE_RATIO_METRIC, 2.1d));
    Assertions.assertEquals(
        "3",
        IcebergMaintenanceMetricDisplays.formatValue(
            IcebergDataCompactionContent.FILE_NUMBER_METRIC, 3L));
    Assertions.assertEquals(
        "id=1",
        IcebergMaintenanceMetricDisplays.formatValue(
            IcebergRewriteManifestsContent.MANIFEST_PARTITION_SPEC_METRIC, "id=1"));
  }

  @Test
  void unknownKeysAreOptional() {
    Assertions.assertFalse(IcebergMaintenanceMetricDisplays.find("custom-unknown").isPresent());
    Assertions.assertEquals("9", IcebergMaintenanceMetricDisplays.formatValue("custom-unknown", 9));
    Assertions.assertTrue(
        IcebergMaintenanceMetricDisplays.visibleSpecsFor(Policy.BuiltInType.CUSTOM).isEmpty());
  }
}
