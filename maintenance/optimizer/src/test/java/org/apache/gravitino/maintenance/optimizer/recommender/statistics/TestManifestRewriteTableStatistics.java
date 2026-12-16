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
package org.apache.gravitino.maintenance.optimizer.recommender.statistics;

import java.util.List;
import java.util.Map;
import org.apache.gravitino.maintenance.optimizer.api.common.StatisticEntry;
import org.apache.gravitino.maintenance.optimizer.common.IcebergManifestStatistics;
import org.apache.gravitino.maintenance.optimizer.common.StatisticEntryImpl;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.stats.StatisticValues;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class TestManifestRewriteTableStatistics {
  @Test
  void testProjectsFlatMetricsForResolvedSpec() {
    Table table = table("1", "1");
    List<StatisticEntry<?>> projected =
        ManifestRewriteTableStatistics.toExpressionStatistics(
            bySpec(1, 500, 1024),
            table,
            PolicyContents.icebergRewriteManifests(null, 1, null).rules());
    Assertions.assertEquals(2, projected.size());
    Assertions.assertEquals(
        IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC, projected.get(0).name());
    Assertions.assertEquals(500L, projected.get(0).value().value());
    Assertions.assertEquals(
        IcebergRewriteManifestsContent.AVG_MANIFEST_SIZE_METRIC, projected.get(1).name());
  }

  @Test
  void testSkipsWhenDefaultSpecMissing() {
    Table table = table("1", null);
    Assertions.assertTrue(
        ManifestRewriteTableStatistics.toExpressionStatistics(
                bySpec(1, 500, 1), table, PolicyContents.icebergRewriteManifests().rules())
            .isEmpty());
  }

  @Test
  void testSkipsStaleSnapshot() {
    Table table = table("2", "1");
    Assertions.assertTrue(
        ManifestRewriteTableStatistics.toExpressionStatistics(
                bySpec(1, 500, 1),
                table,
                PolicyContents.icebergRewriteManifests(null, 1, null).rules())
            .isEmpty());
  }

  @Test
  void testSkipsMissingSpecEntry() {
    Table table = table("1", "1");
    Assertions.assertTrue(
        ManifestRewriteTableStatistics.toExpressionStatistics(
                bySpec(1, 500, 1),
                table,
                PolicyContents.icebergRewriteManifests(null, 2, null).rules())
            .isEmpty());
  }

  @Test
  void testResolveSpecPrefersPolicy() {
    Assertions.assertEquals(
        3,
        ManifestRewriteTableStatistics.resolveSpecId(
            PolicyContents.icebergRewriteManifests(null, 3, null).rules(),
            Map.of("default-spec-id", "1")));
  }

  @Test
  void testEmptyTableSnapshotNoneIsAccepted() {
    Table table = table("none", "0");
    List<StatisticEntry<?>> projected =
        ManifestRewriteTableStatistics.toExpressionStatistics(
            bySpec(0, 0, 0, -1L),
            table,
            PolicyContents.icebergRewriteManifests(null, 0, null).rules());
    Assertions.assertEquals(2, projected.size());
    Assertions.assertEquals(0L, projected.get(0).value().value());
  }

  @Test
  void testNullTablePropertiesSkipsWithoutThrowing() {
    Table table = Mockito.mock(Table.class);
    Mockito.when(table.properties()).thenReturn(null);
    Assertions.assertTrue(
        ManifestRewriteTableStatistics.toExpressionStatistics(
                bySpec(0, 0, 0, -1L),
                table,
                PolicyContents.icebergRewriteManifests(null, 0, null).rules())
            .isEmpty());
  }

  @Test
  void testMissingCurrentSnapshotIdSkips() {
    Table table = Mockito.mock(Table.class);
    Mockito.when(table.properties()).thenReturn(Map.of("default-spec-id", "0"));
    Assertions.assertTrue(
        ManifestRewriteTableStatistics.toExpressionStatistics(
                bySpec(0, 0, 0, -1L),
                table,
                PolicyContents.icebergRewriteManifests(null, 0, null).rules())
            .isEmpty());
  }

  @Test
  void testEmptyTableSnapshotMismatchedCurrentIsSkipped() {
    Table table = table("1", "0");
    Assertions.assertTrue(
        ManifestRewriteTableStatistics.toExpressionStatistics(
                bySpec(0, 0, 0, -1L),
                table,
                PolicyContents.icebergRewriteManifests(null, 0, null).rules())
            .isEmpty());
  }

  @Test
  void testInvalidSpecIdRuleSkipsWithoutThrowing() {
    Table table = table("1", "1");
    Assertions.assertTrue(
        ManifestRewriteTableStatistics.toExpressionStatistics(
                bySpec(1, 500, 1), table, Map.of("spec_id", "not-an-int"))
            .isEmpty());
  }

  @Test
  void testDuplicateStatisticNamesSkipWithoutThrowing() {
    Table table = table("1", "1");
    List<StatisticEntry<?>> dup =
        List.of(
            bySpec(1, 500, 1).get(0),
            bySpec(1, 500, 1).get(0),
            bySpec(1, 500, 1).get(1),
            bySpec(1, 500, 1).get(2));
    Assertions.assertTrue(
        ManifestRewriteTableStatistics.toExpressionStatistics(
                dup, table, PolicyContents.icebergRewriteManifests(null, 1, null).rules())
            .isEmpty());
  }

  private static Table table(String snapshotId, String defaultSpecId) {
    Table table = Mockito.mock(Table.class);
    Map<String, String> properties =
        defaultSpecId == null
            ? Map.of("current-snapshot-id", snapshotId)
            : Map.of("current-snapshot-id", snapshotId, "default-spec-id", defaultSpecId);
    Mockito.when(table.properties()).thenReturn(properties);
    return table;
  }

  private static List<StatisticEntry<?>> bySpec(int specId, long count, double average) {
    return bySpec(specId, count, average, 1L);
  }

  private static List<StatisticEntry<?>> bySpec(
      int specId, long count, double average, long snapshotId) {
    String key = Integer.toString(specId);
    return List.of(
        new StatisticEntryImpl<>(
            IcebergManifestStatistics.MANIFEST_NUMBER,
            StatisticValues.objectValue(Map.of(key, StatisticValues.longValue(count)))),
        new StatisticEntryImpl<>(
            IcebergManifestStatistics.AVG_MANIFEST_SIZE,
            StatisticValues.objectValue(Map.of(key, StatisticValues.doubleValue(average)))),
        new StatisticEntryImpl<>(
            IcebergManifestStatistics.SNAPSHOT_ID, StatisticValues.longValue(snapshotId)));
  }
}
