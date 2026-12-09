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
package org.apache.gravitino.maintenance.optimizer.recommender.handler;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.maintenance.optimizer.api.common.StatisticEntry;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyEvaluation;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyHandlerContext;
import org.apache.gravitino.maintenance.optimizer.common.StatisticEntryImpl;
import org.apache.gravitino.maintenance.optimizer.common.util.IdentifierUtils;
import org.apache.gravitino.maintenance.optimizer.recommender.job.GravitinoManifestRewriteJobAdapter;
import org.apache.gravitino.maintenance.optimizer.recommender.strategy.GravitinoStrategy;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.stats.StatisticValues;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;

/** Handler tests use flat expression metrics, matching compaction handler tests. */
class TestManifestRewriteStrategyHandler {
  @ParameterizedTest
  @CsvSource({
    // count, averageBytes, trigger, enqueue (score > 0)
    "0,0,false,false",
    "99,1,false,false",
    "99,8388608,false,false",
    "100,1,true,true",
    "100,8388608,true,false",
    "500,1,true,true",
    "500,8388608,true,false",
    "501,1048576,true,true"
  })
  void testBoundaries(long count, double average, boolean trigger, boolean enqueue) {
    ManifestRewriteStrategyHandler handler = new ManifestRewriteStrategyHandler();
    handler.initialize(
        context(PolicyContents.icebergRewriteManifests(null, 1, null), flat(count, average)));
    Assertions.assertEquals(trigger, handler.shouldTrigger());
    if (trigger) {
      StrategyEvaluation evaluation = handler.evaluate();
      Assertions.assertEquals(enqueue, evaluation.jobExecutionContext().isPresent());
      if (enqueue) {
        Assertions.assertTrue(evaluation.score() > 0);
      }
    }
  }

  @Test
  void testMissingExpressionMetricsDoNotTrigger() {
    ManifestRewriteStrategyHandler handler = new ManifestRewriteStrategyHandler();
    handler.initialize(context(PolicyContents.icebergRewriteManifests(null, 1, null), List.of()));
    Assertions.assertFalse(handler.shouldTrigger());
  }

  @Test
  void testJobOptionsFromRules() {
    ManifestRewriteStrategyHandler handler = new ManifestRewriteStrategyHandler();
    handler.initialize(
        context(PolicyContents.icebergRewriteManifests(null, 1, false), flat(100, 1)));
    Map<String, String> config =
        new GravitinoManifestRewriteJobAdapter()
            .jobConfig(
                handler.evaluate().jobExecutionContext().orElseThrow(),
                IdentifierUtils.DEFAULT_SCHEMA_SEPARATOR);
    Assertions.assertEquals("iceberg", config.get("catalog_name"));
    Assertions.assertEquals("db.tbl", config.get("table_identifier"));
    Assertions.assertEquals("1", config.get("spec_id"));
    Assertions.assertEquals("false", config.get("use_caching"));
  }

  @Test
  void testDefaultSpecResolvedFromTableMetadata() {
    Table metadata = Mockito.mock(Table.class);
    Mockito.when(metadata.properties())
        .thenReturn(Map.of("current-snapshot-id", "1", "default-spec-id", "7"));
    ManifestRewriteStrategyHandler handler = new ManifestRewriteStrategyHandler();
    handler.initialize(
        StrategyHandlerContext.builder(
                NameIdentifier.of("iceberg", "db", "tbl"),
                new GravitinoStrategy(policy(PolicyContents.icebergRewriteManifests())))
            .withTableMetadata(metadata)
            .withTableStatistics(flat(500, 1))
            .build());
    Assertions.assertTrue(handler.shouldTrigger());
    Assertions.assertEquals(
        "7", handler.evaluate().jobExecutionContext().orElseThrow().jobOptions().get("spec_id"));
  }

  @Test
  void testConfigurableThresholds() {
    ManifestRewriteStrategyHandler handler = new ManifestRewriteStrategyHandler();
    handler.initialize(context(PolicyContents.icebergRewriteManifests(5L, 1, true), flat(5, 1)));
    Assertions.assertTrue(handler.shouldTrigger());
  }

  @Test
  void testCustomTriggerExprOverridesHardThreshold() {
    ManifestRewriteStrategyHandler handler = new ManifestRewriteStrategyHandler();
    handler.initialize(
        context(
            customContent(
                Map.of(
                    "spec_id",
                    1,
                    "manifest_count_threshold",
                    100,
                    "trigger-expr",
                    "custom-manifest-number >= 10")),
            flat(50, 1)));
    Assertions.assertTrue(handler.shouldTrigger());
    handler.initialize(
        context(
            customContent(
                Map.of(
                    "spec_id",
                    1,
                    "manifest_count_threshold",
                    10,
                    "trigger-expr",
                    "custom-manifest-number >= 100")),
            flat(50, 1)));
    Assertions.assertFalse(handler.shouldTrigger());
  }

  private static PolicyContent customContent(Map<String, Object> rules) {
    Map<String, Object> merged =
        new LinkedHashMap<>(PolicyContents.icebergRewriteManifests().rules());
    merged.putAll(rules);
    return PolicyContents.custom(
        merged,
        PolicyContents.icebergRewriteManifests().supportedObjectTypes(),
        PolicyContents.icebergRewriteManifests().properties());
  }

  private static StrategyHandlerContext context(
      PolicyContent content, List<StatisticEntry<?>> statistics) {
    Table metadata = Mockito.mock(Table.class);
    Mockito.when(metadata.properties()).thenReturn(Map.of("current-snapshot-id", "1"));
    return StrategyHandlerContext.builder(
            NameIdentifier.of("iceberg", "db", "tbl"), new GravitinoStrategy(policy(content)))
        .withTableMetadata(metadata)
        .withTableStatistics(statistics)
        .build();
  }

  private static Policy policy(PolicyContent content) {
    Policy policy = Mockito.mock(Policy.class);
    Mockito.when(policy.content()).thenReturn(content);
    Mockito.when(policy.name()).thenReturn("rewrite");
    return policy;
  }

  private static List<StatisticEntry<?>> flat(long count, double average) {
    return List.of(
        new StatisticEntryImpl<>(
            IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC,
            StatisticValues.longValue(count)),
        new StatisticEntryImpl<>(
            IcebergRewriteManifestsContent.AVG_MANIFEST_SIZE_METRIC,
            StatisticValues.doubleValue(average)));
  }
}
