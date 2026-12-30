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

package org.apache.gravitino.maintenance.optimizer.recommender.handler.compaction;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionPath;
import org.apache.gravitino.maintenance.optimizer.api.common.StatisticEntry;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyEvaluation;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyHandlerContext;
import org.apache.gravitino.maintenance.optimizer.common.PartitionEntryImpl;
import org.apache.gravitino.maintenance.optimizer.common.StatisticEntryImpl;
import org.apache.gravitino.maintenance.optimizer.common.util.IdentifierUtils;
import org.apache.gravitino.maintenance.optimizer.recommender.job.GravitinoCompactionJobAdapter;
import org.apache.gravitino.maintenance.optimizer.recommender.strategy.GravitinoStrategy;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.stats.StatisticValues;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class TestGravitinoPolicyCompactionStrategy {

  @Test
  void testPolicyGeneratesExpectedStrategyAndJobContext() {
    PolicyContent content =
        PolicyContents.icebergDataCompaction(
            1048576L,
            IcebergDataCompactionContent.DEFAULT_TOLERANCE,
            1L,
            2L,
            10L,
            20L,
            Map.of("target-file-size-bytes", "1048576", "min-input-files", "4"));
    Policy policy = Mockito.mock(Policy.class);
    Mockito.when(policy.name()).thenReturn("iceberg-compaction-policy");
    Mockito.when(policy.content()).thenReturn(content);

    Map<String, String> expectedJobOptions =
        expectedJobOptions("target-file-size-bytes", "1048576", "min-input-files", "4");

    GravitinoStrategy strategy = new GravitinoStrategy(policy);
    Assertions.assertEquals(CompactionStrategyHandler.NAME, strategy.strategyType());
    Assertions.assertEquals("builtin-iceberg-rewrite-data-files", strategy.jobTemplateName());
    Assertions.assertEquals(expectedJobOptions, strategy.jobOptions());

    NameIdentifier tableId = NameIdentifier.of("db", "table");
    Table tableMetadata = Mockito.mock(Table.class);
    Mockito.when(tableMetadata.partitioning()).thenReturn(new Transform[0]);
    Mockito.when(tableMetadata.columns()).thenReturn(new Column[0]);
    List<StatisticEntry<?>> tableStatistics =
        List.of(
            new StatisticEntryImpl("custom-data-file-mse", StatisticValues.longValue(3000L)),
            new StatisticEntryImpl("custom-delete-file-number", StatisticValues.longValue(5L)),
            new StatisticEntryImpl("custom-data-file-number", StatisticValues.longValue(4L)),
            new StatisticEntryImpl("custom-data-total-size", StatisticValues.longValue(1048576L)),
            new StatisticEntryImpl("custom-rewrite-file-number", StatisticValues.longValue(4L)),
            new StatisticEntryImpl(
                "custom-rewrite-total-size", StatisticValues.longValue(1048576L)),
            new StatisticEntryImpl("custom-file-number", StatisticValues.longValue(4L)));

    StrategyHandlerContext context =
        StrategyHandlerContext.builder(tableId, strategy)
            .withTableMetadata(tableMetadata)
            .withTableStatistics(tableStatistics)
            .build();

    CompactionStrategyHandler handler = new CompactionStrategyHandler();
    handler.initialize(context);

    Assertions.assertTrue(handler.shouldTrigger());

    StrategyEvaluation evaluation = handler.evaluate();
    Assertions.assertEquals(6050L, evaluation.score());
    CompactionJobContext jobContext =
        (CompactionJobContext) evaluation.jobExecutionContext().orElseThrow();
    Assertions.assertEquals(tableId, jobContext.nameIdentifier());
    Assertions.assertEquals("builtin-iceberg-rewrite-data-files", jobContext.jobTemplateName());
    Assertions.assertEquals(expectedJobOptions, jobContext.jobOptions());
    Assertions.assertEquals("binpack", jobContext.getRewriteStrategy());
    Assertions.assertEquals("", jobContext.getSortOrder());
    Assertions.assertTrue(jobContext.getPartitions().isEmpty());
  }

  @Test
  void testPolicyPropagatesSortStrategyToJobContext() {
    PolicyContent content =
        PolicyContents.icebergDataCompaction(
            1048576L,
            IcebergDataCompactionContent.DEFAULT_TOLERANCE,
            1L,
            2L,
            10L,
            20L,
            "sort",
            "id DESC NULLS LAST",
            Map.of("target-file-size-bytes", "1048576"));
    Policy policy = Mockito.mock(Policy.class);
    Mockito.when(policy.name()).thenReturn("iceberg-compaction-sort-policy");
    Mockito.when(policy.content()).thenReturn(content);

    Map<String, String> expectedJobOptions =
        expectedJobOptions("target-file-size-bytes", "1048576");

    GravitinoStrategy strategy = new GravitinoStrategy(policy);
    Assertions.assertEquals("sort", strategy.rules().get("rewriteStrategy"));
    Assertions.assertEquals("id DESC NULLS LAST", strategy.rules().get("sortOrder"));
    Assertions.assertEquals(expectedJobOptions, strategy.jobOptions());

    NameIdentifier tableId = NameIdentifier.of("catalog", "db", "table");
    Table tableMetadata = Mockito.mock(Table.class);
    Mockito.when(tableMetadata.partitioning()).thenReturn(new Transform[0]);
    Mockito.when(tableMetadata.columns()).thenReturn(new Column[0]);
    List<StatisticEntry<?>> tableStatistics =
        List.of(
            new StatisticEntryImpl("custom-data-file-mse", StatisticValues.longValue(3000L)),
            new StatisticEntryImpl("custom-delete-file-number", StatisticValues.longValue(5L)),
            new StatisticEntryImpl("custom-data-file-number", StatisticValues.longValue(5L)),
            new StatisticEntryImpl("custom-data-total-size", StatisticValues.longValue(1048576L)),
            new StatisticEntryImpl("custom-rewrite-file-number", StatisticValues.longValue(5L)),
            new StatisticEntryImpl(
                "custom-rewrite-total-size", StatisticValues.longValue(1048576L)),
            new StatisticEntryImpl("custom-file-number", StatisticValues.longValue(5L)));

    StrategyHandlerContext context =
        StrategyHandlerContext.builder(tableId, strategy)
            .withTableMetadata(tableMetadata)
            .withTableStatistics(tableStatistics)
            .build();

    CompactionStrategyHandler handler = new CompactionStrategyHandler();
    handler.initialize(context);

    CompactionJobContext jobContext =
        (CompactionJobContext) handler.evaluate().jobExecutionContext().orElseThrow();
    Assertions.assertEquals("sort", jobContext.getRewriteStrategy());
    Assertions.assertEquals("id DESC NULLS LAST", jobContext.getSortOrder());
    Assertions.assertEquals(expectedJobOptions, jobContext.jobOptions());

    GravitinoCompactionJobAdapter adapter = new GravitinoCompactionJobAdapter();
    Map<String, String> jobConfig =
        adapter.jobConfig(jobContext, IdentifierUtils.DEFAULT_SCHEMA_SEPARATOR);
    Assertions.assertEquals("sort", jobConfig.get("strategy"));
    Assertions.assertEquals("id DESC NULLS LAST", jobConfig.get("sort_order"));
    // ObjectMapper orders map keys alphabetically.
    Assertions.assertEquals(
        "{\""
            + IcebergDataCompactionContent.DELETE_FILE_THRESHOLD_OPTION
            + "\":\""
            + IcebergDataCompactionContent.DEFAULT_DELETE_FILE_THRESHOLD
            + "\",\""
            + IcebergDataCompactionContent.REMOVE_DANGLING_DELETES_OPTION
            + "\":\""
            + IcebergDataCompactionContent.DEFAULT_REMOVE_DANGLING_DELETES
            + "\",\"target-file-size-bytes\":\"1048576\"}",
        jobConfig.get("options"));
  }

  @Test
  void testRewriteAllSubmitsUnpartitionedTableWhenScoreIsZero() {
    GravitinoStrategy strategy = strategyWithRewriteAll(true);
    CompactionStrategyHandler handler =
        handlerForUnpartitionedTable(strategy, healthyZeroScoreStats());

    Assertions.assertTrue(handler.shouldTrigger());
    StrategyEvaluation evaluation = handler.evaluate();
    Assertions.assertEquals(0L, evaluation.score());
    CompactionJobContext jobContext =
        (CompactionJobContext) evaluation.jobExecutionContext().orElseThrow();
    Assertions.assertTrue(jobContext.getPartitions().isEmpty());
    Assertions.assertEquals(
        "true", jobContext.jobOptions().get(IcebergDataCompactionContent.REWRITE_ALL_OPTION));
  }

  @Test
  void testRewriteAllSubmitsUnpartitionedTableWhenScoreStatsAreMissing() {
    GravitinoStrategy strategy = strategyWithRewriteAll(true);
    CompactionStrategyHandler handler = handlerForUnpartitionedTable(strategy, List.of());

    Assertions.assertTrue(handler.shouldTrigger());
    StrategyEvaluation evaluation = handler.evaluate();
    Assertions.assertEquals(0L, evaluation.score());
    Assertions.assertTrue(evaluation.jobExecutionContext().isPresent());
  }

  @Test
  void testDefaultPolicySkipsUnpartitionedTableWhenScoreIsZero() {
    GravitinoStrategy strategy = strategyWithRewriteAll(false);
    CompactionStrategyHandler handler =
        handlerForUnpartitionedTable(strategy, healthyZeroScoreStats());

    Assertions.assertFalse(handler.shouldTrigger());
    Assertions.assertTrue(handler.evaluate().jobExecutionContext().isEmpty());
  }

  @Test
  void testRewriteAllRewritesWholePartitionedTableWhenScoresAreZero() {
    GravitinoStrategy strategy = strategyWithRewriteAll(true);
    NameIdentifier tableId = NameIdentifier.of("db", "table");
    Table tableMetadata = partitionedTable();
    Map<PartitionPath, List<StatisticEntry<?>>> partitionStats =
        Map.of(
            PartitionPath.of(List.of(new PartitionEntryImpl("p", "1"))),
            healthyZeroScoreStats(),
            PartitionPath.of(List.of(new PartitionEntryImpl("p", "2"))),
            healthyZeroScoreStats());

    CompactionStrategyHandler handler =
        handlerForPartitionedTable(tableId, tableMetadata, strategy, partitionStats);

    Assertions.assertTrue(handler.shouldTrigger());
    StrategyEvaluation evaluation = handler.evaluate();
    Assertions.assertEquals(0L, evaluation.score());
    CompactionJobContext jobContext =
        (CompactionJobContext) evaluation.jobExecutionContext().orElseThrow();
    Assertions.assertTrue(
        jobContext.getPartitions().isEmpty(),
        "rewrite-all must submit a whole-table rewrite even when every partition scores 0");
  }

  @Test
  void testRewriteAllRewritesWholePartitionedTableWhenSomePartitionsHavePositiveScores() {
    GravitinoStrategy strategy = strategyWithRewriteAll(true);
    NameIdentifier tableId = NameIdentifier.of("db", "table");
    Table tableMetadata = partitionedTable();
    PartitionPath healthyPartition = PartitionPath.of(List.of(new PartitionEntryImpl("p", "1")));
    PartitionPath duePartition = PartitionPath.of(List.of(new PartitionEntryImpl("p", "2")));
    Map<PartitionPath, List<StatisticEntry<?>>> partitionStats =
        Map.of(
            healthyPartition,
            healthyZeroScoreStats(),
            duePartition,
            List.of(
                new StatisticEntryImpl("custom-data-file-mse", StatisticValues.longValue(3000L)),
                new StatisticEntryImpl(
                    "custom-delete-file-number", StatisticValues.longValue(0L))));

    CompactionStrategyHandler handler =
        handlerForPartitionedTable(tableId, tableMetadata, strategy, partitionStats);

    Assertions.assertTrue(handler.shouldTrigger());
    CompactionJobContext jobContext =
        (CompactionJobContext) handler.evaluate().jobExecutionContext().orElseThrow();
    Assertions.assertTrue(
        jobContext.getPartitions().isEmpty(),
        "rewrite-all must rewrite the whole partitioned table instead of selected partitions");
  }

  @Test
  void testRewriteAllSubmitsPartitionedTableWhenScoreStatsAreMissing() {
    GravitinoStrategy strategy = strategyWithRewriteAll(true);
    NameIdentifier tableId = NameIdentifier.of("db", "table");
    Table tableMetadata = partitionedTable();
    Map<PartitionPath, List<StatisticEntry<?>>> partitionStats =
        Map.of(PartitionPath.of(List.of(new PartitionEntryImpl("p", "1"))), List.of());

    CompactionStrategyHandler handler =
        handlerForPartitionedTable(tableId, tableMetadata, strategy, partitionStats);

    Assertions.assertTrue(handler.shouldTrigger());
    StrategyEvaluation evaluation = handler.evaluate();
    Assertions.assertEquals(0L, evaluation.score());
    CompactionJobContext jobContext =
        (CompactionJobContext) evaluation.jobExecutionContext().orElseThrow();
    Assertions.assertTrue(jobContext.getPartitions().isEmpty());
  }

  @Test
  void testDefaultPolicySkipsPartitionedTableWhenAllScoresAreZero() {
    GravitinoStrategy strategy = strategyWithRewriteAll(false);
    NameIdentifier tableId = NameIdentifier.of("db", "table");
    Table tableMetadata = partitionedTable();
    Map<PartitionPath, List<StatisticEntry<?>>> partitionStats =
        Map.of(
            PartitionPath.of(List.of(new PartitionEntryImpl("p", "1"))), healthyZeroScoreStats());

    CompactionStrategyHandler handler =
        handlerForPartitionedTable(tableId, tableMetadata, strategy, partitionStats);

    Assertions.assertFalse(handler.shouldTrigger());
    Assertions.assertTrue(handler.evaluate().jobExecutionContext().isEmpty());
  }

  private static GravitinoStrategy strategyWithRewriteAll(boolean rewriteAll) {
    Map<String, String> rewriteOptions = new LinkedHashMap<>();
    rewriteOptions.put("target-file-size-bytes", "1048576");
    if (rewriteAll) {
      rewriteOptions.put(IcebergDataCompactionContent.REWRITE_ALL_OPTION, "true");
    }
    PolicyContent content =
        PolicyContents.icebergDataCompaction(
            1048576L,
            IcebergDataCompactionContent.DEFAULT_TOLERANCE,
            1L,
            2L,
            10L,
            20L,
            rewriteOptions);
    Policy policy = Mockito.mock(Policy.class);
    Mockito.when(policy.name()).thenReturn("iceberg-compaction-rewrite-all-policy");
    Mockito.when(policy.content()).thenReturn(content);
    return new GravitinoStrategy(policy);
  }

  private static CompactionStrategyHandler handlerForUnpartitionedTable(
      GravitinoStrategy strategy, List<StatisticEntry<?>> tableStatistics) {
    NameIdentifier tableId = NameIdentifier.of("db", "table");
    Table tableMetadata = Mockito.mock(Table.class);
    Mockito.when(tableMetadata.partitioning()).thenReturn(new Transform[0]);
    Mockito.when(tableMetadata.columns()).thenReturn(new Column[0]);
    StrategyHandlerContext context =
        StrategyHandlerContext.builder(tableId, strategy)
            .withTableMetadata(tableMetadata)
            .withTableStatistics(tableStatistics)
            .build();
    CompactionStrategyHandler handler = new CompactionStrategyHandler();
    handler.initialize(context);
    return handler;
  }

  private static CompactionStrategyHandler handlerForPartitionedTable(
      NameIdentifier tableId,
      Table tableMetadata,
      GravitinoStrategy strategy,
      Map<PartitionPath, List<StatisticEntry<?>>> partitionStats) {
    StrategyHandlerContext context =
        StrategyHandlerContext.builder(tableId, strategy)
            .withTableMetadata(tableMetadata)
            .withTableStatistics(List.of())
            .withPartitionStatistics(partitionStats)
            .build();
    CompactionStrategyHandler handler = new CompactionStrategyHandler();
    handler.initialize(context);
    return handler;
  }

  private static Table partitionedTable() {
    Table tableMetadata = Mockito.mock(Table.class);
    Mockito.when(tableMetadata.partitioning())
        .thenReturn(new Transform[] {Transforms.identity("p")});
    Mockito.when(tableMetadata.columns()).thenReturn(new Column[0]);
    return tableMetadata;
  }

  private static List<StatisticEntry<?>> healthyZeroScoreStats() {
    return List.of(
        new StatisticEntryImpl("custom-data-file-mse", StatisticValues.longValue(0L)),
        new StatisticEntryImpl("custom-delete-file-number", StatisticValues.longValue(0L)),
        new StatisticEntryImpl("custom-rewrite-file-number", StatisticValues.longValue(1L)),
        new StatisticEntryImpl("custom-rewrite-total-size", StatisticValues.longValue(1024L)));
  }

  private static Map<String, String> expectedJobOptions(String... keyValues) {
    Map<String, String> options = new LinkedHashMap<>();
    for (int i = 0; i < keyValues.length; i += 2) {
      options.put(keyValues[i], keyValues[i + 1]);
    }
    return IcebergDataCompactionContent.normalizeRewriteOptions(options);
  }
}
