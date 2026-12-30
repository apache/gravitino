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

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.stream.Collectors;
import lombok.Value;
import lombok.experimental.Accessors;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionPath;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionStrategy;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionStrategy.ScoreMode;
import org.apache.gravitino.maintenance.optimizer.api.common.StatisticEntry;
import org.apache.gravitino.maintenance.optimizer.api.common.Strategy;
import org.apache.gravitino.maintenance.optimizer.api.recommender.JobExecutionContext;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyEvaluation;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyHandler;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyHandlerContext;
import org.apache.gravitino.maintenance.optimizer.recommender.util.ExpressionEvaluator;
import org.apache.gravitino.maintenance.optimizer.recommender.util.QLExpressionEvaluator;
import org.apache.gravitino.maintenance.optimizer.recommender.util.StatisticsUtils;
import org.apache.gravitino.maintenance.optimizer.recommender.util.StrategyUtils;
import org.apache.gravitino.maintenance.optimizer.recommender.util.TableMetadataTriggerExpressionUtils;
import org.apache.gravitino.rel.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base strategy handler that provides common expression evaluation and statistics handling.
 *
 * <p>Subclasses supply strategy-specific logic while relying on the shared context, statistics
 * normalization, and expression evaluation utilities.
 */
public abstract class BaseExpressionStrategyHandler implements StrategyHandler {

  private static final Logger LOG = LoggerFactory.getLogger(BaseExpressionStrategyHandler.class);
  // Sort partitions by score descending (highest score first).
  private static final Comparator<PartitionScore> PARTITION_SCORE_ORDER =
      (a, b) -> Long.compare(b.score(), a.score());

  private final ExpressionEvaluator expressionEvaluator;
  private Strategy strategy;
  private List<StatisticEntry<?>> tableStatistics;
  private Map<PartitionPath, List<StatisticEntry<?>>> partitionStatistics;
  private Table tableMetadata;
  private NameIdentifier nameIdentifier;

  /**
   * Expression inputs from table metadata and numeric policy rules. Table-level statistics are
   * intentionally excluded so partition-aware strategies cannot be driven by stale {@code
   * statistic_meta} values after partition stats are refreshed.
   */
  private Map<String, Object> metadataAndRulesContext;

  /** Create a handler that evaluates expressions with the default QL evaluator. */
  protected BaseExpressionStrategyHandler() {
    this.expressionEvaluator = new QLExpressionEvaluator();
  }

  @Override
  public void initialize(StrategyHandlerContext context) {
    Preconditions.checkArgument(context.tableMetadata().isPresent(), "Table metadata is null");
    this.tableMetadata = context.tableMetadata().get();
    this.nameIdentifier = context.nameIdentifier();
    this.strategy = context.strategy();
    this.tableStatistics = context.tableStatistics();
    this.partitionStatistics = context.partitionStatistics();
    this.metadataAndRulesContext = buildMetadataAndRulesContext();
  }

  @Override
  public boolean shouldTrigger() {
    if (isPartitionTable()) {
      return shouldTriggerForPartitionTable();
    }
    return shouldTriggerForNonPartitionTable();
  }

  @Override
  public StrategyEvaluation evaluate() {
    if (isPartitionTable()) {
      return evaluateForPartitionTable();
    }
    return evaluateForNonPartitionTable();
  }

  /**
   * Whether evaluation may submit a job without using the score as a gate.
   *
   * @return {@code true} to ignore score when deciding whether to submit
   */
  protected boolean ignoreScoreForExecution() {
    return false;
  }

  /**
   * Whether partitioned evaluation should rewrite the whole table instead of selected partitions.
   *
   * @return {@code true} to submit a whole-table rewrite
   */
  protected boolean forceWholeTableRewrite() {
    return false;
  }

  /**
   * Returns the strategy currently being evaluated.
   *
   * @return initialized strategy
   */
  protected Strategy strategy() {
    return strategy;
  }

  /**
   * Build the execution context for the selected partitions.
   *
   * @param nameIdentifier target table identifier
   * @param strategy strategy being evaluated
   * @param tableMetadata table metadata requested by the handler
   * @param partitions selected partitions, empty for non-partitioned tables
   * @param jobOptions job options derived from the strategy
   * @return job execution context
   */
  protected abstract JobExecutionContext buildJobExecutionContext(
      NameIdentifier nameIdentifier,
      Strategy strategy,
      Table tableMetadata,
      List<PartitionPath> partitions,
      Map<String, String> jobOptions);

  private int maxPartitionNum() {
    if (strategy instanceof PartitionStrategy) {
      return ((PartitionStrategy) strategy).maxPartitionNum();
    }
    return PartitionStrategy.DEFAULT_MAX_PARTITION_NUM;
  }

  private boolean isPartitionTable() {
    // Table-level handlers must also work on partitioned tables without requesting partition
    // statistics. Only handlers declaring PARTITION_STATISTICS use per-partition evaluation.
    return dataRequirements().contains(DataRequirement.PARTITION_STATISTICS)
        && tableMetadata.partitioning().length > 0;
  }

  private boolean shouldTriggerForPartitionTable() {
    if (partitionStatistics.isEmpty()) {
      // Partition-aware strategies require partition statistics; table-level stats are not a
      // fallback (see #14674 / #14677).
      LOG.info(
          "Skip strategy {} for partitioned table {}: no partition statistics available",
          strategy.name(),
          nameIdentifier);
      return false;
    }
    String triggerExpression = triggerExpression(strategy);
    return partitionStatistics.values().stream()
        .anyMatch(partitionStats -> evaluateBool(triggerExpression, partitionStats));
  }

  private boolean shouldTriggerForNonPartitionTable() {
    return evaluateBool(triggerExpression(strategy), List.of());
  }

  private StrategyEvaluation evaluateForNonPartitionTable() {
    long score = scoreForExecution(evaluateLong(scoreExpression(strategy), List.of()));
    if (skipForScore(score)) {
      return StrategyEvaluation.NO_EXECUTION;
    }
    JobExecutionContext jobContext =
        buildJobExecutionContext(
            nameIdentifier, strategy, tableMetadata, List.of(), strategy.jobOptions());
    return new StrategyEvaluationImpl(score, jobContext);
  }

  /**
   * Aggregate partition scores into a table score. The score mode is controlled by {@link
   * org.apache.gravitino.maintenance.optimizer.recommender.strategy.GravitinoStrategy#PARTITION_TABLE_SCORE_MODE}
   * and defaults to {@code avg}.
   */
  private long getTableScoreFromPartitions(List<PartitionScore> partitionScores) {
    if (partitionScores.isEmpty()) {
      return -1L;
    }
    ScoreMode scoreMode = partitionTableScoreMode();
    switch (scoreMode) {
      case SUM:
        return partitionScores.stream().mapToLong(PartitionScore::score).sum();
      case MAX:
        return partitionScores.stream().mapToLong(PartitionScore::score).max().orElse(-1L);
      case AVG:
        return partitionScores.stream().mapToLong(PartitionScore::score).sum()
            / partitionScores.size();
      default:
        LOG.warn(
            "Unsupported partition table score mode '{}' for strategy {}, defaulting to avg",
            scoreMode,
            strategy.name());
        return partitionScores.stream().mapToLong(PartitionScore::score).sum()
            / partitionScores.size();
    }
  }

  private StrategyEvaluation evaluateForPartitionTable() {
    if (forceWholeTableRewrite()) {
      return evaluateWholeTableRewrite();
    }
    List<PartitionScore> partitionScores = getTopPartitionScores(maxPartitionNum());
    if (partitionScores.isEmpty()) {
      return StrategyEvaluation.NO_EXECUTION;
    }
    List<PartitionPath> partitions =
        partitionScores.stream().map(PartitionScore::partition).collect(Collectors.toList());
    JobExecutionContext jobContext =
        buildJobExecutionContext(
            nameIdentifier, strategy, tableMetadata, partitions, strategy.jobOptions());
    long tableScore = getTableScoreFromPartitions(partitionScores);
    return new StrategyEvaluationImpl(tableScore, jobContext);
  }

  private StrategyEvaluation evaluateWholeTableRewrite() {
    if (partitionStatistics.isEmpty()) {
      return StrategyEvaluation.NO_EXECUTION;
    }
    List<PartitionScore> partitionScores = scoreAllPartitions();
    long tableScore = scoreForExecution(getTableScoreFromPartitions(partitionScores));
    if (skipForScore(tableScore)) {
      return StrategyEvaluation.NO_EXECUTION;
    }
    JobExecutionContext jobContext =
        buildJobExecutionContext(
            nameIdentifier, strategy, tableMetadata, List.of(), strategy.jobOptions());
    return new StrategyEvaluationImpl(tableScore, jobContext);
  }

  private boolean skipForScore(long score) {
    return !ignoreScoreForExecution() && score <= 0;
  }

  private long scoreForExecution(long score) {
    // Recommender drops negative scores. Forced execution still needs a non-negative rank value.
    if (ignoreScoreForExecution() && score < 0) {
      return 0L;
    }
    return score;
  }

  private ScoreMode partitionTableScoreMode() {
    if (strategy instanceof PartitionStrategy) {
      return ((PartitionStrategy) strategy).partitionTableScoreMode();
    }
    return ScoreMode.AVG;
  }

  private long evaluateLong(String expression, List<StatisticEntry<?>> statistics) {
    Map<String, Object> context = buildExpressionContext(statistics);
    try {
      return expressionEvaluator.evaluateLong(expression, context);
    } catch (RuntimeException e) {
      LOG.warn("Failed to evaluate expression '{}' with context {}", expression, context, e);
      return -1L;
    }
  }

  private boolean evaluateBool(String expression, List<StatisticEntry<?>> statistics) {
    Map<String, Object> context = buildExpressionContext(statistics);
    try {
      return expressionEvaluator.evaluateBool(expression, context);
    } catch (RuntimeException e) {
      LOG.warn("Failed to evaluate expression '{}' with context {}", expression, context, e);
      return false;
    }
  }

  /**
   * Builds the expression context for one evaluation unit.
   *
   * <p>Partition-aware handlers on partitioned tables receive only {@link #metadataAndRulesContext}
   * plus the partition's statistics. Non-partitioned evaluation also includes table-level
   * statistics, applied before metadata/rules so duplicate keys keep the historical precedence
   * (table statistics → table metadata → numeric policy rules → unit statistics).
   *
   * @param statistics statistics of the unit being evaluated (a single partition, or empty for
   *     non-partitioned table-level evaluation)
   * @return combined context
   */
  private Map<String, Object> buildExpressionContext(List<StatisticEntry<?>> statistics) {
    Map<String, Object> context = new HashMap<>();
    if (!isPartitionTable()) {
      // Apply before metadata/rules so same-named properties/rules still win (#14675 review).
      context.putAll(StatisticsUtils.buildStatisticsContext(tableStatistics));
    }
    context.putAll(metadataAndRulesContext);
    context.putAll(StatisticsUtils.buildStatisticsContext(statistics));
    return context;
  }

  /** Precomputes table-metadata and rule inputs for expression evaluation. */
  private Map<String, Object> buildMetadataAndRulesContext() {
    Map<String, Object> context = new HashMap<>();
    context.putAll(TableMetadataTriggerExpressionUtils.buildTableMetadataContext(tableMetadata));
    context.putAll(getRulesExpressionContext(strategy));
    return context;
  }

  private static Map<String, Object> getRulesExpressionContext(Strategy strategy) {
    Map<String, Object> context = new HashMap<>();
    strategy
        .rules()
        .forEach(
            (k, v) -> {
              try {
                context.put(k, Long.parseLong(v.toString()));
              } catch (NumberFormatException e) {
                // Ignore non-numeric rule values when building numeric expression inputs.
              }
            });
    return context;
  }

  private String triggerExpression(Strategy strategy) {
    return StrategyUtils.getTriggerExpression(strategy);
  }

  private String scoreExpression(Strategy strategy) {
    return StrategyUtils.getScoreExpression(strategy);
  }

  /**
   * Return the highest-scoring partitions in descending order.
   *
   * @param limit max partitions to return
   * @return top partition scores, empty when none score above zero
   */
  private List<PartitionScore> getTopPartitionScores(int limit) {
    if (limit <= 0) {
      return List.of();
    }
    PriorityQueue<PartitionScore> scoreQueue =
        new PriorityQueue<>(limit, PARTITION_SCORE_ORDER.reversed());
    partitionStatistics.forEach(
        (partitionPath, statistics) -> {
          boolean trigger = evaluateBool(triggerExpression(strategy), statistics);
          if (trigger) {
            long partitionScore = evaluateLong(scoreExpression(strategy), statistics);
            if (partitionScore > 0) {
              PartitionScore entry = new PartitionScore(partitionPath, partitionScore);
              if (scoreQueue.size() < limit) {
                scoreQueue.add(entry);
              } else if (scoreQueue.peek() != null && partitionScore > scoreQueue.peek().score()) {
                scoreQueue.poll();
                scoreQueue.add(entry);
              }
            }
          }
        });

    return scoreQueue.stream().sorted(PARTITION_SCORE_ORDER).collect(Collectors.toList());
  }

  private List<PartitionScore> scoreAllPartitions() {
    List<PartitionScore> scores = new ArrayList<>();
    partitionStatistics.forEach(
        (partitionPath, statistics) ->
            scores.add(
                new PartitionScore(
                    partitionPath, evaluateLong(scoreExpression(strategy), statistics))));
    return scores;
  }

  @Value
  @Accessors(fluent = true)
  private static final class PartitionScore {
    PartitionPath partition;
    long score;
  }
}
