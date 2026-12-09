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
package org.apache.gravitino.maintenance.optimizer.recommender.handler.manifest;

import static org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants.CURRENT_SNAPSHOT_ID;
import static org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants.DEFAULT_SPEC_ID;

import com.google.common.base.Preconditions;
import java.math.BigInteger;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.maintenance.optimizer.api.common.StatisticEntry;
import org.apache.gravitino.maintenance.optimizer.api.common.Strategy;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyHandlerContext;
import org.apache.gravitino.maintenance.optimizer.common.IcebergManifestStatistics;
import org.apache.gravitino.maintenance.optimizer.common.StatisticEntryImpl;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.stats.StatisticValue;
import org.apache.gravitino.stats.StatisticValues;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves rewrite-manifests inputs for {@link
 * org.apache.gravitino.maintenance.optimizer.recommender.handler.BaseExpressionStrategyHandler}.
 *
 * <p>Validates strategy wiring, resolves the Iceberg partition spec, checks snapshot freshness,
 * flattens by-spec statistics into expression metrics, and merges typed policy defaults into
 * strategy rules.
 */
public final class ManifestRewriteExpressionContext {
  private static final Logger LOG = LoggerFactory.getLogger(ManifestRewriteExpressionContext.class);

  private ManifestRewriteExpressionContext() {}

  /**
   * @param context raw recommender context
   * @return prepared evaluation inputs, or empty when this table should be skipped
   */
  public static Optional<Prepared> prepare(StrategyHandlerContext context) {
    Objects.requireNonNull(context, "context");
    Preconditions.checkArgument(
        IcebergRewriteManifestsContent.STRATEGY_TYPE_VALUE.equals(
            context.strategy().strategyType()),
        "Unexpected strategy type: %s",
        context.strategy().strategyType());
    Preconditions.checkArgument(
        IcebergRewriteManifestsContent.JOB_TEMPLATE_NAME_VALUE.equals(
            context.strategy().jobTemplateName()),
        "Unexpected manifest rewrite job template");
    if (context.tableMetadata().isEmpty()) {
      LOG.info(
          "Skipping manifest rewrite for {}: table metadata is required", context.nameIdentifier());
      return Optional.empty();
    }

    Map<String, Object> rules = context.strategy().rules();
    Integer requestedSpec = requestedSpec(rules);
    Integer resolved =
        requestedSpec != null
            ? requestedSpec
            : parseDefaultSpecId(context.tableMetadata().get().properties());
    if (resolved == null) {
      LOG.warn(
          "Skipping manifest rewrite policy {} for {}: cannot resolve Iceberg {} from table metadata",
          context.strategy().name(),
          context.nameIdentifier(),
          DEFAULT_SPEC_ID);
      return Optional.empty();
    }

    IcebergRewriteManifestsContent content =
        PolicyContents.icebergRewriteManifests(
            longRule(rules, IcebergRewriteManifestsContent.MANIFEST_COUNT_THRESHOLD),
            requestedSpec,
            booleanRule(rules, IcebergRewriteManifestsContent.USE_CACHING),
            longRule(rules, IcebergRewriteManifestsContent.MANIFEST_TARGET_SIZE_BYTES));
    content.validate();

    Map<String, StatisticValue<?>> statistics = new LinkedHashMap<>();
    for (StatisticEntry<?> entry : context.tableStatistics()) {
      Preconditions.checkArgument(
          statistics.putIfAbsent(entry.name(), entry.value()) == null,
          "Duplicate statistic: %s",
          entry.name());
    }
    if (!hasCurrentSnapshot(context, statistics.get(IcebergManifestStatistics.SNAPSHOT_ID))) {
      LOG.info(
          "Skipping manifest rewrite for {}: verify table snapshot metadata and recollect manifest statistics",
          context.nameIdentifier());
      return Optional.empty();
    }
    Optional<IcebergManifestStatistics> measurement =
        IcebergManifestStatistics.fromStatistics(statistics, resolved);
    if (measurement.isEmpty()) {
      LOG.info(
          "Collect manifest statistics for spec {} of {} before evaluating",
          resolved,
          context.nameIdentifier());
      return Optional.empty();
    }

    IcebergManifestStatistics values = measurement.get();
    Map<String, Object> defaults = new LinkedHashMap<>(content.rules());
    Strategy strategyWithDefaults = withMergedRules(context.strategy(), defaults);
    List<StatisticEntry<?>> flattened =
        List.of(
            new StatisticEntryImpl<>(
                IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC,
                StatisticValues.longValue(values.count())),
            new StatisticEntryImpl<>(
                IcebergRewriteManifestsContent.AVG_MANIFEST_SIZE_METRIC,
                StatisticValues.doubleValue(values.averageSize())));

    StrategyHandlerContext adapted =
        StrategyHandlerContext.builder(context.nameIdentifier(), strategyWithDefaults)
            .withTableMetadata(context.tableMetadata().get())
            .withTableStatistics(flattened)
            .build();
    return Optional.of(new Prepared(adapted, resolved, content.useCaching()));
  }

  /** Inputs for expression evaluation and job submission after successful preparation. */
  public static final class Prepared {
    private final StrategyHandlerContext handlerContext;
    private final int resolvedSpec;
    @Nullable private final Boolean useCaching;

    Prepared(
        StrategyHandlerContext handlerContext, int resolvedSpec, @Nullable Boolean useCaching) {
      this.handlerContext = handlerContext;
      this.resolvedSpec = resolvedSpec;
      this.useCaching = useCaching;
    }

    /**
     * @return context with flattened metrics and merged rules
     */
    public StrategyHandlerContext handlerContext() {
      return handlerContext;
    }

    /**
     * @return resolved Iceberg partition spec retained through submit
     */
    public int resolvedSpec() {
      return resolvedSpec;
    }

    /**
     * @return optional Iceberg caching flag
     */
    @Nullable
    public Boolean useCaching() {
      return useCaching;
    }
  }

  private static Strategy withMergedRules(Strategy base, Map<String, Object> defaults) {
    Map<String, Object> merged = new LinkedHashMap<>(defaults);
    merged.putAll(base.rules());
    Map<String, Object> rules = Map.copyOf(merged);
    return new Strategy() {
      @Override
      public String name() {
        return base.name();
      }

      @Override
      public String strategyType() {
        return base.strategyType();
      }

      @Override
      public Map<String, String> properties() {
        return base.properties();
      }

      @Override
      public Map<String, Object> rules() {
        return rules;
      }

      @Override
      public Map<String, String> jobOptions() {
        return base.jobOptions();
      }

      @Override
      public String jobTemplateName() {
        return base.jobTemplateName();
      }
    };
  }

  private static boolean hasCurrentSnapshot(
      StrategyHandlerContext context, @Nullable StatisticValue<?> snapshot) {
    if (!(snapshot instanceof StatisticValues.LongValue)) {
      return false;
    }
    String currentSnapshot =
        context
            .tableMetadata()
            .map(table -> table.properties().get(CURRENT_SNAPSHOT_ID))
            .orElse(null);
    long collectedSnapshot = ((StatisticValues.LongValue) snapshot).value();
    return collectedSnapshot == -1L
        ? "none".equals(currentSnapshot)
        : collectedSnapshot >= 0 && Long.toString(collectedSnapshot).equals(currentSnapshot);
  }

  @Nullable
  private static Integer requestedSpec(Map<String, Object> rules) {
    Long value = longRule(rules, IcebergRewriteManifestsContent.SPEC_ID);
    Preconditions.checkArgument(
        value == null || (value >= 0 && value <= Integer.MAX_VALUE),
        "spec_id must be a non-negative 32-bit integer");
    return value == null ? null : value.intValue();
  }

  @Nullable
  private static Integer parseDefaultSpecId(@Nullable Map<String, String> properties) {
    if (properties == null) {
      return null;
    }
    String value = properties.get(DEFAULT_SPEC_ID);
    if (value == null || !value.matches("[0-9]+")) {
      return null;
    }
    try {
      return Integer.valueOf(value);
    } catch (NumberFormatException e) {
      return null;
    }
  }

  @Nullable
  private static Long longRule(Map<String, Object> rules, String key) {
    Object value = rules.get(key);
    if (value == null) {
      return null;
    }
    if (value instanceof Byte
        || value instanceof Short
        || value instanceof Integer
        || value instanceof Long) {
      return ((Number) value).longValue();
    }
    try {
      if (value instanceof BigInteger) {
        return ((BigInteger) value).longValueExact();
      }
      Preconditions.checkArgument(
          value instanceof String && ((String) value).matches("-?[0-9]+"),
          "%s must be an integer",
          key);
      return Long.valueOf((String) value);
    } catch (NumberFormatException | ArithmeticException e) {
      throw new IllegalArgumentException(key + " must be an integer", e);
    }
  }

  @Nullable
  private static Boolean booleanRule(Map<String, Object> rules, String key) {
    Object value = rules.get(key);
    if (value == null) {
      return null;
    }
    Preconditions.checkArgument(
        "true".equalsIgnoreCase(value.toString()) || "false".equalsIgnoreCase(value.toString()),
        "%s must be true or false",
        key);
    return Boolean.valueOf(value.toString());
  }
}
