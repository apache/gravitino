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

import static org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants.CURRENT_SNAPSHOT_ID;
import static org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants.DEFAULT_SPEC_ID;

import com.google.common.base.Preconditions;
import java.math.BigInteger;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.maintenance.optimizer.api.common.StatisticEntry;
import org.apache.gravitino.maintenance.optimizer.common.IcebergManifestStatistics;
import org.apache.gravitino.maintenance.optimizer.common.StatisticEntryImpl;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.stats.StatisticValue;
import org.apache.gravitino.stats.StatisticValues;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Presents rewrite-manifests table statistics as flat expression metrics.
 *
 * <p>Collectors store by-spec maps; trigger/score expressions (and {@code
 * BaseExpressionStrategyHandler}) expect {@code custom-manifest-number} / {@code
 * custom-avg-manifest-size}. The recommender projects through this type before the strategy handler
 * runs, matching how compaction stats are already flat at evaluation time.
 */
public final class ManifestRewriteTableStatistics {
  private static final Logger LOG = LoggerFactory.getLogger(ManifestRewriteTableStatistics.class);

  private ManifestRewriteTableStatistics() {}

  /**
   * Projects raw table statistics into expression metrics for the resolved partition spec.
   *
   * @param rawStatistics collector output (by-spec maps + snapshot id)
   * @param tableMetadata table metadata used for default spec and snapshot freshness
   * @param rules strategy rules (optional {@code spec_id})
   * @return flat expression statistics, or empty when this table should be skipped
   */
  public static List<StatisticEntry<?>> toExpressionStatistics(
      List<StatisticEntry<?>> rawStatistics,
      @Nullable Table tableMetadata,
      Map<String, Object> rules) {
    // Invalid policy rules / collector payload must skip this table only. Recommender calls this
    // outside the per-table try/catch that wraps handler.initialize (same skip contract as
    // compaction once initialize runs).
    try {
      return projectOrEmpty(rawStatistics, tableMetadata, rules);
    } catch (IllegalArgumentException e) {
      LOG.warn("Skipping manifest rewrite projection: invalid rules or statistics", e);
      return List.of();
    }
  }

  private static List<StatisticEntry<?>> projectOrEmpty(
      List<StatisticEntry<?>> rawStatistics,
      @Nullable Table tableMetadata,
      Map<String, Object> rules) {
    if (tableMetadata == null) {
      LOG.info("Skipping manifest rewrite projection: table metadata is required");
      return List.of();
    }
    Integer resolved = resolveSpecId(rules, tableMetadata.properties());
    if (resolved == null) {
      LOG.warn(
          "Skipping manifest rewrite projection: cannot resolve Iceberg {} from table metadata",
          DEFAULT_SPEC_ID);
      return List.of();
    }

    Map<String, StatisticValue<?>> statistics = new LinkedHashMap<>();
    for (StatisticEntry<?> entry : rawStatistics) {
      Preconditions.checkArgument(
          statistics.putIfAbsent(entry.name(), entry.value()) == null,
          "Duplicate statistic: %s",
          entry.name());
    }
    if (!snapshotMatches(statistics.get(IcebergManifestStatistics.SNAPSHOT_ID), tableMetadata)) {
      LOG.info(
          "Skipping manifest rewrite projection: verify table snapshot metadata and recollect manifest statistics");
      return List.of();
    }
    return IcebergManifestStatistics.fromStatistics(statistics, resolved)
        .map(ManifestRewriteTableStatistics::toFlatEntries)
        .orElseGet(
            () -> {
              LOG.info(
                  "Skipping manifest rewrite projection: collect manifest statistics for spec {} first",
                  resolved);
              return List.of();
            });
  }

  /**
   * Resolves the partition spec for evaluation and job submission.
   *
   * @param rules strategy rules
   * @param tableProperties Iceberg table properties
   * @return resolved spec id, or null when neither policy nor {@code default-spec-id} provides one
   */
  @Nullable
  public static Integer resolveSpecId(
      Map<String, Object> rules, @Nullable Map<String, String> tableProperties) {
    Integer requested = requestedSpec(rules);
    return requested != null ? requested : parseDefaultSpecId(tableProperties);
  }

  /**
   * Reads optional {@code use_caching} from strategy rules.
   *
   * @param rules strategy rules
   * @return caching flag, or null to preserve the Iceberg runtime default
   */
  @Nullable
  public static Boolean useCaching(Map<String, Object> rules) {
    return booleanRule(rules, IcebergRewriteManifestsContent.USE_CACHING);
  }

  private static List<StatisticEntry<?>> toFlatEntries(IcebergManifestStatistics values) {
    return List.of(
        new StatisticEntryImpl<>(
            IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC,
            StatisticValues.longValue(values.count())),
        new StatisticEntryImpl<>(
            IcebergRewriteManifestsContent.AVG_MANIFEST_SIZE_METRIC,
            StatisticValues.doubleValue(values.averageSize())));
  }

  private static boolean snapshotMatches(
      @Nullable StatisticValue<?> snapshot, Table tableMetadata) {
    if (!(snapshot instanceof StatisticValues.LongValue)) {
      return false;
    }
    Map<String, String> properties = tableMetadata.properties();
    if (properties == null) {
      return false;
    }
    String currentSnapshot = properties.get(CURRENT_SNAPSHOT_ID);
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
