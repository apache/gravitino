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

package org.apache.gravitino.maintenance.optimizer.common;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.IcebergOrphanFileRemovalContent;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.policy.IcebergSnapshotExpirationContent;

/**
 * Explicit mapping between the legacy {@code custom-}-prefixed names and the current unprefixed
 * names of the built-in maintenance metrics renamed by #10359.
 *
 * <p>Only the metrics listed here are aliased. User-defined statistics and metrics keep their own
 * names, so an unrelated {@code custom-storage} is never combined with {@code storage}, and a
 * {@code custom-column-count} statistic never gains a {@code column-count} alias that would collide
 * with the {@code column_count} table-metadata variable once hyphens are normalized to underscores
 * for expression evaluation. Persisted statistics keep their {@code custom-} prefix; only the
 * metric and expression names dropped it.
 */
public final class BuiltInMetricNames {

  private static final String LEGACY_CUSTOM_PREFIX = "custom-";

  /**
   * Current unprefixed names of every renamed built-in metric. The last three are emitted by the
   * update-stats job alongside the compaction metrics and have no policy-content constant.
   */
  private static final Set<String> RENAMED_METRICS =
      Set.of(
          IcebergDataCompactionContent.DATA_FILE_MSE_METRIC,
          IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC,
          IcebergDataCompactionContent.AVG_FILE_SIZE_METRIC,
          IcebergDataCompactionContent.TOTAL_FILE_SIZE_METRIC,
          IcebergDataCompactionContent.FILE_NUMBER_METRIC,
          IcebergDataCompactionContent.SMALL_FILE_NUMBER_METRIC,
          IcebergDataCompactionContent.DATA_MSE_RATIO_METRIC,
          IcebergOrphanFileRemovalContent.REMOVED_FILE_NUMBER_METRIC,
          IcebergOrphanFileRemovalContent.REMOVED_FILE_SIZE_METRIC,
          IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC,
          IcebergRewriteManifestsContent.AVG_MANIFEST_SIZE_METRIC,
          IcebergRewriteManifestsContent.REWRITTEN_MANIFEST_NUMBER_METRIC,
          IcebergRewriteManifestsContent.MANIFEST_SPEC_ID_METRIC,
          IcebergRewriteManifestsContent.MANIFEST_PARTITION_SPEC_METRIC,
          IcebergSnapshotExpirationContent.SNAPSHOT_NUMBER_METRIC,
          IcebergSnapshotExpirationContent.EXPIRED_SNAPSHOT_NUMBER_METRIC,
          IcebergSnapshotExpirationContent.EXPIRED_FILE_SIZE_METRIC,
          "data-file-number",
          "position-delete-file-number",
          "equality-delete-file-number");

  private BuiltInMetricNames() {}

  /**
   * Returns the other name of a renamed built-in metric, or {@code null} when {@code name} is not
   * one of the renamed metrics in either its legacy or its current form.
   *
   * @param name metric, statistic, or expression variable name
   * @return the legacy name for a current name, the current name for a legacy name, else null
   */
  @Nullable
  public static String aliasOf(@Nullable String name) {
    if (name == null) {
      return null;
    }
    if (RENAMED_METRICS.contains(name)) {
      return LEGACY_CUSTOM_PREFIX + name;
    }
    if (name.startsWith(LEGACY_CUSTOM_PREFIX)
        && RENAMED_METRICS.contains(name.substring(LEGACY_CUSTOM_PREFIX.length()))) {
      return name.substring(LEGACY_CUSTOM_PREFIX.length());
    }
    return null;
  }

  /**
   * Binds each renamed built-in metric in {@code context} under its other name as well.
   *
   * <p>Original entries win, so a name present in both forms keeps its own value. An alias is
   * skipped when it would collide with an existing key after hyphen-to-underscore normalization,
   * which expression evaluation applies to every context key.
   *
   * @param context expression context to add aliases to, modified in place
   */
  public static void addLegacyAliases(Map<String, Object> context) {
    Set<String> normalizedKeys = new HashSet<>();
    for (String key : context.keySet()) {
      if (key != null) {
        normalizedKeys.add(normalizeIdentifier(key));
      }
    }
    for (Map.Entry<String, Object> entry : new ArrayList<>(context.entrySet())) {
      String alias = aliasOf(entry.getKey());
      if (alias == null || context.containsKey(alias)) {
        continue;
      }
      if (!normalizedKeys.add(normalizeIdentifier(alias))) {
        continue;
      }
      context.put(alias, entry.getValue());
    }
  }

  private static String normalizeIdentifier(String name) {
    return name.replace("-", "_");
  }
}
