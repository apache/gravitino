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

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * Reserved keys that cannot appear in maintenance policy {@code jobOptions} or {@code
 * updaterOptions}.
 *
 * <p>Typed policy fields and Iceberg procedure parameters belong on policy content, not in these
 * option bags. Spark catalog keys such as {@code spark.sql.catalog.<catalog>.type} are Spark
 * settings and are accepted.
 */
public final class MaintenancePolicyOptionKeys {

  /** Prefix of Spark catalog configuration keys. */
  public static final String SPARK_SQL_CATALOG_PREFIX = "spark.sql.catalog.";

  /**
   * REST content fields, derived rule names, and Iceberg procedure parameters that cannot be placed
   * in {@code jobOptions} or {@code updaterOptions}.
   */
  public static final Set<String> RESERVED_OPTION_KEYS =
      ImmutableSet.of(
          "timeTrigger",
          "commitTrigger",
          "minIntervalMs",
          "jobOptions",
          "updaterOptions",
          "olderThanDays",
          "retainLast",
          "streamResults",
          "older_than",
          "retain_last",
          "stream_results",
          "location",
          "dryRun",
          "prefixListing",
          "dry_run",
          "prefix_listing",
          "minDataFileMse",
          "minDeleteFileNumber",
          "dataFileMseWeight",
          "deleteFileNumberWeight",
          "maxPartitionNum",
          "rewriteStrategy",
          "sortOrder",
          "rewriteOptions",
          "strategy",
          "sort_order",
          "options",
          "max-partition-num",
          "manifestCountThreshold",
          "specId",
          "useCaching",
          "manifest_count_threshold",
          "spec_id",
          "use_caching");

  private MaintenancePolicyOptionKeys() {}

  /**
   * Rejects reserved keys in policy {@code jobOptions}.
   *
   * @param jobOptions policy job options; {@code null} or empty is accepted
   * @throws IllegalArgumentException if a reserved key is present
   */
  public static void validateJobOptions(@Nullable Map<String, String> jobOptions) {
    validateReservedKeys(jobOptions, "jobOptions");
  }

  /**
   * Rejects reserved keys in policy {@code updaterOptions}.
   *
   * @param updaterOptions policy updater options; {@code null} or empty is accepted
   * @throws IllegalArgumentException if a reserved key is present
   */
  public static void validateUpdaterOptions(@Nullable Map<String, String> updaterOptions) {
    validateReservedKeys(updaterOptions, "updaterOptions");
  }

  /**
   * Rejects reserved keys in either option bag of an executable policy.
   *
   * @param spec execution peers; {@code null} is accepted
   */
  public static void validateExecutionSpec(@Nullable PolicyExecutionSpec spec) {
    if (spec == null) {
      return;
    }
    validateJobOptions(spec.jobOptions());
    validateUpdaterOptions(spec.updaterOptions());
  }

  private static void validateReservedKeys(@Nullable Map<String, String> options, String mapName) {
    if (options == null || options.isEmpty()) {
      return;
    }
    options
        .keySet()
        .forEach(
            key ->
                Preconditions.checkArgument(
                    key == null || !RESERVED_OPTION_KEYS.contains(key),
                    "%s cannot contain reserved key '%s'",
                    mapName,
                    key));
  }
}
