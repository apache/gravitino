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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.authorization.Privilege;

/** Utility class for creating instances of {@link PolicyContent}. */
public class PolicyContents {

  /**
   * Creates a custom policy content with the given rules and properties.
   *
   * @param rules The custom rules of the policy.
   * @param supportedObjectTypes The set of metadata object types that the policy can be applied to.
   * @param properties The additional properties of the policy.
   * @return A new instance of {@link PolicyContent} with the specified rules and properties.
   */
  public static PolicyContent custom(
      Map<String, Object> rules,
      Set<MetadataObject.Type> supportedObjectTypes,
      Map<String, String> properties) {
    return new CustomContent(rules, supportedObjectTypes, properties);
  }

  /**
   * Creates an iceberg compaction policy content with default values.
   *
   * @return iceberg compaction policy content with defaults
   */
  public static PolicyContent icebergDataCompaction() {
    return icebergDataCompactionByTarget(
        null, null, null, null, null, null, null, null, null, null, null, null, null, null);
  }

  /**
   * Creates iceberg compaction content from persisted or REST fields.
   *
   * <p>If {@code targetFileSizeBytes} or {@code tolerance} is present, {@code minDataFileMse} is
   * derived from those values. If only {@code minDataFileMse} is present, the stored threshold is
   * kept so policies created before target and tolerance remain readable.
   *
   * @param minDataFileMse legacy MSE threshold, or {@code null} when unset
   * @param targetFileSizeBytes compaction target file size, or {@code null} when unset
   * @param tolerance MSE tolerance ratio, or {@code null} when unset
   * @param minDeleteFileNumber minimum delete file count, or {@code null} for the default
   * @param dataFileMseWeight MSE score weight, or {@code null} for the default
   * @param deleteFileNumberWeight delete-file score weight, or {@code null} for the default
   * @param maxPartitionNum maximum partitions selected, or {@code null} for the default
   * @param rewriteStrategy Iceberg rewrite strategy, or {@code null} for the default
   * @param sortOrder Iceberg sort order, or {@code null} for the default
   * @param rewriteOptions rewrite options, or {@code null} for defaults
   * @param timeTrigger optional cron expression
   * @param commitTrigger optional commit-trigger flag
   * @param minIntervalMs optional cooldown ms
   * @param jobOptions optional job options
   * @param updaterOptions optional updater options
   * @return iceberg compaction policy content
   */
  public static PolicyContent icebergDataCompactionFromFields(
      @Nullable Long minDataFileMse,
      @Nullable Long targetFileSizeBytes,
      @Nullable Double tolerance,
      @Nullable Long minDeleteFileNumber,
      @Nullable Long dataFileMseWeight,
      @Nullable Long deleteFileNumberWeight,
      @Nullable Long maxPartitionNum,
      @Nullable String rewriteStrategy,
      @Nullable String sortOrder,
      @Nullable Map<String, String> rewriteOptions,
      @Nullable String timeTrigger,
      @Nullable Boolean commitTrigger,
      @Nullable Long minIntervalMs,
      @Nullable Map<String, String> jobOptions,
      @Nullable Map<String, String> updaterOptions) {
    PolicyExecutionSpec executionSpec =
        PolicyExecutionSpec.of(
            timeTrigger, commitTrigger, minIntervalMs, jobOptions, updaterOptions);
    if (targetFileSizeBytes != null || tolerance != null) {
      if (minDataFileMse != null) {
        long target =
            targetFileSizeBytes == null
                ? IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES
                : targetFileSizeBytes;
        double resolvedTolerance =
            tolerance == null ? IcebergDataCompactionContent.DEFAULT_TOLERANCE : tolerance;
        long derived =
            IcebergDataCompactionContent.computeMinDataFileMse(target, resolvedTolerance);
        Preconditions.checkArgument(
            minDataFileMse == derived,
            "minDataFileMse must equal the value derived from targetFileSizeBytes and tolerance"
                + " (%s)",
            derived);
      }
      return icebergDataCompactionByTarget(
          targetFileSizeBytes,
          tolerance,
          minDeleteFileNumber,
          dataFileMseWeight,
          deleteFileNumberWeight,
          maxPartitionNum,
          rewriteStrategy,
          sortOrder,
          rewriteOptions,
          timeTrigger,
          commitTrigger,
          minIntervalMs,
          jobOptions,
          updaterOptions);
    }
    if (minDataFileMse != null) {
      return new IcebergDataCompactionContent(
          minDataFileMse,
          minDeleteFileNumber,
          dataFileMseWeight,
          deleteFileNumberWeight,
          maxPartitionNum,
          rewriteStrategy,
          sortOrder,
          rewriteOptions,
          executionSpec);
    }
    return icebergDataCompactionByTarget(
        null,
        null,
        minDeleteFileNumber,
        dataFileMseWeight,
        deleteFileNumberWeight,
        maxPartitionNum,
        rewriteStrategy,
        sortOrder,
        rewriteOptions,
        timeTrigger,
        commitTrigger,
        minIntervalMs,
        jobOptions,
        updaterOptions);
  }

  /**
   * Creates iceberg compaction content from target file size and tolerance.
   *
   * @param targetFileSizeBytes compaction target file size, or {@code null} for the default
   * @param tolerance MSE tolerance ratio, or {@code null} for the default
   * @param minDeleteFileNumber minimum delete file count, or {@code null} for the default
   * @param dataFileMseWeight MSE score weight, or {@code null} for the default
   * @param deleteFileNumberWeight delete-file score weight, or {@code null} for the default
   * @param maxPartitionNum maximum partitions selected, or {@code null} for the default
   * @param rewriteStrategy Iceberg rewrite strategy, or {@code null} for the default
   * @param sortOrder Iceberg sort order, or {@code null} for the default
   * @param rewriteOptions rewrite options, or {@code null} for defaults
   * @param timeTrigger optional cron expression
   * @param commitTrigger optional commit-trigger flag
   * @param minIntervalMs optional cooldown ms
   * @param jobOptions optional job options
   * @param updaterOptions optional updater options
   * @return iceberg compaction policy content
   */
  public static PolicyContent icebergDataCompactionByTarget(
      @Nullable Long targetFileSizeBytes,
      @Nullable Double tolerance,
      @Nullable Long minDeleteFileNumber,
      @Nullable Long dataFileMseWeight,
      @Nullable Long deleteFileNumberWeight,
      @Nullable Long maxPartitionNum,
      @Nullable String rewriteStrategy,
      @Nullable String sortOrder,
      @Nullable Map<String, String> rewriteOptions,
      @Nullable String timeTrigger,
      @Nullable Boolean commitTrigger,
      @Nullable Long minIntervalMs,
      @Nullable Map<String, String> jobOptions,
      @Nullable Map<String, String> updaterOptions) {
    return new IcebergDataCompactionContent(
        targetFileSizeBytes,
        tolerance,
        minDeleteFileNumber,
        dataFileMseWeight,
        deleteFileNumberWeight,
        maxPartitionNum,
        rewriteStrategy,
        sortOrder,
        rewriteOptions,
        PolicyExecutionSpec.of(
            timeTrigger, commitTrigger, minIntervalMs, jobOptions, updaterOptions));
  }

  /**
   * Creates an iceberg compaction policy content.
   *
   * @param minDataFileMse minimum threshold for custom-data-file-mse
   * @param minDeleteFileNumber minimum threshold for custom-delete-file-number
   * @param rewriteOptions rewrite options forwarded as job.options.*
   * @return iceberg compaction policy content
   */
  public static PolicyContent icebergDataCompaction(
      long minDataFileMse, long minDeleteFileNumber, Map<String, String> rewriteOptions) {
    return icebergDataCompaction(
        minDataFileMse,
        minDeleteFileNumber,
        IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT,
        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT,
        IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM,
        IcebergDataCompactionContent.DEFAULT_REWRITE_STRATEGY,
        IcebergDataCompactionContent.DEFAULT_SORT_ORDER,
        rewriteOptions);
  }

  /**
   * Creates an iceberg compaction policy content with configurable score weights.
   *
   * @param minDataFileMse minimum threshold for custom-data-file-mse
   * @param minDeleteFileNumber minimum threshold for custom-delete-file-number
   * @param dataFileMseWeight weight used for custom-data-file-mse score contribution
   * @param deleteFileNumberWeight weight used for custom-delete-file-number score contribution
   * @param maxPartitionNum maximum partition number selected for compaction
   * @param rewriteOptions rewrite options forwarded as job.options.*
   * @return iceberg compaction policy content
   */
  public static PolicyContent icebergDataCompaction(
      long minDataFileMse,
      long minDeleteFileNumber,
      long dataFileMseWeight,
      long deleteFileNumberWeight,
      long maxPartitionNum,
      Map<String, String> rewriteOptions) {
    return icebergDataCompaction(
        minDataFileMse,
        minDeleteFileNumber,
        dataFileMseWeight,
        deleteFileNumberWeight,
        maxPartitionNum,
        IcebergDataCompactionContent.DEFAULT_REWRITE_STRATEGY,
        IcebergDataCompactionContent.DEFAULT_SORT_ORDER,
        rewriteOptions);
  }

  /**
   * Creates an iceberg compaction policy content with rewrite strategy and sort order.
   *
   * @param minDataFileMse minimum threshold for custom-data-file-mse
   * @param minDeleteFileNumber minimum threshold for custom-delete-file-number
   * @param dataFileMseWeight weight used for custom-data-file-mse score contribution
   * @param deleteFileNumberWeight weight used for custom-delete-file-number score contribution
   * @param maxPartitionNum maximum partition number selected for compaction
   * @param rewriteStrategy Iceberg rewrite_data_files top-level strategy ({@code binpack} or {@code
   *     sort})
   * @param sortOrder Iceberg rewrite_data_files top-level sort_order (required when strategy is
   *     {@code sort})
   * @param rewriteOptions rewrite options forwarded as job.options.*
   * @return iceberg compaction policy content
   */
  public static PolicyContent icebergDataCompaction(
      long minDataFileMse,
      long minDeleteFileNumber,
      long dataFileMseWeight,
      long deleteFileNumberWeight,
      long maxPartitionNum,
      String rewriteStrategy,
      String sortOrder,
      Map<String, String> rewriteOptions) {
    return icebergDataCompaction(
        minDataFileMse,
        minDeleteFileNumber,
        dataFileMseWeight,
        deleteFileNumberWeight,
        maxPartitionNum,
        rewriteStrategy,
        sortOrder,
        rewriteOptions,
        null,
        null,
        null,
        null,
        null);
  }

  /**
   * Creates an iceberg compaction policy content with rewrite strategy, sort order, and execution
   * peers.
   *
   * @param minDataFileMse minimum threshold for custom-data-file-mse
   * @param minDeleteFileNumber minimum threshold for custom-delete-file-number
   * @param dataFileMseWeight weight used for custom-data-file-mse score contribution
   * @param deleteFileNumberWeight weight used for custom-delete-file-number score contribution
   * @param maxPartitionNum maximum partition number selected for compaction
   * @param rewriteStrategy Iceberg rewrite_data_files top-level strategy
   * @param sortOrder Iceberg rewrite_data_files top-level sort_order
   * @param rewriteOptions rewrite options forwarded as job.options.*
   * @param timeTrigger optional cron expression
   * @param commitTrigger optional commit-trigger flag
   * @param minIntervalMs optional cooldown ms (only with {@code commitTrigger=true})
   * @param jobOptions optional job options
   * @param updaterOptions optional updater options
   * @return iceberg compaction policy content
   */
  public static PolicyContent icebergDataCompaction(
      long minDataFileMse,
      long minDeleteFileNumber,
      long dataFileMseWeight,
      long deleteFileNumberWeight,
      long maxPartitionNum,
      String rewriteStrategy,
      String sortOrder,
      Map<String, String> rewriteOptions,
      @Nullable String timeTrigger,
      @Nullable Boolean commitTrigger,
      @Nullable Long minIntervalMs,
      @Nullable Map<String, String> jobOptions,
      @Nullable Map<String, String> updaterOptions) {
    return new IcebergDataCompactionContent(
        minDataFileMse,
        minDeleteFileNumber,
        dataFileMseWeight,
        deleteFileNumberWeight,
        maxPartitionNum,
        rewriteStrategy,
        sortOrder,
        rewriteOptions,
        PolicyExecutionSpec.of(
            timeTrigger, commitTrigger, minIntervalMs, jobOptions, updaterOptions));
  }

  /**
   * @return orphan cleanup policy content with the default retention and execution mode
   */
  public static PolicyContent icebergOrphanFileRemoval() {
    return icebergOrphanFileRemoval(
        IcebergOrphanFileRemovalContent.DEFAULT_OLDER_THAN_DAYS,
        null,
        IcebergOrphanFileRemovalContent.DEFAULT_DRY_RUN);
  }

  /**
   * Creates orphan cleanup policy content.
   *
   * @param olderThanDays minimum file age in days, from 1 to 36500 inclusive
   * @param location optional scan location within the table
   * @param dryRun whether to list candidates without deleting them
   * @return orphan cleanup policy content
   */
  public static PolicyContent icebergOrphanFileRemoval(
      long olderThanDays, @Nullable String location, boolean dryRun) {
    return icebergOrphanFileRemoval(
        olderThanDays, location, dryRun, null, null, null, null, null, null);
  }

  /**
   * Creates orphan cleanup policy content with execution peers.
   *
   * @param olderThanDays minimum file age in days, from 1 to 36500 inclusive
   * @param location optional scan location within the table
   * @param dryRun whether to list candidates without deleting them
   * @param timeTrigger optional cron expression
   * @param commitTrigger optional commit-trigger flag (must not be {@code true})
   * @param minIntervalMs optional cooldown ms (only with {@code commitTrigger=true})
   * @param jobOptions optional job options
   * @param updaterOptions optional updater options
   * @return orphan cleanup policy content
   */
  public static PolicyContent icebergOrphanFileRemoval(
      long olderThanDays,
      @Nullable String location,
      boolean dryRun,
      @Nullable String timeTrigger,
      @Nullable Boolean commitTrigger,
      @Nullable Long minIntervalMs,
      @Nullable Map<String, String> jobOptions,
      @Nullable Map<String, String> updaterOptions) {
    return icebergOrphanFileRemoval(
        olderThanDays,
        location,
        dryRun,
        null,
        timeTrigger,
        commitTrigger,
        minIntervalMs,
        jobOptions,
        updaterOptions);
  }

  /**
   * Creates orphan cleanup policy content with {@code prefixListing} and execution peers.
   *
   * @param olderThanDays minimum file age in days, from 1 to 36500 inclusive
   * @param location optional scan location within the table
   * @param dryRun whether to list candidates without deleting them
   * @param prefixListing optional Iceberg {@code prefix_listing}; {@code null} leaves auto
   * @param timeTrigger optional cron expression
   * @param commitTrigger optional commit-trigger flag (must not be {@code true})
   * @param minIntervalMs optional cooldown ms (only with {@code commitTrigger=true})
   * @param jobOptions optional job options
   * @param updaterOptions optional updater options
   * @return orphan cleanup policy content
   */
  public static PolicyContent icebergOrphanFileRemoval(
      long olderThanDays,
      @Nullable String location,
      boolean dryRun,
      @Nullable Boolean prefixListing,
      @Nullable String timeTrigger,
      @Nullable Boolean commitTrigger,
      @Nullable Long minIntervalMs,
      @Nullable Map<String, String> jobOptions,
      @Nullable Map<String, String> updaterOptions) {
    return new IcebergOrphanFileRemovalContent(
        olderThanDays,
        location,
        dryRun,
        prefixListing,
        PolicyExecutionSpec.of(
            timeTrigger, commitTrigger, minIntervalMs, jobOptions, updaterOptions));
  }

  /**
   * Creates a manifest rewrite policy with default thresholds targeting Iceberg's current default
   * partition spec.
   *
   * @return manifest rewrite policy
   */
  public static IcebergRewriteManifestsContent icebergRewriteManifests() {
    return new IcebergRewriteManifestsContent(null, null, null, PolicyExecutionSpec.empty());
  }

  /**
   * Creates a manifest rewrite policy. A null threshold uses the built-in default.
   *
   * @param manifestCountThreshold inclusive manifest count that triggers rewrite
   * @param specId requested existing spec, or null to resolve Iceberg's current default at
   *     evaluation
   * @param useCaching caching option, or null for the Iceberg default
   * @return manifest rewrite policy
   */
  public static IcebergRewriteManifestsContent icebergRewriteManifests(
      @Nullable Long manifestCountThreshold,
      @Nullable Integer specId,
      @Nullable Boolean useCaching) {
    return icebergRewriteManifests(
        manifestCountThreshold, specId, useCaching, null, null, null, null, null);
  }

  /**
   * Creates Iceberg rewrite-manifests policy content with default thresholds and the given
   * execution peers.
   *
   * <p>Prefer this over a peers-only overload so it does not clash with the thresholds factory
   * {@code (Long, Integer, Boolean)}.
   *
   * @param executionSpec execution peers, or null for empty peers
   * @return rewrite-manifests policy content
   */
  public static IcebergRewriteManifestsContent icebergRewriteManifests(
      @Nullable PolicyExecutionSpec executionSpec) {
    return new IcebergRewriteManifestsContent(
        null, null, null, executionSpec == null ? PolicyExecutionSpec.empty() : executionSpec);
  }

  /**
   * Creates a manifest rewrite policy with threshold and execution peers. A null threshold uses the
   * built-in default.
   *
   * @param manifestCountThreshold inclusive manifest count that triggers rewrite
   * @param specId requested existing spec, or null to resolve Iceberg's current default at
   *     evaluation
   * @param useCaching caching option, or null for the Iceberg default
   * @param timeTrigger optional cron expression
   * @param commitTrigger optional commit-trigger flag
   * @param minIntervalMs optional cooldown ms (only with {@code commitTrigger=true})
   * @param jobOptions optional job options
   * @param updaterOptions optional updater options
   * @return manifest rewrite policy
   */
  public static IcebergRewriteManifestsContent icebergRewriteManifests(
      @Nullable Long manifestCountThreshold,
      @Nullable Integer specId,
      @Nullable Boolean useCaching,
      @Nullable String timeTrigger,
      @Nullable Boolean commitTrigger,
      @Nullable Long minIntervalMs,
      @Nullable Map<String, String> jobOptions,
      @Nullable Map<String, String> updaterOptions) {
    return new IcebergRewriteManifestsContent(
        manifestCountThreshold,
        specId,
        useCaching,
        PolicyExecutionSpec.of(
            timeTrigger, commitTrigger, minIntervalMs, jobOptions, updaterOptions));
  }

  /**
   * Creates Iceberg snapshot-expiration policy content with built-in defaults.
   *
   * @return snapshot-expiration policy content
   */
  public static PolicyContent icebergSnapshotExpiration() {
    return icebergSnapshotExpiration(null, null, null);
  }

  /**
   * Creates Iceberg snapshot-expiration policy content. Null arguments use built-in defaults.
   *
   * @param olderThanDays minimum snapshot age in days, or null for the default
   * @param retainLast minimum recent snapshots to keep, or null for the default
   * @param streamResults whether to stream intermediate delete results, or null for the default
   * @return snapshot-expiration policy content
   */
  public static IcebergSnapshotExpirationContent icebergSnapshotExpiration(
      @Nullable Long olderThanDays, @Nullable Long retainLast, @Nullable Boolean streamResults) {
    return icebergSnapshotExpiration(
        olderThanDays, retainLast, streamResults, null, null, null, null, null);
  }

  /**
   * Creates Iceberg snapshot-expiration policy content with default thresholds and execution peers.
   *
   * <p>Prefer this over mixing peers into the thresholds overload so {@code (Long, Long, Boolean)}
   * stays unambiguous.
   *
   * @param timeTrigger optional cron expression
   * @param commitTrigger optional commit-trigger flag
   * @param minIntervalMs optional cooldown ms (only with {@code commitTrigger=true})
   * @param jobOptions optional job options
   * @param updaterOptions optional updater options
   * @return snapshot-expiration policy content
   */
  public static PolicyContent icebergSnapshotExpiration(
      @Nullable String timeTrigger,
      @Nullable Boolean commitTrigger,
      @Nullable Long minIntervalMs,
      @Nullable Map<String, String> jobOptions,
      @Nullable Map<String, String> updaterOptions) {
    return icebergSnapshotExpiration(
        null, null, null, timeTrigger, commitTrigger, minIntervalMs, jobOptions, updaterOptions);
  }

  /**
   * Creates Iceberg snapshot-expiration policy content with thresholds and execution peers. Null
   * thresholds use built-in defaults.
   *
   * @param olderThanDays minimum snapshot age in days, or null for the default
   * @param retainLast minimum recent snapshots to keep, or null for the default
   * @param streamResults whether to stream intermediate delete results, or null for the default
   * @param timeTrigger optional cron expression
   * @param commitTrigger optional commit-trigger flag
   * @param minIntervalMs optional cooldown ms (only with {@code commitTrigger=true})
   * @param jobOptions optional job options
   * @param updaterOptions optional updater options
   * @return snapshot-expiration policy content
   */
  public static IcebergSnapshotExpirationContent icebergSnapshotExpiration(
      @Nullable Long olderThanDays,
      @Nullable Long retainLast,
      @Nullable Boolean streamResults,
      @Nullable String timeTrigger,
      @Nullable Boolean commitTrigger,
      @Nullable Long minIntervalMs,
      @Nullable Map<String, String> jobOptions,
      @Nullable Map<String, String> updaterOptions) {
    return new IcebergSnapshotExpirationContent(
        olderThanDays,
        retainLast,
        streamResults,
        PolicyExecutionSpec.of(
            timeTrigger, commitTrigger, minIntervalMs, jobOptions, updaterOptions));
  }

  /**
   * Creates a row-filter policy for tagged tables.
   *
   * <p>The expression must be a complete {@code restricted-sql-v1} definition, for example {@code
   * (region STRING) RETURNS BOOLEAN -> region = 'US'}. The server validates syntax and types when
   * the policy is created or updated.
   *
   * @param expression complete row-filter program
   * @return structurally validated read-restriction policy content
   * @throws IllegalArgumentException if the expression is blank or exceeds {@link
   *     ReadRestrictionContent#MAX_SOURCE_LENGTH_BYTES}
   */
  public static RowFilterContent rowFilter(String expression) {
    return new RowFilterContent(expression);
  }

  /**
   * Creates a column-mask policy for tagged tables or columns.
   *
   * <p>The expression must be a complete {@code restricted-sql-v1} definition with one parameter
   * and the same return type, for example {@code (value STRING) RETURNS STRING ->
   * show_last_4(value)}. The parameter binds to the selected column independently of its local
   * name. The server validates syntax and types when the policy is created or updated.
   *
   * @param expression complete column-mask program
   * @return structurally validated read-restriction policy content
   * @throws IllegalArgumentException if the expression is blank or exceeds {@link
   *     ReadRestrictionContent#MAX_SOURCE_LENGTH_BYTES}
   */
  public static ColumnMaskContent columnMask(String expression) {
    return new ColumnMaskContent(expression);
  }

  /**
   * Creates an access control policy content.
   *
   * @param privileges the privileges the rule confers on the tagged object, each of which must be
   *     in {@link AccessControlContent#PERMITTED_PRIVILEGES}
   * @param applicableRoles the roles that satisfy the rule's condition
   * @return access control policy content
   */
  public static PolicyContent accessControl(
      List<Privilege.Name> privileges, List<String> applicableRoles) {
    return new AccessControlContent(privileges, applicableRoles);
  }

  private PolicyContents() {}

  /**
   * A custom content implementation of {@link PolicyContent} that holds custom rules and
   * properties.
   */
  public static class CustomContent implements PolicyContent {
    private final Map<String, Object> customRules;
    private final Set<MetadataObject.Type> supportedObjectTypes;
    private final Map<String, String> properties;

    /** Default constructor for Jackson deserialization only. */
    private CustomContent() {
      this(null, null, null);
    }

    /**
     * Constructor for CustomContent.
     *
     * @param customRules the custom rules of the policy
     * @param supportedObjectTypes the set of metadata object types that the policy can be applied
     *     to
     * @param properties the additional properties of the policy
     */
    private CustomContent(
        Map<String, Object> customRules,
        Set<MetadataObject.Type> supportedObjectTypes,
        Map<String, String> properties) {
      this.customRules = customRules;
      this.supportedObjectTypes =
          supportedObjectTypes == null
              ? ImmutableSet.of()
              : ImmutableSet.copyOf(supportedObjectTypes);
      this.properties = properties;
    }

    /**
     * Returns the custom rules of the policy.
     *
     * @return a map of custom rules
     */
    public Map<String, Object> customRules() {
      return customRules;
    }

    @Override
    public Map<String, Object> rules() {
      return customRules;
    }

    @Override
    public Set<MetadataObject.Type> supportedObjectTypes() {
      return supportedObjectTypes;
    }

    @Override
    public Map<String, String> properties() {
      return properties;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof CustomContent)) return false;
      CustomContent that = (CustomContent) o;
      return Objects.equals(customRules, that.customRules)
          && Objects.equals(properties, that.properties)
          && Objects.equals(supportedObjectTypes, that.supportedObjectTypes);
    }

    @Override
    public int hashCode() {
      return Objects.hash(customRules, properties, supportedObjectTypes);
    }

    @Override
    public String toString() {
      return "CustomContent{"
          + "customRules="
          + customRules
          + ", properties="
          + properties
          + ", supportedObjectTypes="
          + supportedObjectTypes
          + '}';
    }
  }
}
