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
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * Base for built-in Iceberg maintenance policy contents that carry optional execution peers.
 *
 * <p>Peers are supplied at construction as an immutable {@link PolicyExecutionSpec}. Subclasses
 * keep strategy fields separate and pass the spec through {@link
 * #AbstractExecutablePolicyContent(PolicyExecutionSpec)}. Wire and persistence JSON keep peer keys
 * flat; mapping to and from those keys is handled in {@code common} (custom Jackson serdes), not by
 * flattening the five fields onto this type.
 */
public abstract class AbstractExecutablePolicyContent implements ExecutablePolicyContent {

  /**
   * REST content fields, derived rule names, Iceberg procedure parameters, and the assembled job
   * {@code spark_conf} bag that cannot be placed in {@code jobOptions} or {@code updaterOptions}.
   */
  private static final Set<String> RESERVED_OPTION_KEYS = reservedOptionKeys();

  /**
   * Assembled Spark job configuration JSON. TMS writes this onto the job, not into policy option
   * bags.
   */
  private static final String SPARK_CONF_OPTION_KEY = "spark_conf";

  private final PolicyExecutionSpec executionSpec;

  /**
   * Creates content with the given execution peers.
   *
   * @param executionSpec immutable peers; {@code null} is treated as {@link
   *     PolicyExecutionSpec#empty()}
   */
  protected AbstractExecutablePolicyContent(@Nullable PolicyExecutionSpec executionSpec) {
    this.executionSpec = executionSpec == null ? PolicyExecutionSpec.empty() : executionSpec;
  }

  /** Creates content with unset execution peers. */
  protected AbstractExecutablePolicyContent() {
    this(PolicyExecutionSpec.empty());
  }

  /**
   * Rejects reserved keys in policy {@code jobOptions} and {@code updaterOptions}.
   *
   * <p>Typed policy fields, Iceberg procedure parameters, and nested {@code spark_conf} JSON belong
   * on policy content or the assembled job, not in these option bags. Spark catalog keys such as
   * {@code spark.sql.catalog.<catalog>.type} are Spark settings and are accepted.
   *
   * @param jobOptions policy job options; {@code null} or empty is accepted
   * @param updaterOptions policy updater options; {@code null} or empty is accepted
   * @throws IllegalArgumentException if a reserved key is present
   */
  public static void validateOptionBags(
      @Nullable Map<String, String> jobOptions, @Nullable Map<String, String> updaterOptions) {
    rejectReservedKeys(jobOptions, "jobOptions");
    rejectReservedKeys(updaterOptions, "updaterOptions");
  }

  @Override
  public PolicyExecutionSpec executionSpec() {
    return executionSpec;
  }

  /**
   * Validates universal {@link PolicyContent} rules.
   *
   * <p>Shared execution-peer constraints are enforced when constructing {@link
   * PolicyExecutionSpec}. Reserved {@code jobOptions} and {@code updaterOptions} keys are rejected
   * here so create and update fail while persistence can still load previously stored maps.
   * Type-specific maintenance contracts (for example orphan cleanup forbidding {@code
   * commitTrigger}, or cron parsing) belong on concrete subclasses or the server create/alter path
   * with the real {@link Policy.BuiltInType}.
   */
  @Override
  public void validate() throws IllegalArgumentException {
    ExecutablePolicyContent.super.validate();
    validateReservedOptionKeys(executionSpec());
  }

  /**
   * Whether execution fields match.
   *
   * @param that other content
   * @return true when execution fields are equal
   */
  protected boolean executionFieldsEqual(AbstractExecutablePolicyContent that) {
    return Objects.equals(executionSpec(), that.executionSpec());
  }

  /**
   * @return hash of execution fields
   */
  protected int executionFieldsHashCode() {
    return Objects.hashCode(executionSpec());
  }

  /**
   * Appends execution fields to a subclass {@code toString} body.
   *
   * <p>Option map <em>values</em> are never rendered (keys only) so accidental credentials are not
   * exposed through logs or exception messages.
   *
   * <p>Callers that already wrote subclass fields should append {@code ", "} before invoking this
   * method.
   *
   * @param sb builder already containing an opening brace and any subclass fields
   */
  protected void appendExecutionFields(StringBuilder sb) {
    PolicyExecutionSpec spec = executionSpec();
    sb.append("timeTrigger='")
        .append(spec.timeTrigger())
        .append('\'')
        .append(", timeZone='")
        .append(spec.timeZone())
        .append('\'')
        .append(", commitTrigger=")
        .append(spec.commitTrigger())
        .append(", minIntervalMs=")
        .append(spec.minIntervalMs())
        .append(", jobOptionsKeys=")
        .append(spec.jobOptions().keySet())
        .append(", updaterOptionsKeys=")
        .append(spec.updaterOptions().keySet());
  }

  private static void validateReservedOptionKeys(@Nullable PolicyExecutionSpec spec) {
    if (spec == null) {
      return;
    }
    validateOptionBags(spec.jobOptions(), spec.updaterOptions());
  }

  private static void rejectReservedKeys(@Nullable Map<String, String> options, String mapName) {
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

  private static Set<String> reservedOptionKeys() {
    // Snapshot and orphan share olderThanDays / older_than, so duplicates are ignored.
    return ImmutableSet.<String>builder()
        .add(
            PolicyExecutionSpec.TIME_TRIGGER_KEY,
            PolicyExecutionSpec.TIME_ZONE_KEY,
            PolicyExecutionSpec.COMMIT_TRIGGER_KEY,
            PolicyExecutionSpec.MIN_INTERVAL_MS_KEY,
            PolicyExecutionSpec.JOB_OPTIONS_KEY,
            PolicyExecutionSpec.UPDATER_OPTIONS_KEY)
        .add(
            IcebergSnapshotExpirationContent.OLDER_THAN_DAYS_KEY,
            IcebergSnapshotExpirationContent.RETAIN_LAST_KEY,
            IcebergSnapshotExpirationContent.STREAM_RESULTS_KEY,
            IcebergSnapshotExpirationContent.OLDER_THAN_PROCEDURE_KEY,
            IcebergSnapshotExpirationContent.RETAIN_LAST_PROCEDURE_KEY,
            IcebergSnapshotExpirationContent.STREAM_RESULTS_PROCEDURE_KEY)
        .add(
            IcebergOrphanFileRemovalContent.OLDER_THAN_DAYS_KEY,
            IcebergOrphanFileRemovalContent.LOCATION_KEY,
            IcebergOrphanFileRemovalContent.DRY_RUN_KEY,
            IcebergOrphanFileRemovalContent.PREFIX_LISTING_KEY,
            IcebergOrphanFileRemovalContent.OLDER_THAN_PROCEDURE_KEY,
            IcebergOrphanFileRemovalContent.DRY_RUN_PROCEDURE_KEY,
            IcebergOrphanFileRemovalContent.PREFIX_LISTING_PROCEDURE_KEY)
        .add(
            IcebergDataCompactionContent.MIN_DATA_FILE_MSE_KEY,
            IcebergDataCompactionContent.MIN_DELETE_FILE_NUMBER_KEY,
            IcebergDataCompactionContent.DATA_FILE_MSE_WEIGHT_KEY,
            IcebergDataCompactionContent.DELETE_FILE_NUMBER_WEIGHT_KEY,
            IcebergDataCompactionContent.MAX_PARTITION_NUM_KEY,
            IcebergDataCompactionContent.MAX_PARTITION_NUM_CONTENT_KEY,
            IcebergDataCompactionContent.REWRITE_STRATEGY_KEY,
            IcebergDataCompactionContent.SORT_ORDER_KEY,
            IcebergDataCompactionContent.REWRITE_OPTIONS_KEY,
            IcebergDataCompactionContent.STRATEGY_PROCEDURE_KEY,
            IcebergDataCompactionContent.SORT_ORDER_PROCEDURE_KEY,
            IcebergDataCompactionContent.OPTIONS_PROCEDURE_KEY,
            IcebergDataCompactionContent.WHERE_CLAUSE_PROCEDURE_KEY)
        .add(
            IcebergRewriteManifestsContent.MANIFEST_COUNT_THRESHOLD,
            IcebergRewriteManifestsContent.SPEC_ID,
            IcebergRewriteManifestsContent.USE_CACHING,
            IcebergRewriteManifestsContent.MANIFEST_COUNT_THRESHOLD_KEY,
            IcebergRewriteManifestsContent.SPEC_ID_KEY,
            IcebergRewriteManifestsContent.USE_CACHING_KEY)
        .add(SPARK_CONF_OPTION_KEY)
        .add("action_ids")
        .build();
  }
}
