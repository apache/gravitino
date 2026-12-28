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
   * REST content fields, derived rule names, and Iceberg procedure parameters that cannot be placed
   * in {@code jobOptions} or {@code updaterOptions}.
   */
  private static final Set<String> RESERVED_OPTION_KEYS = reservedOptionKeys();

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
   * <p>Typed policy fields and Iceberg procedure parameters belong on policy content, not in these
   * option bags. Spark catalog keys such as {@code spark.sql.catalog.<catalog>.type} are Spark
   * settings and are accepted.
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
    ImmutableSet.Builder<String> keys = ImmutableSet.builder();
    for (PolicyExecutionSpec.PeerKey key : PolicyExecutionSpec.PeerKey.values()) {
      keys.add(key.key());
    }
    for (IcebergSnapshotExpirationContent.OptionKey key :
        IcebergSnapshotExpirationContent.OptionKey.values()) {
      keys.add(key.key());
    }
    for (IcebergOrphanFileRemovalContent.OptionKey key :
        IcebergOrphanFileRemovalContent.OptionKey.values()) {
      keys.add(key.key());
    }
    for (IcebergDataCompactionContent.OptionKey key :
        IcebergDataCompactionContent.OptionKey.values()) {
      keys.add(key.key());
    }
    for (IcebergRewriteManifestsContent.OptionKey key :
        IcebergRewriteManifestsContent.OptionKey.values()) {
      keys.add(key.key());
    }
    return keys.build();
  }
}
