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
package org.apache.gravitino.dto.policy;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.policy.ColumnMaskContent;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.IcebergOrphanFileRemovalContent;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.policy.IcebergSnapshotExpirationContent;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.policy.PolicyExecutionSpec;
import org.apache.gravitino.policy.RowFilterContent;

/** Represents a Policy Content Data Transfer Object (DTO). */
public interface PolicyContentDTO extends PolicyContent {

  /**
   * Optional maintenance execution peers on Iceberg TMS policy content DTOs.
   *
   * <p>Implementations store flat peer fields (same JSON keys as the wire contract). {@link
   * #executionSpec()} assembles them into a {@link PolicyExecutionSpec} at the DTO/domain boundary.
   *
   * <p>{@link #jobOptions()} / {@link #updaterOptions()} return unmodifiable defensive copies so
   * callers cannot mutate DTO state after validation or change Lombok equality through the returned
   * map.
   */
  interface ExecutionPeersDTO {

    /**
     * @return {@code true}/{@code false} when explicitly set, or {@code null} when unset
     */
    @Nullable
    Boolean timeTrigger();

    /**
     * @return optional Quartz cron expression, or {@code null} when unset
     */
    @Nullable
    String cronTab();

    /**
     * @return optional IANA time zone, or {@code null} when unset
     */
    @Nullable
    String timeZone();

    /**
     * @return {@code true}/{@code false} when explicitly set, or {@code null} when unset
     */
    @Nullable
    Boolean commitTrigger();

    /**
     * @return cooldown milliseconds, or {@code null} when unset
     */
    @Nullable
    Long minIntervalMs();

    /**
     * @return unmodifiable defensive copy of job options; never {@code null}
     */
    Map<String, String> jobOptions();

    /**
     * @return unmodifiable defensive copy of updater options; never {@code null}
     */
    Map<String, String> updaterOptions();

    /**
     * @return immutable execution peers assembled from flat fields; never {@code null}
     */
    @JsonIgnore
    default PolicyExecutionSpec executionSpec() {
      return PolicyExecutionSpec.of(
          timeTrigger(),
          cronTab(),
          timeZone(),
          commitTrigger(),
          minIntervalMs(),
          jobOptions(),
          updaterOptions());
    }

    /**
     * Defensive copy for option-map accessors.
     *
     * @param options raw field value
     * @return unmodifiable copy; empty when {@code null} or empty
     */
    static Map<String, String> unmodifiableOptions(@Nullable Map<String, String> options) {
      if (options == null || options.isEmpty()) {
        return Collections.emptyMap();
      }
      return Collections.unmodifiableMap(new LinkedHashMap<>(options));
    }
  }

  /**
   * Reads a long without silently coercing fractional values or strings.
   *
   * <p>Shared by Iceberg maintenance policy numeric fields so compaction, orphan removal, snapshot
   * expiration, rewrite-manifests thresholds, and peer {@code minIntervalMs} reject the same wrong
   * JSON tokens.
   */
  class StrictLongDeserializer extends JsonDeserializer<Long> {
    @Override
    public Long deserialize(JsonParser parser, DeserializationContext context) throws IOException {
      if (!parser.hasToken(JsonToken.VALUE_NUMBER_INT)) {
        return context.reportInputMismatch(Long.class, "Value must be a 64-bit integer");
      }
      return parser.getLongValue();
    }
  }

  /**
   * Reads a boolean without silently coercing numbers or strings.
   *
   * <p>Shared by Iceberg maintenance policy boolean fields ({@code dryRun}, {@code prefixListing},
   * {@code streamResults}, {@code use_caching}, {@code timeTrigger}, {@code commitTrigger}).
   */
  class StrictBooleanDeserializer extends JsonDeserializer<Boolean> {
    @Override
    public Boolean deserialize(JsonParser parser, DeserializationContext context)
        throws IOException {
      if (!parser.hasToken(JsonToken.VALUE_TRUE) && !parser.hasToken(JsonToken.VALUE_FALSE)) {
        return context.reportInputMismatch(Boolean.class, "Value must be a boolean");
      }
      return parser.getBooleanValue();
    }
  }

  /**
   * Reads an int without silently coercing fractional values or strings.
   *
   * <p>Shared by Iceberg maintenance policy 32-bit integer fields (for example rewrite-manifests
   * {@code spec_id}).
   */
  class StrictIntegerDeserializer extends JsonDeserializer<Integer> {
    @Override
    public Integer deserialize(JsonParser parser, DeserializationContext context)
        throws IOException {
      if (!parser.hasToken(JsonToken.VALUE_NUMBER_INT)) {
        return context.reportInputMismatch(Integer.class, "Value must be a 32-bit integer");
      }
      return parser.getIntValue();
    }
  }

  /**
   * Reads a string without silently coercing numbers or booleans.
   *
   * <p>Shared by Iceberg maintenance policy string fields ({@code rewriteStrategy}, {@code
   * sortOrder}, orphan {@code location}, peer {@code cronTab}, peer {@code timeZone}).
   */
  class StrictStringDeserializer extends JsonUtils.StrictStringDeserializer {}

  /**
   * Reads a string-to-string map without silently coercing numeric or boolean entry values.
   *
   * <p>Shared by Iceberg maintenance {@code rewriteOptions}, {@code jobOptions}, and {@code
   * updaterOptions}.
   */
  class StrictStringMapDeserializer extends JsonDeserializer<Map<String, String>> {
    @Override
    public Map<String, String> deserialize(JsonParser parser, DeserializationContext context)
        throws IOException {
      if (!parser.hasToken(JsonToken.START_OBJECT)) {
        return context.reportInputMismatch(Map.class, "Value must be a JSON object");
      }
      Map<String, String> result = new LinkedHashMap<>();
      while (parser.nextToken() != JsonToken.END_OBJECT) {
        String key = parser.currentName();
        JsonToken valueToken = parser.nextToken();
        if (valueToken == JsonToken.VALUE_NULL) {
          result.put(key, null);
        } else if (valueToken != JsonToken.VALUE_STRING) {
          return context.reportInputMismatch(Map.class, "Map entry '%s' must be a string", key);
        } else {
          result.put(key, parser.getText());
        }
      }
      return result;
    }
  }

  /** Represents a custom policy content DTO. */
  @EqualsAndHashCode
  @ToString
  @Builder(setterPrefix = "with")
  @AllArgsConstructor(access = lombok.AccessLevel.PRIVATE)
  class CustomContentDTO implements PolicyContentDTO {

    @JsonProperty("customRules")
    private Map<String, Object> customRules;

    @JsonProperty("properties")
    private Map<String, String> properties;

    @JsonProperty("supportedObjectTypes")
    private Set<MetadataObject.Type> supportedObjectTypes;

    // Default constructor for Jackson deserialization only.
    private CustomContentDTO() {}

    /**
     * Returns the custom rules defined in this policy content.
     *
     * @return a map of custom rules where the key is the rule name and the value is the rule value.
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
  }

  /** Represents a typed iceberg compaction policy content DTO. */
  @EqualsAndHashCode
  @ToString(exclude = {"rewriteOptions", "jobOptions", "updaterOptions"})
  @Builder(setterPrefix = "with")
  @AllArgsConstructor(access = lombok.AccessLevel.PRIVATE)
  class IcebergCompactionContentDTO implements PolicyContentDTO, ExecutionPeersDTO {

    @JsonProperty("minDataFileMse")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    private Long minDataFileMse;

    @JsonProperty("minDeleteFileNumber")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    private Long minDeleteFileNumber;

    @JsonProperty("dataFileMseWeight")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    private Long dataFileMseWeight;

    @JsonProperty("deleteFileNumberWeight")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    private Long deleteFileNumberWeight;

    @JsonProperty("maxPartitionNum")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    private Long maxPartitionNum;

    @JsonProperty("rewriteStrategy")
    @JsonDeserialize(using = StrictStringDeserializer.class)
    private String rewriteStrategy;

    @JsonProperty("sortOrder")
    @JsonDeserialize(using = StrictStringDeserializer.class)
    private String sortOrder;

    @JsonProperty("rewriteOptions")
    @JsonDeserialize(using = StrictStringMapDeserializer.class)
    private Map<String, String> rewriteOptions;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("timeTrigger")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean timeTrigger;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("cronTab")
    @JsonDeserialize(using = StrictStringDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String cronTab;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("timeZone")
    @JsonDeserialize(using = StrictStringDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String timeZone;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("commitTrigger")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean commitTrigger;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("minIntervalMs")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Long minIntervalMs;

    @EqualsAndHashCode.Exclude
    @JsonProperty("jobOptions")
    @JsonDeserialize(using = StrictStringMapDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    private Map<String, String> jobOptions;

    @EqualsAndHashCode.Exclude
    @JsonProperty("updaterOptions")
    @JsonDeserialize(using = StrictStringMapDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    private Map<String, String> updaterOptions;

    // Default constructor for Jackson deserialization only.
    private IcebergCompactionContentDTO() {}

    /**
     * Returns the minimum threshold for custom-data-file-mse metric.
     *
     * @return minimum data file MSE threshold
     */
    public Long minDataFileMse() {
      return minDataFileMse == null
          ? IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE
          : minDataFileMse;
    }

    /**
     * Returns the minimum threshold for custom-delete-file-number metric.
     *
     * @return minimum delete file number threshold
     */
    public Long minDeleteFileNumber() {
      return minDeleteFileNumber == null
          ? IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER
          : minDeleteFileNumber;
    }

    /**
     * Returns the weight for custom-data-file-mse metric in score expression.
     *
     * @return data file MSE score weight
     */
    public Long dataFileMseWeight() {
      return dataFileMseWeight == null
          ? IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT
          : dataFileMseWeight;
    }

    /**
     * Returns the weight for custom-delete-file-number metric in score expression.
     *
     * @return delete file number score weight
     */
    public Long deleteFileNumberWeight() {
      return deleteFileNumberWeight == null
          ? IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT
          : deleteFileNumberWeight;
    }

    /**
     * Returns max partition number selected for compaction.
     *
     * @return max partition number
     */
    public Long maxPartitionNum() {
      return maxPartitionNum == null
          ? IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM
          : maxPartitionNum;
    }

    /**
     * Returns the Iceberg rewrite_data_files top-level strategy.
     *
     * @return rewrite strategy
     */
    public String rewriteStrategy() {
      return rewriteStrategy == null
          ? IcebergDataCompactionContent.DEFAULT_REWRITE_STRATEGY
          : rewriteStrategy;
    }

    /**
     * Returns the Iceberg rewrite_data_files top-level sort_order.
     *
     * @return sort order expression
     */
    public String sortOrder() {
      return sortOrder == null ? IcebergDataCompactionContent.DEFAULT_SORT_ORDER : sortOrder;
    }

    /**
     * Returns rewrite options expanded to job.options.* during rule generation.
     *
     * @return rewrite options map
     */
    public Map<String, String> rewriteOptions() {
      return IcebergDataCompactionContent.normalizeRewriteOptions(rewriteOptions);
    }

    @Override
    @Nullable
    public Boolean timeTrigger() {
      return timeTrigger;
    }

    @Override
    @Nullable
    public String cronTab() {
      return cronTab;
    }

    @Override
    @Nullable
    public String timeZone() {
      return timeZone;
    }

    @Override
    @Nullable
    public Boolean commitTrigger() {
      return commitTrigger;
    }

    @Override
    @Nullable
    public Long minIntervalMs() {
      return minIntervalMs;
    }

    @Override
    public Map<String, String> jobOptions() {
      return ExecutionPeersDTO.unmodifiableOptions(jobOptions);
    }

    @Override
    public Map<String, String> updaterOptions() {
      return ExecutionPeersDTO.unmodifiableOptions(updaterOptions);
    }

    @EqualsAndHashCode.Include
    private PolicyExecutionSpec executionSpecForEquals() {
      return PolicyExecutionSpec.of(
          timeTrigger, cronTab, timeZone, commitTrigger, minIntervalMs, jobOptions, updaterOptions);
    }

    @Override
    public Set<MetadataObject.Type> supportedObjectTypes() {
      return toDomainContent().supportedObjectTypes();
    }

    @Override
    public Map<String, String> properties() {
      return toDomainContent().properties();
    }

    @Override
    public Map<String, Object> rules() {
      return toDomainContent().rules();
    }

    @Override
    public void validate() throws IllegalArgumentException {
      PolicyContentDTO.super.validate();
      toDomainContent().validate();
    }

    /**
     * @return domain policy content including execution peers
     */
    public PolicyContent toDomainContent() {
      PolicyExecutionSpec spec = executionSpec();
      return PolicyContents.icebergDataCompaction(
          minDataFileMse(),
          minDeleteFileNumber(),
          dataFileMseWeight(),
          deleteFileNumberWeight(),
          maxPartitionNum(),
          rewriteStrategy(),
          sortOrder(),
          rewriteOptions(),
          spec.timeTrigger(),
          spec.cronTab(),
          spec.timeZone(),
          spec.commitTrigger(),
          spec.minIntervalMs(),
          spec.jobOptions(),
          spec.updaterOptions());
    }

    /** Lombok builder customization: unpack PolicyExecutionSpec into flat peer fields. */
    public static class IcebergCompactionContentDTOBuilder {
      /**
       * @param executionSpec peers to copy; {@code null} or empty leaves peer fields unset
       * @return this builder
       */
      public IcebergCompactionContentDTOBuilder withExecutionSpec(
          @Nullable PolicyExecutionSpec executionSpec) {
        if (executionSpec == null || !executionSpec.hasAny()) {
          return this;
        }
        this.timeTrigger = executionSpec.timeTrigger();
        this.cronTab = executionSpec.cronTab();
        this.timeZone = executionSpec.timeZone();
        this.commitTrigger = executionSpec.commitTrigger();
        this.minIntervalMs = executionSpec.minIntervalMs();
        this.jobOptions =
            executionSpec.jobOptions().isEmpty()
                ? null
                : new LinkedHashMap<>(executionSpec.jobOptions());
        this.updaterOptions =
            executionSpec.updaterOptions().isEmpty()
                ? null
                : new LinkedHashMap<>(executionSpec.updaterOptions());
        return this;
      }
    }
  }

  /** Typed orphan cleanup policy content for REST requests and responses. */
  @EqualsAndHashCode
  @ToString(exclude = {"jobOptions", "updaterOptions"})
  @Builder(setterPrefix = "with")
  @AllArgsConstructor(access = lombok.AccessLevel.PRIVATE)
  class IcebergOrphanFileRemovalContentDTO implements PolicyContentDTO, ExecutionPeersDTO {
    @JsonProperty("olderThanDays")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    private Long olderThanDays;

    @JsonProperty("location")
    @JsonDeserialize(using = StrictStringDeserializer.class)
    private String location;

    @JsonProperty("dryRun")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    private Boolean dryRun;

    @Nullable
    @JsonProperty("prefixListing")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean prefixListing;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("timeTrigger")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean timeTrigger;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("cronTab")
    @JsonDeserialize(using = StrictStringDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String cronTab;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("timeZone")
    @JsonDeserialize(using = StrictStringDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String timeZone;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("commitTrigger")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean commitTrigger;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("minIntervalMs")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Long minIntervalMs;

    @EqualsAndHashCode.Exclude
    @JsonProperty("jobOptions")
    @JsonDeserialize(using = StrictStringMapDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    private Map<String, String> jobOptions;

    @EqualsAndHashCode.Exclude
    @JsonProperty("updaterOptions")
    @JsonDeserialize(using = StrictStringMapDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    private Map<String, String> updaterOptions;

    private IcebergOrphanFileRemovalContentDTO() {}

    /**
     * @return minimum age in days, defaulting to three
     */
    public long olderThanDays() {
      return olderThanDays == null
          ? IcebergOrphanFileRemovalContent.DEFAULT_OLDER_THAN_DAYS
          : olderThanDays;
    }

    /**
     * @return optional scan location
     */
    @Nullable
    public String location() {
      return location;
    }

    /**
     * @return whether to list candidates without deleting them
     */
    public boolean dryRun() {
      return dryRun == null ? IcebergOrphanFileRemovalContent.DEFAULT_DRY_RUN : dryRun;
    }

    /**
     * @return optional Iceberg {@code prefix_listing} override, or {@code null} for auto
     */
    @Nullable
    public Boolean prefixListing() {
      return prefixListing;
    }

    @Override
    @Nullable
    public Boolean timeTrigger() {
      return timeTrigger;
    }

    @Override
    @Nullable
    public String cronTab() {
      return cronTab;
    }

    @Override
    @Nullable
    public String timeZone() {
      return timeZone;
    }

    @Override
    @Nullable
    public Boolean commitTrigger() {
      return commitTrigger;
    }

    @Override
    @Nullable
    public Long minIntervalMs() {
      return minIntervalMs;
    }

    @Override
    public Map<String, String> jobOptions() {
      return ExecutionPeersDTO.unmodifiableOptions(jobOptions);
    }

    @Override
    public Map<String, String> updaterOptions() {
      return ExecutionPeersDTO.unmodifiableOptions(updaterOptions);
    }

    @EqualsAndHashCode.Include
    private PolicyExecutionSpec executionSpecForEquals() {
      return PolicyExecutionSpec.of(
          timeTrigger, cronTab, timeZone, commitTrigger, minIntervalMs, jobOptions, updaterOptions);
    }

    @Override
    public Set<MetadataObject.Type> supportedObjectTypes() {
      return toDomainContent().supportedObjectTypes();
    }

    @Override
    public Map<String, String> properties() {
      return toDomainContent().properties();
    }

    @Override
    public Map<String, Object> rules() {
      return toDomainContent().rules();
    }

    @Override
    public void validate() {
      Preconditions.checkArgument(
          !Boolean.TRUE.equals(commitTrigger()),
          "commitTrigger is not allowed for orphan file removal");
      PolicyContentDTO.super.validate();
      toDomainContent().validate();
    }

    /**
     * @return domain policy content including execution peers
     */
    public PolicyContent toDomainContent() {
      PolicyExecutionSpec spec = executionSpec();
      return PolicyContents.icebergOrphanFileRemoval(
          olderThanDays(),
          location(),
          dryRun(),
          prefixListing(),
          spec.timeTrigger(),
          spec.cronTab(),
          spec.timeZone(),
          spec.commitTrigger(),
          spec.minIntervalMs(),
          spec.jobOptions(),
          spec.updaterOptions());
    }

    /** Lombok builder customization: unpack PolicyExecutionSpec into flat peer fields. */
    public static class IcebergOrphanFileRemovalContentDTOBuilder {
      /**
       * @param executionSpec peers to copy; {@code null} or empty leaves peer fields unset
       * @return this builder
       */
      public IcebergOrphanFileRemovalContentDTOBuilder withExecutionSpec(
          @Nullable PolicyExecutionSpec executionSpec) {
        if (executionSpec == null || !executionSpec.hasAny()) {
          return this;
        }
        this.timeTrigger = executionSpec.timeTrigger();
        this.cronTab = executionSpec.cronTab();
        this.timeZone = executionSpec.timeZone();
        this.commitTrigger = executionSpec.commitTrigger();
        this.minIntervalMs = executionSpec.minIntervalMs();
        this.jobOptions =
            executionSpec.jobOptions().isEmpty()
                ? null
                : new LinkedHashMap<>(executionSpec.jobOptions());
        this.updaterOptions =
            executionSpec.updaterOptions().isEmpty()
                ? null
                : new LinkedHashMap<>(executionSpec.updaterOptions());
        return this;
      }
    }
  }

  /** Typed manifest rewrite policy content. */
  @EqualsAndHashCode
  @ToString(exclude = {"jobOptions", "updaterOptions"})
  @Builder(setterPrefix = "with")
  @AllArgsConstructor(access = AccessLevel.PRIVATE)
  class IcebergRewriteManifestsContentDTO implements PolicyContentDTO, ExecutionPeersDTO {
    @JsonProperty("manifest_count_threshold")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    private Long manifestCountThreshold;

    @JsonProperty("spec_id")
    @JsonDeserialize(using = StrictIntegerDeserializer.class)
    private Integer specId;

    @JsonProperty("use_caching")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    private Boolean useCaching;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("timeTrigger")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean timeTrigger;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("cronTab")
    @JsonDeserialize(using = StrictStringDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String cronTab;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("timeZone")
    @JsonDeserialize(using = StrictStringDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String timeZone;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("commitTrigger")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean commitTrigger;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("minIntervalMs")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Long minIntervalMs;

    @EqualsAndHashCode.Exclude
    @JsonProperty("jobOptions")
    @JsonDeserialize(using = StrictStringMapDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    private Map<String, String> jobOptions;

    @EqualsAndHashCode.Exclude
    @JsonProperty("updaterOptions")
    @JsonDeserialize(using = StrictStringMapDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    private Map<String, String> updaterOptions;

    private IcebergRewriteManifestsContentDTO() {}

    /**
     * Returns manifest rewrite content with default thresholds.
     *
     * @return default rewrite-manifests content DTO
     */
    public static IcebergRewriteManifestsContentDTO instance() {
      return new IcebergRewriteManifestsContentDTO();
    }

    /**
     * Returns manifest_count_threshold.
     *
     * @return manifest_count_threshold
     */
    public Long manifestCountThreshold() {
      return manifestCountThreshold == null
          ? IcebergRewriteManifestsContent.DEFAULT_MANIFEST_COUNT_THRESHOLD
          : manifestCountThreshold;
    }

    /**
     * Returns spec_id.
     *
     * @return spec_id or null when omitted
     */
    @Nullable
    public Integer specId() {
      return specId;
    }

    /**
     * Returns use_caching.
     *
     * @return use_caching or null when omitted
     */
    @Nullable
    public Boolean useCaching() {
      return useCaching;
    }

    @Override
    @Nullable
    public Boolean timeTrigger() {
      return timeTrigger;
    }

    @Override
    @Nullable
    public String cronTab() {
      return cronTab;
    }

    @Override
    @Nullable
    public String timeZone() {
      return timeZone;
    }

    @Override
    @Nullable
    public Boolean commitTrigger() {
      return commitTrigger;
    }

    @Override
    @Nullable
    public Long minIntervalMs() {
      return minIntervalMs;
    }

    @Override
    public Map<String, String> jobOptions() {
      return ExecutionPeersDTO.unmodifiableOptions(jobOptions);
    }

    @Override
    public Map<String, String> updaterOptions() {
      return ExecutionPeersDTO.unmodifiableOptions(updaterOptions);
    }

    @EqualsAndHashCode.Include
    private PolicyExecutionSpec executionSpecForEquals() {
      return PolicyExecutionSpec.of(
          timeTrigger, cronTab, timeZone, commitTrigger, minIntervalMs, jobOptions, updaterOptions);
    }

    @Override
    public Set<MetadataObject.Type> supportedObjectTypes() {
      return toDomainContent().supportedObjectTypes();
    }

    @Override
    public Map<String, String> properties() {
      return toDomainContent().properties();
    }

    @Override
    public Map<String, Object> rules() {
      return toDomainContent().rules();
    }

    @Override
    public void validate() {
      PolicyContentDTO.super.validate();
      toDomainContent().validate();
    }

    /**
     * @return domain policy content including thresholds and execution peers
     */
    public PolicyContent toDomainContent() {
      PolicyExecutionSpec spec = executionSpec();
      return PolicyContents.icebergRewriteManifests(
          manifestCountThreshold(),
          specId(),
          useCaching(),
          spec.timeTrigger(),
          spec.cronTab(),
          spec.timeZone(),
          spec.commitTrigger(),
          spec.minIntervalMs(),
          spec.jobOptions(),
          spec.updaterOptions());
    }

    /** Lombok builder customization: unpack PolicyExecutionSpec into flat peer fields. */
    public static class IcebergRewriteManifestsContentDTOBuilder {
      /**
       * @param executionSpec peers to copy; {@code null} or empty leaves peer fields unset
       * @return this builder
       */
      public IcebergRewriteManifestsContentDTOBuilder withExecutionSpec(
          @Nullable PolicyExecutionSpec executionSpec) {
        if (executionSpec == null || !executionSpec.hasAny()) {
          return this;
        }
        this.timeTrigger = executionSpec.timeTrigger();
        this.cronTab = executionSpec.cronTab();
        this.timeZone = executionSpec.timeZone();
        this.commitTrigger = executionSpec.commitTrigger();
        this.minIntervalMs = executionSpec.minIntervalMs();
        this.jobOptions =
            executionSpec.jobOptions().isEmpty()
                ? null
                : new LinkedHashMap<>(executionSpec.jobOptions());
        this.updaterOptions =
            executionSpec.updaterOptions().isEmpty()
                ? null
                : new LinkedHashMap<>(executionSpec.updaterOptions());
        return this;
      }
    }
  }

  /**
   * Typed snapshot-expiration policy content for REST requests and responses.
   *
   * <p>{@code updateContent} replaces the whole content object: omitted fields fall back to
   * defaults rather than merging with the previous content.
   */
  @EqualsAndHashCode
  @ToString(exclude = {"jobOptions", "updaterOptions"})
  @Builder(setterPrefix = "with")
  @AllArgsConstructor(access = AccessLevel.PRIVATE)
  class IcebergSnapshotExpirationContentDTO implements PolicyContentDTO, ExecutionPeersDTO {
    @JsonProperty("olderThanDays")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    private Long olderThanDays;

    @JsonProperty("retainLast")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    private Long retainLast;

    @JsonProperty("streamResults")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    private Boolean streamResults;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("timeTrigger")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean timeTrigger;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("cronTab")
    @JsonDeserialize(using = StrictStringDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String cronTab;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("timeZone")
    @JsonDeserialize(using = StrictStringDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String timeZone;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("commitTrigger")
    @JsonDeserialize(using = StrictBooleanDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean commitTrigger;

    @EqualsAndHashCode.Exclude
    @Nullable
    @JsonProperty("minIntervalMs")
    @JsonDeserialize(using = StrictLongDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Long minIntervalMs;

    @EqualsAndHashCode.Exclude
    @JsonProperty("jobOptions")
    @JsonDeserialize(using = StrictStringMapDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    private Map<String, String> jobOptions;

    @EqualsAndHashCode.Exclude
    @JsonProperty("updaterOptions")
    @JsonDeserialize(using = StrictStringMapDeserializer.class)
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    private Map<String, String> updaterOptions;

    private IcebergSnapshotExpirationContentDTO() {}

    /**
     * @return minimum snapshot age in days, defaulting to five
     */
    public long olderThanDays() {
      return olderThanDays == null
          ? IcebergSnapshotExpirationContent.DEFAULT_OLDER_THAN_DAYS
          : olderThanDays;
    }

    /**
     * @return minimum recent snapshots to keep, defaulting to one
     */
    public long retainLast() {
      return retainLast == null ? IcebergSnapshotExpirationContent.DEFAULT_RETAIN_LAST : retainLast;
    }

    /**
     * @return whether to stream intermediate delete results
     */
    public boolean streamResults() {
      return streamResults == null
          ? IcebergSnapshotExpirationContent.DEFAULT_STREAM_RESULTS
          : streamResults;
    }

    @Override
    @Nullable
    public Boolean timeTrigger() {
      return timeTrigger;
    }

    @Override
    @Nullable
    public String cronTab() {
      return cronTab;
    }

    @Override
    @Nullable
    public String timeZone() {
      return timeZone;
    }

    @Override
    @Nullable
    public Boolean commitTrigger() {
      return commitTrigger;
    }

    @Override
    @Nullable
    public Long minIntervalMs() {
      return minIntervalMs;
    }

    @Override
    public Map<String, String> jobOptions() {
      return ExecutionPeersDTO.unmodifiableOptions(jobOptions);
    }

    @Override
    public Map<String, String> updaterOptions() {
      return ExecutionPeersDTO.unmodifiableOptions(updaterOptions);
    }

    @EqualsAndHashCode.Include
    private PolicyExecutionSpec executionSpecForEquals() {
      return PolicyExecutionSpec.of(
          timeTrigger, cronTab, timeZone, commitTrigger, minIntervalMs, jobOptions, updaterOptions);
    }

    @Override
    public Set<MetadataObject.Type> supportedObjectTypes() {
      return toDomainContent().supportedObjectTypes();
    }

    @Override
    public Map<String, String> properties() {
      return toDomainContent().properties();
    }

    @Override
    public Map<String, Object> rules() {
      return toDomainContent().rules();
    }

    @Override
    public void validate() {
      PolicyContentDTO.super.validate();
      toDomainContent().validate();
    }

    /**
     * @return domain policy content including execution peers
     */
    public PolicyContent toDomainContent() {
      PolicyExecutionSpec spec = executionSpec();
      return PolicyContents.icebergSnapshotExpiration(
          olderThanDays(),
          retainLast(),
          streamResults(),
          spec.timeTrigger(),
          spec.cronTab(),
          spec.timeZone(),
          spec.commitTrigger(),
          spec.minIntervalMs(),
          spec.jobOptions(),
          spec.updaterOptions());
    }

    /** Lombok builder customization: unpack PolicyExecutionSpec into flat peer fields. */
    public static class IcebergSnapshotExpirationContentDTOBuilder {
      /**
       * @param executionSpec peers to copy; {@code null} or empty leaves peer fields unset
       * @return this builder
       */
      public IcebergSnapshotExpirationContentDTOBuilder withExecutionSpec(
          @Nullable PolicyExecutionSpec executionSpec) {
        if (executionSpec == null || !executionSpec.hasAny()) {
          return this;
        }
        this.timeTrigger = executionSpec.timeTrigger();
        this.cronTab = executionSpec.cronTab();
        this.timeZone = executionSpec.timeZone();
        this.commitTrigger = executionSpec.commitTrigger();
        this.minIntervalMs = executionSpec.minIntervalMs();
        this.jobOptions =
            executionSpec.jobOptions().isEmpty()
                ? null
                : new LinkedHashMap<>(executionSpec.jobOptions());
        this.updaterOptions =
            executionSpec.updaterOptions().isEmpty()
                ? null
                : new LinkedHashMap<>(executionSpec.updaterOptions());
        return this;
      }
    }
  }

  /** Represents typed row-filter policy content. */
  @EqualsAndHashCode
  @ToString
  @Builder(setterPrefix = "with")
  @AllArgsConstructor(access = lombok.AccessLevel.PRIVATE)
  class RowFilterContentDTO implements PolicyContentDTO {

    @JsonProperty("expression")
    @Nullable
    private String expression;

    // Default constructor for Jackson deserialization only.
    private RowFilterContentDTO() {}

    /**
     * Returns the authored row-filter expression.
     *
     * @return row-filter expression
     */
    @Nullable
    public String expression() {
      return expression;
    }

    @Override
    public Set<MetadataObject.Type> supportedObjectTypes() {
      return toDomainContent().supportedObjectTypes();
    }

    @Override
    public Map<String, String> properties() {
      return toDomainContent().properties();
    }

    @Override
    public Map<String, Object> rules() {
      return toDomainContent().rules();
    }

    @Override
    public void validate() throws IllegalArgumentException {
      PolicyContentDTO.super.validate();
      toDomainContent().validate();
    }

    private RowFilterContent toDomainContent() {
      return PolicyContents.rowFilter(expression);
    }
  }

  /** Represents typed column-mask policy content. */
  @EqualsAndHashCode
  @ToString
  @Builder(setterPrefix = "with")
  @AllArgsConstructor(access = lombok.AccessLevel.PRIVATE)
  class ColumnMaskContentDTO implements PolicyContentDTO {

    @JsonProperty("expression")
    @Nullable
    private String expression;

    // Default constructor for Jackson deserialization only.
    private ColumnMaskContentDTO() {}

    /**
     * Returns the authored column-mask expression.
     *
     * @return column-mask expression
     */
    @Nullable
    public String expression() {
      return expression;
    }

    @Override
    public Set<MetadataObject.Type> supportedObjectTypes() {
      return toDomainContent().supportedObjectTypes();
    }

    @Override
    public Map<String, String> properties() {
      return toDomainContent().properties();
    }

    @Override
    public Map<String, Object> rules() {
      return toDomainContent().rules();
    }

    @Override
    public void validate() throws IllegalArgumentException {
      PolicyContentDTO.super.validate();
      toDomainContent().validate();
    }

    private ColumnMaskContent toDomainContent() {
      return PolicyContents.columnMask(expression);
    }
  }

  /** Represents typed access-control policy content. */
  @EqualsAndHashCode
  @ToString
  @Builder(setterPrefix = "with")
  @AllArgsConstructor(access = lombok.AccessLevel.PRIVATE)
  class AccessControlContentDTO implements PolicyContentDTO {

    @JsonProperty("privileges")
    private List<Privilege.Name> privileges;

    @JsonProperty("applicableRoles")
    private List<String> applicableRoles;

    // Default constructor for Jackson deserialization only.
    private AccessControlContentDTO() {}

    /**
     * Returns the privileges the rule confers on the tagged object.
     *
     * @return the conferred privileges
     */
    public List<Privilege.Name> privileges() {
      return privileges == null
          ? Collections.emptyList()
          : Collections.unmodifiableList(new ArrayList<>(privileges));
    }

    /**
     * Returns the roles that satisfy the rule's condition.
     *
     * @return the applicable role names
     */
    public List<String> applicableRoles() {
      return applicableRoles == null
          ? Collections.emptyList()
          : Collections.unmodifiableList(new ArrayList<>(applicableRoles));
    }

    @Override
    public Set<MetadataObject.Type> supportedObjectTypes() {
      return toDomainContent().supportedObjectTypes();
    }

    @Override
    public Map<String, String> properties() {
      return toDomainContent().properties();
    }

    @Override
    public Map<String, Object> rules() {
      return toDomainContent().rules();
    }

    @Override
    public void validate() throws IllegalArgumentException {
      PolicyContentDTO.super.validate();
      toDomainContent().validate();
    }

    private PolicyContent toDomainContent() {
      return PolicyContents.accessControl(privileges(), applicableRoles());
    }
  }
}
