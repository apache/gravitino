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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.MetadataObject;

/** Built-in policy content for Iceberg compaction strategy. */
public class IcebergDataCompactionContent extends AbstractExecutablePolicyContent {
  /** Property key for strategy type. */
  public static final String STRATEGY_TYPE_KEY = "strategy.type";

  /** Strategy type value for iceberg data compaction. */
  public static final String STRATEGY_TYPE_VALUE = "iceberg-data-compaction";

  /** Property key for job template name. */
  public static final String JOB_TEMPLATE_NAME_KEY = "job.template-name";

  /** Built-in job template name for Iceberg rewrite data files. */
  public static final String JOB_TEMPLATE_NAME_VALUE = "builtin-iceberg-rewrite-data-files";

  /** Prefix for rewrite options propagated to job options. */
  public static final String JOB_OPTIONS_PREFIX = "job.options.";

  /**
   * Rule key for Iceberg {@code rewrite_data_files} top-level {@code strategy} argument.
   *
   * <p>This is separate from {@link #JOB_OPTIONS_PREFIX} because Iceberg treats {@code strategy} as
   * a procedure parameter, not an entry in the {@code options} map.
   */
  public static final String REWRITE_STRATEGY_KEY = "rewriteStrategy";

  /**
   * Rule key for Iceberg {@code rewrite_data_files} top-level {@code sort_order} argument.
   *
   * <p>This is separate from {@link #JOB_OPTIONS_PREFIX} because Iceberg treats {@code sort_order}
   * as a procedure parameter, not an entry in the {@code options} map.
   */
  public static final String SORT_ORDER_KEY = "sortOrder";

  /** Rule key for trigger expression. */
  public static final String TRIGGER_EXPR_KEY = "trigger-expr";

  /** Rule key for score expression. */
  public static final String SCORE_EXPR_KEY = "score-expr";

  /** Rule key for minimum data file MSE threshold. */
  public static final String MIN_DATA_FILE_MSE_KEY = "minDataFileMse";

  /** Content and rule key for the compaction target file size in bytes. */
  public static final String TARGET_FILE_SIZE_BYTES_KEY = "targetFileSizeBytes";

  /** Content key for the fraction of {@link #TARGET_FILE_SIZE_BYTES_KEY} used as MSE tolerance. */
  public static final String TOLERANCE_KEY = "tolerance";

  /** Rule key for minimum delete file count threshold. */
  public static final String MIN_DELETE_FILE_NUMBER_KEY = "minDeleteFileNumber";

  /**
   * Rule key for the minimum input file count required by the MSE trigger branch.
   *
   * <p>Defaults to {@link #DEFAULT_MIN_INPUT_FILES} and follows {@value #MIN_INPUT_FILES_OPTION}
   * when that rewrite option is set.
   */
  public static final String MIN_INPUT_FILES_KEY = "minInputFiles";

  /** Rule key for data file MSE score weight. */
  public static final String DATA_FILE_MSE_WEIGHT_KEY = "dataFileMseWeight";

  /** Rule key for delete file number score weight. */
  public static final String DELETE_FILE_NUMBER_WEIGHT_KEY = "deleteFileNumberWeight";

  /** Rule key for max partition number selected for compaction. */
  public static final String MAX_PARTITION_NUM_KEY = "max-partition-num";

  /** REST content field for max partition number selected for compaction. */
  public static final String MAX_PARTITION_NUM_CONTENT_KEY = "maxPartitionNum";

  /** REST content field for rewrite options forwarded as job.options.*. */
  public static final String REWRITE_OPTIONS_KEY = "rewriteOptions";

  /** Iceberg {@code rewrite_data_files} procedure parameter for rewrite strategy. */
  public static final String STRATEGY_PROCEDURE_KEY = "strategy";

  /** Iceberg {@code rewrite_data_files} procedure parameter for sort order. */
  public static final String SORT_ORDER_PROCEDURE_KEY = "sort_order";

  /** Iceberg {@code rewrite_data_files} procedure parameter for rewrite options. */
  public static final String OPTIONS_PROCEDURE_KEY = "options";

  /** Iceberg {@code rewrite_data_files} procedure parameter for the filter predicate. */
  public static final String WHERE_CLAUSE_PROCEDURE_KEY = "where_clause";

  /** Metric name for data file MSE. */
  public static final String DATA_FILE_MSE_METRIC = "custom-data-file-mse";

  /** Metric name for delete file number. */
  public static final String DELETE_FILE_NUMBER_METRIC = "custom-delete-file-number";

  /** Metric name for data file count. Inventory metric; not used by the default trigger. */
  public static final String DATA_FILE_NUMBER_METRIC = "custom-data-file-number";

  /**
   * Metric name for total data file size in bytes. Inventory metric; not used by the default
   * trigger.
   */
  public static final String DATA_TOTAL_SIZE_METRIC = "custom-data-total-size";

  /**
   * Metric name for data files smaller than 32 MiB. Inventory metric; not used by the default
   * trigger.
   */
  public static final String DATA_SMALL_NUMBER_METRIC = "custom-data-small-number";

  /**
   * Metric name for average data file size in bytes. Inventory metric; not used by the default
   * trigger.
   */
  public static final String DATA_AVG_SIZE_METRIC = "custom-data-avg-size";

  /**
   * Metric name for data files Iceberg {@code rewrite_data_files} would select by size. Used by the
   * default compaction {@code trigger-expr}.
   */
  public static final String REWRITE_FILE_NUMBER_METRIC = "custom-rewrite-file-number";

  /**
   * Metric name for the total size of rewrite-eligible data files. Used by the default compaction
   * {@code trigger-expr}.
   */
  public static final String REWRITE_TOTAL_SIZE_METRIC = "custom-rewrite-total-size";

  /** TMS S0/S1 metric: average data file size in bytes. */
  public static final String AVG_FILE_SIZE_METRIC = "custom-avg-file-size";

  /** TMS S0/S1 metric: total data+delete file size in bytes. */
  public static final String TOTAL_FILE_SIZE_METRIC = "custom-total-file-size";

  /** TMS S0/S1 metric: total file count. */
  public static final String FILE_NUMBER_METRIC = "custom-file-number";

  /** TMS S0/S1 metric: count of files smaller than 32 MiB. */
  public static final String SMALL_FILE_NUMBER_METRIC = "custom-small-file-number";

  /**
   * TMS S0/S1 display metric: {@value DATA_FILE_MSE_METRIC} divided by policy {@value
   * MIN_DATA_FILE_MSE_KEY} (Fragmentation multiple). Enriched by the TMS orchestrator from task
   * rules; not produced by inventory SQL alone.
   */
  public static final String DATA_MSE_RATIO_METRIC = "custom-data-mse-ratio";

  /** Default compaction target file size: 128 MiB. */
  public static final long DEFAULT_TARGET_FILE_SIZE_BYTES = 128L * 1024 * 1024;

  /**
   * Iceberg {@code rewrite_data_files} default {@code min-file-size-bytes} as a fraction of the
   * target file size.
   */
  public static final double DEFAULT_MIN_FILE_SIZE_RATIO = 0.75D;

  /**
   * Iceberg {@code rewrite_data_files} default {@code max-file-size-bytes} as a fraction of the
   * target file size.
   */
  public static final double DEFAULT_MAX_FILE_SIZE_RATIO = 1.8D;

  /** Default MSE tolerance as a fraction of {@link #DEFAULT_TARGET_FILE_SIZE_BYTES}. */
  public static final double DEFAULT_TOLERANCE = 0.15D;

  /**
   * Default minimum threshold for data file MSE metric, equals {@code (long) ((128 MiB * 0.15)^2)}.
   */
  public static final long DEFAULT_MIN_DATA_FILE_MSE = 405323966463344L;

  /** Default minimum threshold for delete file number metric. */
  public static final long DEFAULT_MIN_DELETE_FILE_NUMBER = 1L;

  /**
   * Default minimum input file count for the MSE trigger branch, matching Iceberg {@code
   * rewrite_data_files} {@value #MIN_INPUT_FILES_OPTION}.
   */
  public static final long DEFAULT_MIN_INPUT_FILES = 5L;

  /**
   * Minimum allowed {@value #MIN_INPUT_FILES_OPTION}. Iceberg still requires more than one file in
   * a rewrite group, so {@code 1} cannot produce a compaction rewrite.
   */
  public static final long MIN_ALLOWED_MIN_INPUT_FILES = 2L;

  /** Default score weight for data file MSE. */
  public static final long DEFAULT_DATA_FILE_MSE_WEIGHT = 1L;

  /** Default score weight for delete file number. */
  public static final long DEFAULT_DELETE_FILE_NUMBER_WEIGHT = 100L;

  /** Default max partition number for compaction. */
  public static final long DEFAULT_MAX_PARTITION_NUM = 50L;

  /**
   * Iceberg {@code rewrite_data_files} option that selects data files with enough matching delete
   * files to rewrite.
   */
  public static final String DELETE_FILE_THRESHOLD_OPTION = "delete-file-threshold";

  /** Iceberg {@code rewrite_data_files} option for the rewrite target file size. */
  public static final String TARGET_FILE_SIZE_OPTION = "target-file-size-bytes";

  /** Iceberg rewrite option for the minimum file size selected for rewrite. */
  public static final String MIN_FILE_SIZE_BYTES_OPTION = "min-file-size-bytes";

  /** Iceberg rewrite option for the maximum file size selected for rewrite. */
  public static final String MAX_FILE_SIZE_BYTES_OPTION = "max-file-size-bytes";

  /**
   * Iceberg {@code rewrite_data_files} option that requires a minimum number of input files before
   * a file group is rewritten. Must be at least {@link #MIN_ALLOWED_MIN_INPUT_FILES}.
   */
  public static final String MIN_INPUT_FILES_OPTION = "min-input-files";

  /** Iceberg {@code rewrite_data_files} option that forces rewriting the selected files. */
  public static final String REWRITE_ALL_OPTION = "rewrite-all";

  /**
   * Iceberg {@code rewrite_data_files} option that removes delete files made dangling by the
   * rewrite.
   */
  public static final String REMOVE_DANGLING_DELETES_OPTION = "remove-dangling-deletes";

  /**
   * Default {@value DELETE_FILE_THRESHOLD_OPTION}. Rewrite any data file that has at least one
   * matching delete file so delete-based triggers actually clear deletes.
   */
  public static final String DEFAULT_DELETE_FILE_THRESHOLD = "1";

  /**
   * Default {@value REMOVE_DANGLING_DELETES_OPTION}. Rewrite applies matching deletes, then removes
   * the position-delete files that no longer match any live data file.
   */
  public static final String DEFAULT_REMOVE_DANGLING_DELETES = "true";

  /**
   * Default rewrite options for Iceberg rewrite data files.
   *
   * <p>{@value DELETE_FILE_THRESHOLD_OPTION} defaults to {@value DEFAULT_DELETE_FILE_THRESHOLD}.
   * Leaving it unset would fall through to Iceberg's procedure default, which often leaves most
   * delete files in place when deletes are sparse per data file, so the same tables keep
   * re-triggering compaction. {@value REMOVE_DANGLING_DELETES_OPTION} defaults to {@value
   * DEFAULT_REMOVE_DANGLING_DELETES} so those rewritten deletes are removed in the same run.
   * Otherwise the dangling delete files still count toward {@value DELETE_FILE_NUMBER_METRIC} and
   * the table stays due. Policies created with target file size also fill {@value
   * TARGET_FILE_SIZE_OPTION} from that target.
   */
  public static final Map<String, String> DEFAULT_REWRITE_OPTIONS =
      ImmutableMap.of(
          DELETE_FILE_THRESHOLD_OPTION,
          DEFAULT_DELETE_FILE_THRESHOLD,
          REMOVE_DANGLING_DELETES_OPTION,
          DEFAULT_REMOVE_DANGLING_DELETES);

  /** Iceberg rewrite strategy value for binpack. */
  public static final String REWRITE_STRATEGY_BINPACK = "binpack";

  /** Iceberg rewrite strategy value for sort. */
  public static final String REWRITE_STRATEGY_SORT = "sort";

  /** Default Iceberg rewrite strategy. */
  public static final String DEFAULT_REWRITE_STRATEGY = REWRITE_STRATEGY_BINPACK;

  /** Default Iceberg sort order (empty means unset). */
  public static final String DEFAULT_SORT_ORDER = "";

  private enum RewriteOptionValueKind {
    POSITIVE_LONG,
    POSITIVE_INT,
    NON_NEGATIVE_INT,
    BOOLEAN,
    REWRITE_JOB_ORDER,
    RATIO
  }

  private static final Set<String> SUPPORTED_REWRITE_STRATEGIES =
      ImmutableSet.of(REWRITE_STRATEGY_BINPACK, REWRITE_STRATEGY_SORT);
  private static final Pattern OPTION_KEY_PATTERN = Pattern.compile("[A-Za-z0-9._-]+");
  private static final Set<String> REWRITE_JOB_ORDERS =
      ImmutableSet.of("bytes-asc", "bytes-desc", "files-asc", "files-desc", "none");

  // Names mirror Iceberg RewriteDataFiles / SizeBasedFileRewriter / SizeBasedDataRewriter.
  private static final String MAX_FILE_GROUP_SIZE_BYTES_OPTION = "max-file-group-size-bytes";
  private static final String MAX_CONCURRENT_FILE_GROUP_REWRITES_OPTION =
      "max-concurrent-file-group-rewrites";
  private static final String PARTIAL_PROGRESS_MAX_COMMITS_OPTION = "partial-progress.max-commits";
  private static final String PARTIAL_PROGRESS_MAX_FAILED_COMMITS_OPTION =
      "partial-progress.max-failed-commits";
  private static final String OUTPUT_SPEC_ID_OPTION = "output-spec-id";
  private static final String PARTIAL_PROGRESS_ENABLED_OPTION = "partial-progress.enabled";
  private static final String USE_STARTING_SEQUENCE_NUMBER_OPTION = "use-starting-sequence-number";
  private static final String REWRITE_JOB_ORDER_OPTION = "rewrite-job-order";
  private static final String DELETE_RATIO_THRESHOLD_OPTION = "delete-ratio-threshold";
  private static final Map<String, RewriteOptionValueKind> SUPPORTED_REWRITE_OPTIONS =
      ImmutableMap.<String, RewriteOptionValueKind>builder()
          .put(TARGET_FILE_SIZE_OPTION, RewriteOptionValueKind.POSITIVE_LONG)
          .put(MIN_FILE_SIZE_BYTES_OPTION, RewriteOptionValueKind.POSITIVE_LONG)
          .put(MAX_FILE_SIZE_BYTES_OPTION, RewriteOptionValueKind.POSITIVE_LONG)
          .put(MAX_FILE_GROUP_SIZE_BYTES_OPTION, RewriteOptionValueKind.POSITIVE_LONG)
          .put(MIN_INPUT_FILES_OPTION, RewriteOptionValueKind.POSITIVE_INT)
          .put(MAX_CONCURRENT_FILE_GROUP_REWRITES_OPTION, RewriteOptionValueKind.POSITIVE_INT)
          .put(PARTIAL_PROGRESS_MAX_COMMITS_OPTION, RewriteOptionValueKind.POSITIVE_INT)
          .put(PARTIAL_PROGRESS_MAX_FAILED_COMMITS_OPTION, RewriteOptionValueKind.NON_NEGATIVE_INT)
          .put(OUTPUT_SPEC_ID_OPTION, RewriteOptionValueKind.NON_NEGATIVE_INT)
          .put(DELETE_FILE_THRESHOLD_OPTION, RewriteOptionValueKind.NON_NEGATIVE_INT)
          .put(REWRITE_ALL_OPTION, RewriteOptionValueKind.BOOLEAN)
          .put(PARTIAL_PROGRESS_ENABLED_OPTION, RewriteOptionValueKind.BOOLEAN)
          .put(USE_STARTING_SEQUENCE_NUMBER_OPTION, RewriteOptionValueKind.BOOLEAN)
          .put(REMOVE_DANGLING_DELETES_OPTION, RewriteOptionValueKind.BOOLEAN)
          .put(REWRITE_JOB_ORDER_OPTION, RewriteOptionValueKind.REWRITE_JOB_ORDER)
          .put(DELETE_RATIO_THRESHOLD_OPTION, RewriteOptionValueKind.RATIO)
          .build();
  private static final Set<MetadataObject.Type> SUPPORTED_OBJECT_TYPES =
      ImmutableSet.of(
          MetadataObject.Type.CATALOG, MetadataObject.Type.SCHEMA, MetadataObject.Type.TABLE);
  private static final String TRIGGER_EXPR =
      "("
          + DATA_FILE_MSE_METRIC
          + " >= "
          + MIN_DATA_FILE_MSE_KEY
          + " && ("
          + REWRITE_FILE_NUMBER_METRIC
          + " >= "
          + MIN_INPUT_FILES_KEY
          + " || "
          + REWRITE_TOTAL_SIZE_METRIC
          + " > "
          + TARGET_FILE_SIZE_BYTES_KEY
          + ")) || "
          + DELETE_FILE_NUMBER_METRIC
          + " >= "
          + MIN_DELETE_FILE_NUMBER_KEY;
  private static final String SCORE_EXPR =
      DATA_FILE_MSE_METRIC
          + " * "
          + DATA_FILE_MSE_WEIGHT_KEY
          + " + "
          + DELETE_FILE_NUMBER_METRIC
          + " * "
          + DELETE_FILE_NUMBER_WEIGHT_KEY;

  private final Long targetFileSizeBytes;
  private final Double tolerance;
  private final Long minDataFileMse;
  private final Long minDeleteFileNumber;
  private final Long minInputFiles;
  private final Long dataFileMseWeight;
  private final Long deleteFileNumberWeight;
  private final Long maxPartitionNum;
  private final String rewriteStrategy;
  private final String sortOrder;
  private final Map<String, String> rewriteOptions;

  /** Default constructor for Jackson deserialization only. */
  private IcebergDataCompactionContent() {
    this(
        (Long) null,
        (Double) null,
        (Long) null,
        (Long) null,
        (Long) null,
        (Long) null,
        (String) null,
        (String) null,
        (Map<String, String>) null,
        PolicyExecutionSpec.empty());
  }

  /**
   * Creates content whose MSE threshold is derived from target file size and tolerance.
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
   * @param executionSpec execution peers
   */
  IcebergDataCompactionContent(
      @Nullable Long targetFileSizeBytes,
      @Nullable Double tolerance,
      @Nullable Long minDeleteFileNumber,
      @Nullable Long dataFileMseWeight,
      @Nullable Long deleteFileNumberWeight,
      @Nullable Long maxPartitionNum,
      @Nullable String rewriteStrategy,
      @Nullable String sortOrder,
      @Nullable Map<String, String> rewriteOptions,
      PolicyExecutionSpec executionSpec) {
    super(executionSpec);
    Map<String, String> normalizedRewriteOptions = normalizeRewriteOptions(rewriteOptions);
    this.tolerance = tolerance == null ? DEFAULT_TOLERANCE : tolerance;
    this.targetFileSizeBytes =
        targetFileSizeBytes == null ? DEFAULT_TARGET_FILE_SIZE_BYTES : targetFileSizeBytes;
    this.minDataFileMse = computeMinDataFileMse(this.targetFileSizeBytes, this.tolerance);
    this.rewriteOptions =
        fillTargetRewriteOption(normalizedRewriteOptions, this.targetFileSizeBytes);
    this.minDeleteFileNumber =
        minDeleteFileNumber == null ? DEFAULT_MIN_DELETE_FILE_NUMBER : minDeleteFileNumber;
    this.minInputFiles = resolveMinInputFiles(this.rewriteOptions);
    this.dataFileMseWeight =
        dataFileMseWeight == null ? DEFAULT_DATA_FILE_MSE_WEIGHT : dataFileMseWeight;
    this.deleteFileNumberWeight =
        deleteFileNumberWeight == null ? DEFAULT_DELETE_FILE_NUMBER_WEIGHT : deleteFileNumberWeight;
    this.maxPartitionNum = maxPartitionNum == null ? DEFAULT_MAX_PARTITION_NUM : maxPartitionNum;
    this.rewriteStrategy =
        rewriteStrategy == null
            ? DEFAULT_REWRITE_STRATEGY
            : rewriteStrategy.trim().toLowerCase(Locale.ROOT);
    // Null → "" for binpack (Iceberg leaves sort_order unset). When rewriteStrategy is
    // "sort", validate() requires a non-blank sortOrder — do not treat "" as valid for sort.
    this.sortOrder = sortOrder == null ? DEFAULT_SORT_ORDER : sortOrder.trim();
  }

  /**
   * Derives {@code minDataFileMse} from target file size and tolerance.
   *
   * <p>The product is squared as a {@code double} and then truncated to {@code long}, matching the
   * documented default {@value #DEFAULT_MIN_DATA_FILE_MSE}.
   *
   * @param targetFileSizeBytes compaction target file size in bytes
   * @param tolerance allowed size deviation as a fraction of the target
   * @return derived MSE threshold
   */
  public static long computeMinDataFileMse(long targetFileSizeBytes, double tolerance) {
    double delta = targetFileSizeBytes * tolerance;
    double mse = delta * delta;
    Preconditions.checkArgument(
        Double.isFinite(mse) && mse >= 0D && mse <= Long.MAX_VALUE,
        "derived minDataFileMse overflows a 64-bit integer for targetFileSizeBytes=%s and"
            + " tolerance=%s",
        targetFileSizeBytes,
        Double.valueOf(tolerance));
    return (long) mse;
  }

  /**
   * Default Iceberg {@code min-file-size-bytes} for {@code targetFileSizeBytes}.
   *
   * @param targetFileSizeBytes compaction target file size in bytes
   * @return minimum file size Iceberg selects for rewrite
   */
  public static long defaultMinFileSizeBytes(long targetFileSizeBytes) {
    return (long) (DEFAULT_MIN_FILE_SIZE_RATIO * targetFileSizeBytes);
  }

  /**
   * Default Iceberg {@code max-file-size-bytes} for {@code targetFileSizeBytes}.
   *
   * @param targetFileSizeBytes compaction target file size in bytes
   * @return maximum file size Iceberg selects for rewrite when exceeded
   */
  public static long defaultMaxFileSizeBytes(long targetFileSizeBytes) {
    return (long) (DEFAULT_MAX_FILE_SIZE_RATIO * targetFileSizeBytes);
  }

  /**
   * Fills missing rewrite options from {@link #DEFAULT_REWRITE_OPTIONS}.
   *
   * <p>Caller entries win. Defaults ({@value DELETE_FILE_THRESHOLD_OPTION} and {@value
   * REMOVE_DANGLING_DELETES_OPTION}) are applied with {@code putIfAbsent} so persisted policies
   * that omit them still submit an explicit value instead of falling through to Iceberg's procedure
   * default.
   *
   * @param rewriteOptions caller options, or null/empty for defaults only
   * @return unmodifiable options with defaults filled in
   */
  public static Map<String, String> normalizeRewriteOptions(Map<String, String> rewriteOptions) {
    LinkedHashMap<String, String> options =
        rewriteOptions == null ? new LinkedHashMap<>() : new LinkedHashMap<>(rewriteOptions);
    DEFAULT_REWRITE_OPTIONS.forEach(options::putIfAbsent);
    return Collections.unmodifiableMap(options);
  }

  /**
   * Returns the compaction target file size in bytes.
   *
   * @return target file size in bytes
   */
  public Long targetFileSizeBytes() {
    return targetFileSizeBytes;
  }

  /**
   * Returns the MSE tolerance as a fraction of {@link #targetFileSizeBytes()}.
   *
   * @return tolerance ratio
   */
  public Double tolerance() {
    return tolerance;
  }

  /**
   * Returns the minimum threshold for {@value DATA_FILE_MSE_METRIC}.
   *
   * <p>This value is derived at runtime from {@link #targetFileSizeBytes()} and {@link
   * #tolerance()}. It is not a persisted or REST content field.
   *
   * @return minimum data file MSE threshold
   */
  public Long minDataFileMse() {
    return minDataFileMse;
  }

  /**
   * Returns the minimum threshold for {@value DELETE_FILE_NUMBER_METRIC}.
   *
   * @return minimum delete file number threshold
   */
  public Long minDeleteFileNumber() {
    return minDeleteFileNumber;
  }

  /**
   * Returns the minimum {@value REWRITE_FILE_NUMBER_METRIC} required by the MSE trigger branch.
   *
   * @return minimum input file count
   */
  public Long minInputFiles() {
    return minInputFiles;
  }

  /**
   * Returns the weight used by {@value DATA_FILE_MSE_METRIC} in score expression.
   *
   * @return data file MSE score weight
   */
  public Long dataFileMseWeight() {
    return dataFileMseWeight;
  }

  /**
   * Returns the weight used by {@value DELETE_FILE_NUMBER_METRIC} in score expression.
   *
   * @return delete file number score weight
   */
  public Long deleteFileNumberWeight() {
    return deleteFileNumberWeight;
  }

  /**
   * Returns max partition number selected for compaction.
   *
   * @return max partition number
   */
  public Long maxPartitionNum() {
    return maxPartitionNum;
  }

  /**
   * Returns the Iceberg {@code rewrite_data_files} top-level {@code strategy} argument.
   *
   * @return rewrite strategy, one of {@value REWRITE_STRATEGY_BINPACK} or {@value
   *     REWRITE_STRATEGY_SORT}
   */
  public String rewriteStrategy() {
    return rewriteStrategy;
  }

  /**
   * Returns the Iceberg {@code rewrite_data_files} top-level {@code sort_order} argument.
   *
   * @return sort order expression, or empty string when unset
   */
  public String sortOrder() {
    return sortOrder;
  }

  /**
   * Returns rewrite options that are expanded to {@code job.options.*} rule entries.
   *
   * @return rewrite options
   */
  public Map<String, String> rewriteOptions() {
    return rewriteOptions;
  }

  @Override
  public Set<MetadataObject.Type> supportedObjectTypes() {
    return SUPPORTED_OBJECT_TYPES;
  }

  @Override
  public Map<String, String> properties() {
    // properties keep stable strategy/job identity; thresholds and scoring knobs belong to rules.
    return ImmutableMap.of(
        STRATEGY_TYPE_KEY, STRATEGY_TYPE_VALUE, JOB_TEMPLATE_NAME_KEY, JOB_TEMPLATE_NAME_VALUE);
  }

  @Override
  public Map<String, Object> rules() {
    Map<String, Object> rules = new LinkedHashMap<>();
    rules.put(TARGET_FILE_SIZE_BYTES_KEY, targetFileSizeBytes);
    rules.put(TOLERANCE_KEY, tolerance);
    rules.put(MIN_DATA_FILE_MSE_KEY, minDataFileMse);
    rules.put(MIN_DELETE_FILE_NUMBER_KEY, minDeleteFileNumber);
    rules.put(MIN_INPUT_FILES_KEY, minInputFiles);
    rules.put(DATA_FILE_MSE_WEIGHT_KEY, dataFileMseWeight);
    rules.put(DELETE_FILE_NUMBER_WEIGHT_KEY, deleteFileNumberWeight);
    rules.put(MAX_PARTITION_NUM_KEY, maxPartitionNum);
    rules.put(TRIGGER_EXPR_KEY, rewriteAll() ? "true" : TRIGGER_EXPR);
    rules.put(SCORE_EXPR_KEY, SCORE_EXPR);
    rules.put(REWRITE_STRATEGY_KEY, rewriteStrategy);
    rules.put(SORT_ORDER_KEY, sortOrder);
    rewriteOptions.forEach((key, value) -> rules.put(JOB_OPTIONS_PREFIX + key, value));
    return Collections.unmodifiableMap(rules);
  }

  @Override
  public void validate() throws IllegalArgumentException {
    super.validate();
    Preconditions.checkArgument(targetFileSizeBytes > 0, "targetFileSizeBytes must be > 0");
    Preconditions.checkArgument(
        tolerance >= 0D && tolerance <= 1D, "tolerance must be between 0 and 1");
    // All fields are defaulted in the constructor, so only range checks are needed here.
    Preconditions.checkArgument(minDataFileMse >= 0, "minDataFileMse must be >= 0");
    Preconditions.checkArgument(minDeleteFileNumber >= 0, "minDeleteFileNumber must be >= 0");
    Preconditions.checkArgument(
        minInputFiles >= MIN_ALLOWED_MIN_INPUT_FILES,
        "minInputFiles must be >= %s",
        MIN_ALLOWED_MIN_INPUT_FILES);
    Preconditions.checkArgument(dataFileMseWeight >= 0, "dataFileMseWeight must be >= 0");
    Preconditions.checkArgument(deleteFileNumberWeight >= 0, "deleteFileNumberWeight must be >= 0");
    Preconditions.checkArgument(maxPartitionNum > 0, "maxPartitionNum must be > 0");
    Preconditions.checkArgument(
        SUPPORTED_REWRITE_STRATEGIES.contains(rewriteStrategy),
        "rewriteStrategy must be one of %s, but got '%s'",
        SUPPORTED_REWRITE_STRATEGIES,
        rewriteStrategy);
    if (REWRITE_STRATEGY_SORT.equals(rewriteStrategy)) {
      Preconditions.checkArgument(
          StringUtils.isNotBlank(sortOrder),
          "sortOrder must be set when rewriteStrategy is '%s'",
          REWRITE_STRATEGY_SORT);
      // Full Iceberg parse needs Spark ExtendedParser + table Schema; that runs in the job.
    } else {
      Preconditions.checkArgument(
          StringUtils.isBlank(sortOrder),
          "sortOrder must be empty when rewriteStrategy is '%s'",
          rewriteStrategy);
    }

    rewriteOptions.forEach(IcebergDataCompactionContent::validateRewriteOption);
    validateRewriteFileSizeRelation(rewriteOptions);
    String rewriteTarget = rewriteOptions.get(TARGET_FILE_SIZE_OPTION);
    Preconditions.checkArgument(
        rewriteTarget != null && Long.parseLong(rewriteTarget.trim()) == targetFileSizeBytes,
        "rewriteOptions.%s must equal targetFileSizeBytes (%s)",
        TARGET_FILE_SIZE_OPTION,
        targetFileSizeBytes);
  }

  @Override
  public boolean equals(Object o) {
    if (!(o instanceof IcebergDataCompactionContent)) {
      return false;
    }
    IcebergDataCompactionContent that = (IcebergDataCompactionContent) o;
    return executionFieldsEqual(that)
        && Objects.equals(targetFileSizeBytes, that.targetFileSizeBytes)
        && Objects.equals(tolerance, that.tolerance)
        && Objects.equals(minDataFileMse, that.minDataFileMse)
        && Objects.equals(minDeleteFileNumber, that.minDeleteFileNumber)
        && Objects.equals(dataFileMseWeight, that.dataFileMseWeight)
        && Objects.equals(deleteFileNumberWeight, that.deleteFileNumberWeight)
        && Objects.equals(maxPartitionNum, that.maxPartitionNum)
        && Objects.equals(rewriteStrategy, that.rewriteStrategy)
        && Objects.equals(sortOrder, that.sortOrder)
        && Objects.equals(rewriteOptions, that.rewriteOptions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        executionFieldsHashCode(),
        targetFileSizeBytes,
        tolerance,
        minDataFileMse,
        minDeleteFileNumber,
        dataFileMseWeight,
        deleteFileNumberWeight,
        maxPartitionNum,
        rewriteStrategy,
        sortOrder,
        rewriteOptions);
  }

  @Override
  public String toString() {
    StringBuilder sb =
        new StringBuilder("IcebergDataCompactionContent{")
            .append("targetFileSizeBytes=")
            .append(targetFileSizeBytes)
            .append(", tolerance=")
            .append(tolerance)
            .append(", minDataFileMse=")
            .append(minDataFileMse)
            .append(", minDeleteFileNumber=")
            .append(minDeleteFileNumber)
            .append(", dataFileMseWeight=")
            .append(dataFileMseWeight)
            .append(", deleteFileNumberWeight=")
            .append(deleteFileNumberWeight)
            .append(", maxPartitionNum=")
            .append(maxPartitionNum)
            .append(", rewriteStrategy='")
            .append(rewriteStrategy)
            .append('\'')
            .append(", sortOrder='")
            .append(sortOrder)
            .append('\'')
            // Never render rewriteOptions values; same redaction as jobOptions / updaterOptions.
            .append(", rewriteOptionsKeys=")
            .append(rewriteOptions.keySet())
            .append(", ");
    appendExecutionFields(sb);
    sb.append('}');
    return sb.toString();
  }

  private static Map<String, String> fillTargetRewriteOption(
      Map<String, String> rewriteOptions, long targetFileSizeBytes) {
    LinkedHashMap<String, String> options = new LinkedHashMap<>(rewriteOptions);
    options.putIfAbsent(TARGET_FILE_SIZE_OPTION, Long.toString(targetFileSizeBytes));
    return Collections.unmodifiableMap(options);
  }

  private static void validateRewriteOption(String key, String value) {
    Preconditions.checkArgument(StringUtils.isNotBlank(key), "rewrite option key is blank");
    Preconditions.checkArgument(
        OPTION_KEY_PATTERN.matcher(key).matches(),
        "rewrite option key '%s' contains illegal characters",
        key);
    Preconditions.checkArgument(
        !key.startsWith(JOB_OPTIONS_PREFIX),
        "rewrite option key '%s' must not start with '%s'",
        key,
        JOB_OPTIONS_PREFIX);
    Preconditions.checkArgument(
        StringUtils.isNotBlank(value), "rewrite option '%s' must have non-empty value", key);
    RewriteOptionValueKind kind = SUPPORTED_REWRITE_OPTIONS.get(key);
    Preconditions.checkArgument(
        kind != null,
        "rewrite option '%s' is not supported by rewrite_data_files; supported options are %s",
        key,
        SUPPORTED_REWRITE_OPTIONS.keySet());
    switch (kind) {
      case POSITIVE_LONG:
        parseRewriteOptionLong(
            key,
            value,
            v -> Preconditions.checkArgument(v > 0, rewriteOptionMessage(key, "a positive long")));
        break;
      case POSITIVE_INT:
        parseRewriteOptionInt(
            key,
            value,
            v -> {
              if (MIN_INPUT_FILES_OPTION.equals(key)) {
                Preconditions.checkArgument(
                    v >= MIN_ALLOWED_MIN_INPUT_FILES,
                    rewriteOptionMessage(key, "an int >= " + MIN_ALLOWED_MIN_INPUT_FILES));
              } else {
                Preconditions.checkArgument(v > 0, rewriteOptionMessage(key, "a positive int"));
              }
            });
        break;
      case NON_NEGATIVE_INT:
        parseRewriteOptionInt(
            key,
            value,
            v ->
                Preconditions.checkArgument(
                    v >= 0, rewriteOptionMessage(key, "a non-negative int")));
        break;
      case BOOLEAN:
        Preconditions.checkArgument(
            "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value),
            rewriteOptionMessage(key, "true or false"));
        break;
      case REWRITE_JOB_ORDER:
        Preconditions.checkArgument(
            REWRITE_JOB_ORDERS.contains(value.toLowerCase(Locale.ROOT)),
            "rewrite option '%s' must be one of %s, but got '%s'",
            key,
            REWRITE_JOB_ORDERS,
            value);
        break;
      case RATIO:
        try {
          double ratio = Double.parseDouble(value.trim());
          Preconditions.checkArgument(
              ratio > 0.0D && ratio <= 1.0D,
              rewriteOptionMessage(key, "a number greater than 0 and at most 1"));
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException(
              rewriteOptionMessage(key, "a number greater than 0 and at most 1"), e);
        }
        break;
      default:
        throw new IllegalStateException("Unhandled rewrite option kind: " + kind);
    }
  }

  /**
   * Rejects file-size options that Iceberg {@code rewrite_data_files} would refuse on every run.
   *
   * <p>The target is always present, as it is filled from {@code targetFileSizeBytes}. Omitted min
   * and max use Iceberg's 75% and 180% defaults of that target.
   */
  private static void validateRewriteFileSizeRelation(Map<String, String> rewriteOptions) {
    long target = Long.parseLong(rewriteOptions.get(TARGET_FILE_SIZE_OPTION).trim());
    Long min = rewriteOptionLong(rewriteOptions, MIN_FILE_SIZE_BYTES_OPTION);
    Long max = rewriteOptionLong(rewriteOptions, MAX_FILE_SIZE_BYTES_OPTION);
    long effectiveMin = min != null ? min : defaultMinFileSizeBytes(target);
    long effectiveMax = max != null ? max : defaultMaxFileSizeBytes(target);
    Preconditions.checkArgument(
        target > effectiveMin,
        "'%s' (%s) must be > '%s' (%s)",
        TARGET_FILE_SIZE_OPTION,
        target,
        MIN_FILE_SIZE_BYTES_OPTION,
        effectiveMin);
    Preconditions.checkArgument(
        target < effectiveMax,
        "'%s' (%s) must be < '%s' (%s)",
        TARGET_FILE_SIZE_OPTION,
        target,
        MAX_FILE_SIZE_BYTES_OPTION,
        effectiveMax);
  }

  private static Long rewriteOptionLong(Map<String, String> rewriteOptions, String key) {
    String value = rewriteOptions.get(key);
    return value == null ? null : Long.parseLong(value.trim());
  }

  private static void parseRewriteOptionLong(String key, String value, Consumer<Long> check) {
    try {
      check.accept(Long.parseLong(value.trim()));
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(rewriteOptionMessage(key, "a long"), e);
    }
  }

  private static void parseRewriteOptionInt(String key, String value, Consumer<Integer> check) {
    try {
      check.accept(Integer.parseInt(value.trim()));
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(rewriteOptionMessage(key, "an int"), e);
    }
  }

  private static String rewriteOptionMessage(String key, String expected) {
    return String.format("rewrite option '%s' must be %s", key, expected);
  }

  private boolean rewriteAll() {
    String value = rewriteOptions.get(REWRITE_ALL_OPTION);
    return value != null && "true".equalsIgnoreCase(value.trim());
  }

  private static long resolveMinInputFiles(Map<String, String> rewriteOptions) {
    String value = rewriteOptions.get(MIN_INPUT_FILES_OPTION);
    if (StringUtils.isBlank(value)) {
      return DEFAULT_MIN_INPUT_FILES;
    }
    try {
      return Integer.parseInt(value.trim());
    } catch (NumberFormatException e) {
      // Invalid values are rejected later by validateRewriteOption.
      return DEFAULT_MIN_INPUT_FILES;
    }
  }
}
