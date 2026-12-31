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
package org.apache.gravitino.maintenance.scheduler;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.maintenance.model.TableCandidate;
import org.apache.gravitino.maintenance.optimizer.common.util.IcebergSparkConfigUtils;
import org.apache.gravitino.maintenance.policy.MaintenanceMinIntervalConfigs;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec.Task;
import org.apache.gravitino.maintenance.scheduler.job.MaintenanceJobConfBuilder;
import org.apache.gravitino.maintenance.scheduler.job.MaintenanceJobTemplates;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builds schedule-time {@link MaintenanceJobSpec} values for the cron and commit paths, and helpers
 * used by submit to assemble the flat {@code runJob} map.
 */
public final class MaintenanceJobSpecFactory {

  private static final Logger LOG = LoggerFactory.getLogger(MaintenanceJobSpecFactory.class);

  /** Iceberg table property projected by {@code loadTable} when HEAD is empty. */
  static final String CURRENT_SNAPSHOT_ID = "current-snapshot-id";

  /** Value of {@link #CURRENT_SNAPSHOT_ID} when the table has no current snapshot. */
  static final String NO_SNAPSHOT = "none";

  private static final Pattern RESOURCE_NUMBER = Pattern.compile("^(\\d+)");
  private static final Pattern MEMORY_VALUE =
      Pattern.compile("^(\\d+(?:\\.\\d+)?)\\s*([kmgt]?i?b?)$", Pattern.CASE_INSENSITIVE);

  /**
   * Spark resource keys and the matching jobOptions placeholders. Only these keys may differ when
   * sharing a Spark job; merge keeps the larger magnitude.
   */
  private static final Set<String> RESOURCE_KEYS =
      ImmutableSet.of(
          IcebergSparkConfigUtils.SPARK_EXECUTOR_MEMORY_KEY,
          IcebergSparkConfigUtils.SPARK_EXECUTOR_CORES_KEY,
          IcebergSparkConfigUtils.SPARK_EXECUTOR_INSTANCES_KEY,
          IcebergSparkConfigUtils.SPARK_DRIVER_MEMORY_KEY,
          IcebergSparkConfigUtils.PLACEHOLDER_SPARK_EXECUTOR_MEMORY,
          IcebergSparkConfigUtils.PLACEHOLDER_SPARK_EXECUTOR_CORES,
          IcebergSparkConfigUtils.PLACEHOLDER_SPARK_EXECUTOR_INSTANCES,
          IcebergSparkConfigUtils.PLACEHOLDER_SPARK_DRIVER_MEMORY);

  private static final Set<String> MEMORY_RESOURCE_KEYS =
      ImmutableSet.of(
          IcebergSparkConfigUtils.SPARK_EXECUTOR_MEMORY_KEY,
          IcebergSparkConfigUtils.SPARK_DRIVER_MEMORY_KEY,
          IcebergSparkConfigUtils.PLACEHOLDER_SPARK_EXECUTOR_MEMORY,
          IcebergSparkConfigUtils.PLACEHOLDER_SPARK_DRIVER_MEMORY);

  private final Config gravitinoConfig;
  private final MaintenanceJobConfBuilder jobConfBuilder;

  /**
   * @param gravitinoConfig server config for auth overlay, gravitino URI, and minIntervalMs
   */
  public MaintenanceJobSpecFactory(Config gravitinoConfig) {
    this.gravitinoConfig = Preconditions.checkNotNull(gravitinoConfig);
    this.jobConfBuilder = new MaintenanceJobConfBuilder(this.gravitinoConfig);
  }

  /**
   * Cron schedule-time spec. Each {@link TableCandidate} may carry its own policy list; every
   * (table, policy) pair becomes one {@link Task}. Shared {@code updater_options} come from the
   * first policy encountered; {@code spark_conf} merges only when non-resource keys match, and
   * resource keys take the larger value.
   *
   * <p>All tables must share the same Spark catalog name so catalog-scoped {@code spark_conf} keys
   * stay correct for every member of a batch.
   *
   * @param tables table + policies units (same order as schedule)
   * @return spec ready for {@code task_data}
   */
  public MaintenanceJobSpec forCron(List<TableCandidate> tables) {
    return build(tables, /* withMinIntervalMs= */ false);
  }

  /**
   * Commit schedule-time spec. Same shape as {@link #forCron}: typically one {@link TableCandidate}
   * whose {@code policies} are the onCommit chain. Caller filters cooldown and checks auth and
   * {@code spark_conf} compatibility before this. Each task carries the effective {@code
   * minIntervalMs} for submit-time cooldown.
   *
   * @param tables table + policies units
   * @return spec with one task per (table, policy)
   */
  public MaintenanceJobSpec forCommit(List<TableCandidate> tables) {
    return build(tables, /* withMinIntervalMs= */ true);
  }

  private MaintenanceJobSpec build(List<TableCandidate> tables, boolean withMinIntervalMs) {
    Preconditions.checkArgument(tables != null && !tables.isEmpty(), "tables must not be empty");
    String catalogName = tables.get(0).catalogName();
    for (TableCandidate table : tables) {
      Preconditions.checkArgument(
          catalogName.equals(table.catalogName()),
          "tables must share catalogName; got %s and %s",
          catalogName,
          table.catalogName());
    }

    String updaterOptions = null;
    Map<String, String> sparkConf = new LinkedHashMap<>();
    List<Task> tasks = new ArrayList<>();
    boolean firstPolicy = true;
    for (TableCandidate table : tables) {
      for (PolicyEntity policy : table.policies()) {
        Preconditions.checkArgument(
            MaintenanceJobTemplates.isIcebergMaintenance(policy.policyType()),
            "unsupported policy type %s",
            policy.policyType());
        MaintenanceJobConfBuilder.PolicyConf built = jobConfBuilder.build(policy, catalogName);
        if (firstPolicy) {
          updaterOptions = built.updaterOptions();
          if (built.sparkConf() != null && !built.sparkConf().isBlank()) {
            sparkConf.putAll(
                IcebergSparkConfigUtils.parseFlatJsonMap(built.sparkConf(), "spark_conf"));
          }
          firstPolicy = false;
        } else {
          mergeSparkConfMaps(sparkConf, built.sparkConf());
        }
        Map<String, String> parameters = new LinkedHashMap<>(built.parameters());
        parameters.put("catalog_name", table.catalogName());
        parameters.put("table_identifier", table.tableIdentifier());
        Long minIntervalMs =
            withMinIntervalMs
                ? MaintenanceMinIntervalConfigs.minIntervalMs(gravitinoConfig, policy)
                : null;
        Task task =
            new Task(
                table.tableId(),
                policy.id(),
                policy.policyType().policyType(),
                null,
                parameters,
                minIntervalMs);
        Preconditions.checkArgument(
            tasks.stream()
                .noneMatch(
                    existing ->
                        existing.getTableId() == task.getTableId()
                            && existing.getPolicyId() == task.getPolicyId()),
            "duplicate tableId=%s policyId=%s in schedule tasks (soft-slot acquire is 1:1)",
            task.getTableId(),
            task.getPolicyId());
        tasks.add(task);
      }
    }
    String sparkConfJson = sparkConf.isEmpty() ? null : writeJson(sparkConf, "spark_conf");
    return new MaintenanceJobSpec(tasks, updaterOptions, sparkConfJson);
  }

  /**
   * Catalog name from a table {@link NameIdentifier} ({@code namespace.level(1)}).
   *
   * @param identifier metalake.catalog.schema…table
   * @return catalog name
   */
  public static String catalogName(NameIdentifier identifier) {
    Namespace namespace = identifier.namespace();
    Preconditions.checkArgument(
        namespace != null && namespace.length() >= 2 && identifier.name() != null,
        "identifier must be metalake.catalog.schema…table: %s",
        identifier);
    String catalogName = namespace.level(1);
    Preconditions.checkArgument(
        catalogName != null && !catalogName.isBlank(),
        "catalog name must not be blank: %s",
        identifier);
    return catalogName;
  }

  /**
   * Spark {@code schema.table} (nested schemas joined with {@code .}) from a table {@link
   * NameIdentifier}.
   *
   * @param identifier metalake.catalog.schema…table
   * @return Spark table identifier
   */
  public static String sparkTableIdentifier(NameIdentifier identifier) {
    Namespace namespace = identifier.namespace();
    Preconditions.checkArgument(
        namespace != null && namespace.length() >= 2 && identifier.name() != null,
        "identifier must be metalake.catalog.schema…table: %s",
        identifier);
    StringBuilder sparkTable = new StringBuilder();
    String separator = HierarchicalSchemaUtil.schemaSeparator();
    for (int i = 2; i < namespace.length(); i++) {
      String level = namespace.level(i);
      Preconditions.checkArgument(
          level != null && !level.isBlank(), "blank namespace on %s", identifier);
      appendSparkNamespaceLevels(sparkTable, level, separator);
    }
    Preconditions.checkArgument(
        !identifier.name().isBlank(), "table name must not be blank: %s", identifier);
    if (sparkTable.length() > 0) {
      sparkTable.append('.');
    }
    sparkTable.append(identifier.name());
    return sparkTable.toString();
  }

  /**
   * Spark {@code schema.table} from a Gravitino {@code catalog.schema.table} metadata name. Nested
   * schemas keep {@code gravitino.schema.separator} in {@code fullName}; Spark needs {@code .}.
   *
   * @param catalogAndSchemaAndTable {@code catalog.schema.table}
   * @return Spark table identifier
   */
  public static String sparkTableIdentifierFromFullName(String catalogAndSchemaAndTable) {
    Preconditions.checkArgument(
        catalogAndSchemaAndTable != null && !catalogAndSchemaAndTable.isBlank(),
        "table full name must not be blank");
    int firstDot = catalogAndSchemaAndTable.indexOf('.');
    Preconditions.checkArgument(
        firstDot > 0 && firstDot < catalogAndSchemaAndTable.length() - 1,
        "table full name must be catalog.schema.table: %s",
        catalogAndSchemaAndTable);
    return sparkTableIdentifierFromSchemaDotTable(catalogAndSchemaAndTable.substring(firstDot + 1));
  }

  static String sparkTableIdentifierFromSchemaDotTable(String schemaDotTable) {
    int lastDot = schemaDotTable.lastIndexOf('.');
    Preconditions.checkArgument(
        lastDot > 0 && lastDot < schemaDotTable.length() - 1,
        "table identifier must be schema.table: %s",
        schemaDotTable);
    StringBuilder sparkTable = new StringBuilder();
    appendSparkNamespaceLevels(
        sparkTable, schemaDotTable.substring(0, lastDot), HierarchicalSchemaUtil.schemaSeparator());
    sparkTable.append('.').append(schemaDotTable.substring(lastDot + 1));
    return sparkTable.toString();
  }

  private static void appendSparkNamespaceLevels(
      StringBuilder sparkTable, String schemaLevel, String separator) {
    Preconditions.checkArgument(
        separator != null && !separator.isBlank(), "schema separator must not be blank");
    String[] segments = schemaLevel.split(Pattern.quote(separator), -1);
    for (String segment : segments) {
      Preconditions.checkArgument(
          segment != null && !segment.isBlank(),
          "hierarchical schema '%s' contains an empty segment",
          schemaLevel);
      if (sparkTable.length() > 0) {
        sparkTable.append('.');
      }
      sparkTable.append(segment);
    }
  }

  /**
   * Whether every policy builds a {@code spark_conf} that can share one Spark job.
   *
   * @param policies policies that would share one maintenance job
   * @param catalogName Spark catalog alias used when building {@code spark_conf}
   * @return true when non-resource {@code spark_conf} keys and values match
   */
  public boolean hasCompatibleSparkConf(List<PolicyEntity> policies, String catalogName) {
    Preconditions.checkNotNull(policies, "policies");
    Preconditions.checkArgument(StringUtils.isNotBlank(catalogName), "catalogName is blank");
    if (policies.size() <= 1) {
      return true;
    }
    String baseline = jobConfBuilder.build(policies.get(0), catalogName).sparkConf();
    for (int i = 1; i < policies.size(); i++) {
      if (!compatibleSparkConf(
          baseline, jobConfBuilder.build(policies.get(i), catalogName).sparkConf())) {
        return false;
      }
    }
    return true;
  }

  /**
   * Whether {@code policyType} has nothing to do on a table with no current snapshot.
   *
   * @param policyType {@link Policy.BuiltInType#policyType()}
   * @return true for compaction, rewrite manifests, and snapshot expiration
   */
  public static boolean needsCurrentSnapshot(String policyType) {
    return Policy.BuiltInType.ICEBERG_COMPACTION.policyType().equals(policyType)
        || Policy.BuiltInType.ICEBERG_REWRITE_MANIFESTS.policyType().equals(policyType)
        || Policy.BuiltInType.ICEBERG_SNAPSHOT_EXPIRATION.policyType().equals(policyType);
  }

  /**
   * Returns {@code spec} without snapshot-dependent tasks whose table reports {@code
   * current-snapshot-id=none}.
   *
   * @param spec schedule-time payload
   * @param tables catalog table dispatcher used for {@code loadTable}
   * @return the original spec when nothing is dropped, otherwise a copy with remaining tasks
   */
  public static MaintenanceJobSpec dropEmptySnapshotTasks(
      MaintenanceJobSpec spec, TableDispatcher tables) {
    String metalake = spec.metalake();
    Map<String, Boolean> emptyByTable = new HashMap<>();
    List<Task> kept = new ArrayList<>(spec.getTasks().size());
    for (Task task : spec.getTasks()) {
      if (needsCurrentSnapshot(task.getPolicyType())
          && hasNoCurrentSnapshot(tables, metalake, task, emptyByTable)) {
        LOG.info(
            "Skipping TMS {} for table {} policy {}: no current snapshot (nothing to do)",
            task.getPolicyType(),
            task.getTableId(),
            task.getPolicyId());
        continue;
      }
      kept.add(task);
    }
    if (kept.size() == spec.getTasks().size()) {
      return spec;
    }
    return new MaintenanceJobSpec(kept, spec.getUpdaterOptions(), spec.getSparkConf());
  }

  /**
   * Assembles the Spark {@code runJob} map for every task in {@code spec} (cron single-table, cron
   * snapshot-expiry batch, or commit chain): shared {@code updater_options}/{@code spark_conf} plus
   * a {@link MaintenanceJobTemplates#TASKS_KEY} JSON array. Each task keeps its own {@code params}
   * and {@code rules}; procedure arguments are not flattened across tasks.
   *
   * <p>{@code action_id} is not set here; {@link
   * MaintenanceJobConfBuilder#applyActionIdsFromClaims} stamps soft-slot claim ids onto {@code
   * tasks[]} immediately before {@code runJob}. Commit chains must not list the same policy twice;
   * batch acquire dedupes policy ids and would otherwise shrink the claim list.
   *
   * @param spec schedule spec (non-empty tasks)
   * @return mutable jobConf (caller resolves secrets)
   */
  public static Map<String, String> jobConfForSpec(MaintenanceJobSpec spec) {
    Preconditions.checkNotNull(spec, "spec");
    List<Task> tasks = spec.getTasks();
    Preconditions.checkArgument(tasks != null && !tasks.isEmpty(), "tasks must not be empty");

    HashSet<String> seen = new HashSet<>();
    List<Map<String, Object>> wireTasks = new ArrayList<>(tasks.size());
    for (int i = 0; i < tasks.size(); i++) {
      Task task = tasks.get(i);
      Preconditions.checkNotNull(task, "tasks[%s] must not be null", i);
      Preconditions.checkArgument(
          seen.add(task.getTableId() + ":" + task.getPolicyId()),
          "duplicate tableId=%s policyId=%s; batch acquire dedupes policy ids so claims cannot"
              + " align 1:1",
          task.getTableId(),
          task.getPolicyId());
      String catalogName = task.catalogName();
      String tableIdentifier = task.tableIdentifier();
      Preconditions.checkArgument(
          catalogName != null && tableIdentifier != null,
          "task tableId=%s is missing catalog_name/table_identifier in parameters",
          task.getTableId());

      // Identity first so wire JSON keeps a stable params prefix for readers/tests.
      Map<String, String> params = new LinkedHashMap<>();
      params.put("catalog_name", catalogName);
      params.put("table_identifier", tableIdentifier);
      Map<String, String> parameters = task.getParameters();
      if (parameters != null) {
        for (Map.Entry<String, String> entry : parameters.entrySet()) {
          String key = entry.getKey();
          String value = entry.getValue();
          // rules stay on the wire task object, not inside params.
          if (key == null
              || "catalog_name".equals(key)
              || "table_identifier".equals(key)
              || MaintenanceJobTemplates.RULES_KEY.equals(key)
              || value == null
              || value.isBlank()) {
            continue;
          }
          params.put(key, value);
        }
      }

      Map<String, Object> rules = Map.of();
      if (parameters != null && task.getPolicyType() != null) {
        String raw = parameters.get(MaintenanceJobTemplates.RULES_KEY);
        if (raw != null && !raw.trim().isEmpty()) {
          Map<String, Object> typed = parseRulesByType(raw).get(task.getPolicyType());
          if (typed != null && !typed.isEmpty()) {
            rules = new LinkedHashMap<>(typed);
          }
        }
      }

      Map<String, Object> wire = new LinkedHashMap<>();
      wire.put(MaintenanceJobTemplates.TABLE_ID_KEY, task.getTableId());
      wire.put(MaintenanceJobTemplates.POLICY_TYPE_KEY, task.getPolicyType());
      wire.put(MaintenanceJobTemplates.POLICY_ID_KEY, task.getPolicyId());
      wire.put(MaintenanceJobTemplates.PARAMS_KEY, params);
      wire.put(MaintenanceJobTemplates.RULES_KEY, rules);
      wireTasks.add(wire);
    }

    Task first = tasks.get(0);
    String catalogName = first.catalogName();
    Preconditions.checkArgument(
        catalogName != null && !catalogName.isBlank(),
        "task tableId=%s is missing catalog_name",
        first.getTableId());

    Map<String, String> jobConf = new LinkedHashMap<>();
    // catalog_name lives only under tasks[].params; Spark settings live in spark_conf only.
    if (spec.getUpdaterOptions() != null && !spec.getUpdaterOptions().isBlank()) {
      jobConf.put(MaintenanceJobTemplates.UPDATER_OPTIONS_JOB_CONF_KEY, spec.getUpdaterOptions());
    }
    if (spec.getSparkConf() != null && !spec.getSparkConf().isBlank()) {
      jobConf.put("spark_conf", spec.getSparkConf());
    }
    jobConf.put(
        MaintenanceJobTemplates.TASKS_KEY, writeJson(wireTasks, MaintenanceJobTemplates.TASKS_KEY));
    return jobConf;
  }

  private static String writeJson(Object value, String field) {
    try {
      return JsonUtils.anyFieldMapper().writeValueAsString(value);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize " + field, e);
    }
  }

  /**
   * Returns whether two {@code spark_conf} maps can share one Spark job.
   *
   * <p>Resource keys {@code spark.executor.memory}, {@code spark.executor.cores}, {@code
   * spark.executor.instances}, and {@code spark.driver.memory} may differ. Every other key must be
   * present on both sides with the same value. An extra non-resource key on either side, or the
   * same non-resource key with different values, is incompatible.
   *
   * @param leftJson left {@code spark_conf} JSON, or null/blank
   * @param rightJson right {@code spark_conf} JSON, or null/blank
   * @return true when the non-resource keys and values match
   */
  public static boolean compatibleSparkConf(@Nullable String leftJson, @Nullable String rightJson) {
    return nonResourceSparkConf(parseSparkConf(leftJson))
        .equals(nonResourceSparkConf(parseSparkConf(rightJson)));
  }

  /**
   * Merges nested {@code spark_conf} JSON into an already initialized {@code into}: max
   * resource-shaped values. Non-resource keys must already match, including when {@code into} is
   * empty; otherwise this method throws. Used by commit-chain build and cron snapshot-expiry merge.
   *
   * @param into mutable flat spark conf map that already holds the baseline
   * @param fromJson candidate {@code spark_conf} JSON, or null/blank
   * @throws IllegalArgumentException if non-resource keys or values differ
   */
  public static void mergeSparkConfMaps(Map<String, String> into, @Nullable String fromJson) {
    Map<String, String> later = parseSparkConf(fromJson);
    Preconditions.checkArgument(
        nonResourceSparkConf(into).equals(nonResourceSparkConf(later)),
        "spark_conf non-resource keys must match to merge");
    if (later.isEmpty()) {
      return;
    }
    mergeResourceKeys(into, later);
    for (Map.Entry<String, String> entry : later.entrySet()) {
      into.putIfAbsent(entry.getKey(), entry.getValue());
    }
  }

  /**
   * Merges several schedule-time {@code spark_conf} JSON strings. Resource keys take the larger
   * magnitude. Non-resource keys must match on every input.
   *
   * @param sparkConfJsons ordered {@code spark_conf} JSON strings
   * @return merged JSON, or null when empty
   * @throws IllegalArgumentException if non-resource keys or values differ
   */
  @Nullable
  public static String mergeSparkConfJson(String... sparkConfJsons) {
    Map<String, String> merged = new LinkedHashMap<>();
    boolean initialized = false;
    if (sparkConfJsons != null) {
      for (String sparkConfJson : sparkConfJsons) {
        if (!initialized) {
          merged.putAll(parseSparkConf(sparkConfJson));
          initialized = true;
          continue;
        }
        mergeSparkConfMaps(merged, sparkConfJson);
      }
    }
    if (merged.isEmpty()) {
      return null;
    }
    try {
      return JsonUtils.anyFieldMapper().writeValueAsString(new TreeMap<>(merged));
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize spark_conf", e);
    }
  }

  /**
   * Max-merge resource-shaped keys for commit-chain spark_conf / leftover flat keys.
   *
   * @param into baseline map (mutated)
   * @param from candidate map
   */
  public static void mergeResourceKeys(Map<String, String> into, Map<String, String> from) {
    for (Map.Entry<String, String> entry : from.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (key == null || value == null || !isResourceKey(key)) {
        continue;
      }
      String existing = into.get(key);
      if (existing == null) {
        into.put(key, value);
        continue;
      }
      Optional<Long> existingNum = resourceMagnitude(key, existing);
      Optional<Long> candidateNum = resourceMagnitude(key, value);
      if (existingNum.isPresent()
          && candidateNum.isPresent()
          && candidateNum.get() > existingNum.get()) {
        into.put(key, value);
      }
    }
  }

  /**
   * Merges later-task procedure parameters into the first task's map (first-wins except resource
   * keys; {@code rules} merged separately).
   */
  static void mergeTaskParameters(Map<String, String> into, Map<String, String> from) {
    mergeResourceKeys(into, from);
    for (Map.Entry<String, String> entry : from.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (key == null
          || value == null
          || MaintenanceJobTemplates.RULES_KEY.equals(key)
          || "catalog_name".equals(key)
          || "table_identifier".equals(key)) {
        continue;
      }
      into.putIfAbsent(key, value);
    }
  }

  /**
   * Union {@link MaintenanceJobTemplates#RULES_KEY} maps so each chain type keeps its schedule-time
   * rules.
   */
  static void mergePolicyRulesByType(Map<String, String> into, Map<String, String> from) {
    String fromJson = from.get(MaintenanceJobTemplates.RULES_KEY);
    if (fromJson == null || fromJson.trim().isEmpty()) {
      return;
    }
    Map<String, Map<String, Object>> merged =
        new LinkedHashMap<>(parseRulesByType(into.get(MaintenanceJobTemplates.RULES_KEY)));
    for (Map.Entry<String, Map<String, Object>> entry : parseRulesByType(fromJson).entrySet()) {
      merged.putIfAbsent(entry.getKey(), entry.getValue());
    }
    try {
      into.put(
          MaintenanceJobTemplates.RULES_KEY, JsonUtils.anyFieldMapper().writeValueAsString(merged));
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(
          "Failed to serialize " + MaintenanceJobTemplates.RULES_KEY, e);
    }
  }

  private static Map<String, Map<String, Object>> parseRulesByType(@Nullable String json) {
    if (json == null || json.trim().isEmpty()) {
      return Map.of();
    }
    try {
      Map<String, Map<String, Object>> parsed =
          JsonUtils.anyFieldMapper()
              .readValue(json, new TypeReference<Map<String, Map<String, Object>>>() {});
      return parsed == null ? Map.of() : parsed;
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to parse " + MaintenanceJobTemplates.RULES_KEY, e);
    }
  }

  private static String toTablesJson(long tableId, String catalogName, String tableIdentifier) {
    List<Map<String, Object>> payload = new ArrayList<>(1);
    Map<String, Object> entry = new LinkedHashMap<>();
    entry.put(MaintenanceJobTemplates.TABLE_ID_KEY, tableId);
    entry.put("catalog_name", catalogName);
    entry.put("table_identifier", tableIdentifier);
    payload.add(entry);
    try {
      return JsonUtils.anyFieldMapper().writeValueAsString(payload);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize tables for runJob", e);
    }
  }

  private static Map<String, String> parseSparkConf(@Nullable String sparkConfJson) {
    if (sparkConfJson == null || sparkConfJson.trim().isEmpty()) {
      return Map.of();
    }
    return IcebergSparkConfigUtils.parseFlatJsonMap(sparkConfJson, "spark_conf");
  }

  private static Map<String, String> nonResourceSparkConf(Map<String, String> sparkConf) {
    Map<String, String> filtered = new TreeMap<>();
    if (sparkConf == null) {
      return filtered;
    }
    for (Map.Entry<String, String> entry : sparkConf.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (key == null || value == null || isResourceKey(key)) {
        continue;
      }
      filtered.put(key, value);
    }
    return filtered;
  }

  private static boolean isResourceKey(String key) {
    return RESOURCE_KEYS.contains(key);
  }

  private static Optional<Long> resourceMagnitude(String key, String value) {
    if (MEMORY_RESOURCE_KEYS.contains(key)) {
      return parseMemoryBytes(value);
    }
    return leadingLong(value);
  }

  /**
   * Parses Spark-style memory strings ({@code 512m}, {@code 1g}, {@code 2048}) into bytes for max
   * merge.
   */
  private static Optional<Long> parseMemoryBytes(String value) {
    if (value == null) {
      return Optional.empty();
    }
    Matcher matcher = MEMORY_VALUE.matcher(value.trim());
    if (!matcher.matches()) {
      return leadingLong(value);
    }
    try {
      double amount = Double.parseDouble(matcher.group(1));
      String unit = matcher.group(2) == null ? "" : matcher.group(2).toLowerCase(Locale.ROOT);
      long multiplier;
      switch (unit) {
        case "":
        case "b":
          multiplier = 1L;
          break;
        case "k":
        case "kb":
        case "ki":
        case "kib":
          multiplier = 1024L;
          break;
        case "m":
        case "mb":
        case "mi":
        case "mib":
          multiplier = 1024L * 1024L;
          break;
        case "g":
        case "gb":
        case "gi":
        case "gib":
          multiplier = 1024L * 1024L * 1024L;
          break;
        case "t":
        case "tb":
        case "ti":
        case "tib":
          multiplier = 1024L * 1024L * 1024L * 1024L;
          break;
        default:
          return Optional.empty();
      }
      return Optional.of(Math.round(amount * multiplier));
    } catch (NumberFormatException e) {
      return Optional.empty();
    }
  }

  private static boolean hasNoCurrentSnapshot(
      TableDispatcher tables, String metalake, Task task, Map<String, Boolean> emptyByTable) {
    String catalogName = task.catalogName();
    String tableIdentifier = task.tableIdentifier();
    if (metalake == null || catalogName == null || tableIdentifier == null) {
      return false;
    }
    String cacheKey = catalogName + "." + tableIdentifier;
    Boolean cached = emptyByTable.get(cacheKey);
    if (cached != null) {
      return cached;
    }
    boolean empty = loadReportsNoSnapshot(tables, metalake, catalogName, tableIdentifier);
    emptyByTable.put(cacheKey, empty);
    return empty;
  }

  private static boolean loadReportsNoSnapshot(
      TableDispatcher tables, String metalake, String catalogName, String tableIdentifier) {
    try {
      Table table = tables.loadTable(tableIdent(metalake, catalogName, tableIdentifier));
      Map<String, String> properties = table == null ? null : table.properties();
      return properties != null && NO_SNAPSHOT.equals(properties.get(CURRENT_SNAPSHOT_ID));
    } catch (RuntimeException e) {
      LOG.warn(
          "Could not load {}.{} to check current snapshot; keeping the maintenance task: {}",
          catalogName,
          tableIdentifier,
          e.toString());
      return false;
    }
  }

  /**
   * Gravitino table identifier from a Spark {@code schema.table}. Spark joins nested schema levels
   * with {@code .}; Gravitino keeps them in one schema name joined with {@code
   * gravitino.schema.separator}.
   */
  private static NameIdentifier tableIdent(
      String metalake, String catalogName, String tableIdentifier) {
    int lastDot = tableIdentifier.lastIndexOf('.');
    Preconditions.checkArgument(
        lastDot > 0 && lastDot < tableIdentifier.length() - 1,
        "table identifier must be schema.table: %s",
        tableIdentifier);
    String schema =
        tableIdentifier
            .substring(0, lastDot)
            .replace(".", HierarchicalSchemaUtil.schemaSeparator());
    return NameIdentifier.of(metalake, catalogName, schema, tableIdentifier.substring(lastDot + 1));
  }

  private static Optional<Long> leadingLong(String value) {
    Matcher matcher = RESOURCE_NUMBER.matcher(value.trim());
    if (!matcher.find()) {
      return Optional.empty();
    }
    try {
      return Optional.of(Long.parseLong(matcher.group(1)));
    } catch (NumberFormatException e) {
      return Optional.empty();
    }
  }
}
