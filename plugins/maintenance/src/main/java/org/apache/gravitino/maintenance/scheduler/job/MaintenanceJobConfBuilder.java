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
package org.apache.gravitino.maintenance.scheduler.job;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.maintenance.model.OccupancyClaim;
import org.apache.gravitino.maintenance.optimizer.common.util.IcebergSparkConfigUtils;
import org.apache.gravitino.maintenance.policy.MaintenanceAuthConfigs;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.AbstractExecutablePolicyContent;
import org.apache.gravitino.policy.ExecutablePolicyContent;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.IcebergOrphanFileRemovalContent;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.policy.IcebergSnapshotExpirationContent;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyExecutionSpec;

/**
 * Builds job configuration for TMS Iceberg maintenance cron-job and commit-job rows: per-task
 * procedure {@code parameters} plus shared {@code updater_options} / {@code spark_conf}.
 *
 * <p>Policy {@code jobOptions} carries Spark native configuration and Iceberg catalog / REST
 * connection settings. Keys such as {@code rest.auth.type} (including overlay from {@code
 * gravitino.maintenance.ircAuth.*}) are expanded to {@code spark.sql.catalog.<catalog>.*} only when
 * writing {@code spark_conf}. Keys that start with {@code spark.} stay unchanged, except {@code
 * spark.sql.catalog.<catalog>.*}: only keys whose {@code <catalog>} equals the current task {@code
 * catalog_name} are written to {@code spark_conf}. Explicit matching keys override expanded short
 * names. Procedure parameters come from typed policy content.
 *
 * <p>{@link #build} stores cluster {@code gravitinoAuth} / {@code ircAuth} as conf <em>keys</em>
 * (not secret values). Call {@link #resolveForSubmit} immediately before {@code runJob} to expand
 * those keys from the live {@code gravitino.conf}. Call {@link #applyActionIdsFromClaims} to stamp
 * soft-slot {@code action_id} onto {@code tasks[]} right before submit.
 *
 * <p>Spark catalog {@code type} and {@code uri} are required. For {@code type=rest}, {@code
 * warehouse} defaults to the current catalog name unless {@code jobOptions} or nested {@code
 * spark_conf} set {@code spark.sql.catalog.<catalog>.warehouse}. Short names {@code warehouse} and
 * {@code warehouse_location} are overridden by that default. Missing {@code type} or {@code uri}
 * fail closed when a cron-job or commit-job spec is built, and again after conf-key resolution at
 * submit.
 */
public final class MaintenanceJobConfBuilder {

  private static final String SPARK_SQL_CATALOG_PREFIX = "spark.sql.catalog.";

  private final Config gravitinoConfig;

  /**
   * @param gravitinoConfig server config for auth overlay and gravitino URI
   */
  public MaintenanceJobConfBuilder(Config gravitinoConfig) {
    this.gravitinoConfig = gravitinoConfig;
  }

  /**
   * Per-policy conf: procedure {@code parameters} (including compaction {@code options}), shared
   * updater options, and nested spark conf. Used when enqueueing both cron-job and commit-job rows.
   *
   * @param policy effective maintenance policy
   * @param catalogName Spark catalog alias for IRC property scoping
   * @return per-policy conf (factory adds catalog/table identity onto parameters)
   */
  public PolicyConf build(PolicyEntity policy, String catalogName) {
    PolicyContent content = policy.content();
    PolicyExecutionSpec spec = executionSpec(content);
    Map<String, String> jobOptions =
        MaintenanceAuthConfigs.overlayJobOptions(
            spec.jobOptions(), MaintenanceAuthConfigs.loadIrcAuthAsConfigKeys(gravitinoConfig));
    Map<String, String> updaterOptions =
        ensureUpdaterCallbackOptions(
            policy,
            MaintenanceAuthConfigs.overlayUpdaterOptions(
                spec.updaterOptions(),
                MaintenanceAuthConfigs.loadGravitinoAuthAsConfigKeys(gravitinoConfig)));
    AbstractExecutablePolicyContent.validateOptionBags(jobOptions, updaterOptions);

    Map<String, String> parameters = new LinkedHashMap<>();
    Map<String, String> sparkConf = new LinkedHashMap<>();

    String existingSparkConfJson = jobOptions.get("spark_conf");
    if (existingSparkConfJson != null && !existingSparkConfJson.trim().isEmpty()) {
      sparkConf.putAll(
          IcebergSparkConfigUtils.parseFlatJsonMap(existingSparkConfJson, "spark_conf"));
    }
    String catalogWarehouseKey = SPARK_SQL_CATALOG_PREFIX + catalogName + ".warehouse";
    boolean nestedWarehouse = isNonBlank(sparkConf.get(catalogWarehouseKey));

    for (Map.Entry<String, String> entry : jobOptions.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (key == null
          || value == null
          || "spark_conf".equals(key)
          || "updater_options".equals(key)) {
        continue;
      }
      routeJobOption(sparkConf, catalogName, key, value);
    }
    // Same priority as update-stats: flat jobOptions win over nested spark_conf.
    IcebergSparkConfigUtils.overlayFlatResourceAndCatalogKeys(sparkConf, jobOptions, catalogName);
    overlayExplicitSparkCatalogKeys(sparkConf, jobOptions, catalogName);
    applyRestWarehouseDefault(sparkConf, catalogName, jobOptions, nestedWarehouse);

    putTypedProcedureParams(parameters, content);
    ensureIcebergCatalogImpl(sparkConf, catalogName);
    retainCurrentCatalogSparkKeys(sparkConf, catalogName);
    requireIcebergCatalogSettings(sparkConf, catalogName);

    if (MaintenanceJobTemplates.isIcebergMaintenance(policy.policyType()) && content != null) {
      String policyType = policy.policyType().policyType();
      Map<String, Map<String, Object>> rulesByType = new LinkedHashMap<>();
      rulesByType.put(policyType, new LinkedHashMap<>(content.rules()));
      parameters.put(
          MaintenanceJobTemplates.RULES_KEY,
          writeJson(rulesByType, MaintenanceJobTemplates.RULES_KEY));
    }

    String updaterJson = writeJson(updaterOptions, "updater_options");
    String sparkConfJson =
        sparkConf.isEmpty() ? null : writeJson(new TreeMap<>(sparkConf), "spark_conf");
    return new PolicyConf(parameters, updaterJson, sparkConfJson);
  }

  private static void ensureIcebergCatalogImpl(Map<String, String> sparkConf, String catalogName) {
    String catalogPrefix = SPARK_SQL_CATALOG_PREFIX + catalogName;
    if (sparkConf.containsKey(catalogPrefix + ".type")
        || sparkConf.containsKey(catalogPrefix + ".uri")
        || sparkConf.containsKey(catalogPrefix + ".warehouse")) {
      sparkConf.putIfAbsent(catalogPrefix, "org.apache.iceberg.spark.SparkCatalog");
      sparkConf.putIfAbsent(
          "spark.sql.extensions", IcebergSparkConfigUtils.ICEBERG_SPARK_EXTENSIONS);
    }
  }

  /**
   * Require Spark catalog {@code type}/{@code uri}/{@code warehouse} for the catalog named in
   * {@code tasks[0].params}.
   */
  private void requireIcebergCatalogSettings(Map<String, String> jobConf) {
    Map<String, String> sparkConf =
        IcebergSparkConfigUtils.parseFlatJsonMap(jobConf.get("spark_conf"), "spark_conf");
    String tasksJson = jobConf.get(MaintenanceJobTemplates.TASKS_KEY);
    Preconditions.checkArgument(
        tasksJson != null && !tasksJson.isBlank(),
        "jobConf.%s is required",
        MaintenanceJobTemplates.TASKS_KEY);
    try {
      JsonNode root = JsonUtils.anyFieldMapper().readTree(tasksJson);
      Preconditions.checkArgument(
          root != null && root.isArray() && root.size() > 0,
          "jobConf.%s must be a non-empty JSON array",
          MaintenanceJobTemplates.TASKS_KEY);
      JsonNode params = root.get(0).get(MaintenanceJobTemplates.PARAMS_KEY);
      JsonNode catalogNode =
          params == null || !params.isObject() ? null : params.get("catalog_name");
      Preconditions.checkArgument(
          catalogNode != null && catalogNode.isTextual() && !catalogNode.asText().isBlank(),
          "tasks[0].params.catalog_name is required");
      requireIcebergCatalogSettings(sparkConf, catalogNode.asText());
    } catch (IOException e) {
      throw new IllegalArgumentException(
          "Failed to read catalog_name from " + MaintenanceJobTemplates.TASKS_KEY, e);
    }
  }

  /**
   * Fail closed when Spark cannot open the Iceberg catalog. {@code type} and REST {@code uri} must
   * be configured. REST {@code warehouse} is filled with the catalog name when no explicit long
   * name is present.
   */
  private void requireIcebergCatalogSettings(Map<String, String> sparkConf, String catalogName) {
    Preconditions.checkArgument(
        catalogName != null && !catalogName.trim().isEmpty(), "catalogName is blank");
    String catalogPrefix = SPARK_SQL_CATALOG_PREFIX + catalogName;
    List<String> missing = new ArrayList<>();
    for (String suffix : List.of("type", "uri", "warehouse")) {
      String sparkKey = catalogPrefix + "." + suffix;
      String value = sparkConf.get(sparkKey);
      if (value == null || value.trim().isEmpty()) {
        missing.add(sparkKey);
      }
    }
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException(
          String.join(", ", missing)
              + " required for Spark submit; set policy jobOptions type/uri"
              + " (or catalog_type/catalog_uri) or gravitino.maintenance.ircAuth.type / uri."
              + " REST warehouse defaults to the catalog name unless"
              + " spark.sql.catalog.<catalog>.warehouse is set");
    }
  }

  /**
   * Expands {@code gravitino.maintenance.*} conf-key references in cron-job or commit-job {@code
   * jobConf} into live values from {@code gravitino.conf}. Call immediately before {@code runJob}.
   *
   * @param jobConf unresolved jobConf from {@code task_data} / submit projection
   * @return new map with secrets and URIs resolved
   */
  public Map<String, String> resolveForSubmit(Map<String, String> jobConf) {
    Map<String, String> resolved = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : jobConf.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (key == null || value == null) {
        continue;
      }
      if (MaintenanceJobTemplates.UPDATER_OPTIONS_JOB_CONF_KEY.equals(key)
          || "spark_conf".equals(key)) {
        resolved.put(key, resolveJsonMapValues(value, key));
      } else if (MaintenanceJobTemplates.TASKS_KEY.equals(key)) {
        resolved.put(key, resolveTasksJson(value));
      } else {
        resolved.put(key, MaintenanceAuthConfigs.resolveConfigReference(gravitinoConfig, value));
      }
    }
    applyRestWarehouseDefaultForSubmit(resolved);
    requireIcebergCatalogSettings(resolved);
    return resolved;
  }

  /**
   * Returns a copy of {@code jobConf} with each {@code tasks[]} element stamped with {@code
   * action_id} from {@code claims} (same order). Call after {@link #resolveForSubmit} and before
   * {@code runJob}.
   *
   * @param jobConf resolved runJob map whose {@code tasks[]} lack {@code action_id}
   * @param claims soft-slot claims parallel to {@code tasks[]}
   * @return new map with {@code action_id} applied
   */
  public static Map<String, String> applyActionIdsFromClaims(
      Map<String, String> jobConf, List<OccupancyClaim> claims) {
    Preconditions.checkNotNull(jobConf, "jobConf");
    Preconditions.checkArgument(claims != null && !claims.isEmpty(), "claims must be non-empty");
    String tasksJson = jobConf.get(MaintenanceJobTemplates.TASKS_KEY);
    Preconditions.checkArgument(
        tasksJson != null && !tasksJson.isBlank(),
        "jobConf.%s is required",
        MaintenanceJobTemplates.TASKS_KEY);
    try {
      JsonNode root = JsonUtils.anyFieldMapper().readTree(tasksJson);
      Preconditions.checkArgument(
          root != null && root.isArray(),
          "jobConf.%s must be a JSON array",
          MaintenanceJobTemplates.TASKS_KEY);
      ArrayNode tasks = (ArrayNode) root;
      Preconditions.checkArgument(
          tasks.size() == claims.size(),
          "jobConf tasks size %s must match claims size %s",
          tasks.size(),
          claims.size());
      for (int i = 0; i < tasks.size(); i++) {
        JsonNode task = tasks.get(i);
        Preconditions.checkArgument(
            task != null && task.isObject(), "tasks[%s] must be a JSON object", i);
        long actionId = claims.get(i).actionId();
        Preconditions.checkArgument(
            actionId > 0, "claims[%s].actionId must be positive, got %s", i, actionId);
        ((ObjectNode) task).put(MaintenanceJobTemplates.ACTION_ID_KEY, actionId);
      }
      Map<String, String> out = new LinkedHashMap<>(jobConf);
      out.put(
          MaintenanceJobTemplates.TASKS_KEY, JsonUtils.anyFieldMapper().writeValueAsString(tasks));
      return out;
    } catch (IOException e) {
      throw new IllegalArgumentException(
          "Failed to apply action_id onto jobConf." + MaintenanceJobTemplates.TASKS_KEY, e);
    }
  }

  private String resolveJsonMapValues(String json, String field) {
    Map<String, String> parsed = IcebergSparkConfigUtils.parseFlatJsonMap(json, field);
    Map<String, String> out = new TreeMap<>();
    for (Map.Entry<String, String> entry : parsed.entrySet()) {
      out.put(
          entry.getKey(),
          MaintenanceAuthConfigs.resolveConfigReference(gravitinoConfig, entry.getValue()));
    }
    return writeJson(out, field);
  }

  private String resolveTasksJson(String tasksJson) {
    try {
      JsonNode root = JsonUtils.anyFieldMapper().readTree(tasksJson);
      Preconditions.checkArgument(root != null && root.isArray(), "tasks must be a JSON array");
      for (JsonNode task : root) {
        if (task == null || !task.isObject()) {
          continue;
        }
        JsonNode paramsNode = task.get(MaintenanceJobTemplates.PARAMS_KEY);
        if (paramsNode == null || !paramsNode.isObject()) {
          continue;
        }
        ObjectNode params = (ObjectNode) paramsNode;
        List<String> keys = new ArrayList<>();
        Iterator<String> names = params.fieldNames();
        while (names.hasNext()) {
          keys.add(names.next());
        }
        for (String paramKey : keys) {
          JsonNode value = params.get(paramKey);
          if (value == null || !value.isTextual()) {
            continue;
          }
          params.put(
              paramKey,
              MaintenanceAuthConfigs.resolveConfigReference(gravitinoConfig, value.asText()));
        }
      }
      return JsonUtils.anyFieldMapper().writeValueAsString(root);
    } catch (IOException e) {
      throw new IllegalArgumentException(
          "Failed to resolve " + MaintenanceJobTemplates.TASKS_KEY, e);
    }
  }

  /**
   * Routes Spark native and Iceberg catalog / REST keys from {@code jobOptions} into {@code
   * spark_conf}. Resource / catalog placeholders are applied by {@link
   * IcebergSparkConfigUtils#overlayFlatResourceAndCatalogKeys}.
   */
  private static void routeJobOption(
      Map<String, String> sparkConf, String catalogName, String key, String value) {
    if (IcebergSparkConfigUtils.isFlatResourceOrCatalogKey(key)) {
      return;
    }
    if (key.startsWith(SPARK_SQL_CATALOG_PREFIX)) {
      if (isCurrentCatalogSparkKey(key, catalogName)) {
        sparkConf.put(key, value);
      }
      return;
    }
    if (key.startsWith("spark.")) {
      sparkConf.put(key, value);
      return;
    }
    sparkConf.put(SPARK_SQL_CATALOG_PREFIX + catalogName + "." + key, value);
  }

  /**
   * For REST catalogs, uses the current catalog name as {@code warehouse} unless an explicit {@code
   * spark.sql.catalog.<catalog>.warehouse} was supplied.
   */
  private void applyRestWarehouseDefault(
      Map<String, String> sparkConf,
      String catalogName,
      Map<String, String> jobOptions,
      boolean nestedWarehouse) {
    String catalogPrefix = SPARK_SQL_CATALOG_PREFIX + catalogName;
    if (!isRestCatalogType(sparkConf.get(catalogPrefix + ".type"))) {
      return;
    }
    if (hasExplicitLongWarehouse(jobOptions, catalogPrefix)
        || (nestedWarehouse && !hasShortWarehouse(jobOptions))) {
      return;
    }
    sparkConf.put(catalogPrefix + ".warehouse", catalogName);
  }

  private void applyRestWarehouseDefaultForSubmit(Map<String, String> jobConf) {
    Map<String, String> sparkConf =
        IcebergSparkConfigUtils.parseFlatJsonMap(jobConf.get("spark_conf"), "spark_conf");
    String catalogName = catalogNameFromTasks(jobConf.get(MaintenanceJobTemplates.TASKS_KEY));
    String catalogPrefix = SPARK_SQL_CATALOG_PREFIX + catalogName;
    if (isRestCatalogType(sparkConf.get(catalogPrefix + ".type"))
        && !isNonBlank(sparkConf.get(catalogPrefix + ".warehouse"))) {
      sparkConf.put(catalogPrefix + ".warehouse", catalogName);
      jobConf.put("spark_conf", writeJson(new TreeMap<>(sparkConf), "spark_conf"));
    }
  }

  private boolean isRestCatalogType(@Nullable String typeValue) {
    String resolved = typeValue;
    if (typeValue != null && typeValue.startsWith("gravitino.maintenance.")) {
      resolved = gravitinoConfig.getRawString(typeValue);
    }
    return resolved != null && "rest".equalsIgnoreCase(resolved.trim());
  }

  private static boolean hasExplicitLongWarehouse(
      Map<String, String> jobOptions, String catalogPrefix) {
    return isNonBlank(jobOptions.get(catalogPrefix + ".warehouse"));
  }

  private static boolean hasShortWarehouse(Map<String, String> jobOptions) {
    return isNonBlank(jobOptions.get("warehouse"))
        || isNonBlank(jobOptions.get("warehouse_location"));
  }

  private static boolean isNonBlank(@Nullable String value) {
    return value != null && !value.trim().isEmpty();
  }

  private static String catalogNameFromTasks(@Nullable String tasksJson) {
    Preconditions.checkArgument(
        tasksJson != null && !tasksJson.isBlank(),
        "jobConf.%s is required",
        MaintenanceJobTemplates.TASKS_KEY);
    try {
      JsonNode root = JsonUtils.anyFieldMapper().readTree(tasksJson);
      Preconditions.checkArgument(
          root != null && root.isArray() && root.size() > 0,
          "jobConf.%s must be a non-empty JSON array",
          MaintenanceJobTemplates.TASKS_KEY);
      JsonNode params = root.get(0).get(MaintenanceJobTemplates.PARAMS_KEY);
      JsonNode catalogNode =
          params == null || !params.isObject() ? null : params.get("catalog_name");
      Preconditions.checkArgument(
          catalogNode != null && catalogNode.isTextual() && !catalogNode.asText().isBlank(),
          "tasks[0].params.catalog_name is required");
      return catalogNode.asText();
    } catch (IOException e) {
      throw new IllegalArgumentException(
          "Failed to read catalog_name from " + MaintenanceJobTemplates.TASKS_KEY, e);
    }
  }

  /**
   * Re-applies explicit {@code spark.sql.catalog.*} keys after short-name expansion so a matching
   * long name overrides the expanded short name for the same catalog property.
   */
  private static void overlayExplicitSparkCatalogKeys(
      Map<String, String> sparkConf, Map<String, String> jobOptions, String catalogName) {
    for (Map.Entry<String, String> entry : jobOptions.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (key != null && value != null && isCurrentCatalogSparkKey(key, catalogName)) {
        sparkConf.put(key, value);
      }
    }
  }

  private static void retainCurrentCatalogSparkKeys(
      Map<String, String> sparkConf, String catalogName) {
    sparkConf
        .keySet()
        .removeIf(
            key ->
                key.startsWith(SPARK_SQL_CATALOG_PREFIX)
                    && !isCurrentCatalogSparkKey(key, catalogName));
  }

  private static boolean isCurrentCatalogSparkKey(String key, String catalogName) {
    String catalogKey = SPARK_SQL_CATALOG_PREFIX + catalogName;
    return key.equals(catalogKey) || key.startsWith(catalogKey + ".");
  }

  private Map<String, String> ensureUpdaterCallbackOptions(
      PolicyEntity policy, Map<String, String> overlaid) {
    Map<String, String> updaterOptions = new LinkedHashMap<>();
    if (overlaid != null) {
      updaterOptions.putAll(overlaid);
    }
    updaterOptions.put("metalake", policy.namespace().level(0));
    String gravitinoUri = updaterOptions.get("gravitino_uri");
    if (gravitinoUri == null || gravitinoUri.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "updater_options.gravitino_uri is required for Spark submit; set policy "
              + "updaterOptions.gravitino_uri or gravitino.maintenance.gravitinoAuth.uri");
    }
    return updaterOptions;
  }

  private void putTypedProcedureParams(
      Map<String, String> parameters, @Nullable PolicyContent content) {
    if (content instanceof IcebergDataCompactionContent) {
      IcebergDataCompactionContent compaction = (IcebergDataCompactionContent) content;
      parameters.put(
          IcebergDataCompactionContent.OptionKey.STRATEGY.key(), compaction.rewriteStrategy());
      if (StringUtils.isNotBlank(compaction.sortOrder())) {
        parameters.put(
            IcebergDataCompactionContent.OptionKey.SORT_ORDER_PROCEDURE.key(),
            compaction.sortOrder());
      }
      if (!compaction.rewriteOptions().isEmpty()) {
        parameters.put(
            IcebergDataCompactionContent.OptionKey.OPTIONS.key(),
            writeJson(
                new TreeMap<>(compaction.rewriteOptions()),
                IcebergDataCompactionContent.OptionKey.OPTIONS.key()));
      }
      return;
    }
    if (content instanceof IcebergRewriteManifestsContent) {
      IcebergRewriteManifestsContent rewrite = (IcebergRewriteManifestsContent) content;
      if (rewrite.specId() != null) {
        parameters.put(
            IcebergRewriteManifestsContent.OptionKey.SPEC_ID_RULE.key(),
            Integer.toString(rewrite.specId()));
      }
      if (rewrite.useCaching() != null) {
        parameters.put(
            IcebergRewriteManifestsContent.OptionKey.USE_CACHING_RULE.key(),
            Boolean.toString(rewrite.useCaching()));
      }
      return;
    }
    if (content instanceof IcebergOrphanFileRemovalContent) {
      IcebergOrphanFileRemovalContent orphan = (IcebergOrphanFileRemovalContent) content;
      IcebergOrphanFileRemovalContent.validateOlderThanDays(orphan.olderThanDays());
      parameters.put(
          IcebergOrphanFileRemovalContent.OptionKey.OLDER_THAN.key(),
          Long.toString(orphan.olderThanDays()));
      parameters.put(
          IcebergOrphanFileRemovalContent.OptionKey.DRY_RUN_PROCEDURE.key(),
          Boolean.toString(orphan.dryRun()));
      if (StringUtils.isNotBlank(orphan.location())) {
        parameters.put(IcebergOrphanFileRemovalContent.OptionKey.LOCATION.key(), orphan.location());
      }
      if (orphan.prefixListing() != null) {
        parameters.put(
            IcebergOrphanFileRemovalContent.OptionKey.PREFIX_LISTING_PROCEDURE.key(),
            Boolean.toString(orphan.prefixListing()));
      }
      return;
    }
    if (content instanceof IcebergSnapshotExpirationContent) {
      IcebergSnapshotExpirationContent expire = (IcebergSnapshotExpirationContent) content;
      IcebergSnapshotExpirationContent.validateOlderThanDays(expire.olderThanDays());
      IcebergSnapshotExpirationContent.validateRetainLast(expire.retainLast());
      parameters.put(
          IcebergSnapshotExpirationContent.OptionKey.OLDER_THAN.key(),
          Long.toString(expire.olderThanDays()));
      parameters.put(
          IcebergSnapshotExpirationContent.OptionKey.RETAIN_LAST_PROCEDURE.key(),
          Long.toString(expire.retainLast()));
      parameters.put(
          IcebergSnapshotExpirationContent.OptionKey.STREAM_RESULTS_PROCEDURE.key(),
          Boolean.toString(expire.streamResults()));
    }
  }

  private static PolicyExecutionSpec executionSpec(@Nullable PolicyContent content) {
    if (content instanceof ExecutablePolicyContent) {
      return ((ExecutablePolicyContent) content).executionSpec();
    }
    return PolicyExecutionSpec.empty();
  }

  private static String writeJson(Map<String, ?> map, String field) {
    try {
      return JsonUtils.anyFieldMapper().writeValueAsString(map);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize " + field + " for runJob", e);
    }
  }

  /**
   * Per-policy job configuration produced by {@link #build} for cron-job and commit-job enqueue.
   */
  public static final class PolicyConf {
    private final Map<String, String> parameters;
    private final String updaterOptions;
    @Nullable private final String sparkConf;

    PolicyConf(Map<String, String> parameters, String updaterOptions, @Nullable String sparkConf) {
      this.parameters = Map.copyOf(Preconditions.checkNotNull(parameters, "parameters"));
      this.updaterOptions = Preconditions.checkNotNull(updaterOptions, "updaterOptions");
      this.sparkConf = sparkConf;
    }

    /**
     * @return job parameters; compaction {@code options} is a JSON object string
     */
    public Map<String, String> parameters() {
      return parameters;
    }

    /**
     * @return updater options as a JSON string
     */
    public String updaterOptions() {
      return updaterOptions;
    }

    /**
     * @return Spark conf as a JSON string, or null when not set
     */
    @Nullable
    public String sparkConf() {
      return sparkConf;
    }

    /**
     * Flat map for tests / {@link #resolveForSubmit}.
     *
     * @return parameters, updater options and Spark conf merged into one map
     */
    public Map<String, String> asMap() {
      Map<String, String> out = new LinkedHashMap<>(parameters);
      out.put(MaintenanceJobTemplates.UPDATER_OPTIONS_JOB_CONF_KEY, updaterOptions);
      if (sparkConf != null && !sparkConf.isBlank()) {
        out.put("spark_conf", sparkConf);
      }
      return out;
    }
  }
}
