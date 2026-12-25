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

package org.apache.gravitino.maintenance.optimizer.command;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.job.JobHandle;
import org.apache.gravitino.maintenance.optimizer.common.conf.OptimizerConfig;
import org.apache.gravitino.maintenance.optimizer.common.util.GravitinoClientUtils;
import org.apache.gravitino.maintenance.optimizer.common.util.IcebergSparkConfigUtils;
import org.apache.gravitino.maintenance.optimizer.common.util.IdentifierUtils;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.secret.SecretPropertyUtils;

/**
 * Handles CLI command {@code submit-update-stats-job} for submitting built-in Iceberg update stats
 * jobs directly from optimizer CLI.
 */
public class SubmitUpdateStatsJobCommand implements OptimizerCommandExecutor {

  private static final String JOB_TEMPLATE_NAME = "builtin-iceberg-update-stats";
  private static final String DEFAULT_UPDATE_MODE = "all";
  private static final String OPTION_UPDATER_OPTIONS = "updater-options";
  private static final String OPTION_SPARK_CONF = "spark-conf";
  private static final String OPTION_OPTIONS = "options";
  private static final String SPARK_SQL_CATALOG_PREFIX = "spark.sql.catalog.";
  private static final String ICEBERG_SPARK_CATALOG_IMPL = "org.apache.iceberg.spark.SparkCatalog";
  private static final String REDACTED = "******";

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Override
  public void execute(OptimizerCommandContext context) throws Exception {
    Map<String, String> submitterConfigs = context.optimizerEnv().config().jobSubmitterConfigs();

    String updateMode =
        parseUpdateMode(
            resolveScalarOption(context.updateMode(), submitterConfigs.get("update_mode")));

    String updaterOptionsJson =
        resolveJsonOption(context.updaterOptions(), submitterConfigs.get("updater_options"));
    String sparkConfJson =
        resolveJsonOption(context.sparkConf(), submitterConfigs.get("spark_conf"));
    String explicitOptionsJson =
        resolveJsonOption(context.options(), submitterConfigs.get(OPTION_OPTIONS));
    Map<String, String> explicitOptions =
        explicitOptionsJson == null
            ? null
            : IcebergSparkConfigUtils.parseFlatJsonMap(explicitOptionsJson, OPTION_OPTIONS);

    Map<String, String> updaterOptions =
        IcebergSparkConfigUtils.parseFlatJsonMap(updaterOptionsJson, OPTION_UPDATER_OPTIONS);
    validateUpdaterOptions(updateMode, updaterOptions);
    // Resolve separator before parsing identifiers so Spark-physical catalog.a.b.t can be mapped.
    String schemaSeparator =
        GravitinoClientUtils.fetchSchemaSeparator(updaterOptions.get("gravitino_uri"));

    List<TableTarget> tableTargets =
        parseTableTargets(
            context.identifiers(),
            context.optimizerEnv().config().get(OptimizerConfig.GRAVITINO_DEFAULT_CATALOG_CONFIG),
            schemaSeparator);

    Map<String, String> sparkConfigs =
        normalizeSparkConfigs(
            tableTargets,
            IcebergSparkConfigUtils.parseFlatJsonMap(sparkConfJson, OPTION_SPARK_CONF));

    validateSparkConfigs(tableTargets, sparkConfigs);
    // The job ignores the master of spark_conf, as spark-submit decides it, so say where it goes.
    if (StringUtils.isNotBlank(sparkConfigs.get(IcebergSparkConfigUtils.SPARK_MASTER_KEY))) {
      context
          .output()
          .printf(
              "WARN: %s=%s in the Spark configurations is ignored by the job. Set %sspark_master"
                  + " instead.%n",
              IcebergSparkConfigUtils.SPARK_MASTER_KEY,
              sparkConfigs.get(IcebergSparkConfigUtils.SPARK_MASTER_KEY),
              OptimizerConfig.JOB_SUBMITTER_CONFIG_PREFIX);
    }

    boolean dryRun = context.dryRun();
    if (dryRun && explicitOptions != null) {
      printDryRunJobs(
          context,
          tableTargets,
          updateMode,
          updaterOptions,
          sparkConfigs,
          submitterConfigs,
          schemaSeparator,
          explicitOptions);
      return;
    }

    try (GravitinoClient client =
        GravitinoClientUtils.createClient(context.optimizerEnv(), updaterOptions)) {
      int submitted = 0;
      for (TableTarget tableTarget : tableTargets) {
        Map<String, String> options =
            explicitOptions != null
                ? explicitOptions
                : resolvePolicyRewriteOptions(client, tableTarget);
        Map<String, String> jobConfig =
            buildJobConfig(
                tableTarget,
                updateMode,
                updaterOptions,
                sparkConfigs,
                submitterConfigs,
                schemaSeparator,
                options);
        if (dryRun) {
          context
              .output()
              .printf(
                  "DRY-RUN: identifier=%s jobTemplate=%s jobConfig=%s%n",
                  tableTarget.fullIdentifier, JOB_TEMPLATE_NAME, redactJobConfigForLog(jobConfig));
          continue;
        }
        JobHandle jobHandle = client.runJob(JOB_TEMPLATE_NAME, jobConfig);
        submitted++;
        context
            .output()
            .printf(
                "SUBMIT: identifier=%s jobTemplate=%s jobId=%s jobConfig=%s%n",
                tableTarget.fullIdentifier,
                JOB_TEMPLATE_NAME,
                jobHandle.jobId(),
                redactJobConfigForLog(jobConfig));
      }
      if (dryRun) {
        context
            .output()
            .printf("SUMMARY: submit-update-stats-job total=%d dryRun=true%n", tableTargets.size());
      } else {
        context
            .output()
            .printf(
                "SUMMARY: submit-update-stats-job total=%d submitted=%d dryRun=false%n",
                tableTargets.size(), submitted);
      }
    }
  }

  private static void printDryRunJobs(
      OptimizerCommandContext context,
      List<TableTarget> tableTargets,
      String updateMode,
      Map<String, String> updaterOptions,
      Map<String, String> sparkConfigs,
      Map<String, String> submitterConfigs,
      String schemaSeparator,
      Map<String, String> options) {
    for (TableTarget tableTarget : tableTargets) {
      Map<String, String> jobConfig =
          buildJobConfig(
              tableTarget,
              updateMode,
              updaterOptions,
              sparkConfigs,
              submitterConfigs,
              schemaSeparator,
              options);
      context
          .output()
          .printf(
              "DRY-RUN: identifier=%s jobTemplate=%s jobConfig=%s%n",
              tableTarget.fullIdentifier, JOB_TEMPLATE_NAME, redactJobConfigForLog(jobConfig));
    }
    context
        .output()
        .printf("SUMMARY: submit-update-stats-job total=%d dryRun=true%n", tableTargets.size());
  }

  private static Map<String, String> buildJobConfig(
      TableTarget tableTarget,
      String updateMode,
      Map<String, String> updaterOptions,
      Map<String, String> sparkConfigs,
      Map<String, String> submitterConfigs,
      String schemaSeparator,
      @Nullable Map<String, String> options) {
    Map<String, String> jobConfig = new LinkedHashMap<>();
    jobConfig.put("catalog_name", tableTarget.catalogName);
    jobConfig.putAll(
        IcebergSparkConfigUtils.resolveTemplateSparkPlaceholders(
            tableTarget.catalogName, sparkConfigs, submitterConfigs));
    jobConfig.put(
        "table_identifier",
        IdentifierUtils.toSparkTableIdentifier(
            NameIdentifier.of(
                tableTarget.catalogName, tableTarget.schemaName, tableTarget.tableName),
            schemaSeparator));
    jobConfig.put("update_mode", updateMode);
    jobConfig.put("updater_options", toCanonicalJson(updaterOptions));
    jobConfig.put("spark_conf", toCanonicalJson(sparkConfigs));
    if (options != null && !options.isEmpty()) {
      jobConfig.put(OPTION_OPTIONS, toCanonicalJson(options));
    }
    return jobConfig;
  }

  @Nullable
  static Map<String, String> resolvePolicyRewriteOptions(
      GravitinoClient client, TableTarget tableTarget) {
    try {
      Table table =
          client
              .loadCatalog(tableTarget.catalogName)
              .asTableCatalog()
              .loadTable(NameIdentifier.of(tableTarget.schemaName, tableTarget.tableName));
      for (Policy policy : table.supportsPolicies().listPolicyInfos()) {
        if (policy != null
            && policy.enabled()
            && policy.content() instanceof IcebergDataCompactionContent) {
          Map<String, String> rewriteOptions =
              ((IcebergDataCompactionContent) policy.content()).rewriteOptions();
          return rewriteOptions == null || rewriteOptions.isEmpty()
              ? null
              : Collections.unmodifiableMap(new LinkedHashMap<>(rewriteOptions));
        }
      }
    } catch (RuntimeException ignored) {
      // Stats collection still runs with the job default when policy lookup is unavailable.
    }
    return null;
  }

  /**
   * Returns a copy of {@code jobConfig} safe for logging. Sensitive fields inside {@code
   * updater_options} and {@code spark_conf} JSON maps are replaced with {@code ******}, using the
   * same keyword substring matching as {@link SecretPropertyUtils#isSensitivePropertyKey}.
   */
  static Map<String, String> redactJobConfigForLog(Map<String, String> jobConfig) {
    if (jobConfig == null || jobConfig.isEmpty()) {
      return jobConfig;
    }
    Map<String, String> redacted = new LinkedHashMap<>(jobConfig);
    redactJsonMapField(redacted, "updater_options");
    redactJsonMapField(redacted, "spark_conf");
    return redacted;
  }

  private static void redactJsonMapField(Map<String, String> jobConfig, String fieldName) {
    String json = jobConfig.get(fieldName);
    if (StringUtils.isBlank(json)) {
      return;
    }
    try {
      Map<String, String> parsed =
          MAPPER.readValue(json, new TypeReference<Map<String, String>>() {});
      Map<String, String> safe = new LinkedHashMap<>();
      for (Map.Entry<String, String> entry : parsed.entrySet()) {
        if (SecretPropertyUtils.isSensitivePropertyKey(entry.getKey())) {
          safe.put(entry.getKey(), REDACTED);
        } else {
          safe.put(entry.getKey(), entry.getValue());
        }
      }
      jobConfig.put(fieldName, toCanonicalJson(safe));
    } catch (Exception ignored) {
      // Keep the original value if JSON cannot be parsed for display.
    }
  }

  private static String resolveScalarOption(String cliValue, String confValue) {
    if (StringUtils.isNotBlank(cliValue)) {
      return cliValue.trim();
    }
    return StringUtils.isBlank(confValue) ? null : confValue.trim();
  }

  private static String resolveJsonOption(String cliValue, String confValue) {
    if (StringUtils.isNotBlank(cliValue)) {
      return cliValue.trim();
    }
    return StringUtils.isBlank(confValue) ? null : confValue.trim();
  }

  private static String parseUpdateMode(String value) {
    String normalized =
        StringUtils.isBlank(value) ? DEFAULT_UPDATE_MODE : value.trim().toLowerCase(Locale.ROOT);
    Preconditions.checkArgument(
        "stats".equals(normalized) || "metrics".equals(normalized) || "all".equals(normalized),
        "Invalid --update-mode: %s. Supported values are: stats, metrics, all",
        value);
    return normalized;
  }

  /**
   * Parses {@code --identifiers} into catalog/schema/table targets.
   *
   * <ul>
   *   <li>{@code schema.table} (2 levels) with default catalog — schema may contain the external
   *       separator (e.g. {@code a|b.events})
   *   <li>{@code catalog.schema.table} (3 levels) — Gravitino form; schema may contain the
   *       separator
   *   <li>{@code catalog.ns1.ns2....table} (4+ levels) — Spark-physical form; intermediate levels
   *       are joined with {@code schemaSeparator} into the Gravitino schema name
   * </ul>
   *
   * @param identifiers raw CLI identifiers
   * @param defaultCatalog default catalog for {@code schema.table} form
   * @param schemaSeparator server {@code gravitino.schema.separator}
   * @return parsed targets
   */
  @VisibleForTesting
  static List<TableTarget> parseTableTargets(
      String[] identifiers, String defaultCatalog, String schemaSeparator) {
    Preconditions.checkArgument(
        identifiers != null && identifiers.length > 0,
        "Missing required option --identifiers for command 'submit-update-stats-job'");
    Preconditions.checkArgument(
        StringUtils.isNotBlank(schemaSeparator), "schemaSeparator must not be blank");

    List<TableTarget> tableTargets = new ArrayList<>();
    for (String rawIdentifier : identifiers) {
      Preconditions.checkArgument(
          StringUtils.isNotBlank(rawIdentifier), "--identifiers contains blank identifier");
      String trimmed = rawIdentifier.trim();
      String[] levels = trimmed.split("\\.", -1);
      if (levels.length == 3) {
        tableTargets.add(
            new TableTarget(
                trimmed,
                requireNonBlank(levels[0], "catalog"),
                requireNonBlank(levels[1], "schema"),
                requireNonBlank(levels[2], "table")));
      } else if (levels.length == 2) {
        Preconditions.checkArgument(
            StringUtils.isNotBlank(defaultCatalog),
            "Identifier '%s' uses schema.table format, but %s is not configured",
            rawIdentifier,
            OptimizerConfig.GRAVITINO_DEFAULT_CATALOG);
        tableTargets.add(
            new TableTarget(
                defaultCatalog.trim() + "." + trimmed,
                defaultCatalog.trim(),
                requireNonBlank(levels[0], "schema"),
                requireNonBlank(levels[1], "table")));
      } else if (levels.length > 3) {
        // Spark-physical catalog.a.b....table → Gravitino catalog / a|b|... / table
        String catalog = requireNonBlank(levels[0], "catalog");
        NameIdentifier gravitino =
            IdentifierUtils.fromSparkTableIdentifier(
                catalog, trimmed.substring(catalog.length() + 1), schemaSeparator);
        tableTargets.add(
            new TableTarget(
                gravitino.toString(), catalog, gravitino.namespace().level(1), gravitino.name()));
      } else {
        throw new IllegalArgumentException(
            String.format(
                Locale.ROOT,
                "Identifier '%s' is invalid. Use catalog.schema.table, schema.table, or"
                    + " Spark-physical catalog.ns...table",
                rawIdentifier));
      }
    }
    return tableTargets;
  }

  private static String requireNonBlank(String value, String levelName) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(value), "%s in identifier cannot be blank", levelName);
    return value.trim();
  }

  private static void validateUpdaterOptions(
      String updateMode, Map<String, String> updaterOptions) {
    String gravitinoUri = StringUtils.trimToNull(updaterOptions.get("gravitino_uri"));
    Preconditions.checkArgument(
        StringUtils.isNotBlank(gravitinoUri),
        "Option --updater-options (or config key "
            + OptimizerConfig.JOB_SUBMITTER_CONFIG_PREFIX
            + "updater_options) "
            + "must contain 'gravitino_uri'");
    GravitinoClientUtils.requireJdbcMetricsConfigIfNeeded(updateMode, updaterOptions);
    if (!"stats".equals(updateMode) && !"all".equals(updateMode)) {
      return;
    }
    String metalake = StringUtils.trimToNull(updaterOptions.get("metalake"));
    Preconditions.checkArgument(
        StringUtils.isNotBlank(metalake),
        "Option --updater-options (or config key "
            + OptimizerConfig.JOB_SUBMITTER_CONFIG_PREFIX
            + "updater_options) "
            + "must contain 'metalake' when update_mode is stats or all");
  }

  private static void validateSparkConfigs(
      List<TableTarget> tableTargets, Map<String, String> sparkConfigs) {
    Preconditions.checkArgument(
        !sparkConfigs.isEmpty(),
        "Missing spark config. Set --spark-conf or "
            + "gravitino.optimizer.jobSubmitterConfig.spark_conf in the config file");

    for (TableTarget tableTarget : tableTargets) {
      IcebergSparkConfigUtils.validateSparkConfigsForCatalog(
          sparkConfigs, tableTarget.catalogName, tableTarget.fullIdentifier);
    }
  }

  /**
   * Fill Spark/Iceberg defaults that are already defined in built-in template configs so users do
   * not need to repeat them in --spark-conf.
   */
  private static Map<String, String> normalizeSparkConfigs(
      List<TableTarget> tableTargets, Map<String, String> sparkConfigs) {
    Map<String, String> normalized = new LinkedHashMap<>(sparkConfigs);

    for (TableTarget tableTarget : tableTargets) {
      normalized.putIfAbsent(
          SPARK_SQL_CATALOG_PREFIX + tableTarget.catalogName, ICEBERG_SPARK_CATALOG_IMPL);
    }

    return normalized;
  }

  private static String toCanonicalJson(Map<String, String> options) {
    try {
      return MAPPER.writeValueAsString(new TreeMap<>(options == null ? Map.of() : options));
    } catch (Exception e) {
      throw new IllegalStateException("Failed to serialize options as JSON", e);
    }
  }

  @VisibleForTesting
  static final class TableTarget {
    final String fullIdentifier;
    final String catalogName;
    final String schemaName;
    final String tableName;

    TableTarget(String fullIdentifier, String catalogName, String schemaName, String tableName) {
      this.fullIdentifier = fullIdentifier;
      this.catalogName = catalogName;
      this.schemaName = schemaName;
      this.tableName = tableName;
    }
  }
}
