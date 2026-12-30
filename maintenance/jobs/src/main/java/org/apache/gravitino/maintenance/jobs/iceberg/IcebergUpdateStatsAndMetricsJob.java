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
package org.apache.gravitino.maintenance.jobs.iceberg;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.job.JobTemplateProvider;
import org.apache.gravitino.job.SparkJobTemplate;
import org.apache.gravitino.maintenance.jobs.BuiltInJob;
import org.apache.gravitino.maintenance.optimizer.api.common.MetricPoint;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionEntry;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionPath;
import org.apache.gravitino.maintenance.optimizer.api.common.StatisticEntry;
import org.apache.gravitino.maintenance.optimizer.api.updater.MetricsUpdater;
import org.apache.gravitino.maintenance.optimizer.api.updater.StatisticsUpdater;
import org.apache.gravitino.maintenance.optimizer.common.OptimizerEnv;
import org.apache.gravitino.maintenance.optimizer.common.PartitionEntryImpl;
import org.apache.gravitino.maintenance.optimizer.common.StatisticEntryImpl;
import org.apache.gravitino.maintenance.optimizer.common.conf.OptimizerConfig;
import org.apache.gravitino.maintenance.optimizer.common.util.GravitinoClientUtils;
import org.apache.gravitino.maintenance.optimizer.common.util.IcebergSparkConfigUtils;
import org.apache.gravitino.maintenance.optimizer.common.util.IdentifierUtils;
import org.apache.gravitino.maintenance.optimizer.common.util.ProviderUtils;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.stats.StatisticValues;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Built-in job for computing Iceberg table file statistics and persisting them to Gravitino. */
public class IcebergUpdateStatsAndMetricsJob implements BuiltInJob {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergUpdateStatsAndMetricsJob.class);

  private static final String NAME =
      JobTemplateProvider.BUILTIN_NAME_PREFIX + "iceberg-update-stats";
  private static final String VERSION = "v8";
  private static final String DEFAULT_STATISTICS_UPDATER = "gravitino-statistics-updater";
  private static final String DEFAULT_METRICS_UPDATER = "gravitino-metrics-updater";
  private static final long SMALL_FILE_THRESHOLD_BYTES = 32L * 1024 * 1024;
  private static final String DEFAULT_UPDATE_MODE = UpdateMode.ALL.modeName;
  private static final String CUSTOM_STAT_PREFIX = "custom-";

  @Override
  public SparkJobTemplate jobTemplate() {
    return SparkJobTemplate.builder()
        .withName(NAME)
        .withComment(
            "Built-in Iceberg update stats job template for computing datafile MSE and file metrics")
        .withExecutable(resolveExecutable(IcebergUpdateStatsAndMetricsJob.class))
        .withClassName(IcebergUpdateStatsAndMetricsJob.class.getName())
        .withArguments(buildArguments())
        .withConfigs(buildSparkConfigs())
        .withCustomFields(
            Collections.singletonMap(JobTemplateProvider.PROPERTY_VERSION_KEY, VERSION))
        .build();
  }

  /** Main entry point. */
  public static void main(String[] args) {
    Map<String, String> argMap = parseArguments(args);
    String catalogName = argMap.get("catalog");
    String tableIdentifier = argMap.get("table");
    UpdateMode updateMode = parseUpdateMode(argMap.get("update-mode"));
    String optionsJson = argMap.get("options");
    long targetFileSizeBytes = IcebergJobUtils.resolveTargetFileSizeBytes(optionsJson);
    long minFileSizeBytes = IcebergJobUtils.resolveMinFileSizeBytes(optionsJson);
    long maxFileSizeBytes = IcebergJobUtils.resolveMaxFileSizeBytes(optionsJson);

    if (catalogName == null || tableIdentifier == null) {
      System.err.println("Error: --catalog and --table are required arguments");
      printUsage();
      System.exit(1);
    }

    Map<String, String> updaterOptions =
        parseJsonOptions(argMap.get("updater-options"), "updater-options");
    String sparkConfJson = argMap.get("spark-conf");

    SparkSession.Builder sparkBuilder =
        SparkSession.builder().appName("Gravitino Built-in Iceberg Update Stats");

    if (sparkConfJson != null && !sparkConfJson.isEmpty()) {
      Map<String, String> customConfigs = parseCustomSparkConfigs(sparkConfJson);
      for (Map.Entry<String, String> entry : customConfigs.entrySet()) {
        sparkBuilder.config(entry.getKey(), entry.getValue());
      }
    }

    SparkSession spark = sparkBuilder.getOrCreate();
    IcebergJobUtils.requireIcebergSparkRuntimeOrExit(spark);
    StatisticsUpdater statisticsUpdater = null;
    MetricsUpdater metricsUpdater = null;
    try {
      Map<String, String> optimizerProperties =
          GravitinoClientUtils.normalizeUpdaterConnectionOptions(updaterOptions);
      GravitinoClientUtils.requireGravitinoUri(optimizerProperties);
      GravitinoClientUtils.requireJdbcMetricsConfigIfNeeded(
          updateMode.modeName, optimizerProperties);
      String schemaSeparator =
          GravitinoClientUtils.fetchSchemaSeparator(
              optimizerProperties.get(OptimizerConfig.GRAVITINO_URI));
      if (updateMode.updateStats) {
        String statisticsUpdaterName =
            updaterOptions.getOrDefault("statistics_updater", DEFAULT_STATISTICS_UPDATER).trim();
        statisticsUpdater =
            createStatisticsUpdater(
                statisticsUpdaterName, requireGravitinoConfig(optimizerProperties));
      }
      if (updateMode.updateMetrics) {
        String metricsUpdaterName =
            updaterOptions.getOrDefault("metrics_updater", DEFAULT_METRICS_UPDATER).trim();
        metricsUpdater = createMetricsUpdater(metricsUpdaterName, optimizerProperties);
      }

      updateStatistics(
          spark,
          statisticsUpdater,
          metricsUpdater,
          updateMode,
          catalogName,
          tableIdentifier,
          schemaSeparator,
          targetFileSizeBytes,
          minFileSizeBytes,
          maxFileSizeBytes);
    } catch (Exception e) {
      LOG.error("Failed to update Iceberg statistics/metrics", e);
      System.exit(1);
    } finally {
      if (statisticsUpdater != null) {
        try {
          statisticsUpdater.close();
        } catch (Exception e) {
          LOG.warn("Failed to close statistics updater", e);
        }
      }
      if (metricsUpdater != null) {
        try {
          metricsUpdater.close();
        } catch (Exception e) {
          LOG.warn("Failed to close metrics updater", e);
        }
      }
      spark.stop();
    }
  }

  @VisibleForTesting
  static void updateStatistics(
      SparkSession spark,
      StatisticsUpdater statisticsUpdater,
      MetricsUpdater metricsUpdater,
      UpdateMode updateMode,
      String catalogName,
      String tableIdentifier,
      String schemaSeparator) {
    updateStatistics(
        spark,
        statisticsUpdater,
        metricsUpdater,
        updateMode,
        catalogName,
        tableIdentifier,
        schemaSeparator,
        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES);
  }

  @VisibleForTesting
  static void updateStatistics(
      SparkSession spark,
      StatisticsUpdater statisticsUpdater,
      MetricsUpdater metricsUpdater,
      UpdateMode updateMode,
      String catalogName,
      String tableIdentifier,
      String schemaSeparator,
      long targetFileSizeBytes) {
    updateStatistics(
        spark,
        statisticsUpdater,
        metricsUpdater,
        updateMode,
        catalogName,
        tableIdentifier,
        schemaSeparator,
        targetFileSizeBytes,
        IcebergDataCompactionContent.defaultMinFileSizeBytes(targetFileSizeBytes),
        IcebergDataCompactionContent.defaultMaxFileSizeBytes(targetFileSizeBytes));
  }

  @VisibleForTesting
  static void updateStatistics(
      SparkSession spark,
      StatisticsUpdater statisticsUpdater,
      MetricsUpdater metricsUpdater,
      UpdateMode updateMode,
      String catalogName,
      String tableIdentifier,
      String schemaSeparator,
      long targetFileSizeBytes,
      long minFileSizeBytes,
      long maxFileSizeBytes) {
    Objects.requireNonNull(updateMode, "updateMode must not be null");
    if (targetFileSizeBytes <= 0) {
      throw new IllegalArgumentException("target-file-size-bytes must be a positive long");
    }
    if (minFileSizeBytes <= 0 || maxFileSizeBytes <= 0) {
      throw new IllegalArgumentException(
          "min-file-size-bytes and max-file-size-bytes must be positive longs");
    }

    if (updateMode.updateStats && statisticsUpdater == null) {
      throw new IllegalArgumentException(
          "Statistics updater must be configured when update_mode is stats or all");
    }

    if (updateMode.updateMetrics && metricsUpdater == null) {
      throw new IllegalArgumentException(
          "Metrics updater must be configured when update_mode is metrics or all");
    }

    NameIdentifier gravitinoTableIdentifier =
        IdentifierUtils.fromSparkTableIdentifier(catalogName, tableIdentifier, schemaSeparator);
    long metricTimestamp = System.currentTimeMillis() / 1000L;
    boolean partitioned = isPartitionedTable(spark, catalogName, tableIdentifier);
    if (partitioned) {
      String sql =
          buildPartitionStatsSql(
              catalogName,
              tableIdentifier,
              targetFileSizeBytes,
              minFileSizeBytes,
              maxFileSizeBytes);
      Row[] rows = (Row[]) spark.sql(sql).collect();
      Map<PartitionPath, List<StatisticEntry<?>>> partitionStatistics = new LinkedHashMap<>();
      List<MetricPoint> tableAndPartitionMetrics = new ArrayList<>();
      for (Row row : rows) {
        PartitionPath partitionPath = toPartitionPath(row.getAs("partition"));
        List<StatisticEntry<?>> statistics = toStatistics(row);
        if (updateMode.updateStats) {
          partitionStatistics.put(partitionPath, statistics);
        }
        if (updateMode.updateMetrics) {
          tableAndPartitionMetrics.addAll(
              toPartitionMetricPoints(
                  gravitinoTableIdentifier, partitionPath, statistics, metricTimestamp));
        }
      }

      if (updateMode.updateStats) {
        statisticsUpdater.updatePartitionStatistics(gravitinoTableIdentifier, partitionStatistics);
      }

      if (updateMode.updateMetrics && !tableAndPartitionMetrics.isEmpty()) {
        metricsUpdater.updateTableAndPartitionMetrics(tableAndPartitionMetrics);
      }

      LOG.info(
          "Updated partition data in mode {} for {} partitions on {}",
          updateMode.modeName,
          rows.length,
          gravitinoTableIdentifier);
    } else {
      String sql =
          buildTableStatsSql(
              catalogName,
              tableIdentifier,
              targetFileSizeBytes,
              minFileSizeBytes,
              maxFileSizeBytes);
      Row[] rows = (Row[]) spark.sql(sql).collect();
      List<StatisticEntry<?>> tableStatistics =
          rows.length == 0 ? Collections.emptyList() : toStatistics(rows[0]);

      if (updateMode.updateStats) {
        statisticsUpdater.updateTableStatistics(gravitinoTableIdentifier, tableStatistics);
      }

      if (updateMode.updateMetrics && !tableStatistics.isEmpty()) {
        metricsUpdater.updateTableAndPartitionMetrics(
            toTableMetricPoints(gravitinoTableIdentifier, tableStatistics, metricTimestamp));
      }

      LOG.info(
          "Updated table data in mode {} with {} metrics on {}",
          updateMode.modeName,
          tableStatistics.size(),
          gravitinoTableIdentifier);
    }
  }

  @VisibleForTesting
  static String buildTableStatsSql(String catalogName, String tableIdentifier) {
    return buildTableStatsSql(
        catalogName, tableIdentifier, IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES);
  }

  @VisibleForTesting
  static String buildTableStatsSql(
      String catalogName, String tableIdentifier, long targetFileSizeBytes) {
    return buildTableStatsSql(
        catalogName,
        tableIdentifier,
        targetFileSizeBytes,
        IcebergDataCompactionContent.defaultMinFileSizeBytes(targetFileSizeBytes),
        IcebergDataCompactionContent.defaultMaxFileSizeBytes(targetFileSizeBytes));
  }

  @VisibleForTesting
  static String buildTableStatsSql(
      String catalogName,
      String tableIdentifier,
      long targetFileSizeBytes,
      long minFileSizeBytes,
      long maxFileSizeBytes) {
    String filesTable = buildFilesTableIdentifier(catalogName, tableIdentifier);
    return "SELECT "
        + statsSelectList(targetFileSizeBytes, minFileSizeBytes, maxFileSizeBytes)
        + "FROM "
        + filesTable;
  }

  @VisibleForTesting
  static String buildPartitionStatsSql(String catalogName, String tableIdentifier) {
    return buildPartitionStatsSql(
        catalogName, tableIdentifier, IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES);
  }

  @VisibleForTesting
  static String buildPartitionStatsSql(
      String catalogName, String tableIdentifier, long targetFileSizeBytes) {
    return buildPartitionStatsSql(
        catalogName,
        tableIdentifier,
        targetFileSizeBytes,
        IcebergDataCompactionContent.defaultMinFileSizeBytes(targetFileSizeBytes),
        IcebergDataCompactionContent.defaultMaxFileSizeBytes(targetFileSizeBytes));
  }

  @VisibleForTesting
  static String buildPartitionStatsSql(
      String catalogName,
      String tableIdentifier,
      long targetFileSizeBytes,
      long minFileSizeBytes,
      long maxFileSizeBytes) {
    String filesTable = buildFilesTableIdentifier(catalogName, tableIdentifier);
    return "SELECT "
        + "partition, "
        + statsSelectList(targetFileSizeBytes, minFileSizeBytes, maxFileSizeBytes)
        + "FROM "
        + filesTable
        + " GROUP BY partition";
  }

  private static String statsSelectList(
      long targetFileSizeBytes, long minFileSizeBytes, long maxFileSizeBytes) {
    String rewriteEligible =
        "content = 0 AND (file_size_in_bytes < "
            + minFileSizeBytes
            + " OR file_size_in_bytes > "
            + maxFileSizeBytes
            + ")";
    return "COUNT(*) AS `file-number`, "
        + "SUM(CASE WHEN content = 0 THEN 1 ELSE 0 END) AS `data-file-number`, "
        + "SUM(CASE WHEN content = 0 THEN file_size_in_bytes ELSE 0 END) AS `data-total-size`, "
        + "SUM(CASE WHEN content = 0 AND file_size_in_bytes < "
        + SMALL_FILE_THRESHOLD_BYTES
        + " THEN 1 ELSE 0 END) AS `data-small-number`, "
        + "AVG(CASE WHEN content = 0 THEN file_size_in_bytes END) AS `data-avg-size`, "
        + "SUM(CASE WHEN "
        + rewriteEligible
        + " THEN 1 ELSE 0 END) AS `rewrite-file-number`, "
        + "SUM(CASE WHEN "
        + rewriteEligible
        + " THEN file_size_in_bytes ELSE 0 END) AS `rewrite-total-size`, "
        + "SUM(CASE WHEN content = 1 THEN 1 ELSE 0 END) AS `position-delete-file-number`, "
        + "SUM(CASE WHEN content = 2 THEN 1 ELSE 0 END) AS `equality-delete-file-number`, "
        + "SUM(CASE WHEN content IN (1, 2) THEN 1 ELSE 0 END) AS `delete-file-number`, "
        + "SUM(CASE WHEN file_size_in_bytes < "
        + SMALL_FILE_THRESHOLD_BYTES
        + " THEN 1 ELSE 0 END) AS `small-file-number`, "
        + "AVG(CASE WHEN content = 0 THEN POWER("
        + targetFileSizeBytes
        + " - LEAST("
        + targetFileSizeBytes
        + ", file_size_in_bytes), 2) ELSE NULL END) AS `data-file-mse`, "
        + "AVG(file_size_in_bytes) AS `avg-file-size`, "
        + "SUM(file_size_in_bytes) AS `total-file-size` ";
  }

  @VisibleForTesting
  static boolean isPartitionedTable(
      SparkSession spark, String catalogName, String tableIdentifier) {
    StructType filesSchema =
        spark.table(buildFilesTableIdentifier(catalogName, tableIdentifier)).schema();
    if (!Arrays.asList(filesSchema.fieldNames()).contains("partition")) {
      return false;
    }
    StructField partitionField = filesSchema.apply("partition");
    if (!(partitionField.dataType() instanceof StructType)) {
      return false;
    }
    return ((StructType) partitionField.dataType()).fields().length > 0;
  }

  @VisibleForTesting
  static List<StatisticEntry<?>> toStatistics(Row row) {
    List<StatisticEntry<?>> statistics = new ArrayList<>();
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "file-number",
            StatisticValues.longValue(toLongValue(row, "file-number"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "data-file-number",
            StatisticValues.longValue(toLongValue(row, "data-file-number"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "data-total-size",
            StatisticValues.longValue(toLongValue(row, "data-total-size"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "data-small-number",
            StatisticValues.longValue(toLongValue(row, "data-small-number"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "data-avg-size",
            StatisticValues.doubleValue(toDoubleValue(row, "data-avg-size"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "rewrite-file-number",
            StatisticValues.longValue(toLongValue(row, "rewrite-file-number"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "rewrite-total-size",
            StatisticValues.longValue(toLongValue(row, "rewrite-total-size"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "position-delete-file-number",
            StatisticValues.longValue(toLongValue(row, "position-delete-file-number"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "equality-delete-file-number",
            StatisticValues.longValue(toLongValue(row, "equality-delete-file-number"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "delete-file-number",
            StatisticValues.longValue(toLongValue(row, "delete-file-number"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "small-file-number",
            StatisticValues.longValue(toLongValue(row, "small-file-number"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "data-file-mse",
            StatisticValues.doubleValue(toDoubleValue(row, "data-file-mse"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "avg-file-size",
            StatisticValues.doubleValue(toDoubleValue(row, "avg-file-size"))));
    statistics.add(
        new StatisticEntryImpl<>(
            CUSTOM_STAT_PREFIX + "total-file-size",
            StatisticValues.longValue(toLongValue(row, "total-file-size"))));
    return statistics;
  }

  @VisibleForTesting
  static PartitionPath toPartitionPath(Row partitionRow) {
    StructType partitionSchema = partitionRow.schema();
    List<PartitionEntry> entries = new ArrayList<>(partitionSchema.fields().length);
    for (int i = 0; i < partitionSchema.fields().length; i++) {
      String name = partitionSchema.fields()[i].name();
      Object value = partitionRow.get(i);
      if (value == null) {
        throw new IllegalArgumentException(
            String.format(Locale.ROOT, "Partition value for column '%s' is null", name));
      }
      // Spark/Iceberg partition fields keep transform-native values (years/months/hours as
      // Iceberg ints, days as DateType → ISO via String.valueOf). Do not reinterpret here.
      entries.add(new PartitionEntryImpl(name, String.valueOf(value)));
    }
    return PartitionPath.of(entries);
  }

  @VisibleForTesting
  static Map<String, String> parseArguments(String[] args) {
    Map<String, String> argMap = new HashMap<>();
    for (int i = 0; i < args.length; i++) {
      if (args[i].startsWith("--")) {
        String key = args[i].substring(2);
        if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
          String value = args[i + 1];
          if (value != null && !value.trim().isEmpty()) {
            argMap.put(key, value);
          }
          i++;
        }
      }
    }
    return argMap;
  }

  @VisibleForTesting
  static Map<String, String> parseCustomSparkConfigs(String sparkConfJson) {
    return IcebergJobUtils.filterCustomSparkConfigs(parseJsonOptions(sparkConfJson, "spark-conf"));
  }

  /**
   * Parse a flat JSON option map and report parse errors with the real CLI flag name.
   *
   * @param json JSON string; null or empty yields an empty map
   * @param optionName CLI flag name without {@code --} (for example {@code updater-options})
   * @return parsed flat string map
   */
  @VisibleForTesting
  static Map<String, String> parseJsonOptions(String json, String optionName) {
    if (json == null || json.isEmpty()) {
      return new HashMap<>();
    }
    return IcebergSparkConfigUtils.parseFlatJsonMap(json, optionName);
  }

  @VisibleForTesting
  static UpdateMode parseUpdateMode(String value) {
    if (value == null || value.trim().isEmpty()) {
      return UpdateMode.from(DEFAULT_UPDATE_MODE);
    }
    return UpdateMode.from(value);
  }

  @VisibleForTesting
  static Map<String, String> requireGravitinoConfig(Map<String, String> optimizerProperties) {
    GravitinoClientUtils.requireGravitinoUri(optimizerProperties);
    String metalake = optimizerProperties.get(OptimizerConfig.GRAVITINO_METALAKE);

    if (metalake == null || metalake.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "updater_options must contain 'metalake' when update_mode is stats or all");
    }

    return optimizerProperties;
  }

  private static StatisticsUpdater createStatisticsUpdater(
      String updaterName, Map<String, String> optimizerProperties) {
    StatisticsUpdater statisticsUpdater =
        ProviderUtils.createStatisticsUpdaterInstance(updaterName);
    statisticsUpdater.initialize(new OptimizerEnv(new OptimizerConfig(optimizerProperties)));
    return statisticsUpdater;
  }

  private static MetricsUpdater createMetricsUpdater(
      String updaterName, Map<String, String> optimizerProperties) {
    MetricsUpdater metricsUpdater = ProviderUtils.createMetricsUpdaterInstance(updaterName);
    metricsUpdater.initialize(new OptimizerEnv(new OptimizerConfig(optimizerProperties)));
    return metricsUpdater;
  }

  private static List<MetricPoint> toTableMetricPoints(
      NameIdentifier tableIdentifier,
      List<StatisticEntry<?>> tableStatistics,
      long metricTimestamp) {
    List<MetricPoint> requests = new ArrayList<>(tableStatistics.size());
    for (StatisticEntry<?> statistic : tableStatistics) {
      requests.add(
          MetricPoint.forTable(
              tableIdentifier, statistic.name(), statistic.value(), metricTimestamp));
    }
    return requests;
  }

  private static List<MetricPoint> toPartitionMetricPoints(
      NameIdentifier tableIdentifier,
      PartitionPath partitionPath,
      List<StatisticEntry<?>> statistics,
      long metricTimestamp) {
    List<MetricPoint> requests = new ArrayList<>(statistics.size());
    for (StatisticEntry<?> statistic : statistics) {
      requests.add(
          MetricPoint.forPartition(
              tableIdentifier,
              partitionPath,
              statistic.name(),
              statistic.value(),
              metricTimestamp));
    }
    return requests;
  }

  private static String buildFilesTableIdentifier(String catalogName, String tableIdentifier) {
    return IcebergJobUtils.qualifyCatalogMetadataTableSql(catalogName, tableIdentifier, "files");
  }

  private static long toLongValue(Row row, String fieldName) {
    Number number = row.getAs(fieldName);
    return number == null ? 0L : number.longValue();
  }

  private static double toDoubleValue(Row row, String fieldName) {
    Number number = row.getAs(fieldName);
    return number == null ? 0D : number.doubleValue();
  }

  private static List<String> buildArguments() {
    return Arrays.asList(
        "--catalog",
        "{{catalog_name}}",
        "--table",
        "{{table_identifier}}",
        "--update-mode",
        "{{update_mode:-all}}",
        "--options",
        "{{options:-}}",
        "--updater-options",
        "{{updater_options:-}}",
        "--spark-conf",
        "{{spark_conf:-}}");
  }

  private static Map<String, String> buildSparkConfigs() {
    return IcebergSparkConfigUtils.buildTemplateSparkConfigs();
  }

  private static void printUsage() {
    IcebergJobUtils.printCliUsage(
        IcebergUpdateStatsAndMetricsJob.class.getSimpleName(),
        ImmutableList.of(
            "  --catalog <name>          Iceberg catalog name registered in Spark",
            "  --table <identifier>      Spark table id (schema…table, dotted)"),
        IcebergJobUtils.withSparkConfUsage(
            "  --update-mode <mode>      stats | metrics | all (default: all)",
            "  --options <json>          Same rewrite options map as rewrite-data-files;",
            "                              MSE uses target-file-size-bytes (default: 134217728);",
            "                              rewrite metrics use min/max-file-size-bytes",
            "                              (defaults: 0.75/1.8 * target-file-size-bytes)",
            "                              small-file-number threshold is fixed at 33554432 (32MB)",
            "  --updater-options <json>  Updater and repository settings",
            "                              metrics/all require jdbcUrl, jdbcUser, jdbcDriver;",
            "                              jdbcPassword may be empty",
            "                              Example: '{\"gravitino_uri\":\"http://localhost:8090\",",
            "                              \"metalake\":\"test\",",
            "                              \"gravitino.optimizer.jdbcMetrics.jdbcUrl\":",
            "                              \"jdbc:postgresql://localhost:5432/optimizer\",",
            "                              \"gravitino.optimizer.jdbcMetrics.jdbcUser\":\"postgres\",",
            "                              \"gravitino.optimizer.jdbcMetrics.jdbcPassword\":\"...\",",
            "                              \"gravitino.optimizer.jdbcMetrics.jdbcDriver\":",
            "                              \"org.postgresql.Driver\",",
            "                              \"auth_type\":\"basic\",\"username\":\"admin\",",
            "                              \"password\":\"...\"}'"),
        ImmutableList.of(
            "  --catalog rest_catalog --table db.sample --update-mode all \\",
            "    --updater-options '{\"gravitino_uri\":\"http://localhost:8090\",\"metalake\":\"test\",",
            "    \"gravitino.optimizer.jdbcMetrics.jdbcUrl\":\"jdbc:postgresql://localhost:5432/optimizer\",",
            "    \"gravitino.optimizer.jdbcMetrics.jdbcUser\":\"postgres\",",
            "    \"gravitino.optimizer.jdbcMetrics.jdbcPassword\":\"...\",",
            "    \"gravitino.optimizer.jdbcMetrics.jdbcDriver\":\"org.postgresql.Driver\"}' \\",
            "    --spark-conf '{\"spark.sql.catalog.rest_catalog\":\"org.apache.iceberg.spark.SparkCatalog\",",
            "    \"spark.sql.catalog.rest_catalog.type\":\"rest\",",
            "    \"spark.sql.catalog.rest_catalog.uri\":\"http://localhost:9001/iceberg\"}'"));
  }

  enum UpdateMode {
    STATS("stats", true, false),
    METRICS("metrics", false, true),
    ALL("all", true, true);

    private final String modeName;
    private final boolean updateStats;
    private final boolean updateMetrics;

    UpdateMode(String modeName, boolean updateStats, boolean updateMetrics) {
      this.modeName = modeName;
      this.updateStats = updateStats;
      this.updateMetrics = updateMetrics;
    }

    static UpdateMode from(String value) {
      String normalized = value.trim().toLowerCase(Locale.ROOT);
      for (UpdateMode mode : values()) {
        if (mode.modeName.equals(normalized)) {
          return mode;
        }
      }
      throw new IllegalArgumentException(
          "Invalid update_mode value: " + value + ". Supported values are: stats, metrics, all");
    }
  }
}
