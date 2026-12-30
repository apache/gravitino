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
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.job.JobTemplateProvider;
import org.apache.gravitino.job.SparkJobTemplate;
import org.apache.gravitino.maintenance.jobs.BuiltInJob;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionPath;
import org.apache.gravitino.maintenance.optimizer.common.util.IcebergSparkConfigUtils;
import org.apache.gravitino.maintenance.optimizer.recommender.job.PartitionUtils;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.iceberg.Table;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Built-in job for rewriting Iceberg table data files.
 *
 * <p>This job leverages Iceberg's RewriteDataFilesProcedure to optimize data file layout through
 * binpack or sort strategies. Z-order is a type of sort order, not a strategy.
 */
public class IcebergRewriteDataFilesJob implements BuiltInJob, IcebergMaintenanceAction {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergRewriteDataFilesJob.class);

  private static final String NAME =
      JobTemplateProvider.BUILTIN_NAME_PREFIX + "iceberg-rewrite-data-files";
  private static final String VERSION = "v1";

  // Valid strategy values for Iceberg rewrite_data_files procedure
  private static final String STRATEGY_BINPACK = "binpack";
  private static final String STRATEGY_SORT = "sort";

  @Override
  public SparkJobTemplate jobTemplate() {
    return SparkJobTemplate.builder()
        .withName(NAME)
        .withComment("Built-in Iceberg rewrite data files job template for table optimization")
        .withExecutable(resolveExecutable(IcebergRewriteDataFilesJob.class))
        .withClassName(IcebergRewriteDataFilesJob.class.getName())
        .withArguments(buildArguments())
        .withConfigs(IcebergSparkConfigUtils.buildTemplateSparkConfigs())
        .withCustomFields(
            Collections.singletonMap(JobTemplateProvider.PROPERTY_VERSION_KEY, VERSION))
        .build();
  }

  /**
   * Main entry point for the rewrite data files job.
   *
   * <p>Uses named arguments for flexibility:
   *
   * <ul>
   *   <li>--catalog &lt;catalog_name&gt; Required. Iceberg catalog name.
   *   <li>--table &lt;table_identifier&gt; Required. Table name (db.table)
   *   <li>--strategy &lt;strategy&gt; Optional. binpack or sort
   *   <li>--sort-order &lt;sort_order&gt; Optional. Sort order specification
   *   <li>--where &lt;where_clause&gt; Optional. Filter predicate
   *   <li>--options &lt;options_json&gt; Optional. JSON map of options
   *   <li>--spark-conf &lt;spark_conf_json&gt; Optional. JSON map of custom Spark configurations
   * </ul>
   *
   * <p><b>Important Notes on Special Characters:</b>
   *
   * <ul>
   *   <li><b>Via Gravitino API:</b> Pass values as-is without shell escaping. Example: {@code
   *       jobConf.put("options", "{\"a\":\"b\"}")} - Gravitino handles escaping internally via
   *       ProcessBuilder.
   *   <li><b>Via Command Line:</b> Use shell quoting. Example: {@code --options
   *       '{"min-input-files":"2"}'}
   *   <li><b>SQL Single Quotes:</b> Use as-is in where clauses. Example: {@code --where "status =
   *       'active'"} - Single quotes are automatically escaped for SQL.
   *   <li><b>JSON Values:</b> Must be valid JSON strings. The job parses and validates JSON before
   *       use.
   * </ul>
   *
   * <p>Example via command line: --catalog iceberg_catalog --table db.sample --strategy binpack
   * --options '{"min-input-files":"2"}' --spark-conf '{"spark.sql.shuffle.partitions":"200"}'
   *
   * <p>Example via Gravitino API:
   *
   * <pre>{@code
   * Map<String, String> jobConf = new HashMap<>();
   * jobConf.put("catalog_name", "iceberg_catalog");
   * jobConf.put("table_identifier", "db.sample");
   * jobConf.put("options", "{\"min-input-files\":\"2\"}");  // No shell escaping needed
   * jobConf.put("where_clause", "year = 2024 and status = 'active'");  // SQL quotes handled
   * metalake.runJob("builtin-iceberg-rewrite-data-files", jobConf);
   * }</pre>
   */
  public static void main(String[] args) {
    if (args.length < 4) {
      printUsage();
      System.exit(1);
    }

    // Parse named arguments
    Map<String, String> argMap = IcebergJobUtils.parseArguments(args);

    // Validate required arguments
    String catalogName = argMap.get("catalog");
    String tableIdentifier = argMap.get("table");

    if (catalogName == null || tableIdentifier == null) {
      System.err.println("Error: --catalog and --table are required arguments");
      printUsage();
      System.exit(1);
    }

    // Optional arguments
    String strategy = argMap.get("strategy");
    String sortOrder = argMap.get("sort-order");
    String whereClause = argMap.get("where");
    String optionsJson = argMap.get("options");
    String sparkConfJson = argMap.get("spark-conf");

    // Validate strategy if provided
    try {
      validateStrategy(strategy);
    } catch (IllegalArgumentException e) {
      System.err.println("Error: " + e.getMessage());
      printUsage();
      System.exit(1);
    }

    // Build Spark session with custom configs if provided
    SparkSession.Builder sparkBuilder =
        SparkSession.builder().appName("Gravitino Built-in Iceberg Rewrite Data Files");

    // Apply custom Spark configurations if provided
    if (sparkConfJson != null && !sparkConfJson.isEmpty()) {
      try {
        Map<String, String> customConfigs =
            new HashMap<>(IcebergJobUtils.parseCustomSparkConfigs(sparkConfJson));
        // Stock spark_conf may omit defaultCatalog; bare years()/months() need the Iceberg catalog.
        IcebergSparkConfigUtils.ensureIcebergCatalogConfigs(customConfigs, catalogName);
        customConfigs.forEach(sparkBuilder::config);
      } catch (IllegalArgumentException e) {
        System.err.println("Error: " + e.getMessage());
        printUsage();
        System.exit(1);
      }
    }

    SparkSession spark = sparkBuilder.getOrCreate();
    IcebergJobUtils.requireIcebergSparkRuntimeOrExit(spark);

    try {
      List<Row> results =
          execute(
              spark, catalogName, tableIdentifier, strategy, sortOrder, whereClause, optionsJson);
      if (!results.isEmpty()) {
        Row result = results.get(0);
        // Iceberg 1.6.1 returns 4 columns, newer versions may return 5
        if (result.size() >= 5) {
          System.out.printf(
              "Rewrite Data Files Results:%n"
                  + "  Rewritten data files: %d%n"
                  + "  Added data files: %d%n"
                  + "  Rewritten bytes: %d%n"
                  + "  Failed data files: %d%n"
                  + "  Removed delete files: %d%n",
              result.getInt(0),
              result.getInt(1),
              result.getLong(2),
              result.getInt(3),
              result.getInt(4));
        } else {
          System.out.printf(
              "Rewrite Data Files Results:%n"
                  + "  Rewritten data files: %d%n"
                  + "  Added data files: %d%n"
                  + "  Rewritten bytes: %d%n"
                  + "  Failed data files: %d%n",
              result.getInt(0), result.getInt(1), result.getLong(2), result.getInt(3));
        }
      }
      System.out.println("Rewrite data files job completed successfully");
    } catch (Exception e) {
      System.err.println("Error executing rewrite data files job: " + e.getMessage());
      e.printStackTrace();
      System.exit(1);
    } finally {
      spark.stop();
    }
  }

  /**
   * Build the SQL CALL statement for the rewrite_data_files procedure.
   *
   * @param catalogName Iceberg catalog name
   * @param tableIdentifier Fully qualified table name
   * @param strategy Rewrite strategy (binpack or sort)
   * @param sortOrder Sort order specification
   * @param whereClause Filter predicate
   * @param optionsJson JSON map of options
   * @return SQL CALL statement
   */
  static String buildProcedureCall(
      String catalogName,
      String tableIdentifier,
      String strategy,
      String sortOrder,
      String whereClause,
      String optionsJson) {

    StringBuilder sql = IcebergJobUtils.beginSystemProcedureCall(catalogName, "rewrite_data_files");
    IcebergJobUtils.appendSparkCallStringTableArg(sql, tableIdentifier);

    if (strategy != null && !strategy.isEmpty()) {
      sql.append(", strategy => '")
          .append(IcebergJobUtils.escapeSparkCallStringArg(strategy))
          .append("'");
    }

    if (sortOrder != null && !sortOrder.isEmpty()) {
      sql.append(", sort_order => '")
          .append(IcebergJobUtils.escapeSparkCallStringArg(sortOrder))
          .append("'");
    }

    if (whereClause != null && !whereClause.isEmpty()) {
      sql.append(", where => '")
          .append(IcebergJobUtils.escapeSparkCallStringArg(whereClause))
          .append("'");
    }

    if (optionsJson != null && !optionsJson.isEmpty()) {
      // Parse JSON and convert to map syntax for Iceberg procedure
      Map<String, String> options = parseOptionsJson(optionsJson);
      if (!options.isEmpty()) {
        sql.append(", options => map(");
        boolean first = true;
        for (Map.Entry<String, String> entry : options.entrySet()) {
          if (!first) {
            sql.append(", ");
          }
          // map('k','v') are expression literals (not CALL arg => '...'); SQL '' escaping is fine.
          sql.append("'")
              .append(IcebergJobUtils.escapeSqlString(entry.getKey()))
              .append("', '")
              .append(IcebergJobUtils.escapeSqlString(entry.getValue()))
              .append("'");
          first = false;
        }
        sql.append(")");
      }
    }

    sql.append(")");
    return sql.toString();
  }

  /**
   * Validate the strategy parameter value.
   *
   * @param strategy the strategy value to validate
   * @throws IllegalArgumentException if the strategy is invalid
   */
  static void validateStrategy(String strategy) {
    if (strategy == null || strategy.isEmpty()) {
      return; // Strategy is optional
    }

    if (!STRATEGY_BINPACK.equals(strategy) && !STRATEGY_SORT.equals(strategy)) {
      throw new IllegalArgumentException(
          "Invalid strategy '"
              + strategy
              + "'. Valid values are: '"
              + STRATEGY_BINPACK
              + "', '"
              + STRATEGY_SORT
              + "'");
    }
  }

  /** Print usage information. */
  private static void printUsage() {
    IcebergJobUtils.printCliUsage(
        IcebergRewriteDataFilesJob.class.getSimpleName(),
        ImmutableList.of(
            "  --catalog <name>          Iceberg catalog name registered in Spark",
            "  --table <identifier>      Fully qualified table name (e.g., db.table_name)"),
        IcebergJobUtils.withSparkConfUsage(
            "  --strategy <name>         Rewrite strategy: binpack (default) or sort",
            "  --sort-order <spec>       Sort order specification:",
            "                              For columns: 'id DESC NULLS LAST, name ASC'",
            "                              For Z-Order: 'zorder(c1,c2,c3)'",
            "  --where <predicate>       Filter predicate to select files",
            "                              Example: 'year = 2024 and status = ''active'''",
            "  --options <json>          JSON map of Iceberg rewrite options",
            "                              Example: '{\"min-input-files\":\"2\"}'"),
        ImmutableList.of(
            "  # Basic binpack",
            "  --catalog iceberg_prod --table db.sample",
            "",
            "  # Sort by columns",
            "  --catalog iceberg_prod --table db.sample --strategy sort \\",
            "    --sort-order 'id DESC NULLS LAST'",
            "",
            "  # With filter and options",
            "  --catalog iceberg_prod --table db.sample --where 'year = 2024 and status = ''active''' \\",
            "    --options '{\"min-input-files\":\"2\",\"remove-dangling-deletes\":\"true\"}'",
            "",
            "  # With custom Spark configurations",
            "  --catalog iceberg_prod --table db.sample --strategy binpack \\",
            "    --spark-conf '{\"spark.sql.shuffle.partitions\":\"200\",\"spark.executor.memory\":\"4g\"}'"));
  }

  /**
   * Parse options from a flat JSON map.
   *
   * <p>Parse errors name the real CLI flag {@code --options}. Nested objects/arrays are rejected.
   *
   * @param optionsJson JSON string
   * @return map of option keys to values
   */
  static Map<String, String> parseOptionsJson(String optionsJson) {
    return IcebergJobUtils.parseOptionsJson(optionsJson);
  }

  /**
   * Resolves the MSE target from rewrite {@code options}, falling back to the policy default.
   *
   * @param argsByName job arguments that may contain {@code options}
   * @return target file size in bytes
   */
  @VisibleForTesting
  static long resolveTargetFileSizeBytes(Map<String, String> argsByName) {
    if (argsByName == null) {
      return IcebergJobUtils.resolveTargetFileSizeBytes(null);
    }
    return IcebergJobUtils.resolveTargetFileSizeBytes(argsByName.get("options"));
  }

  /**
   * Resolves Iceberg {@code min-file-size-bytes} from rewrite {@code options}.
   *
   * @param argsByName job arguments that may contain {@code options}
   * @return minimum file size selected for rewrite
   */
  @VisibleForTesting
  static long resolveMinFileSizeBytes(Map<String, String> argsByName) {
    if (argsByName == null) {
      return IcebergJobUtils.resolveMinFileSizeBytes(null);
    }
    return IcebergJobUtils.resolveMinFileSizeBytes(argsByName.get("options"));
  }

  /**
   * Resolves Iceberg {@code max-file-size-bytes} from rewrite {@code options}.
   *
   * @param argsByName job arguments that may contain {@code options}
   * @return maximum file size selected for rewrite when exceeded
   */
  @VisibleForTesting
  static long resolveMaxFileSizeBytes(Map<String, String> argsByName) {
    if (argsByName == null) {
      return IcebergJobUtils.resolveMaxFileSizeBytes(null);
    }
    return IcebergJobUtils.resolveMaxFileSizeBytes(argsByName.get("options"));
  }

  /**
   * Build template arguments list with named argument format.
   *
   * @return list of template arguments
   */
  private static List<String> buildArguments() {
    return Arrays.asList(
        "--catalog",
        "{{catalog_name}}",
        "--table",
        "{{table_identifier}}",
        "--strategy",
        "{{strategy:-binpack}}",
        "--sort-order",
        "{{sort_order:-}}",
        // No default on purpose: an empty where clause rewrites the whole table, so callers must
        // pass it explicitly, as "" to target the whole table.
        "--where",
        "{{where_clause}}",
        "--options",
        "{{options:-}}",
        "--spark-conf",
        "{{spark_conf:-}}");
  }

  /**
   * Runs {@code rewrite_data_files} on an existing Spark session. Shared by CLI {@link #main} and
   * TMS {@link #executeAndCollectAfter}.
   *
   * @return procedure result rows
   */
  static List<Row> execute(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      @Nullable String strategy,
      @Nullable String sortOrder,
      @Nullable String whereClause,
      @Nullable String optionsJson) {
    validateStrategy(strategy);
    String sql =
        buildProcedureCall(
            catalogName, tableIdentifier, strategy, sortOrder, whereClause, optionsJson);
    LOG.info("Executing Iceberg rewrite_data_files: {}", sql);
    List<Row> results = spark.sql(sql).collectAsList();
    requireRewriteProgress(results);
    return results;
  }

  /**
   * Fails the job when {@code rewrite_data_files} committed nothing because rewrite commits failed.
   *
   * <p>With {@code partial-progress.enabled=true}, Iceberg can return from the procedure without
   * throwing after failed commits. A result with rewritten files and failed files both present is
   * treated as partial progress and is allowed. A result with no rewritten files and no failed
   * files is a no-op and is allowed.
   *
   * @param results procedure result rows
   * @throws IllegalStateException if the rewrite committed nothing and reported failed data files
   */
  @VisibleForTesting
  static void requireRewriteProgress(List<Row> results) {
    if (results == null || results.isEmpty()) {
      return;
    }
    Row result = results.get(0);
    if (result.size() < 4) {
      return;
    }
    int rewrittenDataFiles = result.getInt(0);
    int failedDataFiles = result.getInt(3);
    if (failedDataFiles > 0 && rewrittenDataFiles == 0) {
      throw new IllegalStateException(
          "rewrite_data_files committed nothing; "
              + failedDataFiles
              + " data files failed to rewrite");
    }
  }

  @Override
  public boolean hasBeforeMetrics() {
    return true;
  }

  @Override
  public TableSnapshotMetrics collectBeforeMetrics(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      Map<String, String> argsByName) {
    Long snapshotId = IcebergJobUtils.currentSnapshotId(spark, catalogName, tableIdentifier);
    if (snapshotId == null) {
      return TableSnapshotMetrics.of(null, Collections.emptyMap());
    }
    Map<String, Object> metrics =
        collectCompactionMetrics(spark, catalogName, tableIdentifier, argsByName);
    return TableSnapshotMetrics.of(snapshotId, metrics);
  }

  @Override
  public boolean shouldCheckSnapshotDrift() {
    return true;
  }

  @Override
  public TableSnapshotMetrics executeAndCollectAfter(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      Map<String, String> argsByName,
      @Nullable TableSnapshotMetrics beforeMetrics) {
    execute(
        spark,
        catalogName,
        tableIdentifier,
        IcebergJobUtils.nullIfUnresolvedPlaceholder(argsByName.get("strategy")),
        IcebergJobUtils.nullIfUnresolvedPlaceholder(argsByName.get("sort-order")),
        IcebergJobUtils.nullIfUnresolvedPlaceholder(argsByName.get("where")),
        IcebergJobUtils.nullIfUnresolvedPlaceholder(argsByName.get("options")));
    return TableSnapshotMetrics.of(
        IcebergJobUtils.requireCurrentSnapshotId(spark, catalogName, tableIdentifier),
        collectCompactionMetrics(spark, catalogName, tableIdentifier, argsByName));
  }

  // -------------------------------------------------------------------------
  // TMS metrics helpers (not used by CLI {@link #main})
  // -------------------------------------------------------------------------

  /**
   * Collects compaction inventory metrics for TMS before/after reporting. Uses the same {@code
   * files} metadata SQL as {@link IcebergUpdateStatsAndMetricsJob}. CLI entry points never call
   * this. Fragmentation ratio is added by {@link IcebergMaintenanceJob} from policy rules.
   */
  @VisibleForTesting
  static Map<String, Object> collectCompactionMetrics(
      SparkSession spark, String catalogName, String tableIdentifier) {
    return collectCompactionMetrics(spark, catalogName, tableIdentifier, Collections.emptyMap());
  }

  @VisibleForTesting
  static Map<String, Object> collectCompactionMetrics(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      Map<String, String> argsByName) {
    long targetFileSizeBytes = resolveTargetFileSizeBytes(argsByName);
    long minFileSizeBytes = resolveMinFileSizeBytes(argsByName);
    long maxFileSizeBytes = resolveMaxFileSizeBytes(argsByName);
    boolean partitioned =
        IcebergUpdateStatsAndMetricsJob.isPartitionedTable(spark, catalogName, tableIdentifier);
    if (partitioned) {
      String sql =
          IcebergUpdateStatsAndMetricsJob.buildPartitionStatsSql(
              catalogName,
              tableIdentifier,
              targetFileSizeBytes,
              minFileSizeBytes,
              maxFileSizeBytes);
      Row[] rows = (Row[]) spark.sql(sql).collect();
      return aggregatePartitionCompactionMetrics(rows);
    }

    String sql =
        IcebergUpdateStatsAndMetricsJob.buildTableStatsSql(
            catalogName, tableIdentifier, targetFileSizeBytes, minFileSizeBytes, maxFileSizeBytes);
    Row[] rows = (Row[]) spark.sql(sql).collect();
    if (rows.length == 0) {
      return compactionMetrics(0D, 0L, 0L, 0L, 0L, 0D, 0L, 0L, 0D, 0L, 0L, 0L);
    }
    return compactionMetricsFromStatsRow(rows[0]);
  }

  /**
   * Collects one compaction metric map per partition. Used by the TMS in-job trigger so partitioned
   * tables are gated the same way the optimizer evaluates partition statistics.
   */
  @VisibleForTesting
  static List<Map<String, Object>> collectPartitionCompactionMetrics(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      Map<String, String> argsByName) {
    List<Map<String, Object>> metrics = new ArrayList<>();
    for (PartitionCompactionSample sample :
        collectPartitionCompactionSamples(spark, catalogName, tableIdentifier, argsByName)) {
      metrics.add(sample.metrics());
    }
    return metrics;
  }

  /**
   * Resolves TMS rewrite scope for a partitioned table.
   *
   * <p>Matching partitions use the same {@link PartitionUtils} {@code where} builder as {@code
   * builtin-iceberg-rewrite-data-files}. A caller-supplied {@code where} or {@code
   * rewrite-all=true} keeps whole-table / caller scope: auto partition {@code where} is not
   * applied.
   *
   * @param spark active Spark session
   * @param catalogName Iceberg Spark catalog
   * @param tableIdentifier table identifier
   * @param argsByName procedure arguments
   * @param rules policy rules
   * @return skip, whole-table rewrite, or matching-partition {@code where}
   */
  @VisibleForTesting
  static CompactionRewriteScope resolvePartitionedCompactionScope(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      Map<String, String> argsByName,
      @Nullable Map<String, Object> rules) {
    List<PartitionCompactionSample> samples =
        collectPartitionCompactionSamples(spark, catalogName, tableIdentifier, argsByName);
    List<PartitionPath> matching = new ArrayList<>();
    for (PartitionCompactionSample sample : samples) {
      if (MaintenanceTriggerGate.partitionMatches(rules, sample.metrics())) {
        matching.add(sample.partitionPath());
      }
    }
    if (matching.isEmpty()) {
      return CompactionRewriteScope.skip();
    }
    if (hasExplicitWhere(argsByName) || isRewriteAll(argsByName)) {
      return CompactionRewriteScope.maintainWithoutAutoWhere();
    }
    return CompactionRewriteScope.maintainWithWhere(
        whereClauseForPartitions(spark, catalogName, tableIdentifier, matching));
  }

  /**
   * Builds the Iceberg rewrite {@code where} clause for the given partitions with the same helper
   * the optimizer uses for {@code builtin-iceberg-rewrite-data-files}.
   *
   * @param spark active Spark session
   * @param catalogName Iceberg Spark catalog
   * @param tableIdentifier table identifier
   * @param partitions matching partition paths
   * @return rewrite {@code where} predicate
   */
  @VisibleForTesting
  static String whereClauseForPartitions(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      List<PartitionPath> partitions) {
    Table table = IcebergJobUtils.loadIcebergTable(spark, catalogName, tableIdentifier);
    List<PartitionPath> scoped = new ArrayList<>(partitions.size());
    for (PartitionPath partition : partitions) {
      scoped.add(IcebergTableMetadata.withoutVoidFields(partition, table.spec()));
    }
    return PartitionUtils.getWhereClauseForPartitions(
        scoped,
        IcebergTableMetadata.columns(table.schema()),
        IcebergTableMetadata.partitioning(table.spec(), table.schema()),
        catalogName);
  }

  @VisibleForTesting
  static List<PartitionCompactionSample> collectPartitionCompactionSamples(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      Map<String, String> argsByName) {
    long targetFileSizeBytes = resolveTargetFileSizeBytes(argsByName);
    long minFileSizeBytes = resolveMinFileSizeBytes(argsByName);
    long maxFileSizeBytes = resolveMaxFileSizeBytes(argsByName);
    String sql =
        IcebergUpdateStatsAndMetricsJob.buildPartitionStatsSql(
            catalogName, tableIdentifier, targetFileSizeBytes, minFileSizeBytes, maxFileSizeBytes);
    Row[] rows = (Row[]) spark.sql(sql).collect();
    List<PartitionCompactionSample> samples = new ArrayList<>(rows.length);
    for (Row row : rows) {
      samples.add(
          new PartitionCompactionSample(
              IcebergUpdateStatsAndMetricsJob.toPartitionPath(row.getAs("partition")),
              compactionMetricsFromStatsRow(row)));
    }
    return samples;
  }

  /**
   * @param argsByName procedure arguments
   * @return whether the caller already supplied a non-blank rewrite {@code where}
   */
  static boolean hasExplicitWhere(@Nullable Map<String, String> argsByName) {
    if (argsByName == null) {
      return false;
    }
    String where = IcebergJobUtils.nullIfUnresolvedPlaceholder(argsByName.get("where"));
    return where != null && !where.trim().isEmpty();
  }

  /**
   * @param argsByName procedure arguments
   * @return whether rewrite {@code options} set {@code rewrite-all=true}
   */
  static boolean isRewriteAll(@Nullable Map<String, String> argsByName) {
    if (argsByName == null) {
      return false;
    }
    String optionsJson = IcebergJobUtils.nullIfUnresolvedPlaceholder(argsByName.get("options"));
    if (optionsJson == null || optionsJson.trim().isEmpty()) {
      return false;
    }
    String rewriteAll =
        parseOptionsJson(optionsJson).get(IcebergDataCompactionContent.REWRITE_ALL_OPTION);
    return rewriteAll != null && Boolean.parseBoolean(rewriteAll.trim());
  }

  /**
   * Converts each partition stats row into a compaction metric map without aggregating across
   * partitions.
   */
  @VisibleForTesting
  static List<Map<String, Object>> partitionCompactionMetrics(Row[] rows) {
    List<Map<String, Object>> metrics = new ArrayList<>(rows.length);
    for (Row row : rows) {
      metrics.add(compactionMetricsFromStatsRow(row));
    }
    return metrics;
  }

  @VisibleForTesting
  static Map<String, Object> aggregatePartitionCompactionMetrics(Row[] rows) {
    double maxMse = 0D;
    long deleteFiles = 0L;
    long dataFileNumber = 0L;
    long dataFileSize = 0L;
    long dataSmallNumber = 0L;
    long rewriteFileNumber = 0L;
    long rewriteFileSize = 0L;
    long fileNumber = 0L;
    long smallFileNumber = 0L;
    long totalFileSize = 0L;
    double weightedAvgNumerator = 0D;
    double weightedDataAvgNumerator = 0D;
    for (Row row : rows) {
      maxMse = Math.max(maxMse, numberAsDouble(row, "data-file-mse"));
      deleteFiles += numberAsLong(row, "delete-file-number");
      long partitionDataFiles = numberAsLong(row, "data-file-number");
      dataFileNumber += partitionDataFiles;
      dataFileSize += numberAsLong(row, "data-total-size");
      dataSmallNumber += numberAsLong(row, "data-small-number");
      rewriteFileNumber += numberAsLong(row, "rewrite-file-number");
      rewriteFileSize += numberAsLong(row, "rewrite-total-size");
      long partitionFiles = numberAsLong(row, "file-number");
      fileNumber += partitionFiles;
      smallFileNumber += numberAsLong(row, "small-file-number");
      totalFileSize += numberAsLong(row, "total-file-size");
      weightedAvgNumerator += numberAsDouble(row, "avg-file-size") * partitionFiles;
      weightedDataAvgNumerator += numberAsDouble(row, "data-avg-size") * partitionDataFiles;
    }
    double avgFileSize = fileNumber == 0L ? 0D : weightedAvgNumerator / fileNumber;
    double dataAvgSize = dataFileNumber == 0L ? 0D : weightedDataAvgNumerator / dataFileNumber;
    return compactionMetrics(
        maxMse,
        deleteFiles,
        dataFileNumber,
        dataFileSize,
        dataSmallNumber,
        dataAvgSize,
        rewriteFileNumber,
        rewriteFileSize,
        avgFileSize,
        totalFileSize,
        fileNumber,
        smallFileNumber);
  }

  private static Map<String, Object> compactionMetricsFromStatsRow(Row row) {
    return compactionMetrics(
        numberAsDouble(row, "data-file-mse"),
        numberAsLong(row, "delete-file-number"),
        numberAsLong(row, "data-file-number"),
        numberAsLong(row, "data-total-size"),
        numberAsLong(row, "data-small-number"),
        numberAsDouble(row, "data-avg-size"),
        numberAsLong(row, "rewrite-file-number"),
        numberAsLong(row, "rewrite-total-size"),
        numberAsDouble(row, "avg-file-size"),
        numberAsLong(row, "total-file-size"),
        numberAsLong(row, "file-number"),
        numberAsLong(row, "small-file-number"));
  }

  private static Map<String, Object> compactionMetrics(
      double dataFileMse,
      long deleteFileNumber,
      long dataFileNumber,
      long dataFileSize,
      long dataSmallNumber,
      double dataAvgSize,
      long rewriteFileNumber,
      long rewriteFileSize,
      double avgFileSize,
      long totalFileSize,
      long fileNumber,
      long smallFileNumber) {
    Map<String, Object> metrics = new HashMap<>();
    metrics.put(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC, dataFileMse);
    metrics.put(IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC, deleteFileNumber);
    metrics.put(IcebergDataCompactionContent.DATA_FILE_NUMBER_METRIC, dataFileNumber);
    metrics.put(IcebergDataCompactionContent.DATA_TOTAL_SIZE_METRIC, dataFileSize);
    metrics.put(IcebergDataCompactionContent.DATA_SMALL_NUMBER_METRIC, dataSmallNumber);
    metrics.put(IcebergDataCompactionContent.DATA_AVG_SIZE_METRIC, dataAvgSize);
    metrics.put(IcebergDataCompactionContent.REWRITE_FILE_NUMBER_METRIC, rewriteFileNumber);
    metrics.put(IcebergDataCompactionContent.REWRITE_TOTAL_SIZE_METRIC, rewriteFileSize);
    metrics.put(IcebergDataCompactionContent.AVG_FILE_SIZE_METRIC, avgFileSize);
    metrics.put(IcebergDataCompactionContent.TOTAL_FILE_SIZE_METRIC, totalFileSize);
    metrics.put(IcebergDataCompactionContent.FILE_NUMBER_METRIC, fileNumber);
    metrics.put(IcebergDataCompactionContent.SMALL_FILE_NUMBER_METRIC, smallFileNumber);
    return metrics;
  }

  private static double numberAsDouble(Row row, String field) {
    Number number = row.getAs(field);
    return number == null ? 0D : number.doubleValue();
  }

  private static long numberAsLong(Row row, String field) {
    Number number = row.getAs(field);
    return number == null ? 0L : number.longValue();
  }

  /** One partition's identity and compaction metrics from the {@code files} inventory. */
  static final class PartitionCompactionSample {
    private final PartitionPath partitionPath;
    private final Map<String, Object> metrics;

    private PartitionCompactionSample(PartitionPath partitionPath, Map<String, Object> metrics) {
      this.partitionPath = partitionPath;
      this.metrics = metrics;
    }

    PartitionPath partitionPath() {
      return partitionPath;
    }

    Map<String, Object> metrics() {
      return metrics;
    }
  }

  /** TMS rewrite decision for a partitioned compaction table. */
  static final class CompactionRewriteScope {
    private final boolean maintain;
    @Nullable private final String partitionWhere;

    private CompactionRewriteScope(boolean maintain, @Nullable String partitionWhere) {
      this.maintain = maintain;
      this.partitionWhere = partitionWhere;
    }

    static CompactionRewriteScope skip() {
      return new CompactionRewriteScope(false, null);
    }

    static CompactionRewriteScope maintainWithoutAutoWhere() {
      return new CompactionRewriteScope(true, null);
    }

    static CompactionRewriteScope maintainWithWhere(String partitionWhere) {
      return new CompactionRewriteScope(true, partitionWhere);
    }

    boolean maintain() {
      return maintain;
    }

    @Nullable
    String partitionWhere() {
      return partitionWhere;
    }
  }
}
