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
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.gravitino.job.JobTemplateProvider;
import org.apache.gravitino.job.SparkJobTemplate;
import org.apache.gravitino.maintenance.jobs.BuiltInJob;
import org.apache.gravitino.maintenance.optimizer.common.util.IcebergSparkConfigUtils;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.SortDirection;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.spark.ExtendedParser;
import org.apache.iceberg.spark.SparkV2Filters;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.Analyzer;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.catalyst.plans.logical.Filter;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Strategy$;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Option;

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
  private static final Pattern ZORDER_PATTERN =
      Pattern.compile("^zorder\\s*\\((.*)\\)$", Pattern.CASE_INSENSITIVE);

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
    return IcebergSparkConfigUtils.parseFlatJsonMap(optionsJson, "options");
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
   * <p>When {@code partial-progress.enabled=true}, Iceberg 1.12.0 can return zero for both {@code
   * rewritten_data_files_count} and {@code failed_data_files_count} even when every file group
   * rewrote successfully and every commit conflicted, because {@code failedDataFilesCount()} only
   * counts rewrite failures and default {@code partial-progress.max-failed-commits} permits all
   * commits to fail. That path therefore runs via {@link SparkActions} with commit-failure tracking
   * on the Iceberg {@link Table}.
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
    Map<String, String> options =
        optionsJson != null && !optionsJson.isEmpty()
            ? parseOptionsJson(optionsJson)
            : Collections.emptyMap();
    if (Boolean.parseBoolean(options.get("partial-progress.enabled"))) {
      Table table = IcebergJobUtils.loadIcebergTable(spark, catalogName, tableIdentifier);
      return executeRewriteWithCommitTracking(
          spark, catalogName, tableIdentifier, table, strategy, sortOrder, whereClause, options);
    }
    String sql =
        buildProcedureCall(
            catalogName, tableIdentifier, strategy, sortOrder, whereClause, optionsJson);
    LOG.info("Executing Iceberg rewrite_data_files: {}", sql);
    List<Row> results = spark.sql(sql).collectAsList();
    validateRewriteResults(results);
    return results;
  }

  /**
   * Executes {@code rewrite_data_files} via {@link SparkActions} while tracking commit failures on
   * {@code table.newRewrite()} and {@code table.newTransaction().newRewrite()}.
   */
  @VisibleForTesting
  static List<Row> executeRewriteWithCommitTracking(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      Table table,
      @Nullable String strategy,
      @Nullable String sortOrder,
      @Nullable String whereClause,
      Map<String, String> options) {
    AtomicInteger failedCommits = new AtomicInteger(0);
    Table trackedTable = trackCommitFailures(table, failedCommits);
    RewriteDataFiles action = SparkActions.get(spark).rewriteDataFiles(trackedTable);
    if (STRATEGY_SORT.equals(strategy)) {
      applySortOrder(spark, table, action, sortOrder);
    } else {
      action = action.binPack();
    }
    if (whereClause != null && !whereClause.isEmpty()) {
      action = action.filter(parseWhereFilter(spark, catalogName, tableIdentifier, whereClause));
    }
    if (!options.isEmpty()) {
      action = action.options(options);
    }
    LOG.info(
        "Executing Iceberg rewrite_data_files with commit tracking on {}.{} (options={})",
        catalogName,
        tableIdentifier,
        options);
    RewriteDataFiles.Result result = action.execute();
    validateRewriteResults(
        result.rewrittenDataFilesCount(), result.failedDataFilesCount(), failedCommits.get());
    return Collections.singletonList(toProcedureResultRow(result));
  }

  /**
   * Fails the job when no data files were rewritten and either file rewrites or commits failed.
   *
   * <p>When {@code partial-progress.enabled=true}, Iceberg's {@code rewrite_data_files} procedure
   * returns normally even if every commit failed, and {@code failedDataFilesCount()} may still be
   * {@code 0} when every file group rewrote cleanly but every commit conflicted.
   *
   * @param results procedure result rows
   * @throws IllegalStateException if no data files were rewritten and at least one data file failed
   */
  @VisibleForTesting
  static void validateRewriteResults(List<Row> results) {
    if (results == null || results.isEmpty()) {
      return;
    }
    Row result = results.get(0);
    if (result.size() < 4 || result.isNullAt(0) || result.isNullAt(3)) {
      return;
    }
    validateRewriteResults(result.getInt(0), result.getInt(3), 0);
  }

  /**
   * Fails the job when no data files were rewritten and either data files or commits failed.
   *
   * @param rewrittenFiles number of committed rewritten data files
   * @param failedFiles number of failed data files reported by Iceberg
   * @param failedCommits number of failed {@code RewriteFiles#commit()} calls observed
   * @throws IllegalStateException if {@code rewrittenFiles == 0} and any failure occurred
   */
  @VisibleForTesting
  static void validateRewriteResults(int rewrittenFiles, int failedFiles, int failedCommits) {
    if (rewrittenFiles == 0 && (failedFiles > 0 || failedCommits > 0)) {
      throw new IllegalStateException(
          String.format(
              "Iceberg rewrite_data_files failed: 0 data files rewritten, %d data files failed, "
                  + "%d rewrite commits failed",
              failedFiles, failedCommits));
    }
  }

  /**
   * Wraps an Iceberg {@link Table} in a dynamic proxy that counts failed {@link
   * RewriteFiles#commit()} calls from {@code newRewrite()} and {@code
   * newTransaction().newRewrite()} while preserving all underlying exceptions and behavior.
   */
  @VisibleForTesting
  static Table trackCommitFailures(Table table, AtomicInteger failedCommits) {
    Class<?>[] interfaces = collectAllInterfaces(table.getClass());
    return (Table)
        Proxy.newProxyInstance(
            table.getClass().getClassLoader(),
            interfaces,
            (proxy, method, args) -> {
              if (isObjectMethod(method)) {
                return invokeObjectMethod(proxy, table, method, args);
              }
              Object result;
              try {
                result = method.invoke(table, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
              if ("newRewrite".equals(method.getName())
                  && method.getParameterCount() == 0
                  && result instanceof RewriteFiles) {
                return wrapRewriteFiles((RewriteFiles) result, failedCommits);
              }
              if ("newTransaction".equals(method.getName())
                  && method.getParameterCount() == 0
                  && result instanceof Transaction) {
                return wrapTransaction((Transaction) result, failedCommits);
              }
              return result;
            });
  }

  private static Transaction wrapTransaction(Transaction tx, AtomicInteger failedCommits) {
    return (Transaction)
        Proxy.newProxyInstance(
            tx.getClass().getClassLoader(),
            collectAllInterfaces(tx.getClass()),
            (proxy, method, args) -> {
              if (isObjectMethod(method)) {
                return invokeObjectMethod(proxy, tx, method, args);
              }
              Object result;
              try {
                result = method.invoke(tx, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
              if ("newRewrite".equals(method.getName())
                  && method.getParameterCount() == 0
                  && result instanceof RewriteFiles) {
                return wrapRewriteFiles((RewriteFiles) result, failedCommits);
              }
              return result;
            });
  }

  private static RewriteFiles wrapRewriteFiles(
      RewriteFiles rewriteFiles, AtomicInteger failedCommits) {
    return (RewriteFiles)
        Proxy.newProxyInstance(
            rewriteFiles.getClass().getClassLoader(),
            collectAllInterfaces(rewriteFiles.getClass()),
            (proxy, method, args) -> {
              if (isObjectMethod(method)) {
                return invokeObjectMethod(proxy, rewriteFiles, method, args);
              }
              try {
                Object result = method.invoke(rewriteFiles, args);
                return result == rewriteFiles ? proxy : result;
              } catch (InvocationTargetException e) {
                if ("commit".equals(method.getName()) && method.getParameterCount() == 0) {
                  failedCommits.incrementAndGet();
                }
                throw e.getCause();
              }
            });
  }

  private static Class<?>[] collectAllInterfaces(Class<?> type) {
    Set<Class<?>> interfaces = new LinkedHashSet<>();
    for (Class<?> c = type; c != null; c = c.getSuperclass()) {
      Collections.addAll(interfaces, c.getInterfaces());
    }
    return interfaces.toArray(new Class<?>[0]);
  }

  private static boolean isObjectMethod(Method method) {
    return method.getDeclaringClass() == Object.class;
  }

  private static Object invokeObjectMethod(
      Object proxy, Object delegate, Method method, @Nullable Object[] args) {
    switch (method.getName()) {
      case "equals":
        return proxy == args[0] || delegate.equals(args[0]);
      case "hashCode":
        return delegate.hashCode();
      case "toString":
        return delegate.toString();
      default:
        throw new IllegalStateException("Unexpected Object method: " + method.getName());
    }
  }

  private static void applySortOrder(
      SparkSession spark, Table table, RewriteDataFiles action, @Nullable String sortOrder) {
    if (sortOrder == null || sortOrder.trim().isEmpty()) {
      action.sort();
      return;
    }
    String trimmed = sortOrder.trim();
    Matcher matcher = ZORDER_PATTERN.matcher(trimmed);
    if (matcher.matches()) {
      String[] rawColumns = matcher.group(1).split(",");
      List<String> columns = new ArrayList<>();
      for (String rawColumn : rawColumns) {
        String col = rawColumn.trim();
        if (!col.isEmpty()) {
          columns.add(col);
        }
      }
      action.zOrder(columns.toArray(new String[0]));
      return;
    }
    SortOrder.Builder builder = SortOrder.builderFor(table.schema());
    for (ExtendedParser.RawOrderField field : ExtendedParser.parseSortOrder(spark, trimmed)) {
      if (field.direction() == SortDirection.ASC) {
        builder.asc(field.term(), field.nullOrder());
      } else {
        builder.desc(field.term(), field.nullOrder());
      }
    }
    action.sort(builder.build());
  }

  private static Expression parseWhereFilter(
      SparkSession spark, String catalogName, String tableIdentifier, String whereClause) {
    try {
      String qualifiedTable = IcebergJobUtils.qualifyCatalogTableSql(catalogName, tableIdentifier);
      LogicalPlan tablePlan = spark.table(qualifiedTable).queryExecution().logical();
      org.apache.spark.sql.catalyst.expressions.Expression parsed =
          spark.sessionState().sqlParser().parseExpression(whereClause);
      Analyzer analyzer = spark.sessionState().analyzer();
      Filter filterPlan = new Filter(parsed, tablePlan);
      LogicalPlan analyzed = analyzer.execute(filterPlan);
      org.apache.spark.sql.catalyst.expressions.Expression resolved =
          ((Filter) analyzed).condition();
      Option<Predicate> translated = DataSourceV2Strategy$.MODULE$.translateFilterV2(resolved);
      if (translated.isEmpty()) {
        throw new IllegalArgumentException(
            "Cannot translate where clause to Iceberg filter: " + whereClause);
      }
      return SparkV2Filters.convert(translated.get());
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalArgumentException(
          "Failed to parse where clause for rewrite_data_files: " + whereClause, e);
    }
  }

  private static Row toProcedureResultRow(RewriteDataFiles.Result result) {
    StructType schema =
        new StructType()
            .add("rewritten_data_files_count", DataTypes.IntegerType)
            .add("added_data_files_count", DataTypes.IntegerType)
            .add("rewritten_bytes_count", DataTypes.LongType)
            .add("failed_data_files_count", DataTypes.IntegerType);
    return new GenericRowWithSchema(
        new Object[] {
          result.rewrittenDataFilesCount(),
          result.addedDataFilesCount(),
          result.rewrittenBytesCount(),
          result.failedDataFilesCount()
        },
        schema);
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
    long snapshotId = IcebergJobUtils.requireCurrentSnapshotId(spark, catalogName, tableIdentifier);
    Map<String, Object> metrics = collectCompactionMetrics(spark, catalogName, tableIdentifier);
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
      @Nullable TableSnapshotMetrics before) {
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
        collectCompactionMetrics(spark, catalogName, tableIdentifier));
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
    boolean partitioned =
        IcebergUpdateStatsAndMetricsJob.isPartitionedTable(spark, catalogName, tableIdentifier);
    if (partitioned) {
      String sql =
          IcebergUpdateStatsAndMetricsJob.buildPartitionStatsSql(catalogName, tableIdentifier);
      Row[] rows = (Row[]) spark.sql(sql).collect();
      return aggregatePartitionCompactionMetrics(rows);
    }

    String sql = IcebergUpdateStatsAndMetricsJob.buildTableStatsSql(catalogName, tableIdentifier);
    Row[] rows = (Row[]) spark.sql(sql).collect();
    if (rows.length == 0) {
      return compactionMetrics(0D, 0L, 0D, 0L, 0L, 0L);
    }
    Row row = rows[0];
    return compactionMetrics(
        numberAsDouble(row, "data-file-mse"),
        numberAsLong(row, "delete-file-number"),
        numberAsDouble(row, "avg-file-size"),
        numberAsLong(row, "total-file-size"),
        numberAsLong(row, "file-number"),
        numberAsLong(row, "small-file-number"));
  }

  @VisibleForTesting
  static Map<String, Object> aggregatePartitionCompactionMetrics(Row[] rows) {
    double maxMse = 0D;
    long deleteFiles = 0L;
    long fileNumber = 0L;
    long smallFileNumber = 0L;
    long totalFileSize = 0L;
    double weightedAvgNumerator = 0D;
    for (Row row : rows) {
      maxMse = Math.max(maxMse, numberAsDouble(row, "data-file-mse"));
      deleteFiles += numberAsLong(row, "delete-file-number");
      long partitionFiles = numberAsLong(row, "file-number");
      fileNumber += partitionFiles;
      smallFileNumber += numberAsLong(row, "small-file-number");
      totalFileSize += numberAsLong(row, "total-file-size");
      weightedAvgNumerator += numberAsDouble(row, "avg-file-size") * partitionFiles;
    }
    double avgFileSize = fileNumber == 0L ? 0D : weightedAvgNumerator / fileNumber;
    return compactionMetrics(
        maxMse, deleteFiles, avgFileSize, totalFileSize, fileNumber, smallFileNumber);
  }

  private static Map<String, Object> compactionMetrics(
      double dataFileMse,
      long deleteFileNumber,
      double avgFileSize,
      long totalFileSize,
      long fileNumber,
      long smallFileNumber) {
    Map<String, Object> metrics = new HashMap<>();
    metrics.put(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC, dataFileMse);
    metrics.put(IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC, deleteFileNumber);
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
}
