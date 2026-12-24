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

import static org.apache.gravitino.maintenance.optimizer.common.util.OrphanFileLocationUtils.normalizeLocation;
import static org.apache.spark.sql.functions.lit;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.gravitino.job.JobTemplateProvider;
import org.apache.gravitino.job.SparkJobTemplate;
import org.apache.gravitino.maintenance.jobs.BuiltInJob;
import org.apache.gravitino.maintenance.optimizer.common.util.IcebergSparkConfigUtils;
import org.apache.gravitino.maintenance.optimizer.common.util.OrphanFileLocationUtils;
import org.apache.gravitino.policy.IcebergOrphanFileRemovalContent;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.DeleteOrphanFiles;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.spark.actions.DeleteOrphanFilesSparkAction;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Built-in job for removing unreferenced Iceberg files after validating the requested scan
 * location.
 */
public class IcebergRemoveOrphanFilesJob implements BuiltInJob, IcebergMaintenanceAction {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergRemoveOrphanFilesJob.class);
  private static final String NAME =
      JobTemplateProvider.BUILTIN_NAME_PREFIX + "iceberg-remove-orphan-files";
  private static final String VERSION = "v1";

  /**
   * Outcome of one orphan cleanup pass: reported file count, bytes measured before delete, and the
   * orphan paths from that same scan.
   */
  public static final class OrphanCleanupResult {
    private final long filesRemoved;
    private final long bytesReclaimed;
    private final List<String> orphanPaths;

    OrphanCleanupResult(long filesRemoved, long bytesReclaimed, List<String> orphanPaths) {
      this.filesRemoved = filesRemoved;
      this.bytesReclaimed = bytesReclaimed;
      this.orphanPaths = orphanPaths;
    }

    /**
     * @return orphan files found (dry-run) or removed
     */
    public long filesRemoved() {
      return filesRemoved;
    }

    /**
     * @return sum of file sizes measured before delete; {@code 0} when every size lookup failed
     */
    public long bytesReclaimed() {
      return bytesReclaimed;
    }

    /**
     * @return orphan paths reported by the single scan
     */
    List<String> orphanPaths() {
      return orphanPaths;
    }
  }

  @Override
  public SparkJobTemplate jobTemplate() {
    return SparkJobTemplate.builder()
        .withName(NAME)
        .withComment("Built-in Iceberg orphan file cleanup job template")
        .withExecutable(resolveExecutable(IcebergRemoveOrphanFilesJob.class))
        .withClassName(IcebergRemoveOrphanFilesJob.class.getName())
        .withArguments(buildArguments())
        .withConfigs(IcebergSparkConfigUtils.buildTemplateSparkConfigs())
        .withCustomFields(
            Collections.singletonMap(JobTemplateProvider.PROPERTY_VERSION_KEY, VERSION))
        .build();
  }

  /**
   * Runs orphan file cleanup using named arguments.
   *
   * <p>Required: {@code --catalog name --table db.table}. Optional: {@code --older-than 'yyyy-MM-dd
   * HH:mm:ss'}, {@code --location path}, {@code --dry-run true|false}, {@code --prefix-listing
   * true|false}, and {@code --spark-conf json}. When {@code --prefix-listing} is omitted, the job
   * enables Iceberg {@code prefix_listing} when {@code table.io()} supports prefix operations.
   *
   * @param args named command-line arguments
   */
  public static void main(String[] args) {
    int exitCode = run(args);
    if (exitCode != 0) {
      System.exit(exitCode);
    }
  }

  static int run(String[] args) {
    try {
      Map<String, String> argMap =
          IcebergJobUtils.parseArguments(
              args,
              new HashSet<>(
                  Arrays.asList(
                      "catalog",
                      "table",
                      "older-than",
                      "location",
                      "dry-run",
                      "prefix-listing",
                      "spark-conf")),
              new HashSet<>(Arrays.asList("catalog", "table")));
      boolean dryRun = parseDryRun(argMap.get("dry-run"));
      Map<String, String> configs =
          IcebergJobUtils.parseCustomSparkConfigs(argMap.get("spark-conf"));
      SparkSession.Builder builder =
          SparkSession.builder().appName("Gravitino Built-in Iceberg Remove Orphan Files");
      configs.forEach(builder::config);

      try (SparkSession spark = builder.getOrCreate()) {
        IcebergJobUtils.requireIcebergSparkRuntime();
        List<Row> results =
            execute(
                spark,
                argMap.get("catalog"),
                argMap.get("table"),
                IcebergJobUtils.nullIfUnresolvedPlaceholder(argMap.get("older-than")),
                IcebergJobUtils.nullIfUnresolvedPlaceholder(argMap.get("location")),
                dryRun,
                IcebergJobUtils.nullIfUnresolvedPlaceholder(argMap.get("prefix-listing")));
        LOG.info(
            "Orphan file cleanup completed: {} files {}, table {}.{}",
            results.size(),
            dryRun ? "found (dry-run)" : "removed",
            argMap.get("catalog"),
            argMap.get("table"));
      }
      return 0;
    } catch (Exception e) {
      LOG.error("Error executing remove orphan files job", e);
      printUsage();
      return 1;
    }
  }

  /**
   * Runs one shared orphan scan on an existing Spark session. Shared by CLI {@link #main} and
   * tests.
   *
   * @return one path per reported orphan file
   */
  static List<Row> execute(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      @Nullable String olderThan,
      @Nullable String location,
      boolean dryRun,
      @Nullable String prefixListing)
      throws IOException {
    OrphanCleanupResult result =
        executeWithMetrics(
            spark, catalogName, tableIdentifier, olderThan, location, dryRun, prefixListing);
    List<Row> rows = new ArrayList<>(result.orphanPaths().size());
    for (String orphanPath : result.orphanPaths()) {
      rows.add(RowFactory.create(orphanPath));
    }
    return rows;
  }

  /**
   * Shared cleanup used by the standalone job and the maintenance task. Scans once with {@link
   * SparkActions#deleteOrphanFiles(Table)}, measures each reported path, then deletes only when
   * {@code dryRun} is false.
   */
  static OrphanCleanupResult executeWithMetrics(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      @Nullable String olderThan,
      @Nullable String location,
      boolean dryRun,
      @Nullable String prefixListing)
      throws IOException {
    IcebergJobUtils.requireEscapedStringLiteralsDisabled(spark);
    Table table = IcebergJobUtils.loadIcebergTable(spark, catalogName, tableIdentifier);
    String normalizedLocation = resolveAndValidateLocation(table, location);
    Boolean resolvedPrefixListing = resolvePrefixListing(prefixListing, table);
    Long olderThanMillis = resolveOlderThanMillis(spark, olderThan);
    if (olderThanMillis != null) {
      validateOlderThanInterval(spark, olderThanMillis);
    }

    DeleteOrphanFilesSparkAction action =
        SparkActions.get(spark).deleteOrphanFiles(table).location(normalizedLocation);
    if (olderThanMillis != null) {
      action.olderThan(olderThanMillis);
    }
    action.usePrefixListing(Boolean.TRUE.equals(resolvedPrefixListing));
    // Scan only; this job measures sizes and optionally deletes with table.io() afterwards.
    action.deleteWith(path -> {});
    LOG.info(
        "Scanning Iceberg orphan files for {}.{} location {} dryRun={} prefixListing={}",
        catalogName,
        tableIdentifier,
        normalizedLocation,
        dryRun,
        resolvedPrefixListing);
    DeleteOrphanFiles.Result scan = action.execute();

    List<String> orphanPaths = new ArrayList<>();
    long bytes = 0L;
    for (String orphanPath : scan.orphanFileLocations()) {
      orphanPaths.add(orphanPath);
      if (dryRun) {
        LOG.info("Orphan file (dry-run): {}", orphanPath);
      }
      bytes += sizeOf(table, orphanPath);
      if (!dryRun) {
        table.io().deleteFile(orphanPath);
      }
    }
    LOG.info(
        "Orphan file cleanup completed: {} files {}, {} bytes, table {}.{}",
        orphanPaths.size(),
        dryRun ? "found (dry-run)" : "removed",
        bytes,
        catalogName,
        tableIdentifier);
    return new OrphanCleanupResult(
        orphanPaths.size(), bytes, Collections.unmodifiableList(orphanPaths));
  }

  @Override
  public boolean hasBeforeMetrics() {
    return false;
  }

  @Override
  public TableSnapshotMetrics collectBeforeMetrics(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      Map<String, String> argsByName) {
    throw new IllegalStateException("Orphan cleanup must not sample before-metrics");
  }

  @Override
  public boolean shouldCheckSnapshotDrift() {
    return false;
  }

  @Override
  public TableSnapshotMetrics executeAndCollectAfter(
      SparkSession spark,
      String catalogName,
      String tableIdentifier,
      Map<String, String> argsByName,
      @Nullable TableSnapshotMetrics before)
      throws Exception {
    OrphanCleanupResult orphan =
        executeWithMetrics(
            spark,
            catalogName,
            tableIdentifier,
            IcebergJobUtils.nullIfUnresolvedPlaceholder(argsByName.get("older-than")),
            IcebergJobUtils.nullIfUnresolvedPlaceholder(argsByName.get("location")),
            parseDryRun(IcebergJobUtils.nullIfUnresolvedPlaceholder(argsByName.get("dry-run"))),
            IcebergJobUtils.nullIfUnresolvedPlaceholder(argsByName.get("prefix-listing")));
    Map<String, Object> metrics = new HashMap<>();
    metrics.put(IcebergOrphanFileRemovalContent.REMOVED_FILE_NUMBER_METRIC, orphan.filesRemoved());
    metrics.put(IcebergOrphanFileRemovalContent.REMOVED_FILE_SIZE_METRIC, orphan.bytesReclaimed());
    return TableSnapshotMetrics.of(
        IcebergJobUtils.currentSnapshotIdOrEmpty(spark, catalogName, tableIdentifier), metrics);
  }

  static boolean parseDryRun(@Nullable String value) {
    Preconditions.checkArgument(
        value == null || "false".equals(value) || "true".equals(value),
        "--dry-run must be true or false");
    return "true".equals(value);
  }

  /**
   * Resolves Iceberg {@code prefix_listing}. Explicit {@code true}/{@code false} wins; otherwise
   * enable when the table FileIO supports prefix operations so object-store listing can use FileIO
   * credentials instead of Hadoop FileSystem.
   *
   * @param value optional CLI / jobConf override
   * @param table loaded Iceberg table
   * @return {@code true}/{@code false} to pass through, or {@code null} to omit (Iceberg default)
   */
  @VisibleForTesting
  static Boolean resolvePrefixListing(@Nullable String value, Table table) {
    Preconditions.checkNotNull(table, "table");
    return resolvePrefixListing(value, table.io());
  }

  /**
   * Resolves Iceberg {@code prefix_listing} from an optional override and the table {@link FileIO}.
   *
   * @param value optional CLI / jobConf override
   * @param fileIO table FileIO
   * @return {@code true}/{@code false} to pass through, or {@code null} to omit (Iceberg default)
   */
  @VisibleForTesting
  static Boolean resolvePrefixListing(@Nullable String value, FileIO fileIO) {
    if (value != null && !value.codePoints().allMatch(Character::isWhitespace)) {
      Preconditions.checkArgument(
          "false".equals(value) || "true".equals(value), "--prefix-listing must be true or false");
      return Boolean.valueOf(value);
    }
    Preconditions.checkNotNull(fileIO, "table.io()");
    if (fileIO instanceof SupportsPrefixOperations) {
      return Boolean.TRUE;
    }
    return null;
  }

  /**
   * Best-effort size for one orphan path via the table {@link org.apache.iceberg.io.FileIO}.
   * Missing or unreadable files contribute {@code 0}.
   */
  @VisibleForTesting
  static long sizeOf(Table table, String location) {
    try {
      return table.io().newInputFile(location).getLength();
    } catch (RuntimeException e) {
      LOG.warn("Failed to measure orphan file size for {}: {}", location, e.toString());
      return 0L;
    }
  }

  /**
   * Converts a normalized {@code older_than} value to epoch millis using Spark {@code TIMESTAMP}
   * parsing, matching the previous procedure CALL. Returns {@code null} when omitted so Iceberg
   * keeps its default cutoff.
   */
  @VisibleForTesting
  @Nullable
  static Long resolveOlderThanMillis(SparkSession spark, @Nullable String olderThan) {
    String resolvedOlderThan = IcebergJobUtils.normalizeOlderThan(olderThan, Clock.systemUTC());
    if (resolvedOlderThan == null || resolvedOlderThan.isEmpty()) {
      return null;
    }
    Row row =
        spark
            .sql("SELECT unix_millis(TIMESTAMP " + lit(resolvedOlderThan).expr().sql() + ")")
            .head();
    if (row.isNullAt(0)) {
      throw new IllegalArgumentException("older_than timestamp cannot be parsed: " + olderThan);
    }
    return row.getLong(0);
  }

  /**
   * Rejects {@code older_than} newer than 24 hours before now, unless {@code spark.testing=true}.
   * SparkActions does not apply this Iceberg procedure safety check.
   */
  @VisibleForTesting
  static void validateOlderThanInterval(SparkSession spark, long olderThanMillis) {
    boolean isTesting = Boolean.parseBoolean(spark.conf().get("spark.testing", "false"));
    if (isTesting) {
      return;
    }
    long intervalMillis = System.currentTimeMillis() - olderThanMillis;
    if (intervalMillis < TimeUnit.DAYS.toMillis(1)) {
      throw new IllegalArgumentException(
          "Cannot remove orphan files with an interval less than 24 hours. Executing this "
              + "procedure with a short interval may corrupt the table if other operations are happening "
              + "at the same time. If you are absolutely confident that no concurrent operations will be "
              + "affected by removing orphan files with such a short interval, you can use the Action API "
              + "to remove orphan files with an arbitrary interval.");
    }
  }

  private static String resolveAndValidateLocation(Table table, @Nullable String location) {
    // Direct callers may pass an empty template value without CLI argument parsing.
    if (location == null || location.codePoints().allMatch(Character::isWhitespace)) {
      location = table.location();
    }
    // Lexical containment only — aligned with Iceberg DeleteOrphanFiles (no symlink model).
    OrphanFileLocationUtils.validateLocation(table.location(), location);
    return normalizeLocation(location).toString();
  }

  private static List<String> buildArguments() {
    return Arrays.asList(
        "--catalog",
        "{{catalog_name}}",
        "--table",
        "{{table_identifier}}",
        "--older-than",
        "{{older_than:-}}",
        "--location",
        "{{location:-}}",
        "--dry-run",
        "{{dry_run:-false}}",
        "--prefix-listing",
        "{{prefix_listing:-}}",
        "--spark-conf",
        "{{spark_conf:-}}");
  }

  private static void printUsage() {
    IcebergJobUtils.printCliUsage(
        IcebergRemoveOrphanFilesJob.class.getSimpleName(),
        ImmutableList.of(
            "  --catalog <name>          Iceberg catalog name registered in Spark",
            "  --table <identifier>      Fully qualified table name (e.g., db.table_name)"),
        IcebergJobUtils.withSparkConfUsage(
            "  --older-than <timestamp|days>  Remove orphans older than timestamp or relative day count",
            "                              Example: '2024-01-01 00:00:00'",
            "  --location <path>         Orphan scan root location",
            "  --dry-run <bool>          List orphans without deleting (true or false)",
            "  --prefix-listing <bool>   Force Iceberg prefix_listing; omit to auto-enable when FileIO supports it"),
        ImmutableList.of(
            "  --catalog iceberg_prod --table db.sample --dry-run true",
            "  --catalog iceberg_prod --table db.sample --older-than '2024-01-01 00:00:00'"));
  }
}
