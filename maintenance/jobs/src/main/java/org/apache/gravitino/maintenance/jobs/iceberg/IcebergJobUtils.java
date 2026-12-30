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
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.maintenance.optimizer.common.util.IcebergSparkConfigUtils;
import org.apache.gravitino.maintenance.optimizer.common.util.IdentifierUtils;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.IcebergSnapshotExpirationContent;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared utility methods for Iceberg maintenance jobs.
 *
 * <p>Provides SQL escaping, argument parsing, Spark configuration utilities, table/snapshot
 * helpers, and classpath checks used by built-in Iceberg Spark jobs.
 */
public final class IcebergJobUtils {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergJobUtils.class);

  private static final String ICEBERG_SPARK_CATALOG = "org.apache.iceberg.spark.SparkCatalog";

  /**
   * Matches a job template placeholder that no job configuration value replaced, e.g. {@code
   * {{use_caching}}}.
   */
  private static final Pattern UNRESOLVED_PLACEHOLDER_PATTERN = Pattern.compile("^\\{\\{[^{}]*}}$");

  /**
   * Matches an identifier level that is already backtick-quoted, up to the next level separator. A
   * backtick inside the quotes must be doubled, so a stray backtick in a raw name doesn't match.
   */
  private static final Pattern QUOTED_LEVEL_PATTERN =
      Pattern.compile("\\s*`[^`]*+(?:``[^`]*+)*+`\\s*(?=[.:]|$)");

  /** Matches an identifier level that Spark parses without backticks. */
  private static final Pattern PLAIN_LEVEL_PATTERN = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

  /**
   * Matches relative day wire values: a bare integer ({@code 7}) or legacy {@code 7d}/{@code 7D}.
   */
  private static final Pattern OLDER_THAN_RELATIVE_DAYS =
      Pattern.compile("^(\\d+)d?$", Pattern.CASE_INSENSITIVE);

  /** Formats {@code now - days} as the Iceberg {@code older_than} timestamp string. */
  private static final DateTimeFormatter OLDER_THAN_TIMESTAMP =
      DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ssXXX").withZone(ZoneOffset.UTC);

  /**
   * The Spark configurations that spark-submit decides. Set in the custom Spark configurations of a
   * job, which the driver applies, they would override the submitted value, e.g. run a job in local
   * mode inside the driver pod of a cluster.
   *
   * <p>Keep this and {@link #SPARK_KUBERNETES_PREFIX} aligned with the k8s job executor's {@code
   * SparkApplicationUtils}, which ignores the same configurations of spark_conf when it submits a
   * built-in job. The jobs jar runs in the driver without the executor plugin, so the rules can't
   * be shared as code.
   */
  private static final Set<String> SUBMIT_DECIDED_CONFIGS =
      ImmutableSet.of("spark.master", "spark.submit.deployMode");

  /**
   * The prefix of the Kubernetes configurations, which a job run may not set in its custom Spark
   * configurations: the driver creates the executor pods from them, with their image, service
   * account, Secrets, and volumes. Only the job executor configurations and job templates set them.
   */
  private static final String SPARK_KUBERNETES_PREFIX = "spark.kubernetes.";

  /**
   * Shared {@code --spark-conf} usage lines aligned with {@link #filterCustomSparkConfigs}. Catalog
   * and Iceberg extensions are <em>not</em> blocked: CLI jobs register them through spark-conf.
   */
  public static final List<String> SPARK_CONF_USAGE_LINES =
      ImmutableList.of(
          "  --spark-conf <json>       JSON map of custom Spark configurations",
          "                              Example: '{\"spark.sql.shuffle.partitions\":\"200\"}'",
          "                              Note: Ignored when already set by spark-submit: spark.master,",
          "                              spark.submit.deployMode. Always ignored: spark.kubernetes.*.",
          "                              CLI jobs must pass Iceberg catalog (and usually extensions)",
          "                              via spark-conf; those keys are not blocked.");

  private IcebergJobUtils() {}

  /**
   * Prints a consistent CLI usage block to {@code System.err}.
   *
   * @param jobSimpleName simple class name shown after {@code Usage:}
   * @param requiredLines required option lines (already indented)
   * @param optionalLines optional option lines (already indented); may be empty
   * @param exampleLines example lines; may be empty to omit the Examples section
   */
  public static void printCliUsage(
      String jobSimpleName,
      List<String> requiredLines,
      List<String> optionalLines,
      List<String> exampleLines) {
    System.err.println(formatCliUsage(jobSimpleName, requiredLines, optionalLines, exampleLines));
  }

  @VisibleForTesting
  static String formatCliUsage(
      String jobSimpleName,
      List<String> requiredLines,
      List<String> optionalLines,
      List<String> exampleLines) {
    Preconditions.checkArgument(StringUtils.isNotEmpty(jobSimpleName), "jobSimpleName");
    Preconditions.checkNotNull(requiredLines, "requiredLines");
    Preconditions.checkNotNull(optionalLines, "optionalLines");
    Preconditions.checkNotNull(exampleLines, "exampleLines");

    StringBuilder sb = new StringBuilder();
    sb.append("Usage: ").append(jobSimpleName).append(" [OPTIONS]\n\n");
    sb.append("Required Options:\n");
    appendLines(sb, requiredLines);
    if (!optionalLines.isEmpty()) {
      sb.append("\nOptional Options:\n");
      appendLines(sb, optionalLines);
    }
    if (!exampleLines.isEmpty()) {
      sb.append("\nExamples:\n");
      appendLines(sb, exampleLines);
    }
    return sb.toString();
  }

  /**
   * Appends {@link #SPARK_CONF_USAGE_LINES} after job-specific optional option lines.
   *
   * @param optionalWithoutSparkConf optional lines excluding {@code --spark-conf}
   * @return optional lines including the shared spark-conf note
   */
  public static List<String> withSparkConfUsage(String... optionalWithoutSparkConf) {
    return ImmutableList.<String>builder()
        .add(optionalWithoutSparkConf)
        .addAll(SPARK_CONF_USAGE_LINES)
        .build();
  }

  private static void appendLines(StringBuilder sb, List<String> lines) {
    for (String line : lines) {
      sb.append(line);
      if (!line.endsWith("\n")) {
        sb.append('\n');
      }
    }
  }

  /**
   * Return the given argument value unless it is an unresolved job template placeholder.
   *
   * <p>Job templates declare optional parameters as {@code {{name}}} placeholders. When the caller
   * omits a parameter, the server leaves the placeholder untouched and it reaches the job as a
   * literal {@code "{{name}}"} argument. Treating that as a real value would forward nonsense to
   * Iceberg, so callers use this method to map it back to "not supplied".
   *
   * @param value the argument value to inspect
   * @return the value, or null if it is null or an unresolved placeholder
   */
  @Nullable
  public static String nullIfUnresolvedPlaceholder(@Nullable String value) {
    if (value == null || UNRESOLVED_PLACEHOLDER_PATTERN.matcher(value.trim()).matches()) {
      return null;
    }
    return value;
  }

  /**
   * Escape single quotes in SQL string literals by replacing {@code '} with {@code ''}.
   *
   * <p>Suitable for expression-level literals such as {@code map('k','v')} entries. <b>Do not use
   * for Spark {@code CALL} named-arg strings</b> ({@code table => '...'}, {@code where => '...'},
   * …): with default {@code spark.sql.parser.escapedStringLiterals=false}, Spark treats {@code ''}
   * there as empty and drops the apostrophe. Use {@link #escapeSparkCallStringArg(String)} for
   * those CALL arguments.
   *
   * @param value the string value to escape
   * @return escaped string using SQL-standard quote doubling
   */
  public static String escapeSqlString(String value) {
    if (value == null) {
      return null;
    }
    return value.replace("'", "''");
  }

  /**
   * Escapes a value for a Spark {@code CALL} named-arg single-quoted string (e.g. {@code table =>
   * '...'}, {@code where => '...'}).
   *
   * <p>With the default {@code spark.sql.parser.escapedStringLiterals=false}, Spark still consumes
   * backslash escapes inside the outer single-quoted argument ({@code \\}, {@code \"}, {@code \'}),
   * but treats SQL-standard {@code ''} as empty and drops the apostrophe ({@code O''Brien} → {@code
   * OBrien}). Double every backslash first so one outer parse leaves inner escapes (from a
   * single-quoted predicate literal) intact, then encode {@code '} as {@code \'}.
   *
   * @param value the string value to escape
   * @return escaped string safe for use in a Spark CALL string argument, or null if input is null
   */
  public static String escapeSparkCallStringArg(String value) {
    if (value == null) {
      return null;
    }
    return value.replace("\\", "\\\\").replace("'", "\\'");
  }

  /**
   * Escape and quote a SQL identifier with backticks.
   *
   * <p>Internal backticks are doubled to prevent breaking out of the quoted identifier. The result
   * is wrapped in backticks so that identifiers containing special characters (whitespace, dots,
   * semicolons) are treated as a single identifier token.
   *
   * @param identifier the SQL identifier to escape and quote
   * @return backtick-quoted identifier safe for use in SQL, or null if input is null
   */
  public static String escapeSqlIdentifier(String identifier) {
    if (identifier == null) {
      return null;
    }
    String escaped = identifier.replace("`", "``");
    return "`" + escaped + "`";
  }

  /**
   * Builds a backtick-quoted {@code catalog.ns…table} SQL reference from a Spark table identifier
   * that may include hierarchical Iceberg namespace levels (e.g. {@code a.b.c.events}). Levels that
   * are already backtick-quoted are not quoted again.
   *
   * @param catalogName Spark catalog name
   * @param sparkTableIdentifier dotted schema…table identifier
   * @return qualified SQL identifier
   */
  public static String qualifyCatalogTableSql(String catalogName, String sparkTableIdentifier) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(catalogName), "catalogName must not be blank");
    StringBuilder sql = new StringBuilder(escapeSqlIdentifier(catalogName.trim()));
    for (String level : requireSparkTableIdentifier(sparkTableIdentifier)) {
      sql.append('.').append(escapeSqlIdentifier(level));
    }
    return sql.toString();
  }

  /**
   * Converts a Gravitino hierarchical schema in {@code schema.table} form into a Spark dotted
   * identifier. The schema may still use {@link IdentifierUtils#DEFAULT_SCHEMA_SEPARATOR} ({@code
   * :}); Spark SQL cannot parse that separator. Backtick-quoted levels are kept as they are, and a
   * separator inside the quotes doesn't split them.
   *
   * @param tableIdentifier schema.table or already-dotted Spark identifier
   * @return Spark identifier with nested namespace levels joined by {@code .}
   */
  public static String toSparkTableIdentifier(String tableIdentifier) {
    return String.join(".", splitTableIdentifier(tableIdentifier));
  }

  /**
   * Converts a table identifier into the text of an Iceberg procedure's {@code table} argument,
   * which Spark parses again as a multipart identifier. Levels that Spark can't parse bare, such as
   * {@code x-y}, are backtick-quoted. The result still has to be escaped as a string literal.
   *
   * @param tableIdentifier schema.table or already-dotted Spark identifier
   * @return identifier text for the {@code table} argument
   */
  public static String toProcedureTableIdentifier(String tableIdentifier) {
    List<String> levels = new ArrayList<>();
    for (String level : splitTableIdentifier(tableIdentifier)) {
      // A raw name with an apostrophe is passed through; callers quote such a name themselves.
      boolean parsable =
          isQuotedLevel(level)
              || PLAIN_LEVEL_PATTERN.matcher(level).matches()
              || level.indexOf('\'') >= 0;
      levels.add(parsable ? level : escapeSqlIdentifier(level));
    }
    return String.join(".", levels);
  }

  /**
   * Qualifies an Iceberg metadata table such as {@code files} or {@code all_files}.
   *
   * @param catalogName Spark catalog name
   * @param sparkTableIdentifier dotted schema…table identifier
   * @param metadataTable metadata table name (for example {@code files})
   * @return qualified SQL identifier including the metadata table
   */
  public static String qualifyCatalogMetadataTableSql(
      String catalogName, String sparkTableIdentifier, String metadataTable) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(metadataTable), "metadataTable must not be blank");
    return qualifyCatalogTableSql(catalogName, sparkTableIdentifier)
        + "."
        + escapeSqlIdentifier(metadataTable.trim());
  }

  /**
   * Validates a Spark table identifier has at least {@code schema.table} levels.
   *
   * @param sparkTableIdentifier dotted schema…table identifier
   * @return the split levels, without surrounding backticks
   */
  public static String[] requireSparkTableIdentifier(String sparkTableIdentifier) {
    return splitTableIdentifier(sparkTableIdentifier).stream()
        .map(IcebergJobUtils::unquoteLevel)
        .toArray(String[]::new);
  }

  /**
   * Starts a {@code CALL catalog.system.<procedure>(} fragment shared by Iceberg maintenance jobs.
   *
   * @param catalogName Spark catalog name
   * @param procedure system procedure name
   * @return mutable SQL builder positioned after the opening parenthesis
   */
  public static StringBuilder beginSystemProcedureCall(String catalogName, String procedure) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(catalogName), "catalogName must not be blank");
    Preconditions.checkArgument(StringUtils.isNotBlank(procedure), "procedure must not be blank");
    return new StringBuilder("CALL ")
        .append(escapeSqlIdentifier(catalogName))
        .append(".system.")
        .append(procedure)
        .append("(");
  }

  /**
   * Appends {@code table => '<identifier>'} using {@link #escapeSqlString(String)}.
   *
   * @param sql procedure CALL builder
   * @param sparkTableIdentifier Spark table id
   */
  public static void appendSqlStringTableArg(StringBuilder sql, String sparkTableIdentifier) {
    sql.append("table => '")
        .append(escapeSqlString(toProcedureTableIdentifier(sparkTableIdentifier)))
        .append("'");
  }

  /**
   * Appends {@code table => '<identifier>'} using {@link #escapeSparkCallStringArg(String)} for
   * nested CALL string arguments.
   *
   * @param sql procedure CALL builder
   * @param sparkTableIdentifier Spark table id
   */
  public static void appendSparkCallStringTableArg(StringBuilder sql, String sparkTableIdentifier) {
    sql.append("table => '")
        .append(escapeSparkCallStringArg(toProcedureTableIdentifier(sparkTableIdentifier)))
        .append("'");
  }

  /**
   * Parse command line arguments in --key value format.
   *
   * <p>Supports boolean flags (--flag without a value) by storing them with a "true" value.
   *
   * @param args command line arguments
   * @return map of argument names to values
   */
  public static Map<String, String> parseArguments(String[] args) {
    Map<String, String> argMap = new HashMap<>();

    for (int i = 0; i < args.length; i++) {
      if (args[i].startsWith("--")) {
        String key = args[i].substring(2); // Remove "--" prefix

        // Check if there's a value for this key (not another flag)
        if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
          String value = args[i + 1];
          // Only add non-empty values
          if (StringUtils.isNotBlank(value)) {
            argMap.put(key, value);
          }
          i++; // Skip the value in next iteration
        } else {
          // Boolean flag with no value - treat as "true"
          argMap.put(key, "true");
        }
      }
    }

    return argMap;
  }

  /**
   * Parse named arguments with explicit values and validate supported and required names.
   *
   * <p>Blank values and unresolved template placeholders are normalized to null. Duplicate names,
   * unknown names, missing values, and absent required arguments are rejected. Unlike the
   * single-argument overload, this parser does not accept bare boolean flags.
   *
   * @param args command line arguments
   * @param supported allowed argument names without the leading dashes
   * @param requiredArguments required argument names without the leading dashes
   * @return map of argument names to normalized values
   * @throws IllegalArgumentException if arguments are invalid
   */
  public static Map<String, String> parseArguments(
      String[] args, Set<String> supported, Set<String> requiredArguments) {
    Map<String, String> parsed = new HashMap<>();
    for (int i = 0; i < args.length; i += 2) {
      String flag = args[i];
      if (flag == null || !flag.startsWith("--") || !supported.contains(flag.substring(2))) {
        throw new IllegalArgumentException("Unknown argument: " + flag);
      }
      if (i + 1 == args.length || args[i + 1] == null || args[i + 1].startsWith("--")) {
        throw new IllegalArgumentException("Missing value for " + flag);
      }
      String key = flag.substring(2);
      if (parsed.containsKey(key)) {
        throw new IllegalArgumentException("Duplicate argument: " + flag);
      }
      String value = nullIfUnresolvedPlaceholder(args[i + 1].trim());
      parsed.put(key, StringUtils.isBlank(value) ? null : value);
    }
    for (String required : requiredArguments) {
      if (parsed.get(required) == null) {
        throw new IllegalArgumentException("--" + required + " is required");
      }
    }
    return parsed;
  }

  /**
   * Parse custom Spark configurations from JSON string.
   *
   * @param sparkConfJson JSON string containing Spark configurations
   * @return map of Spark configuration keys to values
   * @throws IllegalArgumentException if JSON parsing fails
   */
  public static Map<String, String> parseCustomSparkConfigs(String sparkConfJson) {
    return filterCustomSparkConfigs(
        IcebergSparkConfigUtils.parseFlatJsonMap(sparkConfJson, "spark-conf"));
  }

  /**
   * Parses the shared Iceberg rewrite/update-stats {@code --options} JSON map.
   *
   * <p>Both {@code builtin-iceberg-rewrite-data-files} and {@code builtin-iceberg-update-stats}
   * receive the same compaction {@code rewriteOptions} bag through this argument. Parse errors name
   * {@code --options}. Nested objects and arrays are rejected.
   *
   * @param optionsJson JSON string; {@code null} or empty yields an empty map
   * @return option keys to values
   */
  public static Map<String, String> parseOptionsJson(@Nullable String optionsJson) {
    return IcebergSparkConfigUtils.parseFlatJsonMap(optionsJson, "options");
  }

  /**
   * Resolves the MSE target from shared {@code options}, falling back to the policy default.
   *
   * @param optionsJson rewrite/update-stats {@code options} JSON, or {@code null} when unset
   * @return target file size in bytes
   */
  public static long resolveTargetFileSizeBytes(@Nullable String optionsJson) {
    String resolved = nullIfUnresolvedPlaceholder(optionsJson);
    if (StringUtils.isBlank(resolved)) {
      return IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES;
    }
    return parseTargetFileSizeBytes(
        parseOptionsJson(resolved).get(IcebergDataCompactionContent.TARGET_FILE_SIZE_OPTION));
  }

  /**
   * Parses {@code target-file-size-bytes}. Blank values use the policy default.
   *
   * @param value option value, or {@code null} when unset
   * @return target file size in bytes
   */
  public static long parseTargetFileSizeBytes(@Nullable String value) {
    if (StringUtils.isBlank(value)) {
      return IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES;
    }
    try {
      long parsed = Long.parseLong(value.trim());
      if (parsed <= 0) {
        throw new IllegalArgumentException("target-file-size-bytes must be a positive long");
      }
      return parsed;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("target-file-size-bytes must be a positive long", e);
    }
  }

  /**
   * Resolves Iceberg {@code min-file-size-bytes} from shared {@code options}.
   *
   * <p>When the option is absent, uses Iceberg's default {@code 0.75 * target-file-size-bytes}.
   *
   * @param optionsJson rewrite/update-stats {@code options} JSON, or {@code null} when unset
   * @return minimum file size selected for rewrite
   */
  public static long resolveMinFileSizeBytes(@Nullable String optionsJson) {
    Map<String, String> options = parseResolvedOptions(optionsJson);
    long targetFileSizeBytes =
        parseTargetFileSizeBytes(options.get(IcebergDataCompactionContent.TARGET_FILE_SIZE_OPTION));
    return parsePositiveLongOption(
        options.get(IcebergDataCompactionContent.MIN_FILE_SIZE_BYTES_OPTION),
        IcebergDataCompactionContent.defaultMinFileSizeBytes(targetFileSizeBytes),
        IcebergDataCompactionContent.MIN_FILE_SIZE_BYTES_OPTION);
  }

  /**
   * Resolves Iceberg {@code max-file-size-bytes} from shared {@code options}.
   *
   * <p>When the option is absent, uses Iceberg's default {@code 1.8 * target-file-size-bytes}.
   *
   * @param optionsJson rewrite/update-stats {@code options} JSON, or {@code null} when unset
   * @return maximum file size selected for rewrite when exceeded
   */
  public static long resolveMaxFileSizeBytes(@Nullable String optionsJson) {
    Map<String, String> options = parseResolvedOptions(optionsJson);
    long targetFileSizeBytes =
        parseTargetFileSizeBytes(options.get(IcebergDataCompactionContent.TARGET_FILE_SIZE_OPTION));
    return parsePositiveLongOption(
        options.get(IcebergDataCompactionContent.MAX_FILE_SIZE_BYTES_OPTION),
        IcebergDataCompactionContent.defaultMaxFileSizeBytes(targetFileSizeBytes),
        IcebergDataCompactionContent.MAX_FILE_SIZE_BYTES_OPTION);
  }

  private static Map<String, String> parseResolvedOptions(@Nullable String optionsJson) {
    String resolved = nullIfUnresolvedPlaceholder(optionsJson);
    if (StringUtils.isBlank(resolved)) {
      return Collections.emptyMap();
    }
    return parseOptionsJson(resolved);
  }

  private static long parsePositiveLongOption(
      @Nullable String value, long defaultValue, String optionName) {
    if (StringUtils.isBlank(value)) {
      return defaultValue;
    }
    try {
      long parsed = Long.parseLong(value.trim());
      if (parsed <= 0) {
        throw new IllegalArgumentException(optionName + " must be a positive long");
      }
      return parsed;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(optionName + " must be a positive long", e);
    }
  }

  /**
   * Filter the custom Spark configurations of a job, which the driver applies when it creates the
   * SparkSession, against the configurations spark-submit has already set for the driver.
   *
   * <p>{@code spark.master} and {@code spark.submit.deployMode} are dropped if spark-submit has set
   * them, as the job would otherwise run with another master than it was submitted to. The {@code
   * spark.kubernetes.*} configurations are dropped, as whoever runs a job sets them here, while the
   * driver creates the executor pods from them. A blank value leaves a configuration unset.
   *
   * @param configs the custom Spark configurations
   * @return the custom Spark configurations to apply
   */
  public static Map<String, String> filterCustomSparkConfigs(Map<String, String> configs) {
    // new SparkConf() reads the spark.* system properties on purpose: spark-submit sets the
    // configurations it submitted the job with as system properties before it calls main().
    return filterCustomSparkConfigs(configs, new SparkConf());
  }

  @VisibleForTesting
  static Map<String, String> filterCustomSparkConfigs(
      Map<String, String> configs, SparkConf submittedConf) {
    Map<String, String> filtered = new LinkedHashMap<>();
    configs.forEach(
        (key, value) -> {
          // A blank value leaves a configuration unset, as the k8s job executor does.
          if (StringUtils.isBlank(value)) {
            return;
          }
          if (key.startsWith(SPARK_KUBERNETES_PREFIX)) {
            // The value isn't logged, as it may name a Secret.
            LOG.warn(
                "Ignored {} of the custom Spark configurations, as only the job executor"
                    + " configurations and job templates may set {}*",
                key,
                SPARK_KUBERNETES_PREFIX);
            return;
          }
          if (SUBMIT_DECIDED_CONFIGS.contains(key) && submittedConf.contains(key)) {
            LOG.warn(
                "Ignored {}={} of the custom Spark configurations, as the job is submitted with"
                    + " {}={}. Set it when submitting the job instead, for a built-in job by the"
                    + " spark_master parameter.",
                key,
                value,
                key,
                submittedConf.get(key));
            return;
          }
          filtered.put(key, value);
        });
    return ImmutableMap.copyOf(filtered);
  }

  /**
   * Ensures the Iceberg Spark runtime is on the current classpath.
   *
   * <p>Built-in templates configure {@code IcebergSparkSessionExtensions} and {@code SparkCatalog},
   * but Spark only warns when those classes are missing and continues without Iceberg support. Call
   * this after {@code SparkSession} creation and fail the job when the runtime is absent.
   *
   * @throws IllegalStateException when required Iceberg Spark classes cannot be loaded
   */
  public static void requireIcebergSparkRuntime() {
    requireClass(
        IcebergSparkConfigUtils.ICEBERG_SPARK_EXTENSIONS, "Iceberg Spark session extensions");
    requireClass(ICEBERG_SPARK_CATALOG, "Iceberg Spark catalog");
  }

  /**
   * Requires {@code spark.sql.parser.escapedStringLiterals=false} (Spark's default).
   *
   * <p>Built-in CALL builders that use {@link #escapeSparkCallStringArg(String)} ({@code '} →
   * {@code \'}), and orphan-file literals rendered via Spark {@code lit().expr().sql()}, depend on
   * backslash escapes. With {@code escapedStringLiterals=true}, those encodings are not reliable.
   *
   * @param spark active Spark session
   * @throws IllegalArgumentException when the setting is enabled
   */
  public static void requireEscapedStringLiteralsDisabled(SparkSession spark) {
    Preconditions.checkNotNull(spark, "spark");
    Preconditions.checkArgument(
        !Boolean.parseBoolean(spark.conf().get("spark.sql.parser.escapedStringLiterals", "false")),
        "spark.sql.parser.escapedStringLiterals must be false");
  }

  /**
   * Checks the Iceberg Spark runtime after the session is created, then stops Spark and exits the
   * process on failure. Also requires {@link #requireEscapedStringLiteralsDisabled(SparkSession)}.
   *
   * @param spark Spark session created for this job; stopped if the runtime check fails
   */
  public static void requireIcebergSparkRuntimeOrExit(SparkSession spark) {
    try {
      requireIcebergSparkRuntime();
      requireEscapedStringLiteralsDisabled(spark);
    } catch (IllegalStateException | IllegalArgumentException e) {
      System.err.println("Error: " + e.getMessage());
      spark.stop();
      System.exit(1);
      return;
    }
  }

  /**
   * Loads an Iceberg table via Spark.
   *
   * <p>Catches checked {@link Exception} (not only Spark {@code NoSuchTableException}) so the
   * Gravitino server can load callers without Spark catalyst on the classpath.
   *
   * @param spark active Spark session
   * @param catalogName Iceberg catalog name
   * @param tableIdentifier schema.table identifier; hierarchical schemas may still use {@code :}
   * @return loaded Iceberg table
   */
  public static Table loadIcebergTable(
      SparkSession spark, String catalogName, String tableIdentifier) {
    try {
      // Force CatalogManager to load the named catalog first. Spark3Util.catalogAndIdentifier
      // swallows load failures and falls back to the session catalog (spark_catalog), which then
      // fails with REQUIRES_SINGLE_PART_NAMESPACE and hides the real REST/config error.
      spark.sessionState().catalogManager().catalog(catalogName);
      return Spark3Util.loadIcebergTable(
          spark, qualifyCatalogTableSql(catalogName, tableIdentifier));
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException(
          "Failed to load Iceberg table for " + catalogName + "." + tableIdentifier, e);
    }
  }

  /**
   * @param spark active Spark session
   * @param catalogName Iceberg catalog name
   * @param tableIdentifier fully qualified table name
   * @return current snapshot id
   * @throws IllegalStateException when the table has no current snapshot
   */
  public static long requireCurrentSnapshotId(
      SparkSession spark, String catalogName, String tableIdentifier) {
    Snapshot snapshot = loadIcebergTable(spark, catalogName, tableIdentifier).currentSnapshot();
    if (snapshot == null) {
      throw new IllegalStateException(
          "Iceberg table has no current snapshot: " + catalogName + "." + tableIdentifier);
    }
    return snapshot.snapshotId();
  }

  /**
   * After expiry/orphan, HEAD may briefly be empty; report {@code -1} in that case.
   *
   * @param spark active Spark session
   * @param catalogName Iceberg catalog name
   * @param tableIdentifier fully qualified table name
   * @return current snapshot id, or {@code -1} when HEAD is empty
   */
  public static long currentSnapshotIdOrEmpty(
      SparkSession spark, String catalogName, String tableIdentifier) {
    Snapshot snapshot = loadIcebergTable(spark, catalogName, tableIdentifier).currentSnapshot();
    return snapshot == null ? -1L : snapshot.snapshotId();
  }

  /**
   * Expands relative day counts (bare {@code 7}, or legacy {@code 7d}) to a UTC Iceberg {@code
   * older_than} timestamp; absolute timestamps pass through. Null/blank stay as-is. Pass {@link
   * Clock#systemUTC()} in production.
   */
  public static String normalizeOlderThan(@Nullable String olderThan, Clock clock) {
    if (StringUtils.isBlank(olderThan)) {
      return olderThan;
    }
    Preconditions.checkNotNull(clock, "clock");
    String trimmed = olderThan.trim();
    Matcher matcher = OLDER_THAN_RELATIVE_DAYS.matcher(trimmed);
    if (!matcher.matches()) {
      return olderThan;
    }
    long days = Long.parseLong(matcher.group(1));
    IcebergSnapshotExpirationContent.validateOlderThanDays(days);
    try {
      return OLDER_THAN_TIMESTAMP.format(clock.instant().minus(days, ChronoUnit.DAYS));
    } catch (DateTimeException | ArithmeticException e) {
      throw new IllegalArgumentException(
          "older_than days cannot be represented as a retention timestamp", e);
    }
  }

  /** Visible for unit tests that assert the missing-class error message. */
  static void requireClassForTest(String className, String description) {
    requireClass(className, description);
  }

  /**
   * Splits a table identifier into levels, expanding a hierarchical schema. The levels are trimmed
   * and keep their backticks if they are quoted.
   */
  private static List<String> splitTableIdentifier(String tableIdentifier) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(tableIdentifier), "table identifier must not be blank");
    List<String> dotted = splitOutsideQuotes(tableIdentifier, '.');
    Preconditions.checkArgument(
        dotted.size() >= 2,
        "table identifier must have at least schema.table, but got: %s",
        tableIdentifier);
    List<String> levels = new ArrayList<>();
    for (String schemaLevel : dotted.subList(0, dotted.size() - 1)) {
      levels.addAll(
          splitOutsideQuotes(schemaLevel, IdentifierUtils.DEFAULT_SCHEMA_SEPARATOR.charAt(0)));
    }
    levels.add(dotted.get(dotted.size() - 1));
    for (String level : levels) {
      Preconditions.checkArgument(
          StringUtils.isNotBlank(unquoteLevel(level)),
          "table identifier contains an empty level: %s",
          tableIdentifier);
    }
    return levels;
  }

  private static List<String> splitOutsideQuotes(String text, char separator) {
    List<String> parts = new ArrayList<>();
    Matcher quoted = QUOTED_LEVEL_PATTERN.matcher(text);
    int partStart = 0;
    int pos = 0;
    boolean atLevelStart = true;
    while (pos < text.length()) {
      if (atLevelStart && quoted.region(pos, text.length()).lookingAt()) {
        pos = quoted.end();
        atLevelStart = false;
        continue;
      }
      char current = text.charAt(pos);
      if (current == separator) {
        parts.add(text.substring(partStart, pos).trim());
        partStart = pos + 1;
      }
      atLevelStart = current == '.' || current == ':';
      pos++;
    }
    parts.add(text.substring(partStart).trim());
    return parts;
  }

  private static boolean isQuotedLevel(String level) {
    return QUOTED_LEVEL_PATTERN.matcher(level).matches();
  }

  private static String unquoteLevel(String level) {
    return isQuotedLevel(level) ? level.substring(1, level.length() - 1).replace("``", "`") : level;
  }

  private static void requireClass(String className, String description) {
    ClassLoader contextLoader = Thread.currentThread().getContextClassLoader();
    ClassLoader fallbackLoader = IcebergJobUtils.class.getClassLoader();
    try {
      // initialize=false: only verify the class is loadable; avoid running <clinit> here and
      // misreporting init-time LinkageError as a missing iceberg-spark-runtime jar.
      Class.forName(className, false, contextLoader != null ? contextLoader : fallbackLoader);
    } catch (ClassNotFoundException | LinkageError first) {
      if (contextLoader != null && contextLoader != fallbackLoader) {
        try {
          Class.forName(className, false, fallbackLoader);
          return;
        } catch (ClassNotFoundException | LinkageError ignored) {
          // Fall through to the user-facing error.
        }
      }
      throw new IllegalStateException(
          String.format(
              "Missing %s (%s). Built-in Iceberg jobs need iceberg-spark-runtime on the Spark "
                  + "classpath, for example installed into the Spark environment or the Spark "
                  + "image. With the k8s job executor, spark.jars in spark_conf or in "
                  + "gravitino.jobExecutor.k8s.spark.conf.* adds it too. With the local job "
                  + "executor, spark.jars in spark_conf doesn't, as the driver applies spark_conf "
                  + "only after it starts. A stock Spark distribution does not include it. Match "
                  + "the artifact to your Spark, Scala, and Iceberg versions.",
              description, className),
          first);
    }
  }
}
