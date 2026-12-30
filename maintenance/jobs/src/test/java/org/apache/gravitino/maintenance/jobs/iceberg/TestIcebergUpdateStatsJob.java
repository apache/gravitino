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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.gravitino.job.JobTemplateProvider;
import org.apache.gravitino.job.SparkJobTemplate;
import org.apache.gravitino.maintenance.optimizer.api.common.StatisticEntry;
import org.apache.gravitino.maintenance.optimizer.common.conf.OptimizerConfig;
import org.apache.gravitino.maintenance.optimizer.common.util.GravitinoClientUtils;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

public class TestIcebergUpdateStatsJob {

  @Test
  public void testJobTemplateHasCorrectNameAndVersion() {
    IcebergUpdateStatsAndMetricsJob job = new IcebergUpdateStatsAndMetricsJob();
    SparkJobTemplate template = job.jobTemplate();

    assertNotNull(template);
    assertEquals("builtin-iceberg-update-stats", template.name());
    assertTrue(template.name().matches(JobTemplateProvider.BUILTIN_NAME_PATTERN));
    assertEquals("v8", template.customFields().get(JobTemplateProvider.PROPERTY_VERSION_KEY));
  }

  @Test
  public void testJobTemplateArguments() {
    IcebergUpdateStatsAndMetricsJob job = new IcebergUpdateStatsAndMetricsJob();
    SparkJobTemplate template = job.jobTemplate();

    assertEquals(
        Arrays.asList(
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
            "{{spark_conf:-}}"),
        template.arguments());
  }

  @Test
  public void testJobTemplateHasSparkConfigs() {
    IcebergUpdateStatsAndMetricsJob job = new IcebergUpdateStatsAndMetricsJob();
    SparkJobTemplate template = job.jobTemplate();

    Map<String, String> configs = template.configs();
    assertNotNull(configs);
    assertTrue(configs.containsKey("spark.master"));
    assertTrue(configs.containsKey("spark.executor.instances"));
    assertTrue(configs.containsKey("spark.executor.cores"));
    assertTrue(configs.containsKey("spark.executor.memory"));
    assertTrue(configs.containsKey("spark.driver.memory"));
    assertTrue(configs.containsKey("spark.sql.catalog.{{catalog_name}}"));
    assertTrue(configs.containsKey("spark.sql.catalog.{{catalog_name}}.type"));
    assertTrue(configs.containsKey("spark.sql.catalog.{{catalog_name}}.uri"));
    assertTrue(configs.containsKey("spark.sql.catalog.{{catalog_name}}.warehouse"));
    assertEquals("{{catalog_name}}", configs.get("spark.sql.defaultCatalog"));
    assertEquals(
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        configs.get("spark.sql.extensions"));
  }

  @Test
  public void testParseArguments() {
    String[] args = {
      "--catalog", "cat",
      "--table", "db.tbl",
      "--update-mode", "metrics",
      "--updater-options", "{\"metalake\":\"ml\",\"gravitino_uri\":\"http://localhost:8090\"}",
      "--spark-conf", "{\"spark.master\":\"local[2]\"}"
    };

    Map<String, String> parsed = IcebergUpdateStatsAndMetricsJob.parseArguments(args);
    assertEquals("cat", parsed.get("catalog"));
    assertEquals("db.tbl", parsed.get("table"));
    assertEquals("metrics", parsed.get("update-mode"));
    assertEquals(
        "{\"metalake\":\"ml\",\"gravitino_uri\":\"http://localhost:8090\"}",
        parsed.get("updater-options"));
    assertEquals("{\"spark.master\":\"local[2]\"}", parsed.get("spark-conf"));
  }

  @Test
  public void testBuildStatsSql() {
    String tableSql = IcebergUpdateStatsAndMetricsJob.buildTableStatsSql("cat", "db.tbl");
    String partitionSql = IcebergUpdateStatsAndMetricsJob.buildPartitionStatsSql("cat", "db.tbl");

    assertTrue(tableSql.contains("FROM `cat`.`db`.`tbl`.`files`"));
    assertTrue(tableSql.contains("AS `data-file-mse`"));
    assertTrue(tableSql.contains("AS `data-file-number`"));
    assertTrue(tableSql.contains("AS `data-total-size`"));
    assertTrue(tableSql.contains("AS `data-small-number`"));
    assertTrue(tableSql.contains("AS `data-avg-size`"));
    assertTrue(tableSql.contains("content = 0 AND file_size_in_bytes < 33554432"));
    assertTrue(tableSql.contains("AVG(CASE WHEN content = 0 THEN file_size_in_bytes END)"));
    assertTrue(tableSql.contains("AS `rewrite-file-number`"));
    assertTrue(tableSql.contains("AS `rewrite-total-size`"));
    assertTrue(tableSql.contains("AS `delete-file-number`"));
    assertTrue(tableSql.contains("CASE WHEN content = 0 THEN POWER("));
    assertTrue(tableSql.contains("file_size_in_bytes < 33554432"));
    assertTrue(tableSql.contains("134217728 - LEAST(134217728, file_size_in_bytes)"));
    assertTrue(tableSql.contains("file_size_in_bytes < 100663296"));
    assertTrue(tableSql.contains("file_size_in_bytes > 241591910"));
    assertTrue(partitionSql.contains("FROM `cat`.`db`.`tbl`.`files`"));
    assertTrue(partitionSql.contains("GROUP BY partition"));
    assertTrue(partitionSql.startsWith("SELECT partition"));
    assertTrue(partitionSql.contains("file_size_in_bytes < 33554432"));
    assertTrue(partitionSql.contains("134217728 - LEAST(134217728, file_size_in_bytes)"));
    assertTrue(partitionSql.contains("AS `data-small-number`"));
    assertTrue(partitionSql.contains("AS `data-avg-size`"));
    assertTrue(partitionSql.contains("AS `rewrite-file-number`"));
    assertTrue(partitionSql.contains("file_size_in_bytes < 100663296"));
    assertTrue(partitionSql.contains("file_size_in_bytes > 241591910"));

    String customSql =
        IcebergUpdateStatsAndMetricsJob.buildTableStatsSql("cat", "db.tbl", 268435456L);
    assertTrue(customSql.contains("268435456 - LEAST(268435456, file_size_in_bytes)"));
    assertTrue(customSql.contains("file_size_in_bytes < 201326592"));
    assertTrue(customSql.contains("file_size_in_bytes > 483183820"));
    String customRangeSql =
        IcebergUpdateStatsAndMetricsJob.buildTableStatsSql(
            "cat", "db.tbl", 268435456L, 1048576L, 2097152L);
    assertTrue(customRangeSql.contains("file_size_in_bytes < 1048576"));
    assertTrue(customRangeSql.contains("file_size_in_bytes > 2097152"));
    assertEquals(134217728L, IcebergJobUtils.resolveTargetFileSizeBytes(null));
    assertEquals(
        268435456L,
        IcebergJobUtils.resolveTargetFileSizeBytes("{\"target-file-size-bytes\":\"268435456\"}"));
  }

  @Test
  public void testToStatisticsIncludesDataOnlySmallAndAvgMetrics() {
    StructType schema =
        new StructType()
            .add("file-number", DataTypes.LongType)
            .add("data-file-number", DataTypes.LongType)
            .add("data-total-size", DataTypes.LongType)
            .add("data-small-number", DataTypes.LongType)
            .add("data-avg-size", DataTypes.DoubleType)
            .add("rewrite-file-number", DataTypes.LongType)
            .add("rewrite-total-size", DataTypes.LongType)
            .add("position-delete-file-number", DataTypes.LongType)
            .add("equality-delete-file-number", DataTypes.LongType)
            .add("delete-file-number", DataTypes.LongType)
            .add("small-file-number", DataTypes.LongType)
            .add("data-file-mse", DataTypes.DoubleType)
            .add("avg-file-size", DataTypes.DoubleType)
            .add("total-file-size", DataTypes.LongType);
    List<StatisticEntry<?>> statistics =
        IcebergUpdateStatsAndMetricsJob.toStatistics(
            new GenericRowWithSchema(
                new Object[] {
                  5L, 3L, 300L, 2L, 100.0D, 3L, 300L, 1L, 1L, 2L, 4L, 10.0D, 80.0D, 400L
                },
                schema));
    Map<String, Object> stats =
        statistics.stream()
            .collect(Collectors.toMap(StatisticEntry::name, stat -> stat.value().value()));

    assertEquals(14, statistics.size());
    assertEquals(2L, stats.get("custom-data-small-number"));
    assertEquals(100.0D, stats.get("custom-data-avg-size"));
    assertEquals(4L, stats.get("custom-small-file-number"));
    assertEquals(80.0D, stats.get("custom-avg-file-size"));
  }

  @Test
  public void testParseUpdateMode() {
    assertEquals(
        IcebergUpdateStatsAndMetricsJob.UpdateMode.ALL,
        IcebergUpdateStatsAndMetricsJob.parseUpdateMode(null));
    assertEquals(
        IcebergUpdateStatsAndMetricsJob.UpdateMode.ALL,
        IcebergUpdateStatsAndMetricsJob.parseUpdateMode(""));
    assertEquals(
        IcebergUpdateStatsAndMetricsJob.UpdateMode.STATS,
        IcebergUpdateStatsAndMetricsJob.parseUpdateMode("stats"));
    assertEquals(
        IcebergUpdateStatsAndMetricsJob.UpdateMode.METRICS,
        IcebergUpdateStatsAndMetricsJob.parseUpdateMode("metrics"));
    assertEquals(
        IcebergUpdateStatsAndMetricsJob.UpdateMode.ALL,
        IcebergUpdateStatsAndMetricsJob.parseUpdateMode("all"));
    assertThrows(
        IllegalArgumentException.class,
        () -> IcebergUpdateStatsAndMetricsJob.parseUpdateMode("invalid"));
  }

  @Test
  public void testParseJsonOptions() {
    Map<String, String> parsed =
        IcebergUpdateStatsAndMetricsJob.parseJsonOptions(
            "{\"a\":\"b\",\"x\":1,\"flag\":true,\"nil\":null}", "updater-options");
    assertEquals("b", parsed.get("a"));
    assertEquals("1", parsed.get("x"));
    assertEquals("true", parsed.get("flag"));
    assertEquals("", parsed.get("nil"));

    IllegalArgumentException invalidJson =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                IcebergUpdateStatsAndMetricsJob.parseJsonOptions("{not_json}", "updater-options"));
    assertTrue(invalidJson.getMessage().contains("--updater-options"));

    IllegalArgumentException nested =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                IcebergUpdateStatsAndMetricsJob.parseJsonOptions(
                    "{\"nested\":{\"a\":1}}", "updater-options"));
    assertTrue(nested.getMessage().contains("--updater-options"));

    IllegalArgumentException array =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                IcebergUpdateStatsAndMetricsJob.parseJsonOptions(
                    "{\"array\":[1,2,3]}", "spark-conf"));
    assertTrue(array.getMessage().contains("--spark-conf"));
  }

  @Test
  public void testParseCustomSparkConfigsUsesSparkConfFlagName() {
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () -> IcebergUpdateStatsAndMetricsJob.parseCustomSparkConfigs("{not_json}"));
    assertTrue(ex.getMessage().contains("--spark-conf"));
  }

  @Test
  public void testBuildOptimizerProperties() {
    Map<String, String> options = new HashMap<>();
    options.put("gravitino_uri", "http://localhost:8090");
    options.put("metalake", "ml");
    options.put("gravitino.optimizer.jdbcMetrics.jdbcUrl", "jdbc:mysql://localhost:3306/metrics");
    Map<String, String> optimizerProperties =
        GravitinoClientUtils.normalizeUpdaterConnectionOptions(options);

    assertEquals("http://localhost:8090", optimizerProperties.get(OptimizerConfig.GRAVITINO_URI));
    assertEquals("ml", optimizerProperties.get(OptimizerConfig.GRAVITINO_METALAKE));
    assertEquals(
        "jdbc:mysql://localhost:3306/metrics",
        optimizerProperties.get("gravitino.optimizer.jdbcMetrics.jdbcUrl"));
  }

  @Test
  public void testBuildOptimizerPropertiesCopiesAuthAliases() {
    Map<String, String> options = new HashMap<>();
    options.put("gravitino_uri", "http://localhost:8090");
    options.put("metalake", "ml");
    options.put("auth_type", "basic");
    options.put("username", "admin");
    options.put("password", "YourSecureGravitinoPassword");
    Map<String, String> optimizerProperties =
        GravitinoClientUtils.normalizeUpdaterConnectionOptions(options);
    assertEquals("basic", optimizerProperties.get(OptimizerConfig.AUTH_TYPE));
    assertEquals("admin", optimizerProperties.get(OptimizerConfig.AUTH_USERNAME));
    assertEquals(
        "YourSecureGravitinoPassword", optimizerProperties.get(OptimizerConfig.AUTH_PASSWORD));
  }

  @Test
  public void testRequireGravitinoUri() {
    Map<String, String> withUri = new HashMap<>();
    withUri.put(OptimizerConfig.GRAVITINO_URI, "http://localhost:8090");
    GravitinoClientUtils.requireGravitinoUri(withUri);

    assertThrows(
        IllegalArgumentException.class,
        () -> GravitinoClientUtils.requireGravitinoUri(Collections.emptyMap()));
  }

  @Test
  public void testRequireGravitinoConfig() {
    Map<String, String> optimizerProperties = new HashMap<>();
    optimizerProperties.put(OptimizerConfig.GRAVITINO_URI, "http://localhost:8090");
    optimizerProperties.put(OptimizerConfig.GRAVITINO_METALAKE, "ml");
    assertEquals(
        optimizerProperties,
        IcebergUpdateStatsAndMetricsJob.requireGravitinoConfig(optimizerProperties));

    Map<String, String> uriOnly = new HashMap<>();
    uriOnly.put(OptimizerConfig.GRAVITINO_URI, "http://localhost:8090");
    assertThrows(
        IllegalArgumentException.class,
        () -> IcebergUpdateStatsAndMetricsJob.requireGravitinoConfig(uriOnly));

    assertThrows(
        IllegalArgumentException.class,
        () -> IcebergUpdateStatsAndMetricsJob.requireGravitinoConfig(Collections.emptyMap()));
  }
}
