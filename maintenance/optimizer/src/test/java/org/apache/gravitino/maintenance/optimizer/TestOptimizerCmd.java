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

package org.apache.gravitino.maintenance.optimizer;

import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.maintenance.optimizer.monitor.evaluator.MetricsEvaluatorForTest;
import org.apache.gravitino.maintenance.optimizer.monitor.job.TableJobRelationProviderForTest;
import org.apache.gravitino.maintenance.optimizer.monitor.metrics.MetricsProviderForTest;
import org.apache.gravitino.maintenance.optimizer.recommender.StatisticsProviderForCmdTest;
import org.apache.gravitino.maintenance.optimizer.recommender.StrategyProviderForCmdTest;
import org.apache.gravitino.maintenance.optimizer.recommender.SubmitStrategyHandlerForCmdTest;
import org.apache.gravitino.maintenance.optimizer.recommender.TableMetadataProviderForCmdTest;
import org.apache.gravitino.maintenance.optimizer.updater.MetricsUpdaterForTest;
import org.apache.gravitino.maintenance.optimizer.updater.StatisticsCalculatorForTest;
import org.apache.gravitino.maintenance.optimizer.updater.StatisticsUpdaterForTest;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class TestOptimizerCmd {

  // A spark_master entry with an empty value in the printed job configuration.
  private static final Pattern EMPTY_SPARK_MASTER = Pattern.compile("\\bspark_master=\\s*[,}]");

  /**
   * Local {@code GET /configs} stub so submit-update-stats-job dry-run can resolve {@code
   * gravitino.schema.separator} without a full Gravitino server (CI has none on :8090).
   */
  private static HttpServer configsServer;

  private static String configsServerUri;

  @BeforeAll
  static void startConfigsServer() throws Exception {
    configsServer = HttpServer.create(new InetSocketAddress(0), 0);
    configsServer.createContext(
        "/configs",
        exchange -> {
          byte[] body = "{\"gravitino.schema.separator\":\":\"}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    configsServer.start();
    configsServerUri = "http://127.0.0.1:" + configsServer.getAddress().getPort();
  }

  @AfterAll
  static void stopConfigsServer() {
    if (configsServer != null) {
      configsServer.stop(0);
    }
  }

  @Test
  void testGlobalHelpIncludesImplementedCommands() {
    String[] output = runCommand("--help");
    Assertions.assertTrue(output[0].toLowerCase().contains("usage:"));
    Assertions.assertTrue(output[0].contains("--type"));
  }

  @Test
  void testCommandHelpPrintsCommandScopedInfoOnly() {
    String[] output = runCommand("--help", "--type", "update-statistics");
    Assertions.assertTrue(output[0].contains("Command: update-statistics"));
    Assertions.assertTrue(
        output[0].contains("Description: Calculate and persist table or partition statistics."));
    Assertions.assertTrue(output[0].contains("Required options: --calculator-name"));
    Assertions.assertTrue(
        output[0].contains("Usage example: ./bin/gravitino-optimizer.sh --type update-statistics"));
    Assertions.assertFalse(output[0].contains("Planned commands (not implemented):"));
  }

  @Test
  void testAllowStatisticsInputWhenCalculatorIsNotLocal() throws Exception {
    Path confPath = createOptimizerConfForUpdater();
    String[] output =
        runCommand(
            "--type",
            "update-statistics",
            "--calculator-name",
            StatisticsCalculatorForTest.NAME,
            "--statistics-payload",
            "{\"identifier\":\"test.db.table\",\"stats-type\":\"table\",\"row_count\":100}",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains("SUMMARY: statistics"));
  }

  @Test
  void testRequireStatisticsInputForLocalCalculator() {
    String[] output =
        runCommand("--type", "update-statistics", "--calculator-name", "local-stats-calculator");
    Assertions.assertTrue(
        output[1].contains(
            "Command 'update-statistics' with --calculator-name local-stats-calculator "
                + "requires one of --statistics-payload or --file-path."));
  }

  @Test
  void testTypeMustUseKebabCase() {
    String[] output = runCommand("--type", "update_statistics");
    Assertions.assertTrue(
        output[1].contains(
            "Invalid --type: update_statistics. Use kebab-case format, for example: "
                + "update-statistics."));
  }

  @Test
  void testConfPathNonexistentFailsClearly() {
    String[] output =
        runCommand(
            "--type",
            "list-job-metrics",
            "--identifiers",
            "test.db.job1",
            "--conf-path",
            "/tmp/not-exist-optimizer-conf-123456.conf");
    Assertions.assertTrue(
        output[1].contains(
            "Specified optimizer config file does not exist: "
                + "/tmp/not-exist-optimizer-conf-123456.conf"));
  }

  @Test
  void testSubmitStrategyJobsRequiresStrategyName() {
    String[] output =
        runCommand("--type", "submit-strategy-jobs", "--identifiers", "catalog.db.table");
    Assertions.assertTrue(
        output[1].contains(
            "Missing required options for command 'submit-strategy-jobs': --strategy-name"));
  }

  @Test
  void testSubmitStrategyJobsRejectsStrategyTypeOption() {
    String[] output =
        runCommand(
            "--type",
            "submit-strategy-jobs",
            "--identifiers",
            "catalog.db.table",
            "--strategy-name",
            "compaction-high-file-count",
            "--strategy-type",
            "compaction");
    Assertions.assertTrue(output[1].contains("Unrecognized option: --strategy-type"));
  }

  @Test
  void testSubmitStrategyJobsHappyPath() throws Exception {
    Path confPath = createOptimizerConfForSubmitStrategy();
    String[] output =
        runCommand(
            "--type",
            "submit-strategy-jobs",
            "--identifiers",
            "test.db.table",
            "--strategy-name",
            StrategyProviderForCmdTest.STRATEGY_NAME,
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(
        output[0].contains("SUBMIT: strategy=" + StrategyProviderForCmdTest.STRATEGY_NAME));
    Assertions.assertTrue(output[0].contains("identifier=test.db.table"));
    Assertions.assertTrue(
        output[0].contains("jobTemplate=" + StrategyProviderForCmdTest.JOB_TEMPLATE));
    Assertions.assertTrue(output[0].contains("jobId="));
  }

  @Test
  void testSubmitStrategyJobsNormalizesIdentifierWithDefaultCatalog() throws Exception {
    Path confPath = addDefaultCatalog(createOptimizerConfForSubmitStrategy(), "test");
    String[] output =
        runCommand(
            "--type",
            "submit-strategy-jobs",
            "--identifiers",
            "db.table",
            "--strategy-name",
            StrategyProviderForCmdTest.STRATEGY_NAME,
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains("identifier=test.db.table"));
  }

  @Test
  void testSubmitStrategyJobsDryRunDoesNotSubmit() throws Exception {
    Path confPath = createOptimizerConfForSubmitStrategy();
    String[] output =
        runCommand(
            "--type",
            "submit-strategy-jobs",
            "--identifiers",
            "test.db.table",
            "--strategy-name",
            StrategyProviderForCmdTest.STRATEGY_NAME,
            "--dry-run",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(
        output[0].contains("DRY-RUN: strategy=" + StrategyProviderForCmdTest.STRATEGY_NAME));
    Assertions.assertTrue(output[0].contains("identifier=test.db.table"));
    Assertions.assertFalse(output[0].contains("SUBMIT:"));
    Assertions.assertFalse(output[0].contains("jobId="));
  }

  @Test
  void testSubmitStrategyJobsLimitAppliesToSubmittedJobs() throws Exception {
    Path confPath = createOptimizerConfForSubmitStrategy();
    String[] output =
        runCommand(
            "--type",
            "submit-strategy-jobs",
            "--identifiers",
            "test.db.table,test.db.table2,test.db.table3",
            "--strategy-name",
            StrategyProviderForCmdTest.STRATEGY_NAME,
            "--limit",
            "1",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertEquals(1, countOccurrences(output[0], "SUBMIT:"));
  }

  @Test
  void testSubmitStrategyJobsRejectsNonPositiveLimit() throws Exception {
    Path confPath = createOptimizerConfForSubmitStrategy();
    String[] output =
        runCommand(
            "--type",
            "submit-strategy-jobs",
            "--identifiers",
            "test.db.table",
            "--strategy-name",
            StrategyProviderForCmdTest.STRATEGY_NAME,
            "--limit",
            "0",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].contains("Option limit must be > 0"));
  }

  @Test
  void testRejectUnsupportedOptionForMonitorMetrics() {
    String[] output =
        runCommand(
            "--type",
            "monitor-metrics",
            "--identifiers",
            "catalog.db.table",
            "--action-time",
            "1",
            "--calculator-name",
            "local-stats-calculator");
    Assertions.assertTrue(
        output[1].contains("Unsupported options for command 'monitor-metrics': --calculator-name"));
  }

  @Test
  void testListTableMetricsImplemented() throws Exception {
    Path confPath = createOptimizerConfForMetricsProvider();
    String[] output =
        runCommand(
            "--type",
            "list-table-metrics",
            "--identifiers",
            "test.db.table",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains("MetricsResult{scopeType=TABLE"));
    Assertions.assertTrue(output[0].contains("identifier=test.db.table"));
    Assertions.assertTrue(output[0].contains("row_count=["));
  }

  @Test
  void testListTableMetricsNormalizesIdentifierWithDefaultCatalog() throws Exception {
    Path confPath = addDefaultCatalog(createOptimizerConfForMetricsProvider(), "test");
    String[] output =
        runCommand(
            "--type",
            "list-table-metrics",
            "--identifiers",
            "db.table",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains("identifier=test.db.table"));
  }

  @Test
  void testListTableMetricsRejectsTwoLevelIdentifierWithoutDefaultCatalog() throws Exception {
    Path confPath = createOptimizerConfForMetricsProvider();
    String[] output =
        runCommand(
            "--type",
            "list-table-metrics",
            "--identifiers",
            "db.table",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(
        output[1].contains(
            "configure gravitino.optimizer.gravitinoDefaultCatalog when using schema.table"),
        "stderr=" + output[1] + ", stdout=" + output[0]);
  }

  @Test
  void testListTableMetricsWithPartitionPathImplemented() throws Exception {
    Path confPath = createOptimizerConfForMetricsProvider();
    String[] output =
        runCommand(
            "--type",
            "list-table-metrics",
            "--identifiers",
            "test.db.table",
            "--partition-path",
            "[{\"dt\":\"2026-02-12\"}]",
            "--conf-path",
            confPath.toString());
    // MetricsProviderForTest returns deterministic in-memory samples (110/210) for partition
    // metrics. This verifies CLI partition-path routing and output rendering, not storage reads.
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains("MetricsResult{scopeType=PARTITION"));
    Assertions.assertTrue(output[0].contains("partitionPath="));
    Assertions.assertTrue(output[0].contains("2026-02-12"));
    Assertions.assertTrue(output[0].contains("value=110"));
    Assertions.assertTrue(output[0].contains("value=210"));
  }

  @Test
  void testListJobMetricsImplemented() throws Exception {
    Path confPath = createOptimizerConfForMetricsProvider();
    String[] output =
        runCommand(
            "--type",
            "list-job-metrics",
            "--identifiers",
            "test.db.job1",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains("MetricsResult{scopeType=JOB"));
    Assertions.assertTrue(output[0].contains("identifier=test.db.job1"));
    Assertions.assertTrue(output[0].contains("duration=["));
  }

  @Test
  void testListJobMetricsDoesNotApplyDefaultCatalog() throws Exception {
    Path confPath = addDefaultCatalog(createOptimizerConfForMetricsProvider(), "catalog");
    String[] output =
        runCommand(
            "--type",
            "list-job-metrics",
            "--identifiers",
            "db.job1",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains("identifier=db.job1"));
    Assertions.assertFalse(output[0].contains("identifier=catalog.db.job1"));
  }

  @Test
  void testMonitorMetricsImplemented() throws Exception {
    Path confPath = createOptimizerConfForMonitor();
    String[] output =
        runCommand(
            "--type",
            "monitor-metrics",
            "--identifiers",
            "test.db.table",
            "--action-time",
            "100",
            "--range-seconds",
            "10",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains("EvaluationResult{scopeType=TABLE"));
    Assertions.assertTrue(output[0].contains("EvaluationResult{scopeType=JOB"));
    Assertions.assertTrue(output[0].contains("identifier=test.db.job1"));
    Assertions.assertTrue(output[0].contains("identifier=test.db.job2"));
  }

  @Test
  void testMonitorMetricsNormalizesIdentifierWithDefaultCatalog() throws Exception {
    Path confPath = addDefaultCatalog(createOptimizerConfForMonitor(), "test");
    String[] output =
        runCommand(
            "--type",
            "monitor-metrics",
            "--identifiers",
            "db.table",
            "--action-time",
            "100",
            "--range-seconds",
            "10",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains("identifier=test.db.table"));
  }

  @Test
  void testUpdateStatisticsWithoutIdentifiersUsesUpdateAllPath() throws Exception {
    StatisticsUpdaterForTest.reset();
    MetricsUpdaterForTest.reset();
    Path confPath = createOptimizerConfForUpdater();
    String[] output =
        runCommand(
            "--type",
            "update-statistics",
            "--calculator-name",
            StatisticsCalculatorForTest.NAME,
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    int totalTableUpdates =
        StatisticsUpdaterForTest.instances().stream()
            .mapToInt(StatisticsUpdaterForTest::tableUpdates)
            .sum();
    int totalPartitionUpdates =
        StatisticsUpdaterForTest.instances().stream()
            .mapToInt(StatisticsUpdaterForTest::partitionUpdates)
            .sum();
    Assertions.assertTrue(
        totalTableUpdates >= 1,
        "Expected table updates from updateAll, but got " + totalTableUpdates);
    Assertions.assertTrue(
        totalPartitionUpdates >= 1,
        "Expected partition updates from updateAll, but got " + totalPartitionUpdates);
  }

  @Test
  void testUpdateStatisticsNormalizesIdentifierWithDefaultCatalog() throws Exception {
    StatisticsUpdaterForTest.reset();
    Path confPath = addDefaultCatalog(createOptimizerConfForUpdater(), "catalog");
    String[] output =
        runCommand(
            "--type",
            "update-statistics",
            "--identifiers",
            "schema.table",
            "--calculator-name",
            StatisticsCalculatorForTest.NAME,
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    List<NameIdentifier> updatedIdentifiers =
        StatisticsUpdaterForTest.instances().stream()
            .flatMap(updater -> updater.tableIdentifiers().stream())
            .toList();
    Assertions.assertEquals(
        List.of(NameIdentifier.of("catalog", "schema", "table")), updatedIdentifiers);
  }

  @Test
  void testAppendMetricsWithoutIdentifiersUsesUpdateAllPath() throws Exception {
    StatisticsUpdaterForTest.reset();
    MetricsUpdaterForTest.reset();
    Path confPath = createOptimizerConfForUpdater();
    String[] output =
        runCommand(
            "--type",
            "append-metrics",
            "--calculator-name",
            StatisticsCalculatorForTest.NAME,
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    int totalTableUpdates =
        MetricsUpdaterForTest.instances().stream()
            .mapToInt(MetricsUpdaterForTest::tableAndPartitionUpdates)
            .sum();
    int totalJobUpdates =
        MetricsUpdaterForTest.instances().stream()
            .mapToInt(MetricsUpdaterForTest::jobUpdates)
            .sum();
    Assertions.assertTrue(
        totalTableUpdates >= 1,
        "Expected table metric updates from updateAll, but got " + totalTableUpdates);
    Assertions.assertTrue(
        totalJobUpdates >= 1,
        "Expected job metric updates from updateAll, but got " + totalJobUpdates);
  }

  @Test
  void testSubmitUpdateStatsJobDryRunUsesConfigDefaults() throws Exception {
    Path confPath = createOptimizerConfForSubmitUpdateStatsJob();
    String[] output =
        runCommand(
            "--type",
            "submit-update-stats-job",
            "--identifiers",
            "ab.t1",
            "--dry-run",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains("DRY-RUN: identifier=rest.ab.t1"));
    Assertions.assertTrue(output[0].contains("jobTemplate=builtin-iceberg-update-stats"));
    Assertions.assertTrue(output[0].contains("update_mode=stats"));
    Assertions.assertTrue(output[0].contains("table_identifier=ab.t1"));
    Assertions.assertFalse(
        output[0].contains(", options="),
        "Omitted --options must leave jobConf.options unset so the job uses defaults");
    // Without a configured master, the job executor decides it.
    Assertions.assertTrue(EMPTY_SPARK_MASTER.matcher(output[0]).find(), output[0]);
    Assertions.assertTrue(output[0].contains("catalog_type=rest"));
    Assertions.assertTrue(output[0].contains("catalog_uri=http://localhost:9001/iceberg"));
    Assertions.assertTrue(output[0].contains("warehouse_location=/tmp/warehouse"));
  }

  @Test
  void testSubmitUpdateStatsJobRejectsInvalidUpdateMode() throws Exception {
    Path confPath = createOptimizerConfForSubmitUpdateStatsJob();
    String[] output =
        runCommand(
            "--type",
            "submit-update-stats-job",
            "--identifiers",
            "rest.ab.t1",
            "--update-mode",
            "bad_mode",
            "--dry-run",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].contains("Invalid --update-mode: bad_mode"));
  }

  @Test
  void testSubmitUpdateStatsJobRequiresJdbcUrlForMetricsMode() throws Exception {
    Path confPath = createOptimizerConfForSubmitUpdateStatsJob();
    String[] output =
        runCommand(
            "--type",
            "submit-update-stats-job",
            "--identifiers",
            "rest.ab.t1",
            "--update-mode",
            "metrics",
            "--updater-options",
            "{\"gravitino_uri\":\""
                + configsServerUri
                + "\",\"metrics_updater\":\"custom-metrics-updater\"}",
            "--dry-run",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(
        output[1].contains("gravitino.optimizer.jdbcMetrics.jdbcUrl"),
        "stderr=" + output[1] + ", stdout=" + output[0]);
  }

  @Test
  void testSubmitUpdateStatsJobRequiresSparkConf() throws Exception {
    Path confPath = createOptimizerConfForSubmitUpdateStatsWithoutSparkConf();
    String[] output =
        runCommand(
            "--type",
            "submit-update-stats-job",
            "--identifiers",
            "rest.ab.t1",
            "--dry-run",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].contains("spark.sql.catalog.rest.type"));
  }

  @Test
  void testSubmitUpdateStatsJobSupportsJsonOverrides() throws Exception {
    Path confPath = createOptimizerConfForSubmitUpdateStatsJob();

    String[] output =
        runCommand(
            "--type",
            "submit-update-stats-job",
            "--identifiers",
            "rest.ab.t1",
            "--update-mode",
            "metrics",
            "--updater-options",
            "{\"gravitino_uri\":\""
                + configsServerUri
                + "\",\"metrics_updater\":\"custom-metrics-updater\","
                + "\"gravitino.optimizer.jdbcMetrics.jdbcUrl\":"
                + "\"jdbc:postgresql://localhost:5432/optimizer\","
                + "\"gravitino.optimizer.jdbcMetrics.jdbcUser\":\"postgres\","
                + "\"gravitino.optimizer.jdbcMetrics.jdbcPassword\":\"postgres\","
                + "\"gravitino.optimizer.jdbcMetrics.jdbcDriver\":\"org.postgresql.Driver\"}",
            "--spark-conf",
            "{\"spark.sql.catalog.rest\":\"org.apache.iceberg.spark.SparkCatalog\","
                + "\"spark.sql.catalog.rest.type\":\"rest\","
                + "\"spark.sql.catalog.rest.uri\":\"http://localhost:9001/iceberg\","
                + "\"spark.sql.catalog.rest.warehouse\":\"/tmp/warehouse\","
                + "\"spark.sql.extensions\":\"org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions\","
                + "\"spark.master\":\"local[2]\"}",
            "--options",
            "{\"target-file-size-bytes\":\"134217728\"}",
            "--dry-run",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains(", options="));
    Assertions.assertTrue(output[0].contains("target-file-size-bytes"));
    Assertions.assertTrue(output[0].contains("custom-metrics-updater"));
    Assertions.assertTrue(output[0].contains("spark.sql.catalog.rest"));
    // The master of spark_conf isn't passed as the spark_master parameter, and the user is told.
    Assertions.assertTrue(EMPTY_SPARK_MASTER.matcher(output[0]).find(), output[0]);
    Assertions.assertTrue(
        output[0].contains(
            "WARN: spark.master=local[2] in the Spark configurations is ignored by the job."
                + " Set gravitino.optimizer.jobSubmitterConfig.spark_master instead."),
        output[0]);
  }

  @Test
  void testSubmitUpdateStatsJobAllowsMissingSparkSqlExtensions() throws Exception {
    Path confPath = createOptimizerConfForSubmitUpdateStatsWithoutExtensions();
    String[] output =
        runCommand(
            "--type",
            "submit-update-stats-job",
            "--identifiers",
            "rest.ab.t1",
            "--dry-run",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].isEmpty(), "stderr=" + output[1] + ", stdout=" + output[0]);
    Assertions.assertTrue(output[0].contains("DRY-RUN: identifier=rest.ab.t1"));
  }

  @Test
  void testSubmitUpdateStatsJobRequiresCatalogUriForRestCatalog() throws Exception {
    Path confPath = createOptimizerConfForSubmitUpdateStatsWithoutCatalogUri();
    String[] output =
        runCommand(
            "--type",
            "submit-update-stats-job",
            "--identifiers",
            "rest.ab.t1",
            "--dry-run",
            "--conf-path",
            confPath.toString());
    Assertions.assertTrue(output[1].contains("spark.sql.catalog.rest.uri"));
    Assertions.assertTrue(output[1].contains("catalog type is 'rest'"));
  }

  private Path createOptimizerConfForMetricsProvider() throws Exception {
    Path confPath = Files.createTempFile("optimizer-test-", ".conf");
    // Route command reads to deterministic in-memory fixtures from MetricsProviderForTest.
    String content =
        String.join(
                System.lineSeparator(),
                "gravitino.optimizer.gravitinoUri = http://localhost:8090",
                "gravitino.optimizer.gravitinoMetalake = test",
                "gravitino.optimizer.monitor.metricsProvider = " + MetricsProviderForTest.NAME)
            + System.lineSeparator();
    Files.writeString(confPath, content, StandardCharsets.UTF_8);
    confPath.toFile().deleteOnExit();
    return confPath;
  }

  private Path createOptimizerConfForMonitor() throws Exception {
    Path confPath = Files.createTempFile("optimizer-monitor-test-", ".conf");
    String content =
        String.join(
                System.lineSeparator(),
                "gravitino.optimizer.gravitinoUri = http://localhost:8090",
                "gravitino.optimizer.gravitinoMetalake = test",
                "gravitino.optimizer.monitor.metricsProvider = " + MetricsProviderForTest.NAME,
                "gravitino.optimizer.monitor.tableJobRelationProvider = "
                    + TableJobRelationProviderForTest.NAME,
                "gravitino.optimizer.monitor.metricsEvaluator = " + MetricsEvaluatorForTest.NAME)
            + System.lineSeparator();
    Files.writeString(confPath, content, StandardCharsets.UTF_8);
    confPath.toFile().deleteOnExit();
    return confPath;
  }

  private Path createOptimizerConfForUpdater() throws Exception {
    Path confPath = Files.createTempFile("optimizer-updater-test-", ".conf");
    String content =
        String.join(
                System.lineSeparator(),
                "gravitino.optimizer.gravitinoUri = http://localhost:8090",
                "gravitino.optimizer.gravitinoMetalake = test",
                "gravitino.optimizer.updater.statisticsUpdater = " + StatisticsUpdaterForTest.NAME,
                "gravitino.optimizer.updater.metricsUpdater = " + MetricsUpdaterForTest.NAME)
            + System.lineSeparator();
    Files.writeString(confPath, content, StandardCharsets.UTF_8);
    confPath.toFile().deleteOnExit();
    return confPath;
  }

  private Path createOptimizerConfForSubmitStrategy() throws Exception {
    Path confPath = Files.createTempFile("optimizer-submit-test-", ".conf");
    String content =
        String.join(
                System.lineSeparator(),
                "gravitino.optimizer.gravitinoUri = http://localhost:8090",
                "gravitino.optimizer.gravitinoMetalake = test",
                "gravitino.optimizer.recommender.strategyProvider = "
                    + StrategyProviderForCmdTest.NAME,
                "gravitino.optimizer.recommender.statisticsProvider = "
                    + StatisticsProviderForCmdTest.NAME,
                "gravitino.optimizer.recommender.tableMetaProvider = "
                    + TableMetadataProviderForCmdTest.NAME,
                "gravitino.optimizer.recommender.jobSubmitter = noop-job-submitter",
                "gravitino.optimizer.strategyHandler."
                    + StrategyProviderForCmdTest.STRATEGY_TYPE
                    + ".className = "
                    + SubmitStrategyHandlerForCmdTest.class.getName())
            + System.lineSeparator();
    Files.writeString(confPath, content, StandardCharsets.UTF_8);
    confPath.toFile().deleteOnExit();
    return confPath;
  }

  private Path createOptimizerConfForSubmitUpdateStatsJob() throws Exception {
    Path confPath = Files.createTempFile("optimizer-submit-update-stats-", ".conf");
    String content =
        String.join(
                System.lineSeparator(),
                "gravitino.optimizer.gravitinoUri = " + configsServerUri,
                "gravitino.optimizer.gravitinoMetalake = test",
                "gravitino.optimizer.gravitinoDefaultCatalog = rest",
                "gravitino.optimizer.jobSubmitterConfig.update_mode = stats",
                "gravitino.optimizer.jobSubmitterConfig.updater_options = "
                    + "{\"gravitino_uri\":\""
                    + configsServerUri
                    + "\",\"metalake\":\"test\"}",
                "gravitino.optimizer.jobSubmitterConfig.spark_conf = "
                    + "{\"spark.sql.catalog.rest\":\"org.apache.iceberg.spark.SparkCatalog\","
                    + "\"spark.sql.catalog.rest.type\":\"rest\","
                    + "\"spark.sql.catalog.rest.uri\":\"http://localhost:9001/iceberg\","
                    + "\"spark.sql.catalog.rest.warehouse\":\"/tmp/warehouse\","
                    + "\"spark.sql.extensions\":"
                    + "\"org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions\"}")
            + System.lineSeparator();
    Files.writeString(confPath, content, StandardCharsets.UTF_8);
    confPath.toFile().deleteOnExit();
    return confPath;
  }

  private Path createOptimizerConfForSubmitUpdateStatsWithoutSparkConf() throws Exception {
    Path confPath = Files.createTempFile("optimizer-submit-update-stats-without-spark-", ".conf");
    String content =
        String.join(
                System.lineSeparator(),
                "gravitino.optimizer.gravitinoUri = " + configsServerUri,
                "gravitino.optimizer.gravitinoMetalake = test",
                "gravitino.optimizer.gravitinoDefaultCatalog = rest",
                "gravitino.optimizer.jobSubmitterConfig.update_mode = stats",
                "gravitino.optimizer.jobSubmitterConfig.updater_options = "
                    + "{\"gravitino_uri\":\""
                    + configsServerUri
                    + "\",\"metalake\":\"test\"}")
            + System.lineSeparator();
    Files.writeString(confPath, content, StandardCharsets.UTF_8);
    confPath.toFile().deleteOnExit();
    return confPath;
  }

  private Path createOptimizerConfForSubmitUpdateStatsWithoutExtensions() throws Exception {
    Path confPath =
        Files.createTempFile("optimizer-submit-update-stats-without-extensions-", ".conf");
    String content =
        String.join(
                System.lineSeparator(),
                "gravitino.optimizer.gravitinoUri = " + configsServerUri,
                "gravitino.optimizer.gravitinoMetalake = test",
                "gravitino.optimizer.gravitinoDefaultCatalog = rest",
                "gravitino.optimizer.jobSubmitterConfig.update_mode = stats",
                "gravitino.optimizer.jobSubmitterConfig.updater_options = "
                    + "{\"gravitino_uri\":\""
                    + configsServerUri
                    + "\",\"metalake\":\"test\"}",
                "gravitino.optimizer.jobSubmitterConfig.spark_conf = "
                    + "{\"spark.sql.catalog.rest\":\"org.apache.iceberg.spark.SparkCatalog\","
                    + "\"spark.sql.catalog.rest.type\":\"rest\","
                    + "\"spark.sql.catalog.rest.uri\":\"http://localhost:9001/iceberg\","
                    + "\"spark.sql.catalog.rest.warehouse\":\"/tmp/warehouse\"}")
            + System.lineSeparator();
    Files.writeString(confPath, content, StandardCharsets.UTF_8);
    confPath.toFile().deleteOnExit();
    return confPath;
  }

  private Path createOptimizerConfForSubmitUpdateStatsWithoutCatalogUri() throws Exception {
    Path confPath = Files.createTempFile("optimizer-submit-update-stats-without-uri-", ".conf");
    String content =
        String.join(
                System.lineSeparator(),
                "gravitino.optimizer.gravitinoUri = " + configsServerUri,
                "gravitino.optimizer.gravitinoMetalake = test",
                "gravitino.optimizer.gravitinoDefaultCatalog = rest",
                "gravitino.optimizer.jobSubmitterConfig.update_mode = stats",
                "gravitino.optimizer.jobSubmitterConfig.updater_options = "
                    + "{\"gravitino_uri\":\""
                    + configsServerUri
                    + "\",\"metalake\":\"test\"}",
                "gravitino.optimizer.jobSubmitterConfig.spark_conf = "
                    + "{\"spark.sql.catalog.rest\":\"org.apache.iceberg.spark.SparkCatalog\","
                    + "\"spark.sql.catalog.rest.type\":\"rest\","
                    + "\"spark.sql.catalog.rest.warehouse\":\"/tmp/warehouse\","
                    + "\"spark.sql.extensions\":"
                    + "\"org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions\"}")
            + System.lineSeparator();
    Files.writeString(confPath, content, StandardCharsets.UTF_8);
    confPath.toFile().deleteOnExit();
    return confPath;
  }

  private Path addDefaultCatalog(Path confPath, String catalogName) throws Exception {
    Files.writeString(
        confPath,
        "gravitino.optimizer.gravitinoDefaultCatalog = " + catalogName + System.lineSeparator(),
        StandardCharsets.UTF_8,
        StandardOpenOption.APPEND);
    return confPath;
  }

  private String[] runCommand(String... args) {
    ByteArrayOutputStream outBuffer = new ByteArrayOutputStream();
    ByteArrayOutputStream errBuffer = new ByteArrayOutputStream();
    PrintStream out = new PrintStream(outBuffer, true, StandardCharsets.UTF_8);
    PrintStream err = new PrintStream(errBuffer, true, StandardCharsets.UTF_8);
    OptimizerCmd.run(args, out, err);
    return new String[] {
      outBuffer.toString(StandardCharsets.UTF_8), errBuffer.toString(StandardCharsets.UTF_8)
    };
  }

  private int countOccurrences(String content, String token) {
    int count = 0;
    int index = content.indexOf(token);
    while (index >= 0) {
      count++;
      index = content.indexOf(token, index + token.length());
    }
    return count;
  }
}
