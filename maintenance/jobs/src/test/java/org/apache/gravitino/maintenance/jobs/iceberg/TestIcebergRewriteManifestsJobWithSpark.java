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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.type.TypeReference;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.dto.policy.PolicyDTO;
import org.apache.gravitino.dto.rel.TableDTO;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.maintenance.jobs.TemplateArguments;
import org.apache.gravitino.maintenance.optimizer.api.common.StatisticEntry;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyHandlerContext;
import org.apache.gravitino.maintenance.optimizer.common.IcebergManifestStatistics;
import org.apache.gravitino.maintenance.optimizer.common.util.IdentifierUtils;
import org.apache.gravitino.maintenance.optimizer.recommender.handler.ManifestRewriteStrategyHandler;
import org.apache.gravitino.maintenance.optimizer.recommender.job.GravitinoManifestRewriteJobAdapter;
import org.apache.gravitino.maintenance.optimizer.recommender.statistics.ManifestRewriteTableStatistics;
import org.apache.gravitino.maintenance.optimizer.recommender.strategy.GravitinoStrategy;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Exercises the job entry point against Spark 3.5 and Iceberg 1.11.0. */
public class TestIcebergRewriteManifestsJobWithSpark {
  private static final String TABLE = "manifest_catalog.db.events";

  @TempDir Path temporaryDirectory;
  private SparkSession spark;

  /** Creates multiple manifests for both day and hour partition specs. */
  @BeforeEach
  public void setUp() {
    startSpark();
    spark.sql("CREATE NAMESPACE manifest_catalog.db");
    spark.sql(
        "CREATE TABLE "
            + TABLE
            + " (id INT, event_time TIMESTAMP) USING iceberg "
            + "PARTITIONED BY (days(event_time)) "
            + "TBLPROPERTIES ('commit.manifest-merge.enabled'='false')");
    insertRows(0);
    spark.sql(
        "ALTER TABLE "
            + TABLE
            + " REPLACE PARTITION FIELD days(event_time) WITH hours(event_time)");
    insertRows(3);
  }

  /** Releases Spark resources after each test. */
  @AfterEach
  public void tearDown() {
    if (spark != null) {
      spark.stop();
      SparkSession.clearActiveSession();
      SparkSession.clearDefaultSession();
    }
  }

  /** Omitting spec_id selects the current spec and leaves old-spec manifests untouched. */
  @Test
  public void testDefaultSpecAndNoOpPreserveData() {
    List<Row> records = records();
    Set<String> oldManifests = manifests(0);
    assertEquals(3, oldManifests.size());
    assertEquals(3, manifests(1).size());
    runJob(null, null);
    assertEquals(oldManifests, manifests(0));
    assertEquals(1, manifests(1).size());
    assertEquals(records, records());
    Set<String> allManifests = manifests(1);
    long snapshot = currentSnapshot();
    runJob(null, "false");
    assertEquals(allManifests, manifests(1));
    assertEquals(snapshot, currentSnapshot());
    assertEquals(records, records());
  }

  /**
   * TMS S0 inventory counts only the resolved partition spec, matching optimizer by-spec statistics
   * (not table-wide totals across evolved specs).
   */
  @Test
  public void testBeforeMetricsCountOnlyResolvedSpec() {
    assertEquals(3, manifests(0).size());
    assertEquals(3, manifests(1).size());

    Map<String, Object> defaultSpec =
        IcebergRewriteManifestsJob.collectManifestBeforeMetrics(
            spark, "manifest_catalog", "db.events", null);
    assertEquals(
        3L,
        ((Number) defaultSpec.get(IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC))
            .longValue());
    assertEquals(1, defaultSpec.get(IcebergRewriteManifestsContent.MANIFEST_SPEC_ID_METRIC));
    assertEquals(
        "hour(event_time)",
        defaultSpec.get(IcebergRewriteManifestsContent.MANIFEST_PARTITION_SPEC_METRIC));

    Map<String, Object> oldSpec =
        IcebergRewriteManifestsJob.collectManifestBeforeMetrics(
            spark, "manifest_catalog", "db.events", "0");
    assertEquals(
        3L,
        ((Number) oldSpec.get(IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC)).longValue());
    assertEquals(0, oldSpec.get(IcebergRewriteManifestsContent.MANIFEST_SPEC_ID_METRIC));
    assertEquals(
        "day(event_time)",
        oldSpec.get(IcebergRewriteManifestsContent.MANIFEST_PARTITION_SPEC_METRIC));

    Map<String, String> args = new HashMap<>();
    args.put("spec-id", "0");
    TableSnapshotMetrics before =
        new IcebergRewriteManifestsJob()
            .collectBeforeMetrics(spark, "manifest_catalog", "db.events", args);
    assertEquals(currentSnapshot(), before.snapshotId());
    assertTrue(
        before.metricsJson().contains(IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC));
    assertTrue(before.metricsJson().contains(":3"));
    assertTrue(
        before.metricsJson().contains(IcebergRewriteManifestsContent.MANIFEST_SPEC_ID_METRIC));
    assertTrue(
        before
            .metricsJson()
            .contains(IcebergRewriteManifestsContent.MANIFEST_PARTITION_SPEC_METRIC));
  }

  /**
   * TMS S1 after rewrite re-collects inventory for the resolved spec and merges the procedure
   * rewritten count so Validation Before/After/Change can use the same inventory keys.
   */
  @Test
  public void testAfterMetricsIncludeInventoryAndRewritten() throws Exception {
    assertEquals(3, manifests(1).size());
    Map<String, String> args = new HashMap<>();
    IcebergRewriteManifestsJob job = new IcebergRewriteManifestsJob();
    TableSnapshotMetrics before =
        job.collectBeforeMetrics(spark, "manifest_catalog", "db.events", args);
    Map<String, Object> beforeMetrics =
        JsonUtils.anyFieldMapper()
            .readValue(before.metricsJson(), new TypeReference<Map<String, Object>>() {});
    assertEquals(
        3L,
        ((Number) beforeMetrics.get(IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC))
            .longValue());

    TableSnapshotMetrics after =
        job.executeAndCollectAfter(spark, "manifest_catalog", "db.events", args, before);
    Map<String, Object> afterMetrics =
        JsonUtils.anyFieldMapper()
            .readValue(after.metricsJson(), new TypeReference<Map<String, Object>>() {});

    assertEquals(1, manifests(1).size());
    assertEquals(
        1L,
        ((Number) afterMetrics.get(IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC))
            .longValue());
    assertTrue(afterMetrics.containsKey(IcebergRewriteManifestsContent.AVG_MANIFEST_SIZE_METRIC));
    assertEquals(
        3L,
        ((Number) afterMetrics.get(IcebergRewriteManifestsContent.REWRITTEN_MANIFEST_NUMBER_METRIC))
            .longValue());
    assertEquals(1, afterMetrics.get(IcebergRewriteManifestsContent.MANIFEST_SPEC_ID_METRIC));
    assertEquals(
        "hour(event_time)",
        afterMetrics.get(IcebergRewriteManifestsContent.MANIFEST_PARTITION_SPEC_METRIC));
    assertEquals(currentSnapshot(), after.snapshotId());
  }

  /** An explicit old spec is rewritten without migrating it or changing the current spec. */
  @Test
  public void testExplicitOldSpecWithCaching() {
    List<Row> records = records();
    Set<String> currentManifests = manifests(1);
    assertEquals(3, manifests(0).size());
    runJob("0", "true");
    assertEquals(1, manifests(0).size());
    assertEquals(currentManifests, manifests(1));
    assertEquals(records, records());
    // A subsequent default run still selects spec 1.
    Set<String> oldManifests = manifests(0);
    runJob(null, null);
    assertEquals(oldManifests, manifests(0));
    assertEquals(1, manifests(1).size());
  }

  /** A nonexistent spec fails the entry point, stops Spark, and leaves metadata unchanged. */
  @Test
  public void testUnknownSpecFailsAndStopsSpark() {
    long snapshot = currentSnapshot();
    Set<String> oldManifests = manifests(0);
    Set<String> newManifests = manifests(1);
    SparkSession running = spark;
    PrintStream originalErr = System.err;
    ByteArrayOutputStream errors = new ByteArrayOutputStream();
    try (PrintStream captured = new PrintStream(errors, true, StandardCharsets.UTF_8)) {
      System.setErr(captured);
      assertEquals(1, IcebergRewriteManifestsJob.run(arguments("999", null)));
    } finally {
      System.setErr(originalErr);
    }
    String message = errors.toString(StandardCharsets.UTF_8);
    assertTrue(message.contains("Error rewriting manifests:"));
    assertTrue(message.contains("999"));
    assertFalse(
        message.contains(
            "\tat org.apache.gravitino.maintenance.jobs.iceberg.IcebergRewriteManifestsJob"));
    assertTrue(running.sparkContext().isStopped());
    startSpark();
    assertEquals(snapshot, currentSnapshot());
    assertEquals(oldManifests, manifests(0));
    assertEquals(newManifests, manifests(1));
    assertEquals(6, records().size());
  }

  /**
   * Recollects stale measurements without changing the target selected before partition evolution.
   *
   * @throws Exception if the Iceberg table cannot be loaded
   */
  @Test
  public void testCollectEvaluateAndRewriteAfterDefaultSpecChanges() throws Exception {
    int resolvedSpecId = Spark3Util.loadIcebergTable(spark, TABLE).spec().specId();
    PolicyDTO policy =
        PolicyDTO.builder()
            .withName("rewrite")
            .withPolicyType("system_iceberg_rewrite_manifests")
            .withContent(
                DTOConverters.toDTO(
                    PolicyContents.icebergRewriteManifests(3L, resolvedSpecId, false)))
            .build();
    List<StatisticEntry<?>> measurements =
        IcebergUpdateManifestStatsJob.collectManifestStatistics(
            spark, "manifest_catalog", "db.events");
    IcebergManifestStatistics measurement =
        IcebergManifestStatistics.fromStatistics(
                measurements.stream()
                    .collect(Collectors.toMap(StatisticEntry::name, StatisticEntry::value)),
                resolvedSpecId)
            .orElseThrow();
    assertEquals(1, resolvedSpecId);
    assertEquals(3, measurement.count());
    // Change the default after collection, before evaluation and submission.
    spark.sql(
        "ALTER TABLE "
            + TABLE
            + " REPLACE PARTITION FIELD hours(event_time) WITH months(event_time)");
    insertRows(6);
    List<Row> records = records();
    Set<String> oldManifests = manifests(0);
    Set<String> newDefaultManifests = manifests(2);
    ManifestRewriteStrategyHandler handler = new ManifestRewriteStrategyHandler();
    handler.initialize(manifestContext(policy, measurements));
    assertFalse(handler.shouldTrigger(), "Measurements from an older snapshot must be recollected");
    measurements =
        IcebergUpdateManifestStatsJob.collectManifestStatistics(
            spark, "manifest_catalog", "db.events");
    handler.initialize(manifestContext(policy, measurements));
    assertTrue(handler.shouldTrigger());
    Map<String, String> config =
        new GravitinoManifestRewriteJobAdapter()
            .jobConfig(
                handler.evaluate().jobExecutionContext().orElseThrow(),
                IdentifierUtils.DEFAULT_SCHEMA_SEPARATOR);
    assertEquals("1", config.get("spec_id"));
    assertEquals("manifest_catalog", config.get("catalog_name"));
    assertEquals("db.events", config.get("table_identifier"));
    runJob(config.get("spec_id"), config.get("use_caching"));
    assertEquals(1, manifests(1).size());
    assertEquals(oldManifests, manifests(0));
    assertEquals(newDefaultManifests, manifests(2));
    assertEquals(records, records());
    handler.initialize(
        manifestContext(
            policy,
            IcebergUpdateManifestStatsJob.collectManifestStatistics(
                spark, "manifest_catalog", "db.events")));
    assertFalse(handler.shouldTrigger());
  }

  /**
   * Resolves an omitted spec from Iceberg metadata and retains it through later partition
   * evolution.
   *
   * @throws Exception if the Iceberg table cannot be loaded
   */
  @Test
  public void testDefaultSpecIsPinnedAcrossPartitionEvolution() throws Exception {
    PolicyDTO policy =
        PolicyDTO.builder()
            .withName("rewrite")
            .withPolicyType("system_iceberg_rewrite_manifests")
            .withContent(
                DTOConverters.toDTO(PolicyContents.icebergRewriteManifests(3L, null, false)))
            .build();
    ManifestRewriteStrategyHandler handler = new ManifestRewriteStrategyHandler();
    handler.initialize(
        manifestContext(
            policy,
            IcebergUpdateManifestStatsJob.collectManifestStatistics(
                spark, "manifest_catalog", "db.events")));
    assertTrue(handler.shouldTrigger(), "An omitted spec must use the current Iceberg default");
    Map<String, String> config =
        new GravitinoManifestRewriteJobAdapter()
            .jobConfig(
                handler.evaluate().jobExecutionContext().orElseThrow(),
                IdentifierUtils.DEFAULT_SCHEMA_SEPARATOR);
    assertEquals("1", config.get("spec_id"));

    spark.sql(
        "ALTER TABLE "
            + TABLE
            + " REPLACE PARTITION FIELD hours(event_time) WITH months(event_time)");
    insertRows(6);
    Set<String> oldManifests = manifests(0);
    Set<String> newDefaultManifests = manifests(2);
    List<Row> records = records();
    runJob(config.get("spec_id"), config.get("use_caching"));
    assertEquals(1, manifests(1).size());
    assertEquals(oldManifests, manifests(0));
    assertEquals(newDefaultManifests, manifests(2));
    assertEquals(records, records());

    handler.initialize(
        manifestContext(
            policy,
            IcebergUpdateManifestStatsJob.collectManifestStatistics(
                spark, "manifest_catalog", "db.events")));
    assertTrue(handler.shouldTrigger());
    assertEquals(
        "2", handler.evaluate().jobExecutionContext().orElseThrow().jobOptions().get("spec_id"));
  }

  private StrategyHandlerContext manifestContext(
      PolicyDTO policy, List<StatisticEntry<?>> measurements) throws Exception {
    TableMetadata metadata =
        ((BaseTable) Spark3Util.loadIcebergTable(spark, TABLE)).operations().current();
    GravitinoStrategy strategy = new GravitinoStrategy(policy);
    TableDTO table =
        TableDTO.builder()
            .withName("events")
            .withAudit(AuditDTO.builder().withCreator("test").withCreateTime(Instant.EPOCH).build())
            .withProperties(
                Map.of(
                    "current-snapshot-id",
                    Long.toString(metadata.currentSnapshot().snapshotId()),
                    "default-spec-id",
                    Integer.toString(metadata.defaultSpecId())))
            .build();
    List<StatisticEntry<?>> expressionStats =
        ManifestRewriteTableStatistics.toExpressionStatistics(
            measurements, table, strategy.rules());
    return StrategyHandlerContext.builder(
            NameIdentifier.of("manifest_catalog", "db", "events"), strategy)
        .withTableStatistics(expressionStats)
        .withTableMetadata(table)
        .build();
  }

  private void runJob(String spec, String caching) {
    spark.stop();
    SparkSession.clearActiveSession();
    SparkSession.clearDefaultSession();
    PrintStream originalOut = System.out;
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    try (PrintStream captured = new PrintStream(output, true, StandardCharsets.UTF_8)) {
      System.setOut(captured);
      IcebergRewriteManifestsJob.main(arguments(spec, caching));
    } finally {
      System.setOut(originalOut);
    }
    String stdout = output.toString(StandardCharsets.UTF_8);
    // Execution SQL is LOG.info only; Spark IT asserts the System.out result/success contract.
    int results = stdout.indexOf("Rewrite Manifests Results: Rewritten manifests:");
    int success = stdout.indexOf("Rewrite manifests job completed successfully");
    assertTrue(results >= 0, stdout);
    assertTrue(success > results, stdout);
    if (SparkSession.getActiveSession().isDefined()) {
      assertTrue(SparkSession.getActiveSession().get().sparkContext().isStopped());
    }
    if (SparkSession.getDefaultSession().isDefined()) {
      assertTrue(SparkSession.getDefaultSession().get().sparkContext().isStopped());
    }
    startSpark();
  }

  private String[] arguments(String spec, String caching) {
    Map<String, String> jobConf = new HashMap<>();
    jobConf.put("catalog_name", "manifest_catalog");
    jobConf.put("table_identifier", "db.events");
    jobConf.put(
        "spark_conf",
        "{\"spark.master\":\"local[2]\",\"spark.ui.enabled\":\"false\","
            + "\"spark.sql.shuffle.partitions\":\"2\","
            + "\"spark.sql.extensions\":\"org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions\","
            + "\"spark.sql.catalog.manifest_catalog\":\"org.apache.iceberg.spark.SparkCatalog\","
            + "\"spark.sql.catalog.manifest_catalog.type\":\"hadoop\","
            + "\"spark.sql.catalog.manifest_catalog.warehouse\":\""
            + temporaryDirectory.resolve("warehouse")
            + "\"}");
    if (spec != null) {
      jobConf.put("spec_id", spec);
    }
    if (caching != null) {
      jobConf.put("use_caching", caching);
    }
    return TemplateArguments.resolve(new IcebergRewriteManifestsJob().jobTemplate(), jobConf);
  }

  private void startSpark() {
    spark =
        SparkSession.builder()
            .master("local[2]")
            .appName("TestIcebergRewriteManifestsJob")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.manifest_catalog", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.manifest_catalog.type", "hadoop")
            .config(
                "spark.sql.catalog.manifest_catalog.warehouse",
                temporaryDirectory.resolve("warehouse").toString())
            .getOrCreate();
  }

  private void insertRows(int offset) {
    for (int i = 0; i < 3; i++) {
      spark.sql(
          "INSERT INTO "
              + TABLE
              + " VALUES ("
              + (offset + i)
              + ", TIMESTAMP '2026-01-01 01:00:00')");
    }
  }

  private Set<String> manifests(int spec) {
    return spark
        .sql("SELECT path FROM " + TABLE + ".manifests WHERE partition_spec_id = " + spec)
        .collectAsList()
        .stream()
        .map(row -> row.getString(0))
        .collect(Collectors.toSet());
  }

  private List<Row> records() {
    return spark.sql("SELECT * FROM " + TABLE + " ORDER BY id").collectAsList();
  }

  private long currentSnapshot() {
    return spark
        .sql("SELECT snapshot_id FROM " + TABLE + ".refs WHERE name = 'main'")
        .first()
        .getLong(0);
  }
}
