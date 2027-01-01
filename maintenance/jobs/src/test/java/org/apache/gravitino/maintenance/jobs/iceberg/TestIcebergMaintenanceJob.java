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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.type.TypeReference;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.gravitino.job.SparkJobTemplate;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.maintenance.dto.MaintenanceActionStatus;
import org.apache.gravitino.maintenance.dto.requests.MaintenanceActionFinishRequest;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.Policy;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import scala.Option;

/** Unit tests for {@link IcebergMaintenanceJob} orchestration. */
public class TestIcebergMaintenanceJob {

  private static final String CATALOG = "test_catalog";
  private static final String EMPTY_TABLE = "db.empty_table";
  private static final String WRITTEN_TABLE = "db.written_table";

  @TempDir Path tempDir;

  private HttpServer server;
  private final AtomicInteger finishCount = new AtomicInteger();
  private final AtomicBoolean refuseWrites = new AtomicBoolean(false);
  private final Map<Long, MaintenanceActionFinishRequest> finished = new ConcurrentHashMap<>();
  private final AtomicBoolean commitOnBeforeMetrics = new AtomicBoolean(false);
  private final AtomicBoolean failBeforeMetrics = new AtomicBoolean(false);
  private final AtomicBoolean failAfterMetrics = new AtomicBoolean(false);
  private String warehousePath;

  @BeforeEach
  public void setUp() throws Exception {
    warehousePath = tempDir.resolve("warehouse").toAbsolutePath().toString();
    finishCount.set(0);
    refuseWrites.set(false);
    finished.clear();
    commitOnBeforeMetrics.set(false);
    failBeforeMetrics.set(false);
    failAfterMetrics.set(false);
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          if (refuseWrites.get()) {
            byte[] refused = "{\"code\":1003}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(404, refused.length);
            exchange.getResponseBody().write(refused);
            exchange.close();
            return;
          }
          String path = exchange.getRequestURI().getPath();
          if ((failBeforeMetrics.get() && path.endsWith("/metrics/before"))
              || (failAfterMetrics.get() && path.endsWith("/metrics/after"))) {
            exchange.sendResponseHeaders(500, -1);
            exchange.close();
            return;
          }
          if (commitOnBeforeMetrics.get() && path.endsWith("/metrics/before")) {
            commitSnapshot(WRITTEN_TABLE);
          }
          if (path.endsWith("/finish")) {
            finishCount.incrementAndGet();
            String[] segments = path.split("/");
            finished.put(
                Long.parseLong(segments[segments.length - 2]),
                JsonUtils.objectMapper()
                    .readValue(exchange.getRequestBody(), MaintenanceActionFinishRequest.class));
          }
          byte[] payload = "{\"code\":0}".getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(200, payload.length);
          exchange.getResponseBody().write(payload);
          exchange.close();
        });
    server.start();
  }

  @AfterEach
  public void tearDown() {
    stopActiveSpark();
    if (server != null) {
      server.stop(0);
    }
  }

  @Test
  public void testTemplatePlaceholders() {
    SparkJobTemplate template = new IcebergMaintenanceJob().jobTemplate();
    assertEquals(IcebergMaintenanceJob.NAME, template.name());
    List<String> args = template.arguments();
    assertTrue(args.contains("--tasks"));
    assertTrue(args.contains("{{tasks}}"));
    assertFalse(args.contains("{{tasks:-}}"));
    assertTrue(args.contains("--updater-options"));
    assertTrue(args.contains("--spark-conf"));
    assertFalse(args.contains("--maintenance-types"));
    assertFalse(args.contains("--policy-ids"));
    assertFalse(args.contains("--tables"));
    assertFalse(args.contains("--strategy"));
    // Spark settings come from --spark-conf only; template carries no Spark configs.
    assertTrue(template.configs().isEmpty());
  }

  @Test
  public void testRunRejectsInvalidArgs() {
    assertEquals(1, IcebergMaintenanceJob.run(new String[] {"--tasks", "[]"}));
    assertEquals(
        1,
        IcebergMaintenanceJob.run(
            new String[] {
              "--tasks",
              "[{\"table_id\":1,\"policy_type\":\"system_iceberg_snapshot_expiration\","
                  + "\"policy_id\":10,\"action_id\":100,\"params\":{}}]"
            }));
    assertEquals(
        1,
        IcebergMaintenanceJob.run(
            new String[] {
              "--tasks",
              "[{\"table_id\":1,\"policy_type\":\"system_row_filter\",\"policy_id\":10,"
                  + "\"action_id\":100,\"params\":{\"catalog_name\":\"c\","
                  + "\"table_identifier\":\"db.t\"}}]"
            }));
  }

  @Test
  public void testCompactionMinDataFileMseFromRules() {
    assertEquals(
        IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE,
        IcebergMaintenanceJob.compactionMinDataFileMse(null));
    assertEquals(
        IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE,
        IcebergMaintenanceJob.compactionMinDataFileMse(Collections.emptyMap()));
    assertEquals(
        10L,
        IcebergMaintenanceJob.compactionMinDataFileMse(
            Collections.singletonMap(IcebergDataCompactionContent.MIN_DATA_FILE_MSE_KEY, 10)));
  }

  @Test
  public void testWithCompactionDataMseRatioEnrichesBeforeAndAfterShape() throws Exception {
    Map<String, Object> inventory = new HashMap<>();
    inventory.put(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC, 20D);
    inventory.put(IcebergDataCompactionContent.FILE_NUMBER_METRIC, 3L);
    TableSnapshotMetrics sample = TableSnapshotMetrics.of(42L, inventory);

    TableSnapshotMetrics enriched =
        IcebergMaintenanceJob.withCompactionDataMseRatio(
            sample,
            Policy.BuiltInType.ICEBERG_COMPACTION,
            Collections.singletonMap(IcebergDataCompactionContent.MIN_DATA_FILE_MSE_KEY, 10));

    Map<String, Object> metrics =
        JsonUtils.anyFieldMapper()
            .readValue(enriched.metricsJson(), new TypeReference<Map<String, Object>>() {});
    assertEquals(42L, enriched.snapshotId());
    assertEquals(
        2D,
        ((Number) metrics.get(IcebergDataCompactionContent.DATA_MSE_RATIO_METRIC)).doubleValue());
    assertFalse(metrics.containsKey(IcebergDataCompactionContent.MIN_DATA_FILE_MSE_KEY));

    TableSnapshotMetrics skipped =
        IcebergMaintenanceJob.withCompactionDataMseRatio(
            sample, Policy.BuiltInType.ICEBERG_SNAPSHOT_EXPIRATION, null);
    assertEquals(sample.metricsJson(), skipped.metricsJson());
  }

  @Test
  public void testTableSnapshotMetricsKeepsNullWhenHeadIsEmpty() {
    TableSnapshotMetrics sample =
        TableSnapshotMetrics.of(null, Collections.singletonMap("file-number", 0L));
    assertNull(sample.snapshotId());
    assertTrue(sample.metricsJson().contains("file-number"));
  }

  /** Compaction, rewrite, and expire skip a table that has never been written. */
  @Test
  public void testEmptyTableSkipsSnapshotDependentMaintenance() {
    createTables(false);
    assertEquals(0, runMaintenance("system_iceberg_compaction", EMPTY_TABLE, 100L));
    assertEquals(0, runMaintenance("system_iceberg_rewrite_manifests", EMPTY_TABLE, 101L));
    assertEquals(0, runMaintenance("system_iceberg_snapshot_expiration", EMPTY_TABLE, 102L));
    assertEquals(3, finishCount.get());
    assertFinished(100L, MaintenanceActionStatus.SKIPPED, null);
    assertFinished(101L, MaintenanceActionStatus.SKIPPED, null);
    assertFinished(102L, MaintenanceActionStatus.SKIPPED, null);
    assertNull(currentSnapshot(EMPTY_TABLE));
  }

  /** Before-metrics on an empty HEAD return a null snapshot so the TMS job can skip. */
  @Test
  public void testCollectBeforeMetricsReturnsNullSnapshotWhenHeadIsEmpty() {
    createTables(false);
    SparkSession spark = sparkForWarehouse();
    try {
      assertNull(
          new IcebergRewriteDataFilesJob()
              .collectBeforeMetrics(spark, CATALOG, EMPTY_TABLE, Collections.emptyMap())
              .snapshotId());
      assertNull(
          new IcebergRewriteManifestsJob()
              .collectBeforeMetrics(spark, CATALOG, EMPTY_TABLE, Collections.emptyMap())
              .snapshotId());
      assertNull(
          new IcebergExpireSnapshotsJob()
              .collectBeforeMetrics(spark, CATALOG, EMPTY_TABLE, Collections.emptyMap())
              .snapshotId());
      assertNull(IcebergJobUtils.currentSnapshotId(spark, CATALOG, EMPTY_TABLE));
    } finally {
      spark.stop();
    }
  }

  /** After the procedure, snapshot-dependent types still require a current snapshot. */
  @Test
  public void testAfterMetricsRequireSnapshotAfterProcedure() {
    createTables(false);
    SparkSession spark = sparkForWarehouse();
    try {
      IcebergRewriteDataFilesJob compaction = new IcebergRewriteDataFilesJob();
      IllegalStateException compactionThrown =
          assertThrows(
              IllegalStateException.class,
              () ->
                  compaction.executeAndCollectAfter(
                      spark, CATALOG, EMPTY_TABLE, Collections.emptyMap(), null));
      assertTrue(compactionThrown.getMessage().contains("Iceberg table has no current snapshot"));

      IcebergRewriteManifestsJob rewrite = new IcebergRewriteManifestsJob();
      IllegalStateException rewriteThrown =
          assertThrows(
              IllegalStateException.class,
              () ->
                  rewrite.executeAndCollectAfter(
                      spark, CATALOG, EMPTY_TABLE, Collections.emptyMap(), null));
      assertTrue(rewriteThrown.getMessage().contains("Iceberg table has no current snapshot"));

      IcebergExpireSnapshotsJob expire = new IcebergExpireSnapshotsJob();
      IllegalStateException expireThrown =
          assertThrows(
              IllegalStateException.class,
              () ->
                  expire.executeAndCollectAfter(
                      spark, CATALOG, EMPTY_TABLE, Collections.emptyMap(), null));
      assertTrue(expireThrown.getMessage().contains("Iceberg table has no current snapshot"));
    } finally {
      spark.stop();
    }
  }

  /** A missing table is a real failure and must still fail the Spark job. */
  @Test
  public void testMissingTableStillFails() {
    createTables(false);
    assertEquals(1, runMaintenance("system_iceberg_compaction", "db.missing_table", 200L));
    assertEquals(1, finishCount.get());
    assertFinished(200L, MaintenanceActionStatus.FAILED, "missing_table");
  }

  /** Orphan cleanup already tolerates an empty HEAD and should keep succeeding. */
  @Test
  public void testOrphanCleanupOnEmptyTableSucceeds() throws Exception {
    createTables(false);
    SparkSession spark = sparkForWarehouse();
    try {
      TableSnapshotMetrics afterMetrics =
          new IcebergRemoveOrphanFilesJob()
              .executeAndCollectAfter(spark, CATALOG, EMPTY_TABLE, Collections.emptyMap(), null);
      assertNull(afterMetrics.snapshotId());
    } finally {
      spark.stop();
    }
    assertEquals(0, runMaintenance("system_iceberg_orphan_file_removal", EMPTY_TABLE, 300L));
    assertEquals(1, finishCount.get());
    assertFinished(300L, MaintenanceActionStatus.SUCCEEDED, null);
  }

  /** A 404 from metrics or finish stops the job so occupancy follows the job system. */
  @Test
  public void testRefusedWriteStopsWithoutFinish() {
    createTables(false);
    refuseWrites.set(true);
    assertEquals(0, runMaintenance("system_iceberg_orphan_file_removal", EMPTY_TABLE, 400L));
    assertEquals(0, finishCount.get());
  }

  /** Snapshot helpers resolve HEAD after the table has been written. */
  @Test
  public void testWrittenTableHasCurrentSnapshot() {
    createTables(true);
    SparkSession spark = sparkForWarehouse();
    try {
      Long snapshotId = IcebergJobUtils.currentSnapshotId(spark, CATALOG, WRITTEN_TABLE);
      assertNotNull(snapshotId);
      assertTrue(snapshotId > 0L);
      assertEquals(
          snapshotId, IcebergJobUtils.requireCurrentSnapshotId(spark, CATALOG, WRITTEN_TABLE));
    } finally {
      spark.stop();
    }
  }

  /** A drift fails the action only: the Spark job itself still succeeds. */
  @Test
  public void testSnapshotDriftFailsActionButNotJob() {
    createTables(true);
    commitOnBeforeMetrics.set(true);
    assertEquals(0, runMaintenance("system_iceberg_rewrite_manifests", WRITTEN_TABLE, 500L));
    assertFinished(500L, MaintenanceActionStatus.FAILED, "Snapshot drifted");
  }

  @Test
  public void testTriggerNotMetIsSkipped() {
    createTables(true);
    assertEquals(
        0,
        runMaintenance(
            "system_iceberg_compaction", WRITTEN_TABLE, 600L, "{\"trigger-expr\":\"false\"}"));
    assertFinished(600L, MaintenanceActionStatus.SKIPPED, null);
  }

  @Test
  public void testBeforeMetricsReportFailureFailsAction() {
    createTables(true);
    failBeforeMetrics.set(true);
    assertEquals(0, runMaintenance("system_iceberg_snapshot_expiration", WRITTEN_TABLE, 700L));
    assertFinished(
        700L, MaintenanceActionStatus.FAILED, "Failed to report metrics before maintenance");
  }

  @Test
  public void testAfterMetricsReportFailureKeepsActionSucceeded() {
    createTables(true);
    failAfterMetrics.set(true);
    runMaintenance("system_iceberg_orphan_file_removal", WRITTEN_TABLE, 800L);
    assertFinished(800L, MaintenanceActionStatus.SUCCEEDED, null);
  }

  @Test
  public void testErrorOfKeepsFirstLine() {
    assertEquals("first", IcebergMaintenanceJob.errorOf(new RuntimeException("\n first \nsecond")));
    assertEquals(
        "IllegalStateException", IcebergMaintenanceJob.errorOf(new IllegalStateException()));
    assertEquals("RuntimeException", IcebergMaintenanceJob.errorOf(new RuntimeException(" \n")));
  }

  private void assertFinished(
      long actionId, MaintenanceActionStatus status, String expectedErrorPart) {
    MaintenanceActionFinishRequest request = finished.get(actionId);
    assertNotNull(request, "action " + actionId + " was not finished");
    assertEquals(status, request.getStatus(), request.getError());
    if (expectedErrorPart == null) {
      assertNull(request.getError());
    } else {
      assertTrue(request.getError().contains(expectedErrorPart), request.getError());
    }
  }

  private void commitSnapshot(String tableIdentifier) throws IOException {
    try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehousePath)) {
      catalog.loadTable(TableIdentifier.parse(tableIdentifier)).newAppend().commit();
    }
  }

  private int runMaintenance(String policyType, String tableIdentifier, long actionId) {
    return runMaintenance(policyType, tableIdentifier, actionId, "{}");
  }

  private int runMaintenance(
      String policyType, String tableIdentifier, long actionId, String rules) {
    String tasks =
        "[{\"table_id\":1,\"policy_type\":\""
            + policyType
            + "\",\"policy_id\":10,\"action_id\":"
            + actionId
            + ",\"params\":{\"catalog_name\":\""
            + CATALOG
            + "\",\"table_identifier\":\""
            + tableIdentifier
            + "\"},\"rules\":"
            + rules
            + "}]";
    String updaterOptions =
        "{\"gravitino_uri\":\"http://127.0.0.1:"
            + server.getAddress().getPort()
            + "\",\"metalake\":\"demo\",\"auth_type\":\"none\"}";
    String sparkConf =
        "{"
            + "\"spark.master\":\"local[2]\","
            + "\"spark.ui.enabled\":\"false\","
            + "\"spark.sql.shuffle.partitions\":\"2\","
            + "\"spark.sql.catalog."
            + CATALOG
            + "\":\"org.apache.iceberg.spark.SparkCatalog\","
            + "\"spark.sql.catalog."
            + CATALOG
            + ".type\":\"hadoop\","
            // Without this, the job reads its cached table and misses a commit made by another
            // client.
            + "\"spark.sql.catalog."
            + CATALOG
            + ".cache-enabled\":\"false\","
            + "\"spark.sql.catalog."
            + CATALOG
            + ".warehouse\":\""
            + warehousePath
            + "\"}";
    return IcebergMaintenanceJob.run(
        new String[] {
          "--tasks", tasks, "--updater-options", updaterOptions, "--spark-conf", sparkConf
        });
  }

  private void createTables(boolean writeData) {
    SparkSession spark = sparkForWarehouse();
    try {
      spark.sql("CREATE NAMESPACE IF NOT EXISTS " + CATALOG + ".db");
      spark.sql(
          "CREATE TABLE IF NOT EXISTS " + CATALOG + "." + EMPTY_TABLE + " (id INT) USING iceberg");
      if (writeData) {
        spark.sql(
            "CREATE TABLE IF NOT EXISTS "
                + CATALOG
                + "."
                + WRITTEN_TABLE
                + " (id INT) USING iceberg");
        spark.sql("INSERT INTO " + CATALOG + "." + WRITTEN_TABLE + " VALUES (1)");
      }
    } finally {
      spark.stop();
    }
  }

  private Snapshot currentSnapshot(String tableIdentifier) {
    SparkSession spark = sparkForWarehouse();
    try {
      return IcebergJobUtils.loadIcebergTable(spark, CATALOG, tableIdentifier).currentSnapshot();
    } finally {
      spark.stop();
    }
  }

  private SparkSession sparkForWarehouse() {
    stopActiveSpark();
    return SparkSession.builder()
        .appName("TestIcebergMaintenanceJob")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog." + CATALOG, "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog." + CATALOG + ".type", "hadoop")
        .config("spark.sql.catalog." + CATALOG + ".warehouse", warehousePath)
        .getOrCreate();
  }

  private static void stopActiveSpark() {
    Option<SparkSession> active = SparkSession.getActiveSession();
    if (active.isDefined()) {
      active.get().stop();
    }
    SparkSession.clearActiveSession();
    SparkSession.clearDefaultSession();
  }
}
