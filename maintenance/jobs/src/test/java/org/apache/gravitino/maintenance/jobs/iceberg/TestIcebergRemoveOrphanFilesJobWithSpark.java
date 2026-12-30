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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.type.TypeReference;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.policy.IcebergOrphanFileRemovalContent;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests orphan cleanup against real Iceberg tables in local Spark. */
public class TestIcebergRemoveOrphanFilesJobWithSpark {
  @TempDir static Path tempDir;
  private static SparkSession spark;

  @BeforeAll
  static void setUp() {
    spark =
        SparkSession.builder()
            .master("local[2]")
            .appName("TestRemoveOrphanFiles")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.test_catalog", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.test_catalog.type", "hadoop")
            .config("spark.sql.catalog.test_catalog.warehouse", tempDir.toString())
            .getOrCreate();
    spark.sql("CREATE NAMESPACE test_catalog.db");
  }

  @AfterAll
  static void tearDown() {
    if (spark != null) {
      spark.stop();
    }
  }

  /** Verifies dry run and deletion preserve live and recent files. */
  @Test
  public void testDryRunAndDeletionPreserveLiveAndRecentFiles() throws Exception {
    spark.sql("CREATE TABLE test_catalog.db.cleanup (id INT) USING iceberg");
    spark.sql("INSERT INTO test_catalog.db.cleanup VALUES (1), (2)");
    Path data = tempDir.resolve("db/cleanup/data");
    // Age referenced files too, so survival depends on metadata references, not the cutoff.
    try (Stream<Path> files = Files.list(data)) {
      for (Path file : files.collect(Collectors.toList())) {
        Files.setLastModifiedTime(file, FileTime.from(Instant.now().minus(5, ChronoUnit.DAYS)));
      }
    }
    Path old = Files.write(data.resolve("old-orphan.parquet"), new byte[] {1});
    Files.setLastModifiedTime(old, FileTime.from(Instant.now().minus(5, ChronoUnit.DAYS)));
    Path recent = Files.write(data.resolve("recent-orphan.parquet"), new byte[] {1});
    assertEquals(1, execute("cleanup", null, null, true).filesRemoved());
    assertTrue(Files.exists(old));
    assertEquals(1, execute("cleanup", null, null, false).filesRemoved());
    assertFalse(Files.exists(old));
    assertTrue(Files.exists(recent));
    assertEquals(2, spark.table("test_catalog.db.cleanup").count());
    assertEquals(0, execute("cleanup", null, null, false).filesRemoved());
  }

  /** Verifies dry-run and delete share one scan and report the same file count. */
  @Test
  public void testDryRunAndDeleteShareSinglePass() throws Exception {
    spark.sql("CREATE TABLE test_catalog.db.shared_pass (id INT) USING iceberg");
    Path root = tempDir.resolve("db/shared_pass");
    Path first = Files.write(root.resolve("old-orphan-a"), new byte[] {1});
    Path second = Files.write(root.resolve("old-orphan-b"), new byte[] {2, 3});
    FileTime old = FileTime.from(Instant.now().minus(5, ChronoUnit.DAYS));
    Files.setLastModifiedTime(first, old);
    Files.setLastModifiedTime(second, old);
    IcebergRemoveOrphanFilesJob.OrphanCleanupResult dry = execute("shared_pass", null, null, true);
    assertEquals(2, dry.filesRemoved());
    assertTrue(Files.exists(first));
    assertTrue(Files.exists(second));
    IcebergRemoveOrphanFilesJob.OrphanCleanupResult deleted =
        execute("shared_pass", null, null, false);
    assertEquals(2, deleted.filesRemoved());
    assertFalse(Files.exists(first));
    assertFalse(Files.exists(second));
  }

  /** Verifies removed-file bytes are measured before deletion on the shared cleanup pass. */
  @Test
  public void testRemovedFileSizeMeasuredBeforeDelete() throws Exception {
    spark.sql("CREATE TABLE test_catalog.db.bytes (id INT) USING iceberg");
    Path root = tempDir.resolve("db/bytes");
    byte[] payload = new byte[] {1, 2, 3, 4, 5, 6, 7};
    Path old = Files.write(root.resolve("old-orphan.bin"), payload);
    Files.setLastModifiedTime(old, FileTime.from(Instant.now().minus(5, ChronoUnit.DAYS)));
    IcebergRemoveOrphanFilesJob.OrphanCleanupResult dry = execute("bytes", null, null, true);
    assertEquals(1, dry.filesRemoved());
    assertEquals(payload.length, dry.bytesReclaimed());
    assertTrue(Files.exists(old));
    IcebergRemoveOrphanFilesJob.OrphanCleanupResult deleted = execute("bytes", null, null, false);
    assertEquals(1, deleted.filesRemoved());
    assertEquals(payload.length, deleted.bytesReclaimed());
    assertFalse(Files.exists(old));
  }

  /** Dry-run reports found files separately and records zero removed files. */
  @Test
  public void testDryRunAfterMetricsDoNotCountAsRemoved() throws Exception {
    spark.sql("CREATE TABLE test_catalog.db.dry_metrics (id INT) USING iceberg");
    Path root = tempDir.resolve("db/dry_metrics");
    byte[] payload = new byte[] {1, 2, 3};
    Path old = Files.write(root.resolve("old-orphan.bin"), payload);
    Files.setLastModifiedTime(old, FileTime.from(Instant.now().minus(5, ChronoUnit.DAYS)));

    Map<String, Object> dry = afterMetrics("dry_metrics", "true");
    assertTrue(Files.exists(old));
    assertEquals(1L, metric(dry, IcebergOrphanFileRemovalContent.FOUND_FILE_NUMBER_METRIC));
    assertEquals(
        payload.length, metric(dry, IcebergOrphanFileRemovalContent.FOUND_FILE_SIZE_METRIC));
    assertEquals(0L, metric(dry, IcebergOrphanFileRemovalContent.REMOVED_FILE_NUMBER_METRIC));
    assertEquals(0L, metric(dry, IcebergOrphanFileRemovalContent.REMOVED_FILE_SIZE_METRIC));

    Map<String, Object> deleted = afterMetrics("dry_metrics", "false");
    assertFalse(Files.exists(old));
    assertEquals(1L, metric(deleted, IcebergOrphanFileRemovalContent.REMOVED_FILE_NUMBER_METRIC));
    assertEquals(
        payload.length, metric(deleted, IcebergOrphanFileRemovalContent.REMOVED_FILE_SIZE_METRIC));
    assertFalse(deleted.containsKey(IcebergOrphanFileRemovalContent.FOUND_FILE_NUMBER_METRIC));
    assertFalse(deleted.containsKey(IcebergOrphanFileRemovalContent.FOUND_FILE_SIZE_METRIC));
  }

  /** Verifies older_than under 24 hours still fails when spark.testing is not true. */
  @Test
  public void testOlderThanUnder24HoursFailsUnlessSparkTesting() throws Exception {
    spark.sql("CREATE TABLE test_catalog.db.short_interval (id INT) USING iceberg");
    Path root = tempDir.resolve("db/short_interval");
    Path old = Files.write(root.resolve("old-orphan"), new byte[] {1});
    Files.setLastModifiedTime(old, FileTime.from(Instant.now().minus(5, ChronoUnit.DAYS)));
    String recentCutoff =
        Instant.now().minus(1, ChronoUnit.HOURS).toString().replace("T", " ").substring(0, 19);
    assertEquals("false", spark.conf().get("spark.testing", "false"));
    assertThrows(
        IllegalArgumentException.class, () -> execute("short_interval", recentCutoff, null, false));
    assertTrue(Files.exists(old));
  }

  /** Verifies blank locations default to the table root without CLI argument parsing. */
  @Test
  public void testBlankLocationDefaultsToTableRoot() throws Exception {
    spark.sql("CREATE TABLE test_catalog.db.blank_location (id INT) USING iceberg");
    Path root = tempDir.resolve("db/blank_location");
    Path old = Files.write(root.resolve("old-orphan"), new byte[] {1});
    Files.setLastModifiedTime(old, FileTime.from(Instant.now().minus(5, ChronoUnit.DAYS)));
    for (String location : new String[] {"", " ", "\t", "\u2003"}) {
      assertEquals(1, execute("blank_location", null, location, true).filesRemoved());
      assertTrue(Files.exists(old));
    }
    assertEquals(1, execute("blank_location", null, "", false).filesRemoved());
    assertFalse(Files.exists(old));
  }

  /** Verifies custom location and outside rejection via lexical containment. */
  @Test
  public void testCustomLocationAndOutsideRejection() throws Exception {
    spark.sql("CREATE TABLE test_catalog.db.scoped (id INT) USING iceberg");
    Path root = tempDir.resolve("db/scoped");
    Path sub = Files.createDirectories(root.resolve("staged"));
    Path inside = Files.write(sub.resolve("old"), new byte[] {1});
    Path outside = Files.write(root.resolve("old"), new byte[] {1});
    FileTime old = FileTime.from(Instant.now().minus(5, ChronoUnit.DAYS));
    Files.setLastModifiedTime(inside, old);
    Files.setLastModifiedTime(outside, old);
    assertEquals(1, execute("scoped", null, sub.toString(), false).filesRemoved());
    assertFalse(Files.exists(inside));
    assertTrue(Files.exists(outside));
    assertThrows(
        IllegalArgumentException.class, () -> execute("scoped", null, tempDir.toString(), false));
    assertTrue(Files.exists(outside));
  }

  /** Verifies UTC cutoffs from the policy adapter retain their meaning in other session zones. */
  @Test
  public void testUtcCutoffWithNonUtcSession() throws Exception {
    spark.sql("CREATE TABLE test_catalog.db.utc_cutoff (id INT) USING iceberg");
    Path root = tempDir.resolve("db/utc_cutoff");
    Instant cutoff = Instant.now().minus(4, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS);
    Path older = Files.write(root.resolve("older"), new byte[] {1});
    Path newer = Files.write(root.resolve("newer"), new byte[] {1});
    Files.setLastModifiedTime(older, FileTime.from(cutoff.minusSeconds(60)));
    Files.setLastModifiedTime(newer, FileTime.from(cutoff.plusSeconds(60)));
    String olderThan = cutoff.toString().replace("T", " ");
    String timezone = spark.conf().get("spark.sql.session.timeZone");
    spark.conf().set("spark.sql.session.timeZone", "America/Los_Angeles");
    try {
      assertEquals(1, execute("utc_cutoff", olderThan, null, false).filesRemoved());
      assertFalse(Files.exists(older));
      assertTrue(Files.exists(newer));
    } finally {
      spark.conf().set("spark.sql.session.timeZone", timezone);
    }
  }

  /** Verifies invalid inputs fail before deletion. */
  @Test
  public void testInvalidInputsFailBeforeDeletion() throws Exception {
    spark.sql("CREATE TABLE test_catalog.db.invalid (id INT) USING iceberg");
    assertThrows(
        IllegalArgumentException.class, () -> IcebergRemoveOrphanFilesJob.parseDryRun("yes"));
    assertThrows(
        UncheckedIOException.class,
        () -> execute("invalid", null, tempDir.resolve("db/invalid/missing").toString(), false));
    assertThrows(
        IllegalArgumentException.class,
        () -> execute("invalid", "2999-01-01 00:00:00", null, false));
    spark.conf().set("spark.sql.parser.escapedStringLiterals", "true");
    try {
      assertThrows(IllegalArgumentException.class, () -> execute("invalid", null, null, false));
    } finally {
      spark.conf().set("spark.sql.parser.escapedStringLiterals", "false");
    }
    assertEquals(1, IcebergRemoveOrphanFilesJob.run(new String[] {}));
    assertEquals(1, IcebergRemoveOrphanFilesJob.run(new String[] {"--catalog", "test_catalog"}));
    assertEquals(
        1,
        IcebergRemoveOrphanFilesJob.run(
            new String[] {
              "--catalog", "test_catalog", "--table", "db.invalid", "--dry-run", "yes"
            }));
    assertEquals(
        1,
        IcebergRemoveOrphanFilesJob.run(
            new String[] {
              "--catalog", "test_catalog", "--table", "db.invalid", "--spark-conf", "{bad}"
            }));
  }

  /** Verifies explicit cutoff and quoted table name. */
  @Test
  public void testExplicitCutoffAndQuotedTableName() throws Exception {
    Path location = tempDir.resolve("db/quo'te");
    spark.sql("CREATE TABLE test_catalog.db.`quo'te` (id INT) USING iceberg");
    Path old = Files.write(location.resolve("old"), new byte[] {1});
    Path newer = Files.write(location.resolve("newer"), new byte[] {1});
    Files.setLastModifiedTime(old, FileTime.from(Instant.parse("2023-01-01T00:00:00Z")));
    Files.setLastModifiedTime(newer, FileTime.from(Instant.parse("2025-01-01T00:00:00Z")));
    String table = "db.`quo'te`";
    assertEquals(
        1,
        IcebergRemoveOrphanFilesJob.executeWithMetrics(
                spark, "test_catalog", table, "2024-01-01 00:00:00", null, true, null)
            .filesRemoved());
    assertTrue(Files.exists(old));
    assertEquals(
        1,
        IcebergRemoveOrphanFilesJob.executeWithMetrics(
                spark, "test_catalog", table, "2024-01-01 00:00:00", null, false, null)
            .filesRemoved());
    assertFalse(Files.exists(old));
    assertTrue(Files.exists(newer));
  }

  private static IcebergRemoveOrphanFilesJob.OrphanCleanupResult execute(
      String table, String olderThan, String location, boolean dryRun) throws IOException {
    return IcebergRemoveOrphanFilesJob.executeWithMetrics(
        spark, "test_catalog", "db." + table, olderThan, location, dryRun, null);
  }

  private static Map<String, Object> afterMetrics(String table, String dryRun) throws Exception {
    Map<String, String> args = new HashMap<>();
    args.put("dry-run", dryRun);
    TableSnapshotMetrics after =
        new IcebergRemoveOrphanFilesJob()
            .executeAndCollectAfter(spark, "test_catalog", "db." + table, args, null);
    return JsonUtils.anyFieldMapper()
        .readValue(after.metricsJson(), new TypeReference<Map<String, Object>>() {});
  }

  private static long metric(Map<String, Object> metrics, String key) {
    return ((Number) metrics.get(key)).longValue();
  }
}
