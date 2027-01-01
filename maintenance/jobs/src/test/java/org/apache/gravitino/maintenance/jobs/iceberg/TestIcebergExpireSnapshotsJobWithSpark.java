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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Runs snapshot expiration against a local Iceberg table. */
public class TestIcebergExpireSnapshotsJobWithSpark {
  private static final String CATALOG = "expire_catalog";
  private static final String TABLE = CATALOG + ".db.events";

  @TempDir Path temporaryDirectory;
  private SparkSession spark;

  /** Leaves three snapshots, where the last one replaced the data of the first two. */
  @BeforeEach
  public void setUp() {
    spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("expire-snapshots-test")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog." + CATALOG, "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog." + CATALOG + ".type", "hadoop")
            .config(
                "spark.sql.catalog." + CATALOG + ".warehouse",
                temporaryDirectory.toUri().toString())
            .getOrCreate();
    spark.sql("CREATE NAMESPACE " + CATALOG + ".db");
    spark.sql("CREATE TABLE " + TABLE + " (id INT) USING iceberg");
    spark.sql("INSERT INTO " + TABLE + " VALUES (1)");
    spark.sql("INSERT INTO " + TABLE + " VALUES (2)");
    spark.sql("INSERT OVERWRITE " + TABLE + " VALUES (3)");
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

  /** The formatted counts match the files that the run removed from storage. */
  @Test
  public void testFormattedResultMatchesDeletedFiles() throws IOException {
    long dataFiles = countFiles("glob:**/data/**.parquet");
    long manifestLists = countFiles("glob:**/metadata/snap-*.avro");
    long manifests = countFiles("glob:**/metadata/*.avro") - manifestLists;

    List<Row> results =
        IcebergExpireSnapshotsJob.execute(
            spark, CATALOG, "db.events", "2999-01-01 00:00:00", "1", false);

    long deletedDataFiles = dataFiles - countFiles("glob:**/data/**.parquet");
    long remainingManifestLists = countFiles("glob:**/metadata/snap-*.avro");
    long deletedManifestLists = manifestLists - remainingManifestLists;
    long deletedManifests =
        manifests - (countFiles("glob:**/metadata/*.avro") - remainingManifestLists);
    assertTrue(deletedDataFiles > 0);
    assertTrue(deletedManifests > 0);
    assertTrue(deletedManifestLists > 0);
    assertEquals(
        String.format(
            "deleted_data_files_count=%d, "
                + "deleted_position_delete_files_count=0, "
                + "deleted_equality_delete_files_count=0, "
                + "deleted_manifest_files_count=%d, "
                + "deleted_manifest_lists_count=%d, "
                + "deleted_statistics_files_count=0",
            deletedDataFiles, deletedManifests, deletedManifestLists),
        IcebergExpireSnapshotsJob.formatResult(results.get(0)));
  }

  private long countFiles(String pattern) throws IOException {
    try (Stream<Path> paths = Files.walk(temporaryDirectory)) {
      return paths
          .filter(temporaryDirectory.getFileSystem().getPathMatcher(pattern)::matches)
          .count();
    }
  }
}
