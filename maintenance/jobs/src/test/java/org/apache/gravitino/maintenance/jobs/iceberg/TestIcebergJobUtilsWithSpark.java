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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.File;
import org.apache.iceberg.Table;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Spark coverage for loading tables whose names or namespaces need quoting. */
public class TestIcebergJobUtilsWithSpark {

  @TempDir static File tempDir;

  private static SparkSession spark;
  private static String catalogName;
  private static String warehousePath;

  @BeforeAll
  public static void setUp() {
    warehousePath = new File(tempDir, "warehouse").getAbsolutePath();
    catalogName = "load_catalog";
    spark =
        SparkSession.builder()
            .appName("TestIcebergJobUtilsWithSpark")
            .master("local[2]")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog." + catalogName, "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog." + catalogName + ".type", "hadoop")
            .config("spark.sql.catalog." + catalogName + ".warehouse", warehousePath)
            .getOrCreate();
    spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".tm10");
    spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".finance");
    spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".finance.reporting");
    spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".finance.reporting.daily");
  }

  @AfterAll
  public static void tearDown() {
    if (spark != null) {
      spark.sql("DROP TABLE IF EXISTS `" + catalogName + "`.`tm10`.`x-y`");
      spark.sql("DROP TABLE IF EXISTS " + catalogName + ".finance.reporting.daily.t_nested");
      spark.sql("DROP NAMESPACE IF EXISTS " + catalogName + ".tm10");
      spark.sql("DROP NAMESPACE IF EXISTS " + catalogName + ".finance.reporting.daily");
      spark.sql("DROP NAMESPACE IF EXISTS " + catalogName + ".finance.reporting");
      spark.sql("DROP NAMESPACE IF EXISTS " + catalogName + ".finance");
      spark.stop();
    }
  }

  @Test
  public void testLoadIcebergTableQuotesHyphenatedTableName() {
    spark.sql(
        "CREATE TABLE IF NOT EXISTS `" + catalogName + "`.`tm10`.`x-y` (id INT) USING iceberg");
    spark.sql("INSERT INTO `" + catalogName + "`.`tm10`.`x-y` VALUES (1)");

    Table table =
        assertDoesNotThrow(() -> IcebergJobUtils.loadIcebergTable(spark, catalogName, "tm10.x-y"));
    assertNotNull(table);
    assertEquals(
        1L,
        spark.sql("SELECT COUNT(*) FROM `" + catalogName + "`.`tm10`.`x-y`").first().getLong(0));
  }

  @Test
  public void testProceduresAcceptHyphenatedTableName() {
    spark.sql(
        "CREATE TABLE IF NOT EXISTS `" + catalogName + "`.`tm10`.`x-y` (id INT) USING iceberg");
    spark.sql("INSERT INTO `" + catalogName + "`.`tm10`.`x-y` VALUES (1)");

    for (String table : new String[] {"tm10.x-y", "tm10.`x-y`"}) {
      assertNotNull(IcebergJobUtils.loadIcebergTable(spark, catalogName, table));
      assertDoesNotThrow(
          () ->
              IcebergRewriteDataFilesJob.execute(
                  spark, catalogName, table, null, null, null, null));
      assertDoesNotThrow(
          () -> IcebergRewriteManifestsJob.execute(spark, catalogName, table, null, null));
      assertDoesNotThrow(
          () -> IcebergExpireSnapshotsJob.execute(spark, catalogName, table, null, null, false));
      assertDoesNotThrow(
          () ->
              IcebergRemoveOrphanFilesJob.executeWithMetrics(
                  spark, catalogName, table, null, null, true, null));
    }
  }

  @Test
  public void testLoadIcebergTableAcceptsHierarchicalSchemaSeparator() {
    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".finance.reporting.daily.t_nested (id INT) USING iceberg");
    spark.sql("INSERT INTO " + catalogName + ".finance.reporting.daily.t_nested VALUES (1)");

    Table table =
        assertDoesNotThrow(
            () ->
                IcebergJobUtils.loadIcebergTable(
                    spark, catalogName, "finance:reporting:daily.t_nested"));
    assertNotNull(table);
    assertNotNull(table.currentSnapshot());
  }
}
