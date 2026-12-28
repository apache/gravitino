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
package org.apache.gravitino.policy;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Unit tests for reserved maintenance option-bag keys on executable policy content. */
public class TestAbstractExecutablePolicyContent {

  @Test
  void acceptsSparkCatalogShortNamesAndPlaceholders() {
    Map<String, String> jobOptions =
        ImmutableMap.of(
            "spark.executor.memory",
            "4g",
            "type",
            "rest",
            "uri",
            "http://irc",
            "warehouse",
            "s3://wh",
            "rest.auth.type",
            "basic",
            "catalog_type",
            "rest",
            "catalog_uri",
            "http://irc",
            "warehouse_location",
            "s3://wh",
            "spark_conf",
            "{\"spark.master\":\"local\"}",
            "spark.sql.catalog.iceberg.type",
            "rest");
    PolicyContents.icebergSnapshotExpiration(7L, 3L, false, null, null, null, jobOptions, Map.of())
        .validate();
    AbstractExecutablePolicyContent.validateOptionBags(
        jobOptions, ImmutableMap.of("gravitino_uri", "http://g"));
  }

  @Test
  void rejectsReservedKeysInJobOptionsAndUpdaterOptions() {
    IllegalArgumentException jobEx =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                AbstractExecutablePolicyContent.validateOptionBags(
                    ImmutableMap.of("older_than", "1"), Map.of()));
    Assertions.assertTrue(jobEx.getMessage().contains("older_than"));

    IllegalArgumentException updaterEx =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                AbstractExecutablePolicyContent.validateOptionBags(
                    Map.of(), ImmutableMap.of("olderThanDays", "7")));
    Assertions.assertTrue(updaterEx.getMessage().contains("olderThanDays"));
  }

  @Test
  void acceptsSparkSqlCatalogPrefixInJobOptions() {
    Assertions.assertDoesNotThrow(
        () ->
            AbstractExecutablePolicyContent.validateOptionBags(
                ImmutableMap.of("spark.sql.catalog.iceberg.type", "rest"), Map.of()));
    PolicyContents.icebergSnapshotExpiration(
            7L,
            3L,
            false,
            null,
            null,
            null,
            ImmutableMap.of("spark.sql.catalog.iceberg.uri", "http://irc"),
            Map.of())
        .validate();
  }

  @Test
  void contentValidateRejectsReservedJobOptions() {
    IllegalArgumentException ex =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergRewriteManifests(
                        100L, 0, false, null, null, null, ImmutableMap.of("spec_id", "1"), Map.of())
                    .validate());
    Assertions.assertTrue(ex.getMessage().contains("spec_id"));
  }

  @Test
  void contentValidateRejectsReservedUpdaterOptions() {
    IllegalArgumentException ex =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergOrphanFileRemoval(
                        3L,
                        null,
                        false,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        ImmutableMap.of("dry_run", "true"))
                    .validate());
    Assertions.assertTrue(ex.getMessage().contains("dry_run"));
  }

  @Test
  void reservedKeysComeFromOwningEnums() {
    Assertions.assertEquals("timeTrigger", PolicyExecutionSpec.PeerKey.TIME_TRIGGER.key());
    Assertions.assertEquals(
        "olderThanDays", IcebergSnapshotExpirationContent.OptionKey.OLDER_THAN_DAYS.key());
    Assertions.assertEquals(
        "older_than", IcebergSnapshotExpirationContent.OptionKey.OLDER_THAN.key());
    Assertions.assertEquals(
        "dry_run", IcebergOrphanFileRemovalContent.OptionKey.DRY_RUN_PROCEDURE.key());
    Assertions.assertEquals(
        "max-partition-num", IcebergDataCompactionContent.OptionKey.MAX_PARTITION_NUM_RULE.key());
    Assertions.assertEquals(
        "manifest_count_threshold",
        IcebergRewriteManifestsContent.OptionKey.MANIFEST_COUNT_THRESHOLD_RULE.key());
    Assertions.assertEquals(
        IcebergRewriteManifestsContent.MANIFEST_COUNT_THRESHOLD,
        IcebergRewriteManifestsContent.OptionKey.MANIFEST_COUNT_THRESHOLD_RULE.key());
  }
}
