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

/** Unit tests for {@link MaintenancePolicyOptionKeys}. */
public class TestMaintenancePolicyOptionKeys {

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
    MaintenancePolicyOptionKeys.validateJobOptions(jobOptions);
    MaintenancePolicyOptionKeys.validateUpdaterOptions(
        ImmutableMap.of("gravitino_uri", "http://g"));
  }

  @Test
  void rejectsReservedKeysInJobOptionsAndUpdaterOptions() {
    IllegalArgumentException jobEx =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                MaintenancePolicyOptionKeys.validateJobOptions(ImmutableMap.of("older_than", "1")));
    Assertions.assertTrue(jobEx.getMessage().contains("older_than"));

    IllegalArgumentException updaterEx =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                MaintenancePolicyOptionKeys.validateUpdaterOptions(
                    ImmutableMap.of("olderThanDays", "7")));
    Assertions.assertTrue(updaterEx.getMessage().contains("olderThanDays"));
  }

  @Test
  void acceptsSparkSqlCatalogPrefixInJobOptions() {
    Assertions.assertDoesNotThrow(
        () ->
            MaintenancePolicyOptionKeys.validateJobOptions(
                ImmutableMap.of("spark.sql.catalog.iceberg.type", "rest")));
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
}
