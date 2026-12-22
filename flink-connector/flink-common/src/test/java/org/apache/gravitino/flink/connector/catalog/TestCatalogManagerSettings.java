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

package org.apache.gravitino.flink.connector.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableMap;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.TableConfig;
import org.junit.jupiter.api.Test;

public class TestCatalogManagerSettings {

  private static final String PREFIX = "table.catalog-store.gravitino.gravitino.";

  @Test
  void testSessionWithoutTheGravitinoStoreHasNoSettings() {
    Configuration configuration = new Configuration();
    configuration.setString(PREFIX + "uri", "http://127.0.0.1:8090");
    configuration.setString(PREFIX + "metalake", "flink");
    assertNull(fromSession(configuration));

    configuration.setString("table.catalog-store.kind", "generic_in_memory");
    assertNull(fromSession(configuration));
  }

  @Test
  void testSessionSettingsMatchTheStoreOptions() {
    Configuration configuration = sessionConfiguration("flink");
    configuration.setString(PREFIX + "client.socketTimeoutMs", "1000");
    configuration.setString("table.builtin-database-name", "default_database");

    CatalogManagerSettings settings = fromSession(configuration);

    assertEquals(
        CatalogManagerSettings.of(
            "http://127.0.0.1:8090",
            "flink",
            ImmutableMap.of("gravitino.client.socketTimeoutMs", "1000")),
        settings);
    assertNotEquals(fromSession(sessionConfiguration("other")), settings);
  }

  @Test
  void testTableConfigOfASessionProvidesTheSettings() {
    TableConfig tableConfig = TableConfig.getDefault();
    tableConfig.addConfiguration(sessionConfiguration("flink"));

    CatalogManagerSettings settings =
        CatalogManagerSettings.fromSessionConfiguration(
            tableConfig, TestCatalogManagerSettings.class.getClassLoader());

    assertEquals(fromSession(sessionConfiguration("flink")), settings);
  }

  @Test
  void testSessionWithoutMetalakeIsRejected() {
    Configuration configuration = new Configuration();
    configuration.setString("table.catalog-store.kind", "gravitino");
    configuration.setString(PREFIX + "uri", "http://127.0.0.1:8090");

    IllegalArgumentException rejected =
        assertThrows(IllegalArgumentException.class, () -> fromSession(configuration));
    assertTrue(
        rejected.getMessage().contains("gravitino.uri")
            && rejected.getMessage().contains("gravitino.metalake"),
        rejected::getMessage);
  }

  @Test
  void testToStringOmitsTheClientConfig() {
    CatalogManagerSettings settings =
        CatalogManagerSettings.of(
            "http://user:uri-secret@127.0.0.1:8090",
            "flink",
            ImmutableMap.of("gravitino.client.basic.password", "a-password"));

    assertFalse(settings.toString().contains("a-password"));
    assertFalse(settings.toString().contains("uri-secret"));
  }

  private static Configuration sessionConfiguration(String metalake) {
    Configuration configuration = new Configuration();
    configuration.setString("table.catalog-store.kind", "gravitino");
    configuration.setString(PREFIX + "uri", "http://127.0.0.1:8090");
    configuration.setString(PREFIX + "metalake", metalake);
    return configuration;
  }

  private static CatalogManagerSettings fromSession(Configuration configuration) {
    return CatalogManagerSettings.fromSessionConfiguration(
        configuration, TestCatalogManagerSettings.class.getClassLoader());
  }
}
