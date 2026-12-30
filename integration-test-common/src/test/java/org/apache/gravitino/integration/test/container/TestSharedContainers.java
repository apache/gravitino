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
package org.apache.gravitino.integration.test.container;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Network;

public class TestSharedContainers {

  private static final Map<String, String> ENABLED =
      ImmutableMap.of(
          SharedContainers.ENABLED_ENV, "true", SharedContainers.TESTCONTAINERS_REUSE_ENV, "true");

  @Test
  void testEnabledOnlyWhenBothVariablesAreSet() {
    Assertions.assertTrue(SharedContainers.enabled(ENABLED, null));
    Assertions.assertFalse(SharedContainers.enabled(ImmutableMap.of(), null));
    Assertions.assertFalse(
        SharedContainers.enabled(ImmutableMap.of(SharedContainers.ENABLED_ENV, "true"), null));
    Assertions.assertFalse(
        SharedContainers.enabled(
            ImmutableMap.of(SharedContainers.TESTCONTAINERS_REUSE_ENV, "true"), null));
  }

  @Test
  void testDisabledWithCustomNetwork() {
    try (Network network = Network.newNetwork()) {
      // Network.newNetwork() is lazy: nothing is created until its id is requested.
      Assertions.assertFalse(SharedContainers.enabled(ENABLED, network));
    }
  }

  @Test
  void testScope() {
    Assertions.assertEquals("local", SharedContainers.scope(ImmutableMap.of()));
    Assertions.assertEquals(
        "42-1-deploy-mysql",
        SharedContainers.scope(ImmutableMap.of(SharedContainers.SCOPE_ENV, "42-1-deploy-mysql")));
  }

  @Test
  void testUsesSharedHiveContainer() {
    Map<String, String> hive2 =
        ImmutableMap.of(HiveContainer.HIVE_RUNTIME_VERSION, HiveContainer.HIVE2);
    Map<String, String> sharedSettings =
        ImmutableMap.of(
            HiveContainer.HIVE_RUNTIME_VERSION,
            HiveContainer.HIVE2,
            HiveContainer.ENABLE_SERDE_SCHEMA_TESTS,
            "true");
    Map<String, String> serdeOnly =
        ImmutableMap.of(HiveContainer.ENABLE_SERDE_SCHEMA_TESTS, "true");

    // The defaults and the shared settings get the shared container.
    Assertions.assertTrue(ContainerSuite.usesSharedHiveContainer(true, ImmutableMap.of()));
    Assertions.assertTrue(ContainerSuite.usesSharedHiveContainer(true, sharedSettings));
    // Hive 2 is the default version, so the SerDe settings alone are the shared settings.
    Assertions.assertTrue(ContainerSuite.usesSharedHiveContainer(true, serdeOnly));

    // Naming the default Hive version is the same as asking for the defaults.
    Assertions.assertTrue(ContainerSuite.usesSharedHiveContainer(true, hive2));

    // Other settings get a container of their own.
    Assertions.assertFalse(
        ContainerSuite.usesSharedHiveContainer(
            true, ImmutableMap.of(HiveContainer.HIVE_RUNTIME_VERSION, HiveContainer.HIVE3)));
    Assertions.assertFalse(
        ContainerSuite.usesSharedHiveContainer(
            true,
            ImmutableMap.<String, String>builder()
                .putAll(sharedSettings)
                .put("SERVICE_NAME", "hive")
                .build()));

    // Nothing is shared when sharing is off.
    Assertions.assertFalse(ContainerSuite.usesSharedHiveContainer(false, ImmutableMap.of()));
    Assertions.assertFalse(ContainerSuite.usesSharedHiveContainer(false, sharedSettings));
  }

  @Test
  void testSkipsHiveServer2() {
    Map<String, String> skip = ImmutableMap.of(SharedContainers.SKIP_HIVESERVER2_ENV, "true");
    Assertions.assertTrue(HiveContainer.skipsHiveServer2(skip, ImmutableMap.of()));
    Assertions.assertTrue(
        HiveContainer.skipsHiveServer2(
            skip, ImmutableMap.of(HiveContainer.HIVE_RUNTIME_VERSION, HiveContainer.HIVE3)));
    Assertions.assertFalse(HiveContainer.skipsHiveServer2(ImmutableMap.of(), ImmutableMap.of()));
    Assertions.assertFalse(
        HiveContainer.skipsHiveServer2(
            skip, ImmutableMap.of(HiveContainer.ENABLE_SQL_BASE_AUTHORIZATION, "true")));
    Assertions.assertFalse(
        HiveContainer.skipsHiveServer2(
            skip, ImmutableMap.of(RangerContainer.DOCKER_ENV_RANGER_SERVER_URL, "http://ranger")));
  }
}
