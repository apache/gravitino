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

class TestContainerSuite {

  private static final Map<String, String> HIVE3_WITH_SERDE_TESTS =
      ImmutableMap.of(
          HiveContainer.HIVE_RUNTIME_VERSION,
          HiveContainer.HIVE3,
          HiveContainer.ENABLE_SERDE_SCHEMA_TESTS,
          "true",
          "HADOOP_USER_NAME",
          "anonymous");

  private static final Map<String, String> DEFAULT_ENV =
      ImmutableMap.of("HADOOP_USER_NAME", "anonymous");

  @Test
  void testReusesContainerWithSameSettings() {
    Assertions.assertTrue(
        ContainerSuite.hasSameHiveSettings(HIVE3_WITH_SERDE_TESTS, HIVE3_WITH_SERDE_TESTS));
    Assertions.assertTrue(ContainerSuite.hasSameHiveSettings(DEFAULT_ENV, DEFAULT_ENV));
  }

  @Test
  void testReplacesStoppedContainer() {
    Assertions.assertTrue(ContainerSuite.canReuseHiveContainer(true, DEFAULT_ENV, DEFAULT_ENV));
    Assertions.assertFalse(ContainerSuite.canReuseHiveContainer(false, DEFAULT_ENV, DEFAULT_ENV));
    Assertions.assertFalse(
        ContainerSuite.canReuseHiveContainer(
            false, HIVE3_WITH_SERDE_TESTS, HIVE3_WITH_SERDE_TESTS));
  }

  @Test
  void testOmittedSettingsMatchTheirDefaults() {
    Assertions.assertTrue(
        ContainerSuite.hasSameHiveSettings(
            DEFAULT_ENV,
            ImmutableMap.of(
                HiveContainer.HIVE_RUNTIME_VERSION,
                HiveContainer.HIVE2,
                HiveContainer.ENABLE_SERDE_SCHEMA_TESTS,
                "false",
                "HADOOP_USER_NAME",
                "anonymous")));
  }

  @Test
  void testDefaultRequestDoesNotReuseHive3Container() {
    // A request without settings must get what a fresh start gives: Hive 2 without SerDe tests.
    Assertions.assertFalse(ContainerSuite.hasSameHiveSettings(HIVE3_WITH_SERDE_TESTS, DEFAULT_ENV));
    Assertions.assertFalse(
        ContainerSuite.hasSameHiveSettings(
            HIVE3_WITH_SERDE_TESTS,
            ImmutableMap.of(
                HiveContainer.HIVE_RUNTIME_VERSION,
                HiveContainer.HIVE3,
                "HADOOP_USER_NAME",
                "anonymous")));
  }

  @Test
  void testReplacesContainerForDifferentOrExtraVariables() {
    Assertions.assertFalse(
        ContainerSuite.hasSameHiveSettings(
            DEFAULT_ENV,
            ImmutableMap.of(
                HiveContainer.HIVE_RUNTIME_VERSION,
                HiveContainer.HIVE3,
                "HADOOP_USER_NAME",
                "anonymous")));
    Assertions.assertFalse(
        ContainerSuite.hasSameHiveSettings(
            DEFAULT_ENV,
            ImmutableMap.of(
                HiveContainer.ENABLE_SQL_BASE_AUTHORIZATION,
                "true",
                "HADOOP_USER_NAME",
                "anonymous")));
  }

  @Test
  void testKerberosHiveContainerReuseFollowsHiveVersion() {
    // startKerberosHiveContainer() passes no settings; TestHive3HMSWithKerberos asks for Hive 3.
    Map<String, String> kerberosDefault = ImmutableMap.of();
    Map<String, String> kerberosHive2 =
        ImmutableMap.of(HiveContainer.HIVE_RUNTIME_VERSION, HiveContainer.HIVE2);
    Map<String, String> kerberosHive3 =
        ImmutableMap.of(HiveContainer.HIVE_RUNTIME_VERSION, HiveContainer.HIVE3);

    Assertions.assertTrue(
        ContainerSuite.canReuseHiveContainer(true, kerberosDefault, kerberosDefault));
    Assertions.assertTrue(
        ContainerSuite.canReuseHiveContainer(true, kerberosDefault, kerberosHive2));
    Assertions.assertFalse(
        ContainerSuite.canReuseHiveContainer(true, kerberosDefault, kerberosHive3));
    Assertions.assertFalse(
        ContainerSuite.canReuseHiveContainer(true, kerberosHive3, kerberosDefault));
    Assertions.assertFalse(
        ContainerSuite.canReuseHiveContainer(false, kerberosHive3, kerberosHive3));
  }
}
