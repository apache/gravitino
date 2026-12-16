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

class TestHiveContainer {

  @Test
  void testSkipsHiveServer2() {
    Map<String, String> skip = ImmutableMap.of(HiveContainer.SKIP_HIVESERVER2_ENV, "true");

    Assertions.assertTrue(HiveContainer.skipsHiveServer2(skip, ImmutableMap.of()));
    Assertions.assertTrue(
        HiveContainer.skipsHiveServer2(
            skip, ImmutableMap.of(HiveContainer.HIVE_RUNTIME_VERSION, HiveContainer.HIVE3)));
    Assertions.assertFalse(HiveContainer.skipsHiveServer2(ImmutableMap.of(), ImmutableMap.of()));
    Assertions.assertFalse(
        HiveContainer.skipsHiveServer2(
            ImmutableMap.of(HiveContainer.SKIP_HIVESERVER2_ENV, "false"), ImmutableMap.of()));
    Assertions.assertFalse(
        HiveContainer.skipsHiveServer2(
            skip, ImmutableMap.of(HiveContainer.ENABLE_SQL_BASE_AUTHORIZATION, "true")));
    Assertions.assertFalse(
        HiveContainer.skipsHiveServer2(
            skip, ImmutableMap.of(RangerContainer.DOCKER_ENV_RANGER_SERVER_URL, "http://ranger")));
  }
}
