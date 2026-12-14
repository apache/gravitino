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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;

/** Checks, without Docker, which containers {@link ContainerSuite} keeps for the next test task. */
class TestSharedContainerLifecycle {

  private final ContainerSuite suite = ContainerSuite.getInstance();
  private final HiveContainer hive = mock(HiveContainer.class, Answers.RETURNS_DEEP_STUBS);
  private final HiveContainer kerberosHive = mock(HiveContainer.class, Answers.RETURNS_DEEP_STUBS);

  @AfterEach
  void clearSharedContainers() {
    ContainerSuite.useSharedHiveContainers(null, null);
  }

  @Test
  void testKeepsSharedContainersAfterCopyingTheirLogs() {
    ContainerSuite.useSharedHiveContainers(hive, kerberosHive);

    suite.closeContainers(true);

    for (HiveContainer container : new HiveContainer[] {hive, kerberosHive}) {
      verify(container).copyHiveLog();
      verify(container, never()).close();
    }
  }

  @Test
  void testRemovesSharedContainersWhenNotKept() {
    // For example after a failed test, or when a test class closes the suite itself.
    ContainerSuite.useSharedHiveContainers(hive, kerberosHive);

    suite.closeContainers(false);

    verify(hive).close();
    verify(kerberosHive).close();
  }

  @Test
  void testCloseRemovesSharedContainers() throws Exception {
    ContainerSuite.useSharedHiveContainers(hive, kerberosHive);

    suite.close();

    verify(hive).close();
    verify(kerberosHive).close();
  }

  @Test
  void testClosesContainersThatAreNotShared() {
    HiveContainer notShared = mock(HiveContainer.class, Answers.RETURNS_DEEP_STUBS);
    ContainerSuite.closer.register(notShared);
    ContainerSuite.useSharedHiveContainers(hive, null);

    suite.closeContainers(true);

    verify(notShared).close();
    verify(hive, never()).close();
  }
}
