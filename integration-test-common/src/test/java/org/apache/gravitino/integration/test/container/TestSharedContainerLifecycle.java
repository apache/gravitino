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

import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import org.apache.gravitino.integration.test.util.TestFailureRecorder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.mockito.Answers;

/** Checks, without Docker, which containers {@link ContainerSuite} keeps for the next test task. */
class TestSharedContainerLifecycle {

  private static final String RUN_FIXTURES = "gravitino.test.sharedContainerFixtures";

  private final ContainerSuite suite = ContainerSuite.getInstance();
  private final HiveContainer hive = mock(HiveContainer.class, Answers.RETURNS_DEEP_STUBS);
  private final HiveContainer kerberosHive = mock(HiveContainer.class, Answers.RETURNS_DEEP_STUBS);

  private boolean failedBefore;

  @BeforeEach
  void saveFailureState() {
    failedBefore = TestFailureRecorder.anyFailed();
  }

  @AfterEach
  void restoreState() {
    ContainerSuite.useSharedHiveContainers(null, null);
    TestFailureRecorder.setFailed(failedBefore);
  }

  @Test
  void testKeepsSharedContainersAtEndOfPassingTask() {
    ContainerSuite.useSharedHiveContainers(hive, kerberosHive);
    TestFailureRecorder.setFailed(false);

    suite.closeAtEndOfTestTask();

    verifyKept();
  }

  @Test
  void testRemovesSharedContainersAtEndOfFailedTask() {
    ContainerSuite.useSharedHiveContainers(hive, kerberosHive);
    TestFailureRecorder.setFailed(true);

    suite.closeAtEndOfTestTask();

    verifyRemoved();
  }

  @Test
  void testPassingClassWithoutExtensionKeepsSharedContainers() {
    ContainerSuite.useSharedHiveContainers(hive, kerberosHive);

    Assertions.assertFalse(runAsTestTask(PassingStandaloneFixture.class));

    verifyKept();
  }

  @Test
  void testFailingClassWithoutExtensionRemovesSharedContainers() {
    // The class registers no CloseContainerExtension; the platform listener closes the suite when
    // the test plan finishes.
    ContainerSuite.useSharedHiveContainers(hive, kerberosHive);

    Assertions.assertTrue(runAsTestTask(FailingStandaloneFixture.class));

    verifyRemoved();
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

  @Test
  void testFailureWithOneSharedContainerDoesNotStopTheOthers() {
    HiveContainer notShared = mock(HiveContainer.class, Answers.RETURNS_DEEP_STUBS);
    ContainerSuite.closer.register(notShared);
    ContainerSuite.useSharedHiveContainers(hive, kerberosHive);
    doThrow(new IllegalStateException("expected")).when(hive).close();

    suite.closeContainers(false);

    verify(kerberosHive).close();
    verify(notShared).close();
    Assertions.assertNull(suite.getHiveContainer());
    Assertions.assertNull(suite.getKerberosHiveContainer());

    // The fields are cleared, so a second close does not touch the containers again.
    suite.closeContainers(false);
    verify(hive).close();
  }

  @Test
  void testStartupFailureIsKeptWhenRemovingTheContainerFails() {
    HiveContainer failing = mock(HiveContainer.class, Answers.RETURNS_DEEP_STUBS);
    IllegalStateException startupFailure = new IllegalStateException("startup");
    IllegalStateException closeFailure = new IllegalStateException("close");
    doThrow(startupFailure).when(failing).start();
    doThrow(closeFailure).when(failing).close();

    IllegalStateException thrown =
        Assertions.assertThrows(
            IllegalStateException.class,
            () -> ContainerSuite.startMaybeShared(failing, true, SharedContainers.HIVE_SLOT));

    Assertions.assertSame(startupFailure, thrown);
    Assertions.assertArrayEquals(new Throwable[] {closeFailure}, thrown.getSuppressed());
  }

  // Runs the class through a launcher, which loads TestFailureRecorder like a Gradle test task, and
  // returns whether a failure was recorded.
  private static boolean runAsTestTask(Class<?> fixture) {
    TestFailureRecorder.setFailed(false);
    System.setProperty(RUN_FIXTURES, "true");
    try {
      LauncherFactory.create()
          .execute(
              LauncherDiscoveryRequestBuilder.request().selectors(selectClass(fixture)).build());
    } finally {
      System.clearProperty(RUN_FIXTURES);
    }
    return TestFailureRecorder.anyFailed();
  }

  private void verifyKept() {
    for (HiveContainer container : new HiveContainer[] {hive, kerberosHive}) {
      verify(container).copyHiveLog();
      verify(container, never()).close();
    }
  }

  private void verifyRemoved() {
    verify(hive).close();
    verify(kerberosHive).close();
  }

  // The fixtures only run when a test in this class runs them.

  @EnabledIfSystemProperty(named = RUN_FIXTURES, matches = "true")
  static class PassingStandaloneFixture {
    @Test
    void passes() {}
  }

  @EnabledIfSystemProperty(named = RUN_FIXTURES, matches = "true")
  static class FailingStandaloneFixture {
    @Test
    void fails() {
      Assertions.fail("expected");
    }
  }
}
