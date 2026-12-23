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
package org.apache.gravitino.integration.test.util;

import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;

/**
 * Runs small test classes through a JUnit launcher, which loads {@link TestFailureRecorder} the
 * same way a Gradle test task does, and checks what it has recorded when the root extension store
 * is closed: {@link CloseContainerExtension} keeps or removes the shared containers at that moment.
 */
class TestTestFailureRecorder {

  private static final String RUN_FIXTURES = "gravitino.test.failureRecorderFixtures";

  // What TestFailureRecorder reported when the fixture run closed its root extension store.
  private static volatile Boolean failedWhenRootStoreClosed;

  private boolean failedBefore;

  @BeforeEach
  void saveState() {
    failedBefore = TestFailureRecorder.anyFailed();
    failedWhenRootStoreClosed = null;
  }

  @AfterEach
  void restoreState() {
    TestFailureRecorder.setFailed(failedBefore);
  }

  @Test
  void testPassingClassIsNotRecorded() {
    run(PassingFixture.class);
    Assertions.assertEquals(Boolean.FALSE, failedWhenRootStoreClosed);
  }

  @Test
  void testFailedTestIsRecordedBeforeRootStoreCloses() {
    run(FailingTestFixture.class);
    Assertions.assertEquals(Boolean.TRUE, failedWhenRootStoreClosed);
  }

  @Test
  void testFailedBeforeAllIsRecordedBeforeRootStoreCloses() {
    run(FailingBeforeAllFixture.class);
    Assertions.assertEquals(Boolean.TRUE, failedWhenRootStoreClosed);
  }

  @Test
  void testFailedAfterAllIsRecordedBeforeRootStoreCloses() {
    run(FailingAfterAllFixture.class);
    Assertions.assertEquals(Boolean.TRUE, failedWhenRootStoreClosed);
  }

  private static void run(Class<?> fixture) {
    TestFailureRecorder.setFailed(false);
    System.setProperty(RUN_FIXTURES, "true");
    try {
      LauncherFactory.create()
          .execute(
              LauncherDiscoveryRequestBuilder.request().selectors(selectClass(fixture)).build());
    } finally {
      System.clearProperty(RUN_FIXTURES);
    }
  }

  /** Records the failure state when the root store closes, like CloseContainerExtension. */
  static class RootStoreProbe implements BeforeAllCallback {
    @Override
    public void beforeAll(ExtensionContext context) {
      context
          .getRoot()
          .getStore(ExtensionContext.Namespace.create(RootStoreProbe.class))
          .getOrComputeIfAbsent(
              Probe.class,
              key -> (ExtensionContext.Store.CloseableResource) Probe::close,
              ExtensionContext.Store.CloseableResource.class);
    }
  }

  private static final class Probe {
    static void close() {
      failedWhenRootStoreClosed = TestFailureRecorder.anyFailed();
    }
  }

  // The fixtures only run when a test in this class runs them.

  @EnabledIfSystemProperty(named = RUN_FIXTURES, matches = "true")
  @ExtendWith(RootStoreProbe.class)
  static class PassingFixture {
    @Test
    void passes() {}
  }

  @EnabledIfSystemProperty(named = RUN_FIXTURES, matches = "true")
  @ExtendWith(RootStoreProbe.class)
  static class FailingTestFixture {
    @Test
    void fails() {
      Assertions.fail("expected");
    }
  }

  @EnabledIfSystemProperty(named = RUN_FIXTURES, matches = "true")
  @ExtendWith(RootStoreProbe.class)
  static class FailingBeforeAllFixture {
    @BeforeAll
    static void failsBeforeAll() {
      throw new IllegalStateException("expected");
    }

    @Test
    void passes() {}
  }

  @EnabledIfSystemProperty(named = RUN_FIXTURES, matches = "true")
  @ExtendWith(RootStoreProbe.class)
  static class FailingAfterAllFixture {
    @AfterAll
    static void failsAfterAll() {
      throw new IllegalStateException("expected");
    }

    @Test
    void passes() {}
  }
}
