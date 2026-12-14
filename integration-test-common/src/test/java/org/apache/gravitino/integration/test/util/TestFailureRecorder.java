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

import com.google.common.annotations.VisibleForTesting;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.launcher.TestExecutionListener;
import org.junit.platform.launcher.TestIdentifier;
import org.junit.platform.launcher.TestPlan;

/**
 * Records whether any test or test class failed in this JVM, and closes the {@link ContainerSuite}
 * when the test plan finishes. A container shared with the next test task is only kept when nothing
 * failed, because a failure may have left it in a bad state. Closing here covers every class that
 * used the suite, also classes without {@link CloseContainerExtension}. Registered through {@code
 * META-INF/services/org.junit.platform.launcher.TestExecutionListener}.
 */
public class TestFailureRecorder implements TestExecutionListener {

  private static volatile boolean failed;

  /**
   * Returns whether a test or test class failed in this JVM.
   *
   * @return true after the first failure
   */
  public static boolean anyFailed() {
    return failed;
  }

  @Override
  public void executionFinished(TestIdentifier identifier, TestExecutionResult result) {
    if (result.getStatus() == TestExecutionResult.Status.FAILED) {
      failed = true;
    }
  }

  @Override
  public void testPlanExecutionFinished(TestPlan testPlan) {
    ContainerSuite.closeAtEndOfTestTaskIfCreated();
  }

  /**
   * Sets whether a failure was recorded, so tests can check both outcomes and restore the state.
   *
   * @param value whether a test or test class failed
   */
  @VisibleForTesting
  public static void setFailed(boolean value) {
    failed = value;
  }
}
