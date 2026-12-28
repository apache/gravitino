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
package org.apache.gravitino.maintenance.scheduler.policy.expand;

import java.time.Instant;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link PolicyExpandClient#nextExecution(String)} frequency checks. */
class TestPolicyExpandClientNextExecution {

  @Test
  void testOnceAMinuteAndSlowerCronsAreAccepted() {
    Assertions.assertDoesNotThrow(() -> PolicyExpandClient.nextExecution("0 * * * * ?"));
    Assertions.assertDoesNotThrow(() -> PolicyExpandClient.nextExecution("0 */5 * * * ?"));
    Assertions.assertDoesNotThrow(() -> PolicyExpandClient.nextExecution("15 0 2 * * ?"));
    Assertions.assertDoesNotThrow(() -> PolicyExpandClient.nextExecution("0-0 * * * * ?"));
    Instant next = PolicyExpandClient.nextExecution("0 0 2 * * ?");
    Assertions.assertTrue(next.isAfter(Instant.now()));
  }

  @Test
  void testCronsFasterThanOnceAMinuteAreRejected() {
    assertRejected("* * * * * ?");
    assertRejected("0/10 * * * * ?");
    assertRejected("*/15 * * * * ?");
    assertRejected("0,30 * * * * ?");
    assertRejected("0-1 0 0 1 1 ?");
    assertRejected("5/15 * * * * ?");
  }

  @Test
  void testInvalidCronIsRejected() {
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> PolicyExpandClient.nextExecution("not a cron"));
  }

  private static void assertRejected(String cron) {
    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> PolicyExpandClient.nextExecution(cron));
    Assertions.assertTrue(
        error.getMessage().contains("once a minute"),
        () -> "unexpected message for " + cron + ": " + error.getMessage());
  }
}
