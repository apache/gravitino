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

import org.apache.gravitino.client.GravitinoAdminClient;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class TestBaseITTeardown {

  @Test
  void testCleansUpWhenServerDoesNotStop() {
    GravitinoAdminClient client = Mockito.mock(GravitinoAdminClient.class);
    BaseIT test = newTestWithFailingStop(client);

    IllegalStateException failure =
        Assertions.assertThrows(IllegalStateException.class, test::stopIntegrationTest);

    Assertions.assertEquals("server did not stop", failure.getMessage());
    Mockito.verify(client).close();
    Assertions.assertTrue(test.customConfigs.isEmpty());
  }

  @Test
  void testKeepsStopFailureWhenCleanupAlsoFails() {
    GravitinoAdminClient client = Mockito.mock(GravitinoAdminClient.class);
    RuntimeException closeFailure = new RuntimeException("close failed");
    Mockito.doThrow(closeFailure).when(client).close();
    BaseIT test = newTestWithFailingStop(client);

    IllegalStateException failure =
        Assertions.assertThrows(IllegalStateException.class, test::stopIntegrationTest);

    Assertions.assertEquals("server did not stop", failure.getMessage());
    Assertions.assertArrayEquals(new Throwable[] {closeFailure}, failure.getSuppressed());
    Assertions.assertTrue(test.customConfigs.isEmpty());
  }

  private static BaseIT newTestWithFailingStop(GravitinoAdminClient client) {
    BaseIT test =
        new BaseIT() {
          @Override
          protected void stopDeployedServer() {
            throw new IllegalStateException("server did not stop");
          }
        };
    test.testMode = ITUtils.DEPLOY_TEST_MODE;
    test.client = client;
    test.customConfigs.put("gravitino.test.key", "value");
    return test;
  }
}
