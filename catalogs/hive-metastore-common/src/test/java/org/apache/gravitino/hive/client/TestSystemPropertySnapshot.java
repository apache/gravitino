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
package org.apache.gravitino.hive.client;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestSystemPropertySnapshot {

  private static final String SET_KEY = "gravitino.test.snapshot.set";
  private static final String UNSET_KEY = "gravitino.test.snapshot.unset";

  @AfterEach
  void clearProperties() {
    System.clearProperty(SET_KEY);
    System.clearProperty(UNSET_KEY);
  }

  @Test
  void testRestoresPreviousValuesAndClearsUnsetOnes() {
    System.setProperty(SET_KEY, "previous.conf");
    SystemPropertySnapshot snapshot = SystemPropertySnapshot.capture(SET_KEY, UNSET_KEY);

    System.setProperty(SET_KEY, "kerberos.conf");
    System.setProperty(UNSET_KEY, "kerberos");
    snapshot.restore();

    Assertions.assertEquals("previous.conf", System.getProperty(SET_KEY));
    Assertions.assertNull(System.getProperty(UNSET_KEY));
  }

  @Test
  void testRestoreWithoutChangesKeepsValues() {
    System.setProperty(SET_KEY, "previous.conf");
    SystemPropertySnapshot.capture(SET_KEY, UNSET_KEY).restore();

    Assertions.assertEquals("previous.conf", System.getProperty(SET_KEY));
    Assertions.assertNull(System.getProperty(UNSET_KEY));
  }
}
