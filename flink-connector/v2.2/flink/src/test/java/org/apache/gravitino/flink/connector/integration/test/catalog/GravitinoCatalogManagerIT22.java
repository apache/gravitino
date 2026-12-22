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

package org.apache.gravitino.flink.connector.integration.test.catalog;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Map;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.table.catalog.listener.CatalogModificationListenerFactory;
import org.apache.flink.table.gateway.api.session.SessionHandle;
import org.apache.flink.util.ExceptionUtils;
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.junit.jupiter.api.Test;

/** Integration tests for the Gravitino catalog manager on Flink 2.2 SQL Gateway. */
public class GravitinoCatalogManagerIT22 extends GravitinoCatalogManagerIT {

  @Test
  void testRetryAfterListenerDiscoveryFails() throws Exception {
    String missingListener = "missing-gravitino-test-listener";
    String newMetalake = "flink_new_session";
    client.createMetalake(newMetalake, "", Map.of());
    SessionHandle working = openSession();
    GravitinoCatalogManager original = GravitinoCatalogManager.get();
    try {
      ValidationException failure =
          assertThrows(
              ValidationException.class,
              () ->
                  openSession(
                      Map.of(
                          TableConfigOptions.TABLE_CATALOG_MODIFICATION_LISTENERS.key(),
                          missingListener)));
      assertTrue(
          failure.getMessage().contains(CatalogModificationListenerFactory.class.getName()),
          failure::getMessage);
      assertSame(original, GravitinoCatalogManager.get());
    } finally {
      closeSession(working);
    }
    // The failed session took no hold, so closing the working session unregistered the manager.
    IllegalStateException unregistered =
        assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    assertEquals("GravitinoCatalogManager has not created yet", unregistered.getMessage());

    SessionHandle reconfigured =
        openSession(Map.of("table.catalog-store.gravitino.gravitino.metalake", newMetalake));
    try {
      assertNotSame(original, GravitinoCatalogManager.get());
    } finally {
      closeSession(reconfigured);
    }
  }

  @Test
  void testRetryOnAnotherMetalakeAfterDefaultCatalogSetupFails() throws Exception {
    assertRetryOnAnotherMetalakeAfterFailedSetup(
        "flink_after_failed_default_catalog",
        Map.of(TableConfigOptions.TABLE_DATABASE_NAME.key(), ""),
        "defaultDatabase cannot be null");
  }

  @Test
  void testRetryOnAnotherMetalakeAfterListenerCreationFails() throws Exception {
    assertRetryOnAnotherMetalakeAfterFailedSetup(
        "flink_after_failed_listener",
        Map.of(
            TableConfigOptions.TABLE_CATALOG_MODIFICATION_LISTENERS.key(),
            FailingCatalogModificationListenerFactory.IDENTIFIER),
        FailingCatalogModificationListenerFactory.MESSAGE);
  }

  private void assertRetryOnAnotherMetalakeAfterFailedSetup(
      String newMetalake, Map<String, String> failingConfig, String expectedMessage)
      throws Exception {
    client.createMetalake(newMetalake, "", Map.of());
    SessionHandle working = openSession();
    GravitinoCatalogManager original = GravitinoCatalogManager.get();
    try {
      // Flink fails the session after it opened the store factory, and abandons the store
      // without closing it.
      Exception failure = assertThrows(Exception.class, () -> openSession(failingConfig));
      assertTrue(
          ExceptionUtils.findThrowableWithMessage(failure, expectedMessage).isPresent(),
          () -> ExceptionUtils.stringifyException(failure));
    } finally {
      closeSession(working);
    }

    // The abandoned store may still hold the original manager. A session on another metalake
    // opens immediately anyway and registers its own manager.
    SessionHandle retry =
        openSession(Map.of("table.catalog-store.gravitino.gravitino.metalake", newMetalake));
    try {
      try {
        assertNotSame(original, GravitinoCatalogManager.get());
      } catch (IllegalStateException ambiguous) {
        assertTrue(
            ambiguous.getMessage().contains("Multiple GravitinoCatalogManagers are registered"),
            ambiguous::getMessage);
      }
    } finally {
      closeSession(retry);
    }

    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(
            () -> {
              System.gc();
              IllegalStateException unregistered =
                  assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
              assertEquals(
                  "GravitinoCatalogManager has not created yet", unregistered.getMessage());
            });
  }
}
