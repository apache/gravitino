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
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.junit.jupiter.api.Test;

/** Integration tests for the Gravitino catalog manager on Flink 2.2 SQL Gateway. */
public class GravitinoCatalogManagerIT22 extends GravitinoCatalogManagerIT {

  @Test
  void testFailedGatewaySessionReleasesCatalogManager() throws Exception {
    String missingListener = "missing-gravitino-test-listener";
    SessionHandle working = openSession();
    GravitinoCatalogManager original = GravitinoCatalogManager.get();
    try {
      // Flink discovers the listener after opening the catalog store factory.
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

    String newMetalake = "flink_new_session";
    client.createMetalake(newMetalake, "", Map.of());
    await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(
            () -> {
              System.gc();
              assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
            });

    SessionHandle reconfigured =
        openSession(Map.of("table.catalog-store.gravitino.gravitino.metalake", newMetalake));
    try {
      assertNotSame(original, GravitinoCatalogManager.get());
    } finally {
      closeSession(reconfigured);
    }
  }
}
