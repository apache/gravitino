/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.flink.connector.iceberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

/**
 * Verifies that {@link GravitinoIcebergCatalogFlink119} passes the data access mode of a catalog to
 * the Iceberg REST service: the REST catalog that the inner Flink catalog uses sends the access
 * delegation header with its requests.
 */
class TestGravitinoIcebergCatalogFlink119 {

  private HttpServer restService;

  @AfterEach
  void stopRestService() {
    if (restService != null) {
      restService.stop(0);
    }
  }

  @Test
  void testTheRestServiceGetsTheDataAccessModeOfCreateCatalog() throws Exception {
    List<String> accessDelegationHeaders = Collections.synchronizedList(new ArrayList<>());
    restService = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    // The Iceberg REST catalog asks the service for its configuration when the catalog is opened.
    restService.createContext(
        "/",
        exchange -> {
          accessDelegationHeaders.add(
              exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
          byte[] config = "{\"overrides\":{},\"defaults\":{}}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, config.length);
          try (OutputStream body = exchange.getResponseBody()) {
            body.write(config);
          }
        });
    restService.start();
    String uri = "http://127.0.0.1:" + restService.getAddress().getPort();

    // The Gravitino client of the manager is a mock. During CREATE CATALOG the catalog is not
    // stored in Gravitino yet.
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> {
              GravitinoMetalake metalake = mock(GravitinoMetalake.class);
              when(client.loadMetalake(anyString())).thenReturn(metalake);
              when(metalake.loadCatalog(anyString()))
                  .thenThrow(new NoSuchCatalogException("The catalog is not stored in Gravitino"));
            })) {
      GravitinoCatalogManager manager =
          GravitinoCatalogManager.create("http://127.0.0.1:1", "metalake", ImmutableMap.of());
      try {
        Map<String, String> options =
            ImmutableMap.of(
                IcebergPropertiesConstants.GRAVITINO_ICEBERG_CATALOG_BACKEND,
                IcebergPropertiesConstants.ICEBERG_CATALOG_BACKEND_REST,
                IcebergPropertiesConstants.GRAVITINO_ICEBERG_CATALOG_URI,
                uri,
                IcebergPropertiesConstants.GRAVITINO_ICEBERG_CATALOG_WAREHOUSE,
                "s3://bucket/warehouse",
                IcebergPropertiesConstants.GRAVITINO_ICEBERG_DATA_ACCESS,
                IcebergPropertiesConstants.ICEBERG_DATA_ACCESS_VENDED_CREDENTIALS);
        GravitinoIcebergCatalogFactoryFlink119 factory =
            new GravitinoIcebergCatalogFactoryFlink119();
        GravitinoIcebergCatalog catalog =
            (GravitinoIcebergCatalog)
                factory.newCatalog(
                    "c",
                    "default",
                    factory.schemaAndTablePropertiesConverter(),
                    factory.partitionConverter(),
                    options,
                    factory.toIcebergCatalogOptions(options));

        catalog.open();
        try {
          // Every request to the REST service carried the data access mode.
          assertEquals(
              Collections.singleton(
                  IcebergPropertiesConstants.ICEBERG_DATA_ACCESS_VENDED_CREDENTIALS),
              new HashSet<>(accessDelegationHeaders));
        } finally {
          catalog.close();
        }
      } finally {
        manager.close();
      }
    }
  }
}
