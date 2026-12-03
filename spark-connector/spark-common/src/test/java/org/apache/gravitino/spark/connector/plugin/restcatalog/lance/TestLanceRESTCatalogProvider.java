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

package org.apache.gravitino.spark.connector.plugin.restcatalog.lance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class TestLanceRESTCatalogProvider {

  private HttpServer server;
  private String serverUri;

  @BeforeEach
  void startServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    serverUri = "http://localhost:" + server.getAddress().getPort() + "/lance/";
  }

  @AfterEach
  void stopServer() {
    server.stop(0);
  }

  @Test
  void testListsAllCatalogPages() {
    AtomicInteger requests = new AtomicInteger();
    List<String> queries = new CopyOnWriteArrayList<>();
    server.createContext(
        "/lance/v1/namespace/$/list",
        exchange -> {
          int request = requests.getAndIncrement();
          queries.add(String.valueOf(exchange.getRequestURI().getQuery()));
          if (request == 0) {
            respond(exchange, 200, "{\"namespaces\":[\"catalog_b\"],\"page_token\":\"next\"}");
          } else {
            respond(exchange, 200, "{\"namespaces\":[\"catalog_a\"]}");
          }
        });
    server.start();

    List<String> catalogs =
        new LanceRESTCatalogProvider().listCatalogs(serverUri, Collections.emptyMap());

    assertEquals(2, requests.get());
    assertEquals(Arrays.asList("catalog_b", "catalog_a"), catalogs);
    assertEquals(2, queries.size());
    assertFalse(queries.get(0).contains("page_token"));
    assertTrue(queries.get(1).contains("page_token=next"));
  }

  @Test
  void testUsesConfiguredNamespaceDelimiter() {
    List<String> paths = new CopyOnWriteArrayList<>();
    List<String> rawQueries = new CopyOnWriteArrayList<>();
    server.createContext(
        "/lance/v1/namespace/",
        exchange -> {
          paths.add(exchange.getRequestURI().getPath());
          rawQueries.add(String.valueOf(exchange.getRequestURI().getRawQuery()));
          respond(exchange, 200, "{\"namespaces\":[\"catalog_a\"]}");
        });
    server.start();

    List<String> catalogs =
        new LanceRESTCatalogProvider()
            .listCatalogs(
                serverUri,
                Collections.singletonMap(
                    LanceRESTCatalogProvider.NAMESPACE_DELIMITER_PROPERTY, "#"));

    assertEquals(Collections.singletonList("catalog_a"), catalogs);
    assertEquals(Collections.singletonList("/lance/v1/namespace/#/list"), paths);
    assertEquals(1, rawQueries.size());
    assertTrue(rawQueries.get(0).contains("delimiter=%23"));
  }

  @Test
  void testNormalizesOnlyHeaderPropertiesCaseInsensitively() {
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put(null, "untouched");
    properties.put("headers", "ordinary property");
    properties.put("HEADERS.X-Test", "value");

    new LanceRESTCatalogProvider().normalizeCatalogProperties(properties);

    assertEquals("untouched", properties.get(null));
    assertEquals("ordinary property", properties.get("headers"));
    assertEquals("value", properties.get("headers.x-test"));
    assertFalse(properties.containsKey("HEADERS.X-Test"));
  }

  @Test
  void testDiscoverySendsOneAuthorizationValuePerPageForIdenticalHeaders() {
    List<String> authorizationHeaders = new CopyOnWriteArrayList<>();
    List<String> customHeaders = new CopyOnWriteArrayList<>();
    AtomicInteger requests = new AtomicInteger();
    server.createContext(
        "/lance/v1/namespace/$/list",
        exchange -> {
          authorizationHeaders.addAll(exchange.getRequestHeaders().get("Authorization"));
          customHeaders.add(exchange.getRequestHeaders().getFirst("X-Test-User"));
          if (requests.getAndIncrement() == 0) {
            respond(exchange, 200, "{\"namespaces\":[\"catalog_a\"],\"page_token\":\"next\"}");
          } else {
            respond(exchange, 200, "{\"namespaces\":[\"catalog_b\"]}");
          }
        });
    server.start();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("headers.authorization", "Basic ZXR1c2VyOnVudXNlZA==");
    properties.put("Headers.Authorization", "Basic ZXR1c2VyOnVudXNlZA==");
    properties.put("headers.X-Test-User", "etuser");

    List<String> catalogs = new LanceRESTCatalogProvider().listCatalogs(serverUri, properties);

    assertEquals(Arrays.asList("catalog_a", "catalog_b"), catalogs);
    assertEquals(
        Arrays.asList("Basic ZXR1c2VyOnVudXNlZA==", "Basic ZXR1c2VyOnVudXNlZA=="),
        authorizationHeaders);
    assertEquals(Arrays.asList("etuser", "etuser"), customHeaders);
  }

  @Test
  void testDiscoveryRejectsConflictingAuthorizationHeadersBeforeSendingRequest() {
    AtomicInteger requests = new AtomicInteger();
    server.createContext(
        "/lance/v1/namespace/$/list",
        exchange -> {
          requests.incrementAndGet();
          respond(exchange, 200, "{\"namespaces\":[\"catalog_a\"]}");
        });
    server.start();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("headers.Authorization", "Bearer first-test-token");
    properties.put("headers.authorization", "Bearer second-test-token");

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> new LanceRESTCatalogProvider().listCatalogs(serverUri, properties));

    assertEquals(
        "Conflicting Lance HTTP header values for headers.Authorization", exception.getMessage());
    assertEquals(0, requests.get());
  }

  @Test
  void testErrorResponseReportsStatusAndBody() {
    server.createContext(
        "/lance/v1/namespace/$/list",
        exchange -> respond(exchange, 404, "{\"error\":\"namespace not found\"}"));
    server.start();

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () -> new LanceRESTCatalogProvider().listCatalogs(serverUri, Collections.emptyMap()));

    assertTrue(exception.getMessage().contains("HTTP 404"));
    assertTrue(exception.getMessage().contains("namespace not found"));
  }

  @Test
  void testEmptyErrorResponseStillReportsStatus() {
    server.createContext("/lance/v1/namespace/$/list", exchange -> respond(exchange, 401, ""));
    server.start();

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () -> new LanceRESTCatalogProvider().listCatalogs(serverUri, Collections.emptyMap()));

    assertTrue(exception.getMessage().contains("HTTP 401"));
    assertTrue(exception.getMessage().contains(serverUri));
  }

  @Test
  void testRejectsBlankNamespaceDelimiter() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new LanceRESTCatalogProvider()
                    .listCatalogs(
                        serverUri,
                        Collections.singletonMap(
                            LanceRESTCatalogProvider.NAMESPACE_DELIMITER_PROPERTY, " ")));

    assertTrue(exception.getMessage().contains("delimiter must not be blank"));
  }

  @Test
  void testRejectsRepeatedPageToken() {
    server.createContext(
        "/lance/v1/namespace/$/list",
        exchange ->
            respond(exchange, 200, "{\"namespaces\":[\"catalog_a\"],\"page_token\":\"repeat\"}"));
    server.start();

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () -> new LanceRESTCatalogProvider().listCatalogs(serverUri, Collections.emptyMap()));

    assertTrue(exception.getMessage().contains("repeated page token"));
  }

  @Test
  void testGeneratedCatalogConfiguration() {
    LanceRESTCatalogProvider provider = new LanceRESTCatalogProvider();

    Map<String, String> properties =
        provider.generatedCatalogProperties("http://localhost:9101/lance", "catalog_a");

    assertEquals("lance", provider.format());
    assertEquals("org.lance.spark.LanceNamespaceSparkCatalog", provider.catalogClassName());
    assertEquals("rest", properties.get("impl"));
    assertEquals("http://localhost:9101/lance", properties.get("uri"));
    assertEquals("catalog_a", properties.get("parent"));
    assertEquals(3, properties.size());
    assertEquals(
        "org.lance.spark.extensions.LanceSparkSessionExtensions", provider.sparkExtensions()[0]);
  }

  private static void respond(HttpExchange exchange, int statusCode, String body)
      throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().set("Content-Type", "application/json");
    exchange.sendResponseHeaders(statusCode, bytes.length);
    try (OutputStream output = exchange.getResponseBody()) {
      output.write(bytes);
    }
  }
}
