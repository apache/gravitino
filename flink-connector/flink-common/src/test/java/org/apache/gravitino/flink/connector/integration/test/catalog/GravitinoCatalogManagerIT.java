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

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.table.catalog.CatalogManager;
import org.apache.flink.table.gateway.SqlGateway;
import org.apache.flink.table.gateway.api.session.SessionEnvironment;
import org.apache.flink.table.gateway.api.session.SessionHandle;
import org.apache.flink.table.gateway.rest.util.SqlGatewayRestAPIVersion;
import org.apache.flink.table.gateway.service.context.DefaultContext;
import org.apache.flink.table.gateway.service.session.SessionManager;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions;
import org.apache.gravitino.integration.test.util.BaseIT;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.rest.RESTUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class GravitinoCatalogManagerIT extends BaseIT {

  private static final Logger LOG = LoggerFactory.getLogger(GravitinoCatalogManagerIT.class);

  protected static final String GRAVITINO_METALAKE = "flink";

  protected static GravitinoMetalake metalake;

  protected static SqlGateway sqlGateway;

  private static SessionManager sessionManager;

  private static String gravitinoUri = "http://127.0.0.1:8090";

  private static String sqlGatewayHost = "localhost";

  private static int sqlGatewayPort;

  private static String sqlGatewayRestUri;

  @BeforeAll
  void startUp() throws Exception {
    // JUnit starts the server through BaseIT before this method.
    initGravitinoEnv();
    initMetalake();
    initFlinkEnv();
    LOG.info("Startup Flink env successfully, Gravitino uri: {}.", gravitinoUri);
  }

  @AfterAll
  void stop() throws Exception {
    if (sqlGateway != null) {
      sqlGateway.stop();
    }
    IllegalStateException unregistered =
        Assertions.assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    Assertions.assertEquals(
        "GravitinoCatalogManager has not created yet", unregistered.getMessage());
    // JUnit stops the server through BaseIT after this method.
    LOG.info("Stop Flink env successfully.");
  }

  private void initGravitinoEnv() {
    // Gravitino server is already started by AbstractIT, just construct gravitinoUri
    int gravitinoPort = getGravitinoServerPort();
    gravitinoUri = String.format("http://127.0.0.1:%d", gravitinoPort);
  }

  private void initMetalake() {
    metalake = client.createMetalake(GRAVITINO_METALAKE, "", Collections.emptyMap());
  }

  @SuppressWarnings("deprecation")
  private static void initFlinkEnv() throws Exception {
    sqlGatewayPort = RESTUtils.findAvailablePort(3000, 4000);
    sqlGatewayRestUri = String.format("http://%s:%d", sqlGatewayHost, sqlGatewayPort);

    final Configuration configuration = new Configuration();
    configuration.setString(
        "table.catalog-store.kind", GravitinoCatalogStoreFactoryOptions.GRAVITINO);
    configuration.setString("table.catalog-store.gravitino.gravitino.metalake", GRAVITINO_METALAKE);
    configuration.setString("table.catalog-store.gravitino.gravitino.uri", gravitinoUri);
    configuration.setString("sql-gateway.endpoint.rest.address", sqlGatewayHost);
    configuration.setString("sql-gateway.endpoint.rest.port", String.valueOf(sqlGatewayPort));
    DefaultContext defaultContext = new DefaultContext(configuration, Collections.emptyList());
    sessionManager = SessionManager.create(defaultContext);
    sqlGateway = new SqlGateway(defaultContext.getFlinkConfig(), sessionManager);
    sqlGateway.start();
  }

  SessionHandle openSession(Map<String, String> configuration) {
    return sessionManager
        .openSession(
            SessionEnvironment.newBuilder()
                .setSessionEndpointVersion(SqlGatewayRestAPIVersion.V1)
                .addSessionConfig(configuration)
                .build())
        .getSessionHandle();
  }

  SessionHandle openSession() throws IOException, InterruptedException {
    String urlString = String.format("%s/v1/sessions", sqlGatewayRestUri);
    HttpClient client = HttpClient.newHttpClient();
    HttpRequest request =
        HttpRequest.newBuilder()
            .uri(URI.create(urlString))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build();
    HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
    Assertions.assertEquals(200, response.statusCode());
    String handle =
        JsonUtils.objectMapper().readTree(response.body()).get("sessionHandle").asText();
    return new SessionHandle(UUID.fromString(handle));
  }

  void closeSession(SessionHandle handle) throws Exception {
    // Flink 1.x closes each catalog but leaves the catalog store open (FLINK-35735).
    CatalogManager legacyCatalogManager =
        EnvironmentInformation.getVersion().startsWith("1.")
            ? sessionManager
                .getSession(handle)
                .createExecutor()
                .getTableEnvironment()
                .getCatalogManager()
            : null;
    try {
      sessionManager.closeSession(handle);
    } finally {
      if (legacyCatalogManager != null) {
        legacyCatalogManager.close();
      }
    }
  }

  @Test
  public void testCreateGravitinoCatalogManager() throws Exception {
    SessionHandle first = openSession();
    try {
      GravitinoCatalogManager manager = GravitinoCatalogManager.get();
      closeSession(openSession());
      Assertions.assertSame(manager, GravitinoCatalogManager.get());
    } finally {
      closeSession(first);
    }
  }

  @Test
  public void testSessionsOnDifferentMetalakesOpenConcurrently() throws Exception {
    String otherMetalake = "flink_concurrent";
    client.createMetalake(otherMetalake, "", Collections.emptyMap());
    SessionHandle first = openSession();
    try {
      GravitinoCatalogManager manager = GravitinoCatalogManager.get();
      SessionHandle second =
          openSession(
              Collections.singletonMap(
                  "table.catalog-store.gravitino.gravitino.metalake", otherMetalake));
      try {
        IllegalStateException ambiguous =
            Assertions.assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
        Assertions.assertTrue(
            ambiguous.getMessage().contains("Multiple GravitinoCatalogManagers are registered"),
            ambiguous::getMessage);
      } finally {
        closeSession(second);
      }
      Assertions.assertSame(manager, GravitinoCatalogManager.get());
    } finally {
      closeSession(first);
    }
  }
}
