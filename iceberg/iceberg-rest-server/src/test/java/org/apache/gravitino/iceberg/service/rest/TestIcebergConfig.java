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
package org.apache.gravitino.iceberg.service.rest;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import java.util.Optional;
import javax.ws.rs.core.Application;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.iceberg.service.IcebergObjectMapperProvider;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestIcebergConfig extends IcebergTestBase {

  @Override
  protected Application configure() {
    return IcebergRestTestUtil.getIcebergResourceConfig(IcebergConfigOperations.class);
  }

  @Test
  public void testConfig() {
    Response resp = getConfigClientBuilder().get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    Assertions.assertEquals(MediaType.APPLICATION_JSON_TYPE, resp.getMediaType());

    ConfigResponse response = resp.readEntity(ConfigResponse.class);
    Assertions.assertEquals(0, response.defaults().size());
    Assertions.assertEquals(0, response.overrides().size());
  }

  @Test
  public void testConfigOmitsIdempotencyKeyLifetimeWhenDisabled() {
    // Idempotency is disabled by default, and per the Iceberg REST spec the absence of
    // `idempotency-key-lifetime` tells clients the server does not support Idempotency-Key.
    Response resp = getConfigClientBuilder().get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    Assertions.assertNull(resp.readEntity(ConfigResponse.class).idempotencyKeyLifetime());
  }

  @Test
  public void testConfigWithEmptyWarehouse() {
    Map<String, String> queryParams = ImmutableMap.of("warehouse", "");
    Response resp =
        getIcebergClientBuilder(IcebergRestTestUtil.CONFIG_PATH, Optional.of(queryParams)).get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    Assertions.assertEquals(MediaType.APPLICATION_JSON_TYPE, resp.getMediaType());

    ConfigResponse response = resp.readEntity(ConfigResponse.class);
    Assertions.assertEquals(0, response.defaults().size());
    Assertions.assertEquals(0, response.overrides().size());
  }

  @Test
  public void testConfigWithValidWarehouse() {
    String warehouseName = IcebergRestTestUtil.PREFIX;
    Map<String, String> queryParams = ImmutableMap.of("warehouse", warehouseName);
    Response resp =
        getIcebergClientBuilder(IcebergRestTestUtil.CONFIG_PATH, Optional.of(queryParams)).get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    Assertions.assertEquals(MediaType.APPLICATION_JSON_TYPE, resp.getMediaType());
    ConfigResponse response = resp.readEntity(ConfigResponse.class);
    Map<String, String> expectedConfig =
        ImmutableMap.of(
            "prefix",
            warehouseName,
            IcebergConstants.IO_IMPL,
            "org.apache.iceberg.aws.s3.S3FileIO",
            IcebergConstants.ICEBERG_S3_ENDPOINT,
            "https://s3-endpoint.example.com",
            IcebergConstants.AWS_S3_REGION,
            "us-west-2",
            IcebergConstants.ICEBERG_OSS_ENDPOINT,
            "https://oss-endpoint.example.com",
            IcebergConstants.ICEBERG_S3_PATH_STYLE_ACCESS,
            "true");
    Assertions.assertEquals(expectedConfig, response.defaults());
    Assertions.assertEquals(0, response.overrides().size());
  }

  @ParameterizedTest
  @ValueSource(strings = {"invalid-catalog", "warehouse_123"})
  public void testConfigWithNonExistentWarehouses(String warehouse) {
    Map<String, String> queryParams = ImmutableMap.of("warehouse", warehouse);
    Response resp =
        getIcebergClientBuilder(IcebergRestTestUtil.CONFIG_PATH, Optional.of(queryParams)).get();
    Assertions.assertEquals(404, resp.getStatus());
  }

  @Test
  public void testConfigRejectsPrefixInUrl() {
    // Per the Iceberg REST spec, the config endpoint does not accept a prefix.
    String path = injectPrefixToPath(IcebergRestTestUtil.CONFIG_PATH, IcebergRestTestUtil.PREFIX);
    Response response = getIcebergClientBuilder(path, Optional.empty()).get();
    Assertions.assertEquals(404, response.getStatus());
  }

  @Test
  public void testConfigUnacceptableAcceptReturns406() {
    // Gravitino media types are for /api/*, not Iceberg REST. Content negotiation must return
    // 406 (and the Iceberg error body code must match), not a misleading 500.
    try (Response resp =
        target(IcebergRestTestUtil.CONFIG_PATH)
            .register(IcebergObjectMapperProvider.class)
            .request()
            .accept("application/vnd.gravitino.v1+json")
            .get()) {
      Assertions.assertEquals(Response.Status.NOT_ACCEPTABLE.getStatusCode(), resp.getStatus());
      ErrorResponse error = resp.readEntity(ErrorResponse.class);
      Assertions.assertEquals(406, error.code());
      Assertions.assertEquals("NotAcceptableException", error.type());
    }
  }

  @Test
  public void testConfigEndpointsContainViewOperations() {
    String warehouseName = IcebergRestTestUtil.PREFIX;
    Map<String, String> queryParams = ImmutableMap.of("warehouse", warehouseName);
    Response resp =
        getIcebergClientBuilder(IcebergRestTestUtil.CONFIG_PATH, Optional.of(queryParams)).get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());

    ConfigResponse response = resp.readEntity(ConfigResponse.class);

    // Verify that view endpoints are present
    boolean hasViewListEndpoint =
        response.endpoints().stream()
            .anyMatch(endpoint -> endpoint.path().contains("namespaces/{namespace}/views"));

    Assertions.assertTrue(
        hasViewListEndpoint,
        "Config response should contain view list endpoint for catalog that supports views");
  }

  @Test
  public void testConfigEndpointsContainScanPlanForNonRESTBackend() {
    // Gravitino plans scans locally for non-REST backends (memory, hive, jdbc), so the scan plan
    // endpoint must be advertised.
    String warehouseName = IcebergRestTestUtil.PREFIX;
    Map<String, String> queryParams = ImmutableMap.of("warehouse", warehouseName);
    Response resp =
        getIcebergClientBuilder(IcebergRestTestUtil.CONFIG_PATH, Optional.of(queryParams)).get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());

    ConfigResponse response = resp.readEntity(ConfigResponse.class);

    boolean hasScanPlanEndpoint =
        response.endpoints().stream()
            .anyMatch(
                endpoint ->
                    "POST".equals(endpoint.httpMethod())
                        && endpoint.path().contains("namespaces/{namespace}/tables/{table}/plan"));
    Assertions.assertTrue(
        hasScanPlanEndpoint,
        "Config response must advertise scan plan endpoint for non-REST backend catalogs");
  }

  @Test
  public void testConfigScanPlanEndpointPathIsNamespaceScoped() {
    // Iceberg 1.11+ advertises the namespace-scoped scan plan path via
    // Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN. This test guards against regressing to the broken
    // path that existed in Iceberg 1.10.1 (apache/iceberg#14120).
    Response resp = getConfigClientBuilder().get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());

    ConfigResponse response = resp.readEntity(ConfigResponse.class);

    boolean hasScanPlanEndpoint =
        response.endpoints().stream()
            .anyMatch(
                endpoint ->
                    "POST".equals(endpoint.httpMethod())
                        && endpoint.path().contains("namespaces/{namespace}/tables/{table}/plan"));
    Assertions.assertTrue(
        hasScanPlanEndpoint,
        "Config response must advertise the namespace-scoped scan plan path: "
            + "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan");

    boolean hasBrokenScanPlanEndpoint =
        response.endpoints().stream()
            .anyMatch(
                endpoint ->
                    "POST".equals(endpoint.httpMethod())
                        && endpoint.path().endsWith("/tables/{table}/plan")
                        && !endpoint.path().contains("namespaces/{namespace}"));
    Assertions.assertFalse(
        hasBrokenScanPlanEndpoint,
        "Config response must not advertise the namespace-less scan plan path from Iceberg 1.10.1");
  }

  @Test
  public void testConfigAdvertisesFetchScanTasksEndpoint() {
    // Server-side scan planning is a two-step protocol: /plan then /tasks. Clients such as
    // pyiceberg refuse to use server-side planning unless /tasks is advertised as supported,
    // so both endpoints must appear in the config response.
    Response resp = getConfigClientBuilder().get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());

    ConfigResponse response = resp.readEntity(ConfigResponse.class);

    boolean hasFetchScanTasksEndpoint =
        response.endpoints().stream()
            .anyMatch(
                endpoint ->
                    "POST".equals(endpoint.httpMethod())
                        && endpoint.path().contains("namespaces/{namespace}/tables/{table}/tasks"));
    Assertions.assertTrue(
        hasFetchScanTasksEndpoint,
        "Config response must advertise the fetch scan tasks path: "
            + "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks");
  }
}
