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

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.Map;
import javax.ws.rs.core.Application;
import javax.ws.rs.core.Response;
import org.apache.gravitino.iceberg.common.IcebergConfig;
import org.apache.gravitino.iceberg.service.CatalogWrapperForREST;
import org.apache.gravitino.iceberg.service.IcebergCatalogWrapperManager;
import org.apache.gravitino.iceberg.service.idempotency.IcebergIdempotencyManager;
import org.apache.gravitino.iceberg.service.provider.IcebergConfigProvider;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Tests that the /v1/config endpoint gates optional endpoints (like scan planning) based on the
 * catalog backend's capabilities.
 */
public class TestIcebergConfigEndpointGating extends IcebergTestBase {

  @Override
  protected Application configure() {
    return IcebergRestTestUtil.getIcebergResourceConfig(
        IcebergConfigOperations.class,
        true,
        Collections.emptyList(),
        NoScanPlanWrapperManager::new);
  }

  @Test
  public void testScanPlanEndpointOmittedWhenNotSupported() {
    Response resp = getConfigClientBuilder().get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());

    ConfigResponse response = resp.readEntity(ConfigResponse.class);

    boolean hasScanPlanEndpoint =
        response.endpoints().stream()
            .anyMatch(
                endpoint ->
                    "POST".equals(endpoint.httpMethod())
                        && endpoint.path().contains("tables/{table}/plan"));

    Assertions.assertFalse(
        hasScanPlanEndpoint,
        "Config response must NOT advertise scan plan endpoint for catalogs that do not support it");
  }

  @ParameterizedTest
  @CsvSource({"true,true", "true,false", "false,true", "false,false"})
  void testScanEndpointsAreAdvertisedIndependently(boolean plan, boolean tasks) {
    CatalogWrapperForREST wrapper = mock(CatalogWrapperForREST.class);
    when(wrapper.supportsScanPlanOperations()).thenReturn(plan);
    when(wrapper.supportsFetchScanTasks()).thenReturn(tasks);
    when(wrapper.getCatalogConfigToClient()).thenReturn(Collections.emptyMap());
    IcebergCatalogWrapperManager manager = mock(IcebergCatalogWrapperManager.class);
    when(manager.getCatalogWrapper(anyString())).thenReturn(wrapper);
    IcebergIdempotencyManager idempotencyManager = mock(IcebergIdempotencyManager.class);
    try (Response response =
        new IcebergConfigOperations(manager, idempotencyManager).getConfig("")) {
      ConfigResponse config = (ConfigResponse) response.getEntity();
      Assertions.assertEquals(
          plan, config.endpoints().contains(Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN));
      Assertions.assertEquals(
          tasks, config.endpoints().contains(Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS));
    }
  }

  @Test
  public void testCoreEndpointsAlwaysPresent() {
    Response resp = getConfigClientBuilder().get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());

    ConfigResponse response = resp.readEntity(ConfigResponse.class);

    // Core table endpoints must always be present
    boolean hasListTables =
        response.endpoints().stream()
            .anyMatch(
                endpoint ->
                    "GET".equals(endpoint.httpMethod())
                        && endpoint.path().contains("namespaces/{namespace}/tables"));
    Assertions.assertTrue(hasListTables, "Config must always advertise list tables endpoint");

    boolean hasLoadTable =
        response.endpoints().stream()
            .anyMatch(
                endpoint ->
                    "GET".equals(endpoint.httpMethod())
                        && endpoint.path().contains("tables/{table}"));
    Assertions.assertTrue(hasLoadTable, "Config must always advertise load table endpoint");
  }

  /**
   * Wrapper that reports no scan-plan support, standing in for a federated catalog whose remote
   * does not advertise {@code V1_SUBMIT_TABLE_SCAN_PLAN}. The remote lookup itself is covered by
   * {@code TestCatalogWrapperForREST}; this only pins the {@code /v1/config} wiring.
   */
  static class NoScanPlanCatalogWrapper extends CatalogWrapperForTest {
    public NoScanPlanCatalogWrapper(String catalogName, IcebergConfig icebergConfig) {
      super(catalogName, icebergConfig);
    }

    @Override
    public boolean supportsScanPlanOperations() {
      return false;
    }

    @Override
    public boolean supportsFetchScanTasks() {
      return false;
    }
  }

  /** Manager that creates {@link NoScanPlanCatalogWrapper} instances. */
  public static class NoScanPlanWrapperManager extends IcebergCatalogWrapperManager {
    public NoScanPlanWrapperManager(
        Map<String, String> properties,
        IcebergConfigProvider configProvider,
        boolean auxMode,
        String metalakeName) {
      super(properties, configProvider, auxMode, metalakeName);
    }

    @Override
    public CatalogWrapperForREST createCatalogWrapper(
        String catalogName, IcebergConfig icebergConfig) {
      return new NoScanPlanCatalogWrapper(catalogName, icebergConfig);
    }
  }
}
