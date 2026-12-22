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
package org.apache.gravitino.lance.service.rest;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.function.Supplier;
import javax.ws.rs.core.Response;
import org.apache.gravitino.dto.HealthCheckDTO;
import org.apache.gravitino.dto.responses.HealthResponse;
import org.apache.gravitino.lance.common.config.LanceConfig;
import org.apache.gravitino.lance.common.ops.NamespaceWrapper;
import org.apache.gravitino.lance.common.ops.gravitino.GravitinoLanceNamespaceWrapper;
import org.apache.gravitino.lance.service.LanceExceptionMapper;
import org.apache.gravitino.server.web.ServerHealth;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestLanceHealthOperations {

  /** Verifies the documented status casing with the service's actual JSON mapper. */
  @Test
  public void testSerializedHealthStatus() throws Exception {
    ServerHealth health = new ServerHealth();
    LanceHealthOperations operations = new LanceHealthOperations(health);
    ObjectMapper mapper = new JsonNullableMapperProvider().getContext(HealthResponse.class);
    try (Response response = operations.live()) {
      JsonNode json = mapper.readTree(mapper.writeValueAsString(response.getEntity()));
      Assertions.assertEquals("up", json.path("status").asText());
      Assertions.assertEquals("up", json.path("checks").get(0).path("status").asText());
    }
    health.recordFailure(new OutOfMemoryError("Metaspace"));
    try (Response response = operations.live()) {
      JsonNode json = mapper.readTree(mapper.writeValueAsString(response.getEntity()));
      Assertions.assertEquals(503, response.getStatus());
      Assertions.assertEquals("down", json.path("status").asText());
      Assertions.assertEquals("down", json.path("checks").get(0).path("status").asText());
      Assertions.assertEquals("jvm", json.path("checks").get(0).path("name").asText());
    }
  }

  private static LanceHealthOperations operationsWithWrapper(NamespaceWrapper wrapper) {
    return new LanceHealthOperations(new ServerHealth()) {
      @Override
      NamespaceWrapper getNamespaceWrapper() {
        return wrapper;
      }
    };
  }

  @Test
  public void testLiveReturns200() {
    LanceHealthOperations ops = operationsWithWrapper(null);
    Response resp = ops.live();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    HealthResponse body = (HealthResponse) resp.getEntity();
    Assertions.assertEquals(HealthCheckDTO.Status.UP, body.getStatus());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testFirstProbeInitializesWrapper(boolean aggregate) {
    LanceConfig config = new LanceConfig();
    config.set(LanceConfig.METALAKE_NAME, "test");
    NamespaceWrapper wrapper = new GravitinoLanceNamespaceWrapper(config, false);
    LanceHealthOperations ops = operationsWithWrapper(wrapper);
    try (Response live = ops.live()) {
      Assertions.assertEquals(200, live.getStatus());
      Assertions.assertFalse(wrapper.isInitialized());
    }
    try (Response response = aggregate ? ops.health() : ops.ready()) {
      Assertions.assertEquals(200, response.getStatus());
      HealthResponse body = (HealthResponse) response.getEntity();
      Assertions.assertEquals(HealthCheckDTO.Status.UP, body.getStatus());
      Assertions.assertEquals(aggregate ? 2 : 1, body.getChecks().size());
      Assertions.assertTrue(wrapper.isInitialized());
    }
  }

  @Test
  public void testReadyReturns503WhenWrapperMissing() {
    LanceHealthOperations ops = operationsWithWrapper(null);
    Response resp = ops.ready();
    Assertions.assertEquals(Response.Status.SERVICE_UNAVAILABLE.getStatusCode(), resp.getStatus());
    HealthResponse body = (HealthResponse) resp.getEntity();
    Assertions.assertEquals(HealthCheckDTO.Status.DOWN, body.getStatus());
    Assertions.assertFalse(body.getChecks().isEmpty());
    Assertions.assertEquals("namespaceWrapper", body.getChecks().get(0).getName());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testProbeRetriesAfterInitializationFails(boolean aggregate) {
    LanceConfig config = new LanceConfig();
    NamespaceWrapper wrapper = new GravitinoLanceNamespaceWrapper(config, false);
    LanceHealthOperations ops = operationsWithWrapper(wrapper);
    Supplier<Response> probe = aggregate ? ops::health : ops::ready;

    try (Response response = probe.get()) {
      Assertions.assertEquals(503, response.getStatus());
      HealthResponse body = (HealthResponse) response.getEntity();
      Assertions.assertEquals(HealthCheckDTO.Status.DOWN, body.getStatus());
      HealthCheckDTO check = body.getChecks().get(aggregate ? 1 : 0);
      Assertions.assertEquals("namespaceWrapper", check.getName());
      Assertions.assertEquals(HealthCheckDTO.Status.DOWN, check.getStatus());
      Assertions.assertEquals(
          "namespace wrapper initialization failed", check.getDetails().get("reason"));
      Assertions.assertFalse(wrapper.isInitialized());
    }

    config.set(LanceConfig.METALAKE_NAME, "test");
    try (Response response = probe.get()) {
      Assertions.assertEquals(200, response.getStatus());
      Assertions.assertTrue(wrapper.isInitialized());
    }
  }

  @Test
  void testInitializationOutOfMemoryMakesAllProbesUnhealthy() {
    for (Throwable failure :
        List.of(new OutOfMemoryError(), new IllegalStateException(new OutOfMemoryError()))) {
      NamespaceWrapper wrapper = mock(NamespaceWrapper.class);
      when(wrapper.asNamespaceOps()).thenThrow(failure);
      LanceHealthOperations ops = operationsWithWrapper(wrapper);
      for (Supplier<Response> probe :
          List.<Supplier<Response>>of(ops::ready, ops::live, ops::health)) {
        try (Response response = probe.get()) {
          Assertions.assertEquals(503, response.getStatus());
          HealthResponse body = (HealthResponse) response.getEntity();
          Assertions.assertEquals("jvm", body.getChecks().get(0).getName());
        }
      }
    }
  }

  @Test
  public void testHealthReturns503WhenWrapperMissing() {
    LanceHealthOperations ops = operationsWithWrapper(null);
    Response resp = ops.health();
    Assertions.assertEquals(Response.Status.SERVICE_UNAVAILABLE.getStatusCode(), resp.getStatus());
    HealthResponse body = (HealthResponse) resp.getEntity();
    Assertions.assertEquals(HealthCheckDTO.Status.DOWN, body.getStatus());
    boolean hasNamespaceCheck =
        body.getChecks().stream().anyMatch(c -> "namespaceWrapper".equals(c.getName()));
    Assertions.assertTrue(hasNamespaceCheck);
  }

  /** Verifies mapped direct and wrapped OOM disable all health probes. */
  @Test
  public void testMappedOutOfMemoryMakesAllProbesUnhealthy() {
    for (Throwable failure :
        new Throwable[] {
          new OutOfMemoryError("Metaspace"),
          new IllegalStateException(new OutOfMemoryError("Java heap space"))
        }) {
      ServerHealth health = new ServerHealth();
      LanceHealthOperations ops =
          new LanceHealthOperations(health) {
            @Override
            NamespaceWrapper getNamespaceWrapper() {
              Assertions.fail("Readiness must skip initialization checks after OOM");
              return null;
            }
          };
      try (MockedStatic<ServerHealth> shared = Mockito.mockStatic(ServerHealth.class)) {
        shared.when(ServerHealth::getInstance).thenReturn(health);
        try (Response response = LanceExceptionMapper.toRESTResponse("test", failure)) {
          Assertions.assertEquals(500, response.getStatus());
        }
      }
      for (Supplier<Response> probe :
          List.<Supplier<Response>>of(ops::live, ops::ready, ops::health)) {
        try (Response response = probe.get()) {
          Assertions.assertEquals(503, response.getStatus());
          HealthResponse body = (HealthResponse) response.getEntity();
          Assertions.assertEquals(HealthCheckDTO.Status.DOWN, body.getStatus());
          Assertions.assertEquals(1, body.getChecks().size());
          Assertions.assertEquals("jvm", body.getChecks().get(0).getName());
          Assertions.assertEquals(
              "OutOfMemoryError; restart required",
              body.getChecks().get(0).getDetails().get("reason"));
        }
      }
      Assertions.assertTrue(health.hasOutOfMemoryError());
    }
  }

  /** Verifies an ordinary mapped failure leaves liveness healthy. */
  @Test
  public void testOrdinaryMappedFailureDoesNotPoisonLiveness() {
    ServerHealth health = new ServerHealth();
    Throwable failure = new IllegalStateException("ordinary failure");
    try (MockedStatic<ServerHealth> shared = Mockito.mockStatic(ServerHealth.class)) {
      shared.when(ServerHealth::getInstance).thenReturn(health);
      try (Response response = LanceExceptionMapper.toRESTResponse("test", failure)) {
        Assertions.assertEquals(500, response.getStatus());
      }
    }
    try (Response response = new LanceHealthOperations(health).live()) {
      Assertions.assertEquals(200, response.getStatus());
    }
  }

  /** Verifies OOM recorded during initialization checks overrides their successful result. */
  @Test
  public void testOutOfMemoryObservedDuringReadinessOverridesSuccess() {
    for (boolean aggregate : new boolean[] {false, true}) {
      ServerHealth health = new ServerHealth();
      NamespaceWrapper dependency = mock(NamespaceWrapper.class);
      LanceHealthOperations ops =
          new LanceHealthOperations(health) {
            @Override
            NamespaceWrapper getNamespaceWrapper() {
              health.recordFailure(new OutOfMemoryError("Metaspace"));
              return dependency;
            }
          };
      try (Response response = aggregate ? ops.health() : ops.ready()) {
        Assertions.assertEquals(503, response.getStatus());
        HealthResponse body = (HealthResponse) response.getEntity();
        Assertions.assertEquals("jvm", body.getChecks().get(0).getName());
      }
    }
  }
}
