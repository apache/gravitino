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
package org.apache.gravitino.flink.connector.store;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;
import org.apache.flink.table.gateway.api.SqlGatewayService;
import org.apache.flink.table.gateway.api.session.SessionEnvironment;
import org.apache.flink.table.gateway.api.session.SessionHandle;
import org.apache.flink.table.gateway.service.SqlGatewayServiceImpl;
import org.junit.jupiter.api.Test;

class TestGravitinoRestEndpointFactory {
  @Test
  void testNativeSessionUsesFlinkDefaults() {
    SqlGatewayServiceImpl delegate = mock(SqlGatewayServiceImpl.class);
    SessionEnvironment environment = mock(SessionEnvironment.class);
    SessionHandle handle = SessionHandle.create();
    when(delegate.openSession(environment)).thenReturn(handle);
    when(delegate.getSessionConfig(handle)).thenReturn(Map.of());
    SqlGatewayService service = GravitinoRestEndpointFactory.withCatalogVisibility(delegate);
    assertSame(handle, service.openSession(environment));
    verify(delegate, never()).getSession(handle);
    service.closeSession(handle);
    verify(delegate).closeSession(handle);
  }

  @Test
  void testInitializationFailureClosesSession() {
    SqlGatewayServiceImpl delegate = mock(SqlGatewayServiceImpl.class);
    SessionEnvironment environment = mock(SessionEnvironment.class);
    SessionHandle handle = SessionHandle.create();
    when(delegate.openSession(environment)).thenReturn(handle);
    when(delegate.getSessionConfig(handle))
        .thenReturn(Map.of("table.catalog-store.kind", "gravitino"));
    IllegalStateException failure = new IllegalStateException("session unavailable");
    when(delegate.getSession(handle)).thenThrow(failure);
    SqlGatewayService service = GravitinoRestEndpointFactory.withCatalogVisibility(delegate);
    assertSame(
        failure, assertThrows(IllegalStateException.class, () -> service.openSession(environment)));
    verify(delegate).closeSession(handle);
  }
}
