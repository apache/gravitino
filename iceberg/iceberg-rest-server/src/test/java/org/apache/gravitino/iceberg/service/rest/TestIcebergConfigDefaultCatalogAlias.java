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

import java.util.Map;
import java.util.Optional;
import javax.ws.rs.core.Response;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.iceberg.service.CatalogWrapperForREST;
import org.apache.gravitino.iceberg.service.IcebergCatalogWrapperManager;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.iceberg.service.idempotency.IcebergIdempotencyManager;
import org.apache.gravitino.iceberg.service.provider.IcebergConfigProvider;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

/** Tests that /v1/config serves the default catalog alias from the configured default catalog. */
public class TestIcebergConfigDefaultCatalogAlias {

  @ParameterizedTest
  @ValueSource(strings = {"", IcebergConstants.ICEBERG_REST_DEFAULT_CATALOG})
  void testAliasLoadsConfiguredCatalog(String warehouse) {
    CatalogWrapperForREST wrapper = Mockito.mock(CatalogWrapperForREST.class);
    Mockito.when(wrapper.getCatalogConfigToClient()).thenReturn(Map.of());
    IcebergCatalogWrapperManager manager = Mockito.mock(IcebergCatalogWrapperManager.class);
    Mockito.when(manager.getCatalogWrapper("configured")).thenReturn(wrapper);
    IcebergIdempotencyManager idempotency = Mockito.mock(IcebergIdempotencyManager.class);
    Mockito.when(idempotency.advertisedKeyLifetime()).thenReturn(Optional.empty());
    IcebergConfigProvider provider = Mockito.mock(IcebergConfigProvider.class);
    Mockito.when(provider.getDefaultCatalogName()).thenReturn("configured");
    IcebergRESTServerContext.create(provider, true, true, true, manager);

    Response response = new IcebergConfigOperations(manager, idempotency).getConfig(warehouse);

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    Mockito.verify(manager, Mockito.never())
        .getCatalogWrapper(IcebergConstants.ICEBERG_REST_DEFAULT_CATALOG);
  }
}
