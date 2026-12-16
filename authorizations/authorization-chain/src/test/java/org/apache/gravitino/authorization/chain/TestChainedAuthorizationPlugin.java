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
package org.apache.gravitino.authorization.chain;

import java.util.List;
import org.apache.gravitino.connector.CatalogDropAware;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/** Tests lifecycle callbacks for chained authorization plugins. */
class TestChainedAuthorizationPlugin {
  @Test
  void testDropContinuesAfterPluginFailure() {
    AuthorizationPlugin first =
        Mockito.mock(
            AuthorizationPlugin.class,
            Mockito.withSettings().extraInterfaces(CatalogDropAware.class));
    AuthorizationPlugin last =
        Mockito.mock(
            AuthorizationPlugin.class,
            Mockito.withSettings().extraInterfaces(CatalogDropAware.class));
    Mockito.doThrow(new IllegalStateException("failed"))
        .when((CatalogDropAware) first)
        .onCatalogDropped();
    ChainedAuthorizationPlugin chain =
        new ChainedAuthorizationPlugin(
            "lake", List.of(first, Mockito.mock(AuthorizationPlugin.class), last));
    chain.onCatalogDropped();
    Mockito.verify((CatalogDropAware) first).onCatalogDropped();
    Mockito.verify((CatalogDropAware) last).onCatalogDropped();
  }
}
