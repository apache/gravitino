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

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.authorization.MetadataObjectChange;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class TestChainedAuthorizationPlugin {

  @Test
  void testFailedCleanupPropagates() throws Exception {
    ChainedAuthorizationPlugin chain =
        Mockito.mock(ChainedAuthorizationPlugin.class, Mockito.CALLS_REAL_METHODS);
    AuthorizationPlugin first = Mockito.mock(AuthorizationPlugin.class);
    AuthorizationPlugin second = Mockito.mock(AuthorizationPlugin.class);
    Field plugins = ChainedAuthorizationPlugin.class.getDeclaredField("plugins");
    plugins.setAccessible(true);
    plugins.set(chain, List.of(first, second));
    Mockito.when(second.requiresCatalogLocation()).thenReturn(true);
    Assertions.assertTrue(chain.requiresCatalogLocation());
    Mockito.when(first.sharedCatalogLocationServices(Map.of())).thenReturn(Set.of("a"));
    Mockito.when(second.sharedCatalogLocationServices(Map.of())).thenReturn(Set.of("b"));
    Assertions.assertEquals(Set.of("a", "b"), chain.sharedCatalogLocationServices(Map.of()));
    MetadataObjectChange.RemoveMetadataObject drop =
        (MetadataObjectChange.RemoveMetadataObject)
            MetadataObjectChange.remove(
                MetadataObjects.of(null, "hive", MetadataObject.Type.CATALOG),
                List.of("/warehouse"));
    Map<String, Set<String>> peers = Map.of("a", Set.of("/warehouse"));
    Runnable validate = () -> {};
    Mockito.when(first.onCatalogRemoval(drop, peers, validate)).thenReturn(true);
    Mockito.when(second.onCatalogRemoval(drop, peers, validate)).thenReturn(null, false, true);
    Assertions.assertFalse(chain.onCatalogRemoval(drop, peers, validate));
    Assertions.assertFalse(chain.onCatalogRemoval(drop, peers, validate));
    Assertions.assertTrue(chain.onCatalogRemoval(drop, peers, validate));
    Mockito.when(second.onWarehouseRemoval(drop, peers, validate)).thenReturn(false, true);
    Assertions.assertFalse(chain.onWarehouseRemoval(drop, peers, validate));
    Assertions.assertTrue(chain.onWarehouseRemoval(drop, peers, validate));
    Mockito.verify(first, Mockito.never()).onWarehouseRemoval(drop, peers, validate);
    Mockito.verify(first, Mockito.times(3)).onCatalogRemoval(drop, peers, validate);
    MetadataObjectChange removal = Mockito.mock(MetadataObjectChange.class);
    Mockito.when(first.onMetadataUpdated(removal)).thenReturn(true);
    Mockito.when(second.onMetadataUpdated(removal)).thenReturn(null, false, true);
    Assertions.assertThrows(NullPointerException.class, () -> chain.onMetadataUpdated(removal));
    Assertions.assertFalse(chain.onMetadataUpdated(removal));
    Assertions.assertTrue(chain.onMetadataUpdated(removal));
  }
}
