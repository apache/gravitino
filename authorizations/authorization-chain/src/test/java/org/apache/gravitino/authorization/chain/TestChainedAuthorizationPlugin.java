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
import org.apache.gravitino.authorization.MetadataObjectChange;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class TestChainedAuthorizationPlugin {

  @Test
  void testLocationRequirementAndFailedCleanupPropagate() throws Exception {
    ChainedAuthorizationPlugin chain =
        Mockito.mock(ChainedAuthorizationPlugin.class, Mockito.CALLS_REAL_METHODS);
    AuthorizationPlugin first = Mockito.mock(AuthorizationPlugin.class);
    AuthorizationPlugin second = Mockito.mock(AuthorizationPlugin.class);
    Field plugins = ChainedAuthorizationPlugin.class.getDeclaredField("plugins");
    plugins.setAccessible(true);
    plugins.set(chain, List.of(first, second));
    Assertions.assertFalse(chain.requiresCatalogLocation());
    Mockito.when(second.requiresCatalogLocation()).thenReturn(true);
    Assertions.assertTrue(chain.requiresCatalogLocation());
    MetadataObjectChange removal = Mockito.mock(MetadataObjectChange.class);
    Mockito.when(first.onMetadataUpdated(removal)).thenReturn(true);
    Mockito.when(second.onMetadataUpdated(removal)).thenReturn(null, false, true);
    Assertions.assertFalse(chain.onMetadataUpdated(removal));
    Assertions.assertFalse(chain.onMetadataUpdated(removal));
    Assertions.assertTrue(chain.onMetadataUpdated(removal));
  }
}
