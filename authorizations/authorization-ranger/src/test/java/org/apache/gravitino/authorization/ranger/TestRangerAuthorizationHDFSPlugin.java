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
package org.apache.gravitino.authorization.ranger;

import java.util.List;
import java.util.Set;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.authorization.MetadataObjectChange;
import org.apache.gravitino.authorization.ranger.reference.RangerDefines;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class TestRangerAuthorizationHDFSPlugin {

  @Test
  void testCatalogDropRemovesOnlyManagedWarehouseItems() throws Exception {
    RangerAuthorizationHDFSPlugin plugin =
        Mockito.mock(RangerAuthorizationHDFSPlugin.class, Mockito.CALLS_REAL_METHODS);
    Assertions.assertTrue(plugin.requiresCatalogLocation());
    RangerClientExtension client = Mockito.mock(RangerClientExtension.class);
    plugin.setRangerClient(client);
    plugin.setRangerHelper(new RangerHelper(client, "admin", "service", Set.of(), List.of()));
    RangerPolicy policy = new RangerPolicy();
    policy.setId(7L);
    policy.setResource(
        RangerDefines.PolicyResource.PATH.getName(),
        new RangerPolicy.RangerPolicyResource("/warehouse", false, false));
    RangerPolicy.RangerPolicyItem unmanaged = new RangerPolicy.RangerPolicyItem();
    unmanaged.addRole("independent");
    RangerPolicy.RangerPolicyItem managed = new RangerPolicy.RangerPolicyItem();
    managed.addRole("GRAVITINO_readers");
    managed.addAccess(new RangerPolicy.RangerPolicyItemAccess("read"));
    policy.setPolicyItems(List.of(managed, unmanaged));
    policy.setDenyPolicyItems(List.of(managed));
    Mockito.when(client.findPolicies(Mockito.any())).thenReturn(List.of(policy));
    MetadataObject catalog = MetadataObjects.of(null, "catalog", MetadataObject.Type.CATALOG);
    Assertions.assertTrue(
        plugin.onMetadataUpdated(MetadataObjectChange.remove(catalog, List.of())));
    Mockito.verifyNoInteractions(client);
    MetadataObjectChange removal =
        MetadataObjectChange.remove(catalog, List.of("hdfs://nn/warehouse"));
    Assertions.assertTrue(plugin.onMetadataUpdated(removal));
    Assertions.assertEquals(List.of(unmanaged), policy.getPolicyItems());
    Assertions.assertTrue(policy.getDenyPolicyItems().isEmpty());
    Mockito.verify(client).updatePolicy(7L, policy);
    policy.setPolicyItems(List.of(managed));
    Assertions.assertTrue(plugin.onMetadataUpdated(removal));
    Mockito.verify(client).deletePolicy(7L);
  }
}
