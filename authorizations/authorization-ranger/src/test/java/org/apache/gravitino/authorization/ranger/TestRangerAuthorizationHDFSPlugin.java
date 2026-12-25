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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.reflect.FieldUtils;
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
    FieldUtils.writeField(plugin, "locationService", "service", true);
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
    MetadataObjectChange.RemoveMetadataObject drop =
        (MetadataObjectChange.RemoveMetadataObject) removal;
    Assertions.assertTrue(
        plugin.onCatalogRemoval(
            drop, Map.of("service", Set.of("hdfs://alias/warehouse/")), () -> {}));
    Mockito.verifyNoInteractions(client);
    Assertions.assertThrows(
        IllegalStateException.class,
        () ->
            plugin.onCatalogRemoval(
                drop,
                Map.of(),
                () -> {
                  throw new IllegalStateException("Warehouse moved");
                }));
    Mockito.verify(client, Mockito.never()).updatePolicy(Mockito.anyLong(), Mockito.any());
    Mockito.verify(client, Mockito.never()).deletePolicy(Mockito.anyLong());
    Assertions.assertEquals(List.of(managed, unmanaged), policy.getPolicyItems());
    Assertions.assertTrue(
        plugin.onWarehouseRemoval(drop, Map.of("other", Set.of("/warehouse")), () -> {}));
    Assertions.assertEquals(List.of(unmanaged), policy.getPolicyItems());
    Assertions.assertTrue(policy.getDenyPolicyItems().isEmpty());
    Mockito.verify(client).updatePolicy(7L, policy);
    policy.setPolicyItems(List.of(managed));
    Assertions.assertTrue(plugin.onMetadataUpdated(removal));
    Mockito.verify(client).deletePolicy(7L);
  }

  @Test
  void testCatalogGrantPatternsAreExactAndRetryable() throws Exception {
    RangerAuthorizationHDFSPlugin plugin =
        Mockito.mock(RangerAuthorizationHDFSPlugin.class, Mockito.CALLS_REAL_METHODS);
    FieldUtils.writeField(plugin, "locationService", "service", true);
    RangerClientExtension client = Mockito.mock(RangerClientExtension.class);
    plugin.setRangerClient(client);
    plugin.setRangerHelper(new RangerHelper(client, "admin", "service", Set.of(), List.of()));
    List<RangerPolicy> policies = new ArrayList<>();
    for (String path :
        List.of(
            "/warehouse/*/", "/warehouse/*/*", "/warehouse//*/*", "/warehouse/db", "/warehouse/")) {
      RangerPolicy policy = new RangerPolicy();
      policy.setId((long) policies.size() + 1);
      policy.setResource(
          RangerDefines.PolicyResource.PATH.getName(),
          new RangerPolicy.RangerPolicyResource(path, false, false));
      if (!path.equals("/warehouse/")) {
        RangerPolicy.RangerPolicyItem managed = new RangerPolicy.RangerPolicyItem();
        managed.addRole("GRAVITINO_readers");
        managed.addAccess(new RangerPolicy.RangerPolicyItemAccess("read"));
        policy.setPolicyItems(List.of(managed));
      }
      policies.add(policy);
    }
    Mockito.when(client.findPolicies(Mockito.any())).thenReturn(policies);
    MetadataObjectChange.RemoveMetadataObject drop =
        (MetadataObjectChange.RemoveMetadataObject)
            MetadataObjectChange.remove(
                MetadataObjects.of(null, "catalog", MetadataObject.Type.CATALOG),
                List.of("hdfs://nn/warehouse/"));
    Assertions.assertTrue(plugin.onCatalogRemoval(drop, Map.of(), () -> {}));
    Assertions.assertTrue(plugin.onCatalogRemoval(drop, Map.of(), () -> {}));
    Mockito.verify(client, Mockito.times(2)).findPolicies(Mockito.any());
    Mockito.verify(client).deletePolicy(1L);
    Mockito.verify(client).deletePolicy(2L);
    Mockito.verify(client).deletePolicy(3L);
    Mockito.verify(client, Mockito.never()).deletePolicy(4L);
    Mockito.verify(client, Mockito.never()).deletePolicy(5L);
    Mockito.verify(client, Mockito.never()).updatePolicy(Mockito.anyLong(), Mockito.any());
    MetadataObjectChange.RemoveMetadataObject emptyDrop =
        (MetadataObjectChange.RemoveMetadataObject)
            MetadataObjectChange.remove(
                MetadataObjects.of(null, "catalog", MetadataObject.Type.CATALOG), List.of());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> plugin.onCatalogRemoval(emptyDrop, Map.of(), () -> {}));
  }

  @Test
  void testServiceIdentityForDirectAndChainedCatalogs() throws Exception {
    RangerAuthorizationHDFSPlugin plugin =
        Mockito.mock(RangerAuthorizationHDFSPlugin.class, Mockito.CALLS_REAL_METHODS);
    Map<String, String> direct =
        Map.of(
            "authorization-provider",
            "ranger",
            "authorization.ranger.service.name",
            "warehouse",
            "authorization.ranger.service.type",
            "HDFS",
            "authorization.ranger.admin.url",
            "https://RANGER:443/");
    String service = RangerAuthorizationHDFSPlugin.serviceKey(direct);
    FieldUtils.writeField(plugin, "locationService", service, true);
    Assertions.assertEquals(Set.of(service), plugin.sharedCatalogLocationServices(direct));
    Map<String, String> chain =
        new HashMap<>(
            Map.of(
                "authorization-provider",
                "chain",
                "authorization.chain.plugins",
                "sql,fs",
                "authorization.chain.sql.provider",
                "ranger",
                "authorization.chain.sql.ranger.service.type",
                "HadoopSQL",
                "authorization.chain.fs.provider",
                "ranger",
                "authorization.chain.fs.ranger.service.type",
                "hdfs",
                "authorization.chain.fs.ranger.service.name",
                "warehouse",
                "authorization.chain.fs.ranger.admin.url",
                "https://ranger"));
    Assertions.assertEquals(Set.of(service), plugin.sharedCatalogLocationServices(chain));
    chain.put("authorization.chain.fs.ranger.admin.url", "https://other");
    Assertions.assertTrue(plugin.sharedCatalogLocationServices(chain).isEmpty());
    chain.put("authorization.chain.fs.ranger.admin.url", "https://ranger");
    chain.put("authorization.chain.fs.ranger.service.name", "other");
    Assertions.assertTrue(plugin.sharedCatalogLocationServices(chain).isEmpty());
  }

  @Test
  void testHiveDropPreservesReadFilesetGrantAtSharedWarehouse() throws Exception {
    RangerAuthorizationHDFSPlugin plugin =
        Mockito.mock(RangerAuthorizationHDFSPlugin.class, Mockito.CALLS_REAL_METHODS);
    FieldUtils.writeField(plugin, "locationService", "service", true);
    RangerClientExtension client = Mockito.mock(RangerClientExtension.class);
    plugin.setRangerClient(client);
    plugin.setRangerHelper(new RangerHelper(client, "admin", "service", Set.of(), List.of()));

    RangerPolicy filesetPolicy = new RangerPolicy();
    filesetPolicy.setId(42L);
    filesetPolicy.setResource(
        RangerDefines.PolicyResource.PATH.getName(),
        new RangerPolicy.RangerPolicyResource("/warehouse", false, false));
    RangerPolicy.RangerPolicyItem readFilesetItem = new RangerPolicy.RangerPolicyItem();
    readFilesetItem.addRole("GRAVITINO_fileset_readers");
    readFilesetItem.addAccess(new RangerPolicy.RangerPolicyItemAccess("read"));
    readFilesetItem.addAccess(new RangerPolicy.RangerPolicyItemAccess("execute"));
    filesetPolicy.setPolicyItems(new ArrayList<>(List.of(readFilesetItem)));
    Mockito.when(client.findPolicies(Mockito.any())).thenReturn(List.of(filesetPolicy));

    MetadataObjectChange.RemoveMetadataObject hiveDrop =
        (MetadataObjectChange.RemoveMetadataObject)
            MetadataObjectChange.remove(
                MetadataObjects.of(null, "hive_catalog", MetadataObject.Type.CATALOG),
                List.of("hdfs://nn/warehouse"));

    // Surviving fileset at the same path retains its READ_FILESET grant after the Hive drop.
    Assertions.assertTrue(
        plugin.onWarehouseRemoval(
            hiveDrop,
            Map.of("service", Set.of("hdfs://nn:8020", "hdfs://nn/warehouse")),
            () -> {}));
    Mockito.verifyNoInteractions(client);
    Assertions.assertEquals(List.of(readFilesetItem), filesetPolicy.getPolicyItems());

    // An authority-only or all-slash peer location at "/" does not crash cleanup for a non-root
    // warehouse.
    Assertions.assertTrue(
        plugin.onWarehouseRemoval(
            hiveDrop, Map.of("service", Set.of("hdfs://nn:8020", "hdfs://nn///")), () -> {}));
    Mockito.verify(client).deletePolicy(42L);
  }
}
