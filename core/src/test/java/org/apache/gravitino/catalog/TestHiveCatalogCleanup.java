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
package org.apache.gravitino.catalog;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.CatalogManager.CatalogWrapper;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.exceptions.AuthorizationPluginException;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.utils.ThrowableFunction;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

class TestHiveCatalogCleanup {
  private final CatalogManager manager = Mockito.mock(CatalogManager.class);
  private final EntityStore store = Mockito.mock(EntityStore.class);
  private final AuthorizationPlugin plugin = Mockito.mock(AuthorizationPlugin.class);
  private final NameIdentifier id = NameIdentifier.of("ml", "target");

  @ParameterizedTest
  @ValueSource(
      strings = {"shared", "missing", "unrelated", "unconfigured", "unavailable", "rejected"})
  void testWarehousePreflight(String scenario) throws Exception {
    CatalogWrapper target = wrapper("target", plugin);
    AuthorizationPlugin other = Mockito.mock(AuthorizationPlugin.class);
    CatalogWrapper peer = wrapper("peer", other);
    CatalogEntity entity = peer.catalog().entity();
    Mockito.when(plugin.sharedCatalogLocationServices(any()))
        .thenReturn(scenario.equals("unrelated") ? Set.of() : Set.of("service"));
    if (scenario.equals("unconfigured")) {
      Mockito.when(entity.getProperties()).thenReturn(Map.of());
    }
    Mockito.when(manager.createWarehouseReader(entity)).thenReturn(peer);
    List<CatalogEntity> snapshot = List.of(target.catalog().entity(), entity);
    Mockito.when(store.list(id.namespace(), CatalogEntity.class, EntityType.CATALOG))
        .thenReturn(snapshot);
    Mockito.when(store.deleteCatalogWithCleanup(eq(id), eq(snapshot), any()))
        .thenAnswer(
            call -> {
              call.getArgument(2, Runnable.class).run();
              return true;
            });
    Mockito.when(plugin.onCatalogRemoval(any(), any())).thenReturn(!scenario.equals("rejected"));
    if (scenario.equals("unavailable") || scenario.equals("missing")) {
      if (scenario.equals("unavailable")) {
        Mockito.doThrow(new IllegalStateException("HMS unavailable"))
            .when(peer)
            .doWithSchemaOps(any());
      } else {
        Mockito.doReturn(" ").when(target).doWithSchemaOps(any());
      }
      Assertions.assertThrows(
          AuthorizationPluginException.class,
          () -> HiveCatalogCleanup.drop(manager, store, id, target, plugin));
      Mockito.verify(plugin, Mockito.never()).onCatalogRemoval(any(), any());
      Mockito.verify(store, Mockito.never()).deleteCatalogWithCleanup(any(), any(), any());
      return;
    }
    if (scenario.equals("rejected")) {
      Assertions.assertThrows(
          AuthorizationPluginException.class,
          () -> HiveCatalogCleanup.drop(manager, store, id, target, plugin));
      return;
    }
    Assertions.assertTrue(HiveCatalogCleanup.drop(manager, store, id, target, plugin));
    if (scenario.equals("shared")) {
      Mockito.verify(plugin).onCatalogRemoval(any(), eq(Map.of("service", Set.of("/warehouse"))));
    } else {
      Mockito.verify(manager, Mockito.never()).createWarehouseReader(any());
      Mockito.verify(plugin).onCatalogRemoval(any(), eq(Map.of()));
    }
  }

  @Test
  void testWarehouseCacheExpiresOnFailedForceDrop() throws Exception {
    CatalogWrapper wrapper = wrapper("target", plugin);
    Assertions.assertThrows(
        IllegalStateException.class,
        () ->
            CatalogManager.withWarehouseCache(
                () -> {
                  Assertions.assertEquals("/warehouse", HiveCatalogCleanup.warehouse(wrapper));
                  Assertions.assertEquals("/warehouse", HiveCatalogCleanup.warehouse(wrapper));
                  throw new IllegalStateException();
                }));
    HiveCatalogCleanup.warehouse(wrapper);
    Mockito.verify(wrapper, Mockito.times(2)).doWithSchemaOps(any());
  }

  private CatalogWrapper wrapper(String name, AuthorizationPlugin authorization) throws Exception {
    CatalogWrapper wrapper = Mockito.mock(CatalogWrapper.class);
    BaseCatalog catalog = Mockito.mock(BaseCatalog.class);
    CatalogEntity entity = Mockito.mock(CatalogEntity.class);
    Mockito.when(entity.nameIdentifier()).thenReturn(NameIdentifier.of("ml", name));
    Mockito.when(entity.getProvider()).thenReturn("hive");
    Mockito.when(entity.getProperties())
        .thenReturn(Map.of(Catalog.AUTHORIZATION_PROVIDER, "ranger"));
    Mockito.when(wrapper.catalog()).thenReturn(catalog);
    Mockito.when(catalog.entity()).thenReturn(entity);
    Mockito.when(catalog.getAuthorizationPlugin()).thenReturn(authorization);
    Mockito.doReturn("/warehouse").when(wrapper).doWithSchemaOps(any());
    Mockito.doAnswer(
            call -> {
              ThrowableFunction<BaseCatalog, Object> operation = call.getArgument(0);
              return operation.apply(catalog);
            })
        .when(wrapper)
        .doWithCatalog(any());
    return wrapper;
  }
}
