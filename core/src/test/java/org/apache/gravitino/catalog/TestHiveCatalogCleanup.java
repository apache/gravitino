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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.CatalogManager.CatalogWrapper;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.exceptions.AuthorizationPluginException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.utils.ThrowableFunction;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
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
    Mockito.when(plugin.requiresCatalogLocation()).thenReturn(true);
    CatalogWrapper target = wrapper("ml", "target", plugin);
    AuthorizationPlugin other = Mockito.mock(AuthorizationPlugin.class);
    CatalogWrapper peer = wrapper("ml", "peer", other);
    CatalogEntity entity = peer.catalog().entity();
    Mockito.when(plugin.sharedCatalogLocationServices(any()))
        .thenReturn(scenario.equals("unrelated") ? Set.of() : Set.of("service"));
    if (scenario.equals("unconfigured")) {
      Mockito.when(entity.getProperties()).thenReturn(Map.of());
    }
    Mockito.when(manager.createWarehouseReader(entity)).thenReturn(peer);
    List<CatalogEntity> snapshot = List.of(target.catalog().entity(), entity);
    BaseMetalake metalake = metalake("ml");
    Mockito.when(store.list(Namespace.empty(), BaseMetalake.class, EntityType.METALAKE))
        .thenReturn(List.of(metalake));
    Mockito.when(store.list(id.namespace(), CatalogEntity.class, EntityType.CATALOG))
        .thenReturn(snapshot);
    Mockito.when(store.deleteCatalogWithCleanup(eq(id), eq(snapshot), any()))
        .thenAnswer(
            call -> {
              call.getArgument(2, Runnable.class).run();
              return true;
            });
    Mockito.when(plugin.onCatalogRemoval(any(), any(), any()))
        .thenReturn(!scenario.equals("rejected"));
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
      Mockito.verify(plugin, Mockito.never()).onCatalogRemoval(any(), any(), any());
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
      Mockito.verify(plugin)
          .onCatalogRemoval(any(), eq(Map.of("service", Set.of("/warehouse"))), any());
      Mockito.verify(peer).close();
    } else {
      Mockito.verify(manager, Mockito.never()).createWarehouseReader(any());
      Mockito.verify(plugin).onCatalogRemoval(any(), eq(Map.of()), any());
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "true,true"})
  void testLastHiveDropUsesFilesetPublisher(boolean chained, boolean sqlTarget) throws Exception {
    CatalogWrapper first = wrapper("ml", "target", plugin);
    CatalogWrapper last = wrapper("other_ml", "survivor", null);
    AuthorizationPlugin files = Mockito.mock(AuthorizationPlugin.class);
    CatalogWrapper publisher = wrapper("other_ml", "files", files);
    CatalogEntity lastEntity = last.catalog().entity();
    CatalogEntity filesEntity = publisher.catalog().entity();
    NameIdentifier lastId = lastEntity.nameIdentifier();
    Mockito.when(lastEntity.getProperties()).thenReturn(Map.of());
    Mockito.when(filesEntity.getProvider()).thenReturn("fileset");
    Mockito.when(filesEntity.withCurrentProvider()).thenReturn(filesEntity);
    Mockito.when(filesEntity.getProperties())
        .thenReturn(
            chained
                ? Map.of(
                    Catalog.AUTHORIZATION_PROVIDER,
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
                    "HDFS")
                : Map.of(
                    Catalog.AUTHORIZATION_PROVIDER,
                    "ranger",
                    "authorization.ranger.service.type",
                    "HDFS"));
    Mockito.when(plugin.requiresCatalogLocation()).thenReturn(true);
    Mockito.when(files.requiresCatalogLocation()).thenReturn(true);
    Mockito.when(files.onWarehouseRemoval(any(), any(), any())).thenCallRealMethod();
    Mockito.when(plugin.sharedCatalogLocationServices(any())).thenReturn(Set.of("service"));
    AtomicBoolean managed = new AtomicBoolean(true);
    Mockito.when(plugin.onCatalogRemoval(any(), any(), any()))
        .thenAnswer(
            call -> {
              Map<String, Set<String>> paths = call.getArgument(1);
              managed.set(paths.getOrDefault("service", Set.of()).contains("/warehouse"));
              return true;
            });
    Mockito.when(files.onCatalogRemoval(any(), eq(Map.of()), any()))
        .thenReturn(false)
        .thenAnswer(
            call -> {
              call.getArgument(2, Runnable.class).run();
              managed.set(false);
              return true;
            });
    BaseMetalake firstLake = metalake("ml");
    BaseMetalake otherLake = metalake("other_ml");
    Mockito.when(store.list(Namespace.empty(), BaseMetalake.class, EntityType.METALAKE))
        .thenReturn(List.of(firstLake, otherLake));
    List<CatalogEntity> firstCatalogs = new ArrayList<>(List.of(first.catalog().entity()));
    Mockito.when(store.list(id.namespace(), CatalogEntity.class, EntityType.CATALOG))
        .thenAnswer(call -> List.copyOf(firstCatalogs));
    Mockito.when(store.list(lastId.namespace(), CatalogEntity.class, EntityType.CATALOG))
        .thenReturn(List.of(lastEntity, filesEntity));
    Mockito.when(store.deleteCatalogWithCleanup(any(), any(), any()))
        .thenAnswer(
            call -> {
              call.getArgument(2, Runnable.class).run();
              if (id.equals(call.getArgument(0))) {
                firstCatalogs.clear();
              }
              return true;
            });
    Mockito.when(store.delete(lastId, EntityType.CATALOG, true)).thenReturn(true);
    Config config = new Config(false) {};
    GravitinoEnv env = GravitinoEnv.getInstance();
    LockManager previous = env.lockManager();
    FieldUtils.writeField(env, "lockManager", new LockManager(config), true);
    try (SecretManager secrets = new SecretManager(config);
        CatalogManager catalogs =
            Mockito.spy(new CatalogManager(config, store, RandomIdGenerator.INSTANCE, secrets))) {
      for (CatalogWrapper live : List.of(first, last)) {
        Mockito.when(live.catalog().provider()).thenReturn("hive");
        Mockito.when(live.tryAcquire()).thenReturn(true);
        Mockito.when(live.capabilities()).thenReturn(Capability.DEFAULT);
        catalogs.getCatalogCache().put(live.catalog().entity().nameIdentifier(), live);
      }
      Mockito.doReturn(wrapper("other_ml", "survivor", null))
          .when(catalogs)
          .createWarehouseReader(lastEntity);
      Mockito.doReturn(publisher).when(catalogs).createCatalogWrapper(filesEntity, null, false);
      Assertions.assertTrue(catalogs.dropCatalog(id, true));
      Assertions.assertTrue(managed.get());
      Mockito.verify(plugin)
          .onCatalogRemoval(any(), eq(Map.of("service", Set.of("/warehouse"))), any());
      AuthorizationPlugin sql = Mockito.mock(AuthorizationPlugin.class);
      if (sqlTarget) {
        Mockito.when(last.catalog().getAuthorizationPlugin()).thenReturn(sql);
        Mockito.when(sql.onCatalogRemoval(any(), any(), any())).thenReturn(true);
        // Stub the retry up front because the cache retires the wrapper asynchronously.
        Mockito.doReturn(null, "/warehouse").when(last).doWithSchemaOps(any());
        Assertions.assertThrows(
            AuthorizationPluginException.class, () -> catalogs.dropCatalog(lastId, true));
        Mockito.verify(sql, Mockito.never()).onCatalogRemoval(any(), any(), any());
        catalogs.getCatalogCache().put(lastId, last);
      }
      Assertions.assertThrows(
          AuthorizationPluginException.class, () -> catalogs.dropCatalog(lastId, true));
      Mockito.verify(sql, Mockito.never()).onCatalogRemoval(any(), any(), any());
      Assertions.assertTrue(managed.get());
      Mockito.verify(store, Mockito.never()).delete(lastId, EntityType.CATALOG, true);
      catalogs.getCatalogCache().put(lastId, last);
      Assertions.assertTrue(catalogs.dropCatalog(lastId, true));
      Assertions.assertFalse(managed.get());
      Mockito.verify(files, Mockito.times(2)).onCatalogRemoval(any(), eq(Map.of()), any());
      Mockito.verify(publisher, Mockito.times(sqlTarget ? 3 : 2)).close();
      if (sqlTarget) {
        Mockito.verify(sql).onCatalogRemoval(any(), any(), any());
      }
    } finally {
      FieldUtils.writeField(env, "lockManager", previous, true);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testCrossMetalakePeerRetainsSharedWarehousePolicy(boolean filesetPublisher)
      throws Exception {
    Mockito.when(plugin.requiresCatalogLocation()).thenReturn(true);
    CatalogWrapper target = wrapper("ml", "target", plugin);
    AuthorizationPlugin otherPlugin = Mockito.mock(AuthorizationPlugin.class);
    CatalogWrapper otherMetalakePeer = wrapper("other_ml", "survivor", otherPlugin);
    CatalogEntity targetEntity = target.catalog().entity();
    CatalogEntity peerEntity = otherMetalakePeer.catalog().entity();
    Mockito.when(plugin.sharedCatalogLocationServices(any())).thenReturn(Set.of("service"));
    Mockito.when(manager.createWarehouseReader(peerEntity)).thenReturn(otherMetalakePeer);
    BaseMetalake ml1 = metalake("ml");
    BaseMetalake ml2 = metalake("other_ml");
    Mockito.when(store.list(Namespace.empty(), BaseMetalake.class, EntityType.METALAKE))
        .thenReturn(List.of(ml1, ml2));
    Mockito.when(store.list(Namespace.of("ml"), CatalogEntity.class, EntityType.CATALOG))
        .thenReturn(List.of(targetEntity));
    List<CatalogEntity> peers = List.of(peerEntity);
    if (filesetPublisher) {
      CatalogEntity publisher = wrapper("other_ml", "files", otherPlugin).catalog().entity();
      Mockito.when(publisher.getProvider()).thenReturn("fileset");
      Mockito.when(peerEntity.getProperties()).thenReturn(Map.of());
      peers = List.of(peerEntity, publisher);
    }
    Mockito.when(store.list(Namespace.of("other_ml"), CatalogEntity.class, EntityType.CATALOG))
        .thenReturn(peers);
    List<CatalogEntity> expectedSnapshot = new ArrayList<>(List.of(targetEntity));
    expectedSnapshot.addAll(peers);
    Mockito.when(store.deleteCatalogWithCleanup(eq(id), eq(expectedSnapshot), any()))
        .thenAnswer(
            call -> {
              call.getArgument(2, Runnable.class).run();
              return true;
            });
    Mockito.when(plugin.onCatalogRemoval(any(), any(), any())).thenReturn(true);

    Assertions.assertTrue(HiveCatalogCleanup.drop(manager, store, id, target, plugin));
    Mockito.verify(plugin)
        .onCatalogRemoval(any(), eq(Map.of("service", Set.of("/warehouse"))), any());
    Mockito.verify(otherMetalakePeer).close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPeerWarehouseChangeDuringCleanup(boolean afterLockedRead) throws Exception {
    Mockito.when(plugin.requiresCatalogLocation()).thenReturn(true);
    CatalogWrapper target = wrapper("ml", "target", plugin);
    AuthorizationPlugin otherPlugin = Mockito.mock(AuthorizationPlugin.class);
    CatalogWrapper peer = wrapper("ml", "peer", otherPlugin);
    AtomicReference<String> peerWarehouse = new AtomicReference<>("/other");
    Mockito.doAnswer(call -> peerWarehouse.get()).when(peer).doWithSchemaOps(any());
    CatalogEntity peerEntity = peer.catalog().entity();
    Mockito.when(plugin.sharedCatalogLocationServices(any())).thenReturn(Set.of("service"));
    Mockito.when(manager.createWarehouseReader(peerEntity)).thenReturn(peer);
    BaseMetalake ml = metalake("ml");
    Mockito.when(store.list(Namespace.empty(), BaseMetalake.class, EntityType.METALAKE))
        .thenReturn(List.of(ml));
    List<CatalogEntity> snapshot = List.of(target.catalog().entity(), peerEntity);
    Mockito.when(store.list(Namespace.of("ml"), CatalogEntity.class, EntityType.CATALOG))
        .thenReturn(snapshot);
    Mockito.when(store.deleteCatalogWithCleanup(eq(id), eq(snapshot), any()))
        .thenAnswer(
            call -> {
              // Simulate an out-of-band HMS default schema location change after preflight without
              // modifying the peer's CatalogEntity row.
              if (!afterLockedRead) {
                peerWarehouse.set("/warehouse");
              }
              call.getArgument(2, Runnable.class).run();
              return true;
            });
    Mockito.when(plugin.onCatalogRemoval(any(), any(), any())).thenReturn(true);

    if (afterLockedRead) {
      Runnable write = Mockito.mock(Runnable.class);
      Mockito.when(plugin.onCatalogRemoval(any(), eq(Map.of("service", Set.of("/other"))), any()))
          .thenAnswer(
              call -> {
                peerWarehouse.set("/warehouse");
                call.getArgument(2, Runnable.class).run();
                write.run();
                return true;
              });
      Assertions.assertThrows(
          OptimisticLockException.class,
          () -> HiveCatalogCleanup.drop(manager, store, id, target, plugin));
      Mockito.verifyNoInteractions(write);
      Mockito.verify(peer).close();
      return;
    }
    Assertions.assertTrue(HiveCatalogCleanup.drop(manager, store, id, target, plugin));
    Mockito.verify(plugin)
        .onCatalogRemoval(any(), eq(Map.of("service", Set.of("/warehouse"))), any());
    Mockito.verify(peer, Mockito.times(3)).doWithSchemaOps(any());
    Mockito.verify(peer).close();
  }

  @Test
  void testPeerWarehouseChangeAfterSecondReadAbortsDrop() throws Exception {
    Mockito.when(plugin.requiresCatalogLocation()).thenReturn(true);
    CatalogWrapper target = wrapper("ml", "target", plugin);
    AuthorizationPlugin otherPlugin = Mockito.mock(AuthorizationPlugin.class);
    CatalogWrapper peer = wrapper("ml", "peer", otherPlugin);
    AtomicReference<String> peerWarehouse = new AtomicReference<>("/other");
    Mockito.doAnswer(call -> peerWarehouse.get()).when(peer).doWithSchemaOps(any());
    CatalogEntity targetEntity = target.catalog().entity();
    CatalogEntity peerEntity = peer.catalog().entity();
    Mockito.when(plugin.sharedCatalogLocationServices(any())).thenReturn(Set.of("service"));
    Mockito.when(manager.createWarehouseReader(peerEntity)).thenReturn(peer);
    BaseMetalake ml = metalake("ml");
    Mockito.when(store.list(Namespace.empty(), BaseMetalake.class, EntityType.METALAKE))
        .thenReturn(List.of(ml));
    List<CatalogEntity> snapshot = List.of(targetEntity, peerEntity);
    Mockito.when(store.list(Namespace.of("ml"), CatalogEntity.class, EntityType.CATALOG))
        .thenReturn(snapshot);
    Mockito.when(store.deleteCatalogWithCleanup(eq(id), eq(snapshot), any()))
        .thenAnswer(
            call -> {
              call.getArgument(2, Runnable.class).run();
              return true;
            });
    Mockito.when(plugin.onCatalogRemoval(any(), eq(Map.of("service", Set.of("/other"))), any()))
        .thenAnswer(
            call -> {
              // Simulate an out-of-band HMS default schema location change after the second read
              // and before/during the Ranger update.
              peerWarehouse.set("/warehouse");
              return true;
            });

    Assertions.assertThrows(
        OptimisticLockException.class,
        () -> HiveCatalogCleanup.drop(manager, store, id, target, plugin));
    Mockito.verify(peer, Mockito.times(3)).doWithSchemaOps(any());
    Mockito.verify(peer).close();
  }

  @ParameterizedTest
  @ValueSource(strings = {"shared", "legacyHadoop", "distinct", "unrelatedFileset", "storeFailure"})
  void testPluginlessHiveDropWithFilesetCatalogPublisher(String scenario) throws Exception {
    CatalogWrapper hiveTarget = wrapper("ml", "target", null);
    CatalogEntity hiveEntity = hiveTarget.catalog().entity();
    Mockito.when(hiveEntity.getProperties()).thenReturn(Map.of());
    Mockito.doReturn("hdfs://nn/warehouse").when(hiveTarget).doWithSchemaOps(any());

    AuthorizationPlugin filesPlugin = Mockito.mock(AuthorizationPlugin.class);
    CatalogWrapper filesWrapper = wrapper("ml", "files", filesPlugin);
    CatalogEntity filesEntity = filesWrapper.catalog().entity();
    Mockito.when(filesEntity.getType()).thenReturn(Catalog.Type.FILESET);
    Mockito.when(filesEntity.getProvider())
        .thenReturn(scenario.equals("legacyHadoop") ? "hadoop" : "fileset");
    Mockito.when(filesEntity.withCurrentProvider()).thenReturn(filesEntity);
    Mockito.when(filesEntity.getProperties())
        .thenReturn(
            Map.of(
                Catalog.AUTHORIZATION_PROVIDER,
                "ranger",
                "authorization.ranger.service.type",
                "HDFS"));
    Mockito.when(filesPlugin.requiresCatalogLocation()).thenReturn(true);
    Mockito.when(filesPlugin.sharedCatalogLocationServices(any())).thenReturn(Set.of("service"));
    Mockito.when(filesPlugin.onWarehouseRemoval(any(), any(), any())).thenCallRealMethod();
    Mockito.when(manager.createCatalogWrapper(filesEntity, null, false)).thenReturn(filesWrapper);

    SchemaEntity schema = Mockito.mock(SchemaEntity.class);
    Mockito.when(schema.name()).thenReturn("fs_schema");
    Mockito.when(schema.properties()).thenReturn(Map.of());
    FilesetEntity sharedFileset = Mockito.mock(FilesetEntity.class);
    Mockito.when(sharedFileset.storageLocations())
        .thenReturn(Map.of("default", "hdfs://nn/warehouse"));
    FilesetEntity otherFileset = Mockito.mock(FilesetEntity.class);
    Mockito.when(otherFileset.storageLocations()).thenReturn(Map.of("default", "hdfs://nn/other"));

    Namespace filesCatalogNs = Namespace.of("ml", "files");
    Namespace filesSchemaNs = Namespace.of("ml", "files", "fs_schema");
    if (scenario.equals("storeFailure")) {
      Mockito.when(store.list(filesCatalogNs, SchemaEntity.class, EntityType.SCHEMA))
          .thenThrow(new IOException("store unavailable"));
    } else if (scenario.equals("unrelatedFileset")) {
      Mockito.when(store.list(filesCatalogNs, SchemaEntity.class, EntityType.SCHEMA))
          .thenReturn(List.of());
    } else {
      Mockito.when(store.list(filesCatalogNs, SchemaEntity.class, EntityType.SCHEMA))
          .thenReturn(List.of(schema));
    }
    List<FilesetEntity> filesets =
        scenario.equals("shared") || scenario.equals("legacyHadoop")
            ? List.of(sharedFileset)
            : List.of(otherFileset);
    Mockito.when(store.list(filesSchemaNs, FilesetEntity.class, EntityType.FILESET))
        .thenReturn(filesets);

    List<CatalogEntity> snapshot = new ArrayList<>(List.of(hiveEntity, filesEntity));
    if (scenario.equals("unrelatedFileset")) {
      CatalogEntity pluginlessFileset = wrapper("ml", "plain_files", null).catalog().entity();
      Mockito.when(pluginlessFileset.getType()).thenReturn(Catalog.Type.FILESET);
      Mockito.when(pluginlessFileset.getProvider()).thenReturn("fileset");
      Mockito.when(pluginlessFileset.getProperties()).thenReturn(Map.of());
      snapshot.add(pluginlessFileset);
    }

    BaseMetalake ml = metalake("ml");
    Mockito.when(store.list(Namespace.empty(), BaseMetalake.class, EntityType.METALAKE))
        .thenReturn(List.of(ml));
    Mockito.when(store.list(id.namespace(), CatalogEntity.class, EntityType.CATALOG))
        .thenReturn(snapshot);
    Mockito.when(store.deleteCatalogWithCleanup(eq(id), eq(snapshot), any()))
        .thenAnswer(
            call -> {
              call.getArgument(2, Runnable.class).run();
              return true;
            });

    AtomicBoolean readFilesetGrantRetained = new AtomicBoolean(true);
    Mockito.when(filesPlugin.onCatalogRemoval(any(), any(), any()))
        .thenAnswer(
            call -> {
              Map<String, Set<String>> peers = call.getArgument(1);
              call.getArgument(2, Runnable.class).run();
              if (!peers.getOrDefault("service", Set.of()).contains("hdfs://nn/warehouse")) {
                readFilesetGrantRetained.set(false);
              }
              return true;
            });

    if (scenario.equals("storeFailure")) {
      Assertions.assertThrows(
          AuthorizationPluginException.class,
          () -> HiveCatalogCleanup.drop(manager, store, id, hiveTarget, null));
      Mockito.verify(filesPlugin, Mockito.never()).onCatalogRemoval(any(), any(), any());
      Assertions.assertTrue(readFilesetGrantRetained.get());
      Mockito.verify(filesWrapper).close();
      return;
    }

    Assertions.assertTrue(HiveCatalogCleanup.drop(manager, store, id, hiveTarget, null));
    if (scenario.equals("shared") || scenario.equals("legacyHadoop")) {
      Assertions.assertTrue(readFilesetGrantRetained.get());
      Mockito.verify(filesPlugin)
          .onCatalogRemoval(any(), eq(Map.of("service", Set.of("hdfs://nn/warehouse"))), any());
    } else if (scenario.equals("unrelatedFileset")) {
      Assertions.assertFalse(readFilesetGrantRetained.get());
      Mockito.verify(filesPlugin).onCatalogRemoval(any(), eq(Map.of()), any());
      Mockito.verify(store, Mockito.never())
          .list(
              eq(Namespace.of("ml", "plain_files")), eq(SchemaEntity.class), eq(EntityType.SCHEMA));
    } else {
      Assertions.assertFalse(readFilesetGrantRetained.get());
      Mockito.verify(filesPlugin)
          .onCatalogRemoval(any(), eq(Map.of("service", Set.of("hdfs://nn/other"))), any());
    }
    Mockito.verify(filesWrapper).close();
  }

  private BaseMetalake metalake(String name) {
    BaseMetalake metalake = Mockito.mock(BaseMetalake.class);
    Mockito.when(metalake.name()).thenReturn(name);
    return metalake;
  }

  private CatalogWrapper wrapper(String metalake, String name, AuthorizationPlugin authorization)
      throws Exception {
    CatalogWrapper wrapper = Mockito.mock(CatalogWrapper.class);
    BaseCatalog catalog = Mockito.mock(BaseCatalog.class);
    CatalogEntity entity = Mockito.mock(CatalogEntity.class);
    Mockito.when(entity.nameIdentifier()).thenReturn(NameIdentifier.of(metalake, name));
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
