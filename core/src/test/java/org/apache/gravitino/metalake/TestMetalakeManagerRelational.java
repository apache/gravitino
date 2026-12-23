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
package org.apache.gravitino.metalake;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.cache.NoOpsCache;
import org.apache.gravitino.catalog.CatalogDispatcher;
import org.apache.gravitino.exceptions.NonEmptyEntityException;
import org.apache.gravitino.exceptions.NonEmptyMetalakeException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.RelationalEntityStore;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.Mockito;

/** Tests metalake deletion through the manager against each relational backend. */
public class TestMetalakeManagerRelational extends TestJDBCBackend {

  private static final String METALAKE = "metalake_drop_race";

  private LockManager previousLockManager;
  private RelationalEntityStore store;
  private MetalakeManager manager;

  @BeforeEach
  void setUpManager() throws IllegalAccessException {
    Config config = Mockito.mock(Config.class);
    Mockito.when(config.get(Configs.TREE_LOCK_MAX_NODE_IN_MEMORY)).thenReturn(100000L);
    Mockito.when(config.get(Configs.TREE_LOCK_MIN_NODE_IN_MEMORY)).thenReturn(1000L);
    Mockito.when(config.get(Configs.TREE_LOCK_CLEAN_INTERVAL)).thenReturn(36000L);
    previousLockManager = GravitinoEnv.getInstance().lockManager();
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);

    store = Mockito.spy(new RelationalEntityStore());
    FieldUtils.writeField(store, "backend", backend, true);
    FieldUtils.writeField(store, "cache", new NoOpsCache(config), true);
    manager = new MetalakeManager(store, new RandomIdGenerator());
  }

  @AfterEach
  void restoreLockManager() throws IllegalAccessException {
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", previousLockManager, true);
  }

  @TestTemplate
  void testConcurrentWarehouseDropsRevalidateBeforeCleanup() throws Exception {
    createAndInsertMakeLake(METALAKE);
    String otherMetalake = METALAKE + "_other";
    createAndInsertMakeLake(otherMetalake);
    Namespace ns = Namespace.of(METALAKE);
    Namespace otherNs = Namespace.of(otherMetalake);
    CatalogEntity first =
        createCatalog(RandomIdGenerator.INSTANCE.nextId(), ns, "first", AUDIT_INFO);
    CatalogEntity last = createCatalog(RandomIdGenerator.INSTANCE.nextId(), ns, "last", AUDIT_INFO);
    CatalogEntity crossMetalake =
        createCatalog(RandomIdGenerator.INSTANCE.nextId(), otherNs, "peer", AUDIT_INFO);
    backend.insert(first, false);
    backend.insert(last, false);
    List<CatalogEntity> both = store.list(ns, CatalogEntity.class, EntityType.CATALOG);
    Runnable cleanup = Mockito.mock(Runnable.class);
    // A catalog inserted in another metalake must invalidate the cross-metalake snapshot.
    backend.insert(crossMetalake, false);
    assertThrows(
        OptimisticLockException.class,
        () -> store.deleteCatalogWithCleanup(first.nameIdentifier(), both, cleanup));
    Mockito.verifyNoInteractions(cleanup);

    List<CatalogEntity> allThree =
        List.of(
            backend.get(first.nameIdentifier(), EntityType.CATALOG),
            backend.get(last.nameIdentifier(), EntityType.CATALOG),
            backend.get(crossMetalake.nameIdentifier(), EntityType.CATALOG));
    assertTrue(store.deleteCatalogWithCleanup(first.nameIdentifier(), allThree, () -> {}));
    assertThrows(
        OptimisticLockException.class,
        () -> store.deleteCatalogWithCleanup(last.nameIdentifier(), allThree, cleanup));
    Mockito.verifyNoInteractions(cleanup);
    List<CatalogEntity> remaining =
        List.of(
            backend.get(last.nameIdentifier(), EntityType.CATALOG),
            backend.get(crossMetalake.nameIdentifier(), EntityType.CATALOG));
    Mockito.doThrow(new IllegalStateException()).doNothing().when(cleanup).run();
    assertThrows(
        IllegalStateException.class,
        () -> store.deleteCatalogWithCleanup(last.nameIdentifier(), remaining, cleanup));
    assertTrue(store.deleteCatalogWithCleanup(last.nameIdentifier(), remaining, cleanup));
    assertTrue(store.list(ns, CatalogEntity.class, EntityType.CATALOG).isEmpty());
    assertTrue(backend.exists(crossMetalake.nameIdentifier(), EntityType.CATALOG));
  }

  @TestTemplate
  void testConcurrentNewMetalakeAndCatalogFencedDuringCleanup() throws Exception {
    createAndInsertMakeLake(METALAKE);
    Namespace ns = Namespace.of(METALAKE);
    CatalogEntity target =
        createCatalog(RandomIdGenerator.INSTANCE.nextId(), ns, "target", AUDIT_INFO);
    backend.insert(target, false);
    List<CatalogEntity> snapshot = store.list(ns, CatalogEntity.class, EntityType.CATALOG);

    String lateMetalakeName = METALAKE + "_late";
    CatalogEntity lateCatalog =
        createCatalog(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(lateMetalakeName),
            "late_hive",
            AUDIT_INFO);

    CountDownLatch cleanupEntered = new CountDownLatch(1);
    CountDownLatch releaseCleanup = new CountDownLatch(1);
    CountDownLatch metalakeCreated = new CountDownLatch(1);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> creator =
          executor.submit(
              () -> {
                try {
                  assertTrue(cleanupEntered.await(10, TimeUnit.SECONDS));
                  createAndInsertMakeLake(lateMetalakeName);
                  metalakeCreated.countDown();
                  backend.insert(lateCatalog, false);
                } catch (Exception e) {
                  throw new RuntimeException(e);
                }
              });

      assertTrue(
          store.deleteCatalogWithCleanup(
              target.nameIdentifier(),
              snapshot,
              () -> {
                cleanupEntered.countDown();
                try {
                  // Metalake creation must block on the anchor metalake lock while cleanup runs.
                  assertFalse(metalakeCreated.await(300, TimeUnit.MILLISECONDS));
                  releaseCleanup.countDown();
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new RuntimeException(e);
                }
              }));

      assertTrue(releaseCleanup.await(5, TimeUnit.SECONDS));
      creator.get(15, TimeUnit.SECONDS);
      assertFalse(backend.exists(target.nameIdentifier(), EntityType.CATALOG));
      assertTrue(backend.exists(lateCatalog.nameIdentifier(), EntityType.CATALOG));
    } finally {
      executor.shutdownNow();
    }
  }

  @TestTemplate
  void testNonForceDropPreservesCatalogCreatedAfterEmptyCheck() throws Exception {
    BaseMetalake metalake = createAndInsertMakeLake(METALAKE);
    NameIdentifier ident = metalake.nameIdentifier();
    manager.disableMetalake(ident);
    CatalogEntity catalog =
        createCatalog(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE),
            "late_catalog",
            AUDIT_INFO);

    Mockito.doAnswer(
            invocation -> {
              List<?> observed = (List<?>) invocation.callRealMethod();
              assertTrue(observed.isEmpty());
              // Model a second server committing after the manager's empty snapshot. It does
              // not share the first server's tree lock or entity cache.
              backend.insert(catalog, false);
              return observed;
            })
        .when(store)
        .list(Namespace.of(METALAKE), CatalogEntity.class, EntityType.CATALOG);

    NonEmptyMetalakeException failure =
        assertThrows(NonEmptyMetalakeException.class, () -> manager.dropMetalake(ident, false));
    assertTrue(failure.getMessage().contains(METALAKE));
    assertTrue(failure.getMessage().contains("force"));
    assertInstanceOf(NonEmptyEntityException.class, failure.getCause());
    assertEquals(metalake.id(), backend.<BaseMetalake>get(ident, EntityType.METALAKE).id());
    assertEquals(catalog, backend.<CatalogEntity>get(catalog.nameIdentifier(), EntityType.CATALOG));
    assertFalse(MetalakeManager.metalakeInUse(store, ident));
  }

  @TestTemplate
  void testForceDropPreservesCatalogCommittedAfterLastCheck() throws Exception {
    BaseMetalake metalake = createAndInsertMakeLake(METALAKE);
    NameIdentifier ident = metalake.nameIdentifier();
    CatalogEntity late =
        createCatalog(
            RandomIdGenerator.INSTANCE.nextId(), Namespace.of(METALAKE), "concurrent", AUDIT_INFO);
    CatalogDispatcher catalogs = Mockito.mock(CatalogDispatcher.class);
    MetalakeManager forceDrop = new MetalakeManager(store, new RandomIdGenerator(), catalogs);
    Mockito.doAnswer(
            call -> {
              // A peer commits after the last list but before the parent row is locked.
              backend.insert(late, false);
              return call.callRealMethod();
            })
        .when(store)
        .delete(Mockito.eq(ident), Mockito.eq(EntityType.METALAKE), Mockito.anyBoolean());
    NonEmptyMetalakeException failure =
        assertThrows(NonEmptyMetalakeException.class, () -> forceDrop.dropMetalake(ident, true));
    assertInstanceOf(NonEmptyEntityException.class, failure.getCause());
    assertEquals(metalake.id(), backend.<BaseMetalake>get(ident, EntityType.METALAKE).id());
    assertEquals(late, backend.<CatalogEntity>get(late.nameIdentifier(), EntityType.CATALOG));
    Mockito.verifyNoInteractions(catalogs);
  }

  @TestTemplate
  void testNonForceDropRejectsExistingCatalog() throws Exception {
    BaseMetalake metalake = createAndInsertMakeLake(METALAKE);
    manager.disableMetalake(metalake.nameIdentifier());
    CatalogEntity catalog = createAndInsertCatalog(METALAKE, "existing_catalog");

    assertThrows(
        NonEmptyMetalakeException.class,
        () -> manager.dropMetalake(metalake.nameIdentifier(), false));
    assertEquals(catalog, backend.<CatalogEntity>get(catalog.nameIdentifier(), EntityType.CATALOG));
    assertEquals(
        metalake.id(),
        backend.<BaseMetalake>get(metalake.nameIdentifier(), EntityType.METALAKE).id());
  }

  @TestTemplate
  void testNonForceDropEmptyMetalakeAndRepeat() throws Exception {
    BaseMetalake metalake = createAndInsertMakeLake(METALAKE);
    NameIdentifier ident = metalake.nameIdentifier();
    manager.disableMetalake(ident);

    assertTrue(manager.dropMetalake(ident, false));
    assertFalse(backend.exists(ident, EntityType.METALAKE));
    assertFalse(manager.dropMetalake(ident, false));
  }
}
