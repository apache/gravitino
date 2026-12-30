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
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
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
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.lock.TreeLockUtils;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.RelationalEntityStore;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.service.CatalogMetaService;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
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
  void testPublisherCreatedAfterLocalEnumerationBlocksPlainDrop() throws Exception {
    createAndInsertMakeLake(METALAKE);
    CatalogEntity target =
        createCatalog(
            RandomIdGenerator.INSTANCE.nextId(), Namespace.of(METALAKE), "target", AUDIT_INFO);
    backend.insert(target, false);
    List<CatalogEntity> local =
        store.list(target.namespace(), CatalogEntity.class, EntityType.CATALOG);
    CatalogEntity publisher = hiveCatalog(METALAKE, "publisher");
    Runnable cleanup = Mockito.mock(Runnable.class);
    assertThrows(
        OptimisticLockException.class,
        () -> store.deleteCatalogIfUnchanged(target.nameIdentifier(), local, cleanup));
    assertTrue(backend.exists(target.nameIdentifier(), EntityType.CATALOG));
    Mockito.verifyNoInteractions(cleanup);
    backend.delete(publisher.nameIdentifier(), EntityType.CATALOG, true);
    assertTrue(store.deleteCatalogIfUnchanged(target.nameIdentifier(), local, cleanup));
    Mockito.verify(cleanup).run();
  }

  @TestTemplate
  void testNewMetalakeWinsAfterEnumeration() throws Exception {
    createAndInsertMakeLake(METALAKE);
    CatalogEntity target = hiveCatalog(METALAKE, "target");
    Runnable cleanup = Mockito.mock(Runnable.class);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    SessionUtils.beginTransaction();
    try {
      // Enumerate the parents during preflight, then let a second
      // session commit both rows before cleanup acquires its first parent lock.
      assertEquals(
          1,
          SessionUtils.getWithoutCommit(
                  MetalakeMetaMapper.class, mapper -> mapper.listMetalakePOs())
              .size());
      CatalogEntity peer =
          executor
              .submit(
                  () -> {
                    createAndInsertMakeLake("new_ml");
                    return hiveCatalog("new_ml", "peer");
                  })
              .get(15, TimeUnit.SECONDS);
      assertThrows(
          OptimisticLockException.class,
          () -> store.deleteCatalogWithCleanup(target.nameIdentifier(), List.of(target), cleanup));
      Mockito.verifyNoInteractions(cleanup);
      assertTrue(backend.exists(peer.nameIdentifier(), EntityType.CATALOG));
    } finally {
      SessionUtils.rollbackTransaction();
      executor.shutdownNow();
    }
  }

  @TestTemplate
  void testWarehouseCleanupFencesNewMetalakeAndLateGrant() throws Exception {
    createAndInsertMakeLake(METALAKE);
    CatalogEntity target = hiveCatalog(METALAKE, "target");
    CatalogEntity peer = hiveCatalog(METALAKE, "peer");
    AtomicBoolean published = new AtomicBoolean();
    CountDownLatch started = new CountDownLatch(3);
    ExecutorService executor = Executors.newFixedThreadPool(3);
    try {
      Future<CatalogEntity> creation;
      Future<?> callback;
      Future<?> schemaChange;
      SessionUtils.beginTransaction();
      try {
        // Hold the actual cleanup locks across the interval from the locked HMS read to
        // Ranger mutation. A callback can start here even for an already committed grant.
        CatalogMetaService.getInstance()
            .lockCatalogSnapshot(target.nameIdentifier(), List.of(target, peer));
        creation =
            executor.submit(
                () -> {
                  started.countDown();
                  createAndInsertMakeLake("new_ml");
                  return hiveCatalog("new_ml", "other");
                });
        callback =
            executor.submit(
                () -> {
                  started.countDown();
                  store.withWarehouseChange(peer, () -> published.getAndSet(true));
                });
        schemaChange =
            executor.submit(
                () -> {
                  started.countDown();
                  return store.withWarehouseSchemaChange(peer, () -> "moved");
                });
        assertTrue(started.await(10, TimeUnit.SECONDS));
        assertThrows(TimeoutException.class, () -> creation.get(250, TimeUnit.MILLISECONDS));
        assertThrows(TimeoutException.class, () -> callback.get(250, TimeUnit.MILLISECONDS));
        assertThrows(TimeoutException.class, () -> schemaChange.get(250, TimeUnit.MILLISECONDS));
        assertFalse(published.get());
      } finally {
        SessionUtils.rollbackTransaction();
      }
      assertTrue(
          backend.exists(creation.get(15, TimeUnit.SECONDS).nameIdentifier(), EntityType.CATALOG));
      assertEquals("moved", schemaChange.get(15, TimeUnit.SECONDS));
      callback.get(15, TimeUnit.SECONDS);
      assertTrue(published.get());
    } finally {
      executor.shutdownNow();
    }
  }

  @TestTemplate
  void testCallbackCanResolvePathsWhileCatalogWriterFinishes() throws Exception {
    createAndInsertMakeLake(METALAKE);
    CatalogEntity peer = hiveCatalog(METALAKE, "peer");
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch writing = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<String> callback =
          executor.submit(
              () ->
                  store.withWarehouseChange(
                      peer,
                      () -> {
                        entered.countDown();
                        try {
                          assertTrue(writing.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                          throw new AssertionError(e);
                        }
                        return TreeLockUtils.doWithTreeLock(
                            peer.nameIdentifier(), LockType.READ, () -> "resolved");
                      }));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      Future<?> writer =
          executor.submit(
              () ->
                  TreeLockUtils.doWithTreeLock(
                      peer.nameIdentifier(),
                      LockType.WRITE,
                      () -> {
                        writing.countDown();
                        assertEquals(
                            "altered", store.withWarehouseSchemaChange(peer, () -> "altered"));
                        backend.update(
                            peer.nameIdentifier(),
                            EntityType.CATALOG,
                            e -> peer.toBuilder().withComment("updated").build());
                        return null;
                      }));
      writer.get(10, TimeUnit.SECONDS);
      assertEquals("resolved", callback.get(10, TimeUnit.SECONDS));
      CatalogEntity updated = backend.get(peer.nameIdentifier(), EntityType.CATALOG);
      assertEquals("updated", updated.getComment());
    } finally {
      executor.shutdownNow();
    }
  }

  @TestTemplate
  void testLegacyFilesetPublisherUsesTheLoadedProvider() throws Exception {
    createAndInsertMakeLake(METALAKE);
    CatalogEntity legacy =
        CatalogEntity.builder()
            .withName("legacy")
            .withNamespace(Namespace.of(METALAKE))
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withType(Catalog.Type.FILESET)
            .withProvider("hadoop")
            .withComment("")
            .withProperties(Map.of(Catalog.AUTHORIZATION_PROVIDER, "ranger"))
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(legacy, false);
    CatalogEntity stored = backend.get(legacy.nameIdentifier(), EntityType.CATALOG);
    CatalogEntity loaded = stored.withCurrentProvider();
    assertEquals("fileset", loaded.getProvider());
    assertEquals("hadoop", stored.getProvider());
    assertEquals("published", store.withWarehouseChange(loaded, () -> "published"));
    CatalogEntity stale = loaded.toBuilder().withProperties(Map.of()).build();
    assertThrows(
        OptimisticLockException.class, () -> store.withWarehouseChange(stale, () -> "stale"));
  }

  @TestTemplate
  void testDelayedCallbackCannotPublishForRecreatedCatalog() throws Exception {
    createAndInsertMakeLake(METALAKE);
    CatalogEntity original = hiveCatalog(METALAKE, "target");
    assertTrue(
        store.deleteCatalogWithCleanup(original.nameIdentifier(), List.of(original), () -> {}));
    CatalogEntity replacement = hiveCatalog(METALAKE, "target");
    Supplier<Boolean> publish = Mockito.mock(Supplier.class);
    Mockito.when(publish.get()).thenReturn(true);
    assertThrows(OptimisticLockException.class, () -> store.withWarehouseChange(original, publish));
    Mockito.verifyNoInteractions(publish);
    assertEquals(Boolean.TRUE, store.withWarehouseChange(replacement, publish));
    Mockito.verify(publish).get();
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

  private CatalogEntity hiveCatalog(String metalake, String name) throws Exception {
    CatalogEntity catalog =
        CatalogEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(name)
            .withNamespace(Namespace.of(metalake))
            .withType(Catalog.Type.RELATIONAL)
            .withProvider("hive")
            .withComment("")
            .withAuditInfo(AUDIT_INFO)
            .withProperties(
                Map.of(
                    Catalog.AUTHORIZATION_PROVIDER,
                    "ranger",
                    "authorization.ranger.service.type",
                    "HDFS",
                    "authorization.ranger.service.name",
                    "shared",
                    "authorization.ranger.admin.url",
                    "http://ranger"))
            .build();
    backend.insert(catalog, false);
    return backend.get(catalog.nameIdentifier(), EntityType.CATALOG);
  }
}
