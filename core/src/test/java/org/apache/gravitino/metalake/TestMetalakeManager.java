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

import static org.apache.gravitino.Configs.TREE_LOCK_CLEAN_INTERVAL;
import static org.apache.gravitino.Configs.TREE_LOCK_MAX_NODE_IN_MEMORY;
import static org.apache.gravitino.Configs.TREE_LOCK_MIN_NODE_IN_MEMORY;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doReturn;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetalakeChange;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.auth.AuthConstants;
import org.apache.gravitino.authorization.MetadataObjectChange;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.CatalogNormalizeDispatcher;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.exceptions.AuthorizationPluginException;
import org.apache.gravitino.exceptions.MetalakeAlreadyExistsException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NonEmptyMetalakeException;
import org.apache.gravitino.hook.CatalogHookDispatcher;
import org.apache.gravitino.listener.CatalogEventDispatcher;
import org.apache.gravitino.listener.EventBus;
import org.apache.gravitino.listener.api.event.DropCatalogEvent;
import org.apache.gravitino.listener.api.event.DropCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.DropCatalogPreEvent;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.memory.TestMemoryEntityStore;
import org.apache.gravitino.storage.memory.TestMemoryEntityStore.InMemoryEntityStore;
import org.apache.gravitino.utils.PrincipalUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

public class TestMetalakeManager {

  private static MetalakeManager metalakeManager;

  private static EntityStore entityStore;

  private static Config config;

  @BeforeAll
  public static void setUp() throws IllegalAccessException {
    config = Mockito.mock(Config.class);

    doReturn(100000L).when(config).get(TREE_LOCK_MAX_NODE_IN_MEMORY);
    doReturn(1000L).when(config).get(TREE_LOCK_MIN_NODE_IN_MEMORY);
    doReturn(36000L).when(config).get(TREE_LOCK_CLEAN_INTERVAL);

    entityStore = new TestMemoryEntityStore.InMemoryEntityStore();
    entityStore.initialize(config);

    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);
    metalakeManager = new MetalakeManager(entityStore, new RandomIdGenerator());
  }

  @AfterAll
  public static void tearDown() throws IOException {
    if (entityStore != null) {
      entityStore.close();
      entityStore = null;
    }
  }

  @Test
  public void testCreateMetalake() {
    NameIdentifier ident = NameIdentifier.of("test1");
    Map<String, String> props = ImmutableMap.of("key1", "value1");

    BaseMetalake metalake = metalakeManager.createMetalake(ident, "comment", props);
    Assertions.assertEquals("test1", metalake.name());
    Assertions.assertEquals("comment", metalake.comment());
    testProperties(props, metalake.properties());

    // Test with MetalakeAlreadyExistsException
    Assertions.assertThrows(
        MetalakeAlreadyExistsException.class,
        () -> metalakeManager.createMetalake(ident, "comment", props));
  }

  @Test
  public void testListMetalakes() {
    NameIdentifier ident1 = NameIdentifier.of("test11");
    NameIdentifier ident2 = NameIdentifier.of("test12");
    Map<String, String> props = ImmutableMap.of("key1", "value1");

    metalakeManager.createMetalake(ident1, "comment", props);
    BaseMetalake metalake1 = metalakeManager.loadMetalake(ident1);
    metalakeManager.createMetalake(ident2, "comment", props);
    BaseMetalake metalake2 = metalakeManager.loadMetalake(ident2);

    Set<BaseMetalake> metalakes = Sets.newHashSet(metalakeManager.listMetalakes());
    Assertions.assertTrue(metalakes.contains(metalake1));
    Assertions.assertTrue(metalakes.contains(metalake2));
  }

  @Test
  public void testLoadMetalake() {
    NameIdentifier ident = NameIdentifier.of("test21");
    Map<String, String> props = ImmutableMap.of("key1", "value1");

    BaseMetalake metalake = metalakeManager.createMetalake(ident, "comment", props);
    Assertions.assertEquals("test21", metalake.name());
    Assertions.assertEquals("comment", metalake.comment());
    testProperties(props, metalake.properties());

    BaseMetalake loadedMetalake = metalakeManager.loadMetalake(ident);
    Assertions.assertEquals("test21", loadedMetalake.name());
    Assertions.assertEquals("comment", loadedMetalake.comment());
    testProperties(props, loadedMetalake.properties());

    // Test with NoSuchMetalakeException
    NameIdentifier id = NameIdentifier.of("test3");
    Throwable exception =
        Assertions.assertThrows(
            NoSuchMetalakeException.class, () -> metalakeManager.loadMetalake(id));
    Assertions.assertTrue(exception.getMessage().contains("Metalake test3 does not exist"));
  }

  @Test
  public void testAlterMetalake() throws Exception {
    NameIdentifier ident = NameIdentifier.of("test31");
    Map<String, String> props = ImmutableMap.of("key1", "value1");

    BaseMetalake metalake = metalakeManager.createMetalake(ident, "comment", props);
    Assertions.assertEquals("test31", metalake.name());
    Assertions.assertEquals("comment", metalake.comment());
    testProperties(props, metalake.properties());

    // Test alter name;
    MetalakeChange change = MetalakeChange.rename("test32");
    BaseMetalake alteredMetalake = metalakeManager.alterMetalake(ident, change);
    Assertions.assertEquals("test32", alteredMetalake.name());
    Assertions.assertEquals("comment", alteredMetalake.comment());
    testProperties(props, alteredMetalake.properties());

    // Test alter comment;
    NameIdentifier ident1 = NameIdentifier.of("test32");
    MetalakeChange change1 = MetalakeChange.updateComment("comment2");
    BaseMetalake alteredMetalake1 = metalakeManager.alterMetalake(ident1, change1);
    Assertions.assertEquals("test32", alteredMetalake1.name());
    Assertions.assertEquals("comment2", alteredMetalake1.comment());
    testProperties(props, alteredMetalake1.properties());

    // test alter properties;
    MetalakeChange change2 = MetalakeChange.setProperty("key2", "value2");
    MetalakeChange change3 = MetalakeChange.setProperty("key3", "value3");
    MetalakeChange change4 = MetalakeChange.removeProperty("key3");

    BaseMetalake alteredMetalake2 =
        metalakeManager.alterMetalake(ident1, change2, change3, change4);
    Assertions.assertEquals("test32", alteredMetalake2.name());
    Assertions.assertEquals("comment2", alteredMetalake2.comment());
    Map<String, String> expectedProps = ImmutableMap.of("key1", "value1", "key2", "value2");
    testProperties(expectedProps, alteredMetalake2.properties());

    // Test with NoSuchMetalakeException
    NameIdentifier id = NameIdentifier.of("test3");
    Throwable exception =
        Assertions.assertThrows(
            NoSuchMetalakeException.class, () -> metalakeManager.alterMetalake(id, change));
    Assertions.assertTrue(exception.getMessage().contains("Metalake test3 does not exist"));

    // Test the audit info
    UserPrincipal userPrincipal = new UserPrincipal("test");
    MetalakeChange change5 = MetalakeChange.setProperty("key5", "value5");
    alteredMetalake =
        PrincipalUtils.doAs(userPrincipal, () -> metalakeManager.alterMetalake(ident1, change5));
    Assertions.assertEquals(userPrincipal.getName(), alteredMetalake.auditInfo().lastModifier());
    Assertions.assertEquals(AuthConstants.ANONYMOUS_USER, alteredMetalake.auditInfo().creator());
  }

  @Test
  public void testDropMetalake() {
    NameIdentifier ident = NameIdentifier.of("test41");
    Map<String, String> props = ImmutableMap.of("key1", "value1");

    BaseMetalake metalake = metalakeManager.createMetalake(ident, "comment", props);
    Assertions.assertEquals("test41", metalake.name());
    Assertions.assertEquals("comment", metalake.comment());
    testProperties(props, metalake.properties());

    metalakeManager.disableMetalake(ident);
    boolean dropped = metalakeManager.dropMetalake(ident);
    Assertions.assertTrue(dropped, "metalake should be dropped");

    // Test with NoSuchMetalakeException
    NameIdentifier ident1 = NameIdentifier.of("test42");
    boolean dropped1 = metalakeManager.dropMetalake(ident1);
    Assertions.assertFalse(dropped1, "metalake should be non-existent");
  }

  @Test
  public void testDropMetalakeReturnsFalseWhenConcurrentDeleteWins() throws IOException {
    InMemoryEntityStore store = Mockito.spy(new InMemoryEntityStore());
    store.initialize(config);
    MetalakeManager manager = new MetalakeManager(store, new RandomIdGenerator());
    NameIdentifier ident = NameIdentifier.of("concurrently_deleted_metalake");
    manager.createMetalake(ident, "comment", ImmutableMap.of());
    Mockito.doThrow(
            new NoSuchEntityException(
                NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE, "metalake", ident.toString()))
        .when(store)
        .delete(ident, EntityType.METALAKE, true);

    Assertions.assertFalse(manager.dropMetalake(ident, true));
    store.close();
  }

  @Test
  public void testListInUseMetalakes() {
    // Create some metalakes with different in-use status
    NameIdentifier ident1 = NameIdentifier.of("metalake1");
    NameIdentifier ident2 = NameIdentifier.of("metalake2");
    NameIdentifier ident3 = NameIdentifier.of("metalake3");

    // Create metalakes - by default they should be in-use (PROPERTY_IN_USE defaults to true)
    metalakeManager.createMetalake(ident1, "comment1", ImmutableMap.of());
    metalakeManager.createMetalake(ident2, "comment2", ImmutableMap.of());
    metalakeManager.createMetalake(ident3, "comment3", ImmutableMap.of());

    // Disable metalake2
    metalakeManager.disableMetalake(ident2);

    // List in-use metalakes
    List<String> inUseMetalakes = MetalakeManager.listInUseMetalakes(entityStore);

    // Should contain metalake1 and metalake3, but not metalake2
    Assertions.assertTrue(inUseMetalakes.contains("metalake1"));
    Assertions.assertFalse(inUseMetalakes.contains("metalake2"));
    Assertions.assertTrue(inUseMetalakes.contains("metalake3"));

    // Cleanup
    metalakeManager.dropMetalake(ident1, true);
    metalakeManager.dropMetalake(ident2, true);
    metalakeManager.dropMetalake(ident3, true);
  }

  @Test
  public void testForceDropMetalakeClosesCachedCatalogs() throws Exception {
    // Dropping a metalake must release the resources of its catalogs (for example JDBC
    // connection pools) exactly as dropping each catalog does, instead of leaving the cached
    // catalog instances alive until cache expiry.
    Config catalogConfig = new Config(false) {};
    catalogConfig.set(Configs.CATALOG_LOAD_ISOLATED, false);
    InMemoryEntityStore store = new InMemoryEntityStore();
    store.initialize(catalogConfig);
    CatalogManager catalogManager =
        new CatalogManager(
            catalogConfig, store, new RandomIdGenerator(), new SecretManager(catalogConfig));
    MetalakeManager manager = new MetalakeManager(store, new RandomIdGenerator(), catalogManager);

    NameIdentifier metalakeIdent = NameIdentifier.of("force_drop_closes_catalogs_ml");
    manager.createMetalake(metalakeIdent, "comment", ImmutableMap.of());
    NameIdentifier catalogIdent = NameIdentifier.of(metalakeIdent.name(), "cached_catalog");
    catalogManager.createCatalog(
        catalogIdent,
        Catalog.Type.RELATIONAL,
        "test",
        "comment",
        ImmutableMap.of(
            "provider", "test", "key1", "value1", "key2", "value2", "key5-1", "value3"));
    // createCatalog caches the wrapper; loadCatalog keeps it warm the same way a schema listing
    // against the catalog would.
    catalogManager.loadCatalog(catalogIdent);
    CatalogManager.CatalogWrapper wrapper =
        catalogManager.getCatalogCache().getIfPresent(catalogIdent);
    Assertions.assertNotNull(wrapper);
    Assertions.assertNotNull(wrapper.catalog());

    Assertions.assertTrue(manager.dropMetalake(metalakeIdent, true));

    Assertions.assertNull(catalogManager.getCatalogCache().getIfPresent(catalogIdent));
    Assertions.assertFalse(store.exists(catalogIdent, Entity.EntityType.CATALOG));
    // The cache removal listener retires the wrapper asynchronously; once cleaned up, the wrapper
    // drops its catalog reference.
    await().atMost(10, TimeUnit.SECONDS).until(() -> wrapper.catalog() == null);

    catalogManager.close();
    store.close();
  }

  @Test
  public void testForceDropMetalakeAfterDisableDropsLeftoverCatalogs() throws Exception {
    // Mirrors IT tearDown: disableMetalake then dropMetalake(force=true) while a catalog entity
    // may still remain. CatalogManager.dropCatalog requires metalake-in-use on the catalog.
    InMemoryEntityStore store = new InMemoryEntityStore();
    store.initialize(config);
    CatalogManager catalogManager = Mockito.mock(CatalogManager.class);
    Mockito.when(catalogManager.dropCatalog(Mockito.any(NameIdentifier.class), Mockito.eq(true)))
        .thenAnswer(call -> store.delete(call.getArgument(0), EntityType.CATALOG, true));
    Mockito.doNothing()
        .when(catalogManager)
        .setMetalakeInUseStatus(Mockito.any(NameIdentifier.class), Mockito.anyBoolean());

    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);
    MetalakeManager manager = new MetalakeManager(store, new RandomIdGenerator(), catalogManager);

    NameIdentifier metalakeIdent = NameIdentifier.of("force_drop_leftover_ml");
    manager.createMetalake(metalakeIdent, "comment", ImmutableMap.of());
    store.put(
        CatalogEntity.builder()
            .withId(99L)
            .withName("leftover_catalog")
            .withNamespace(Namespace.of(metalakeIdent.name()))
            .withType(Catalog.Type.RELATIONAL)
            .withProvider("test")
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .build(),
        true);

    manager.disableMetalake(metalakeIdent);
    Assertions.assertTrue(manager.dropMetalake(metalakeIdent, true));
    Mockito.verify(catalogManager)
        .dropCatalog(NameIdentifier.of(metalakeIdent.name(), "leftover_catalog"), true);

    store.close();
  }

  @Test
  public void testFailedForceDropKeepsDisabledMetalakeDisabled() throws Exception {
    CatalogManager catalogManager = Mockito.mock(CatalogManager.class);
    Object originalEnvCatalogManager =
        FieldUtils.readField(GravitinoEnv.getInstance(), "catalogManager", true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);
    try {
      MetalakeManager manager =
          new MetalakeManager(entityStore, new RandomIdGenerator(), catalogManager);
      NameIdentifier ident = NameIdentifier.of("metalake_force_drop_failure");
      manager.createMetalake(ident, "comment", ImmutableMap.of());
      manager.disableMetalake(ident);
      Assertions.assertFalse(MetalakeManager.metalakeInUse(entityStore, ident));

      entityStore.put(
          CatalogEntity.builder()
              .withId(new RandomIdGenerator().nextId())
              .withName("catalog1")
              .withNamespace(Namespace.of(ident.name()))
              .withType(Catalog.Type.RELATIONAL)
              .withProvider("hive")
              .withAuditInfo(
                  AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
              .build(),
          false);

      Mockito.doThrow(new RuntimeException("catalog drop failed"))
          .when(catalogManager)
          .dropCatalog(Mockito.any(), Mockito.anyBoolean());

      Assertions.assertThrows(RuntimeException.class, () -> manager.dropMetalake(ident, true));

      // A failed force drop must not leave a user-disabled metalake re-enabled.
      Assertions.assertFalse(
          MetalakeManager.metalakeInUse(entityStore, ident),
          "failed force drop must keep the user-disabled metalake disabled");
      Assertions.assertTrue(entityStore.exists(ident, EntityType.METALAKE));
      Assertions.assertTrue(
          entityStore.exists(NameIdentifier.of(ident.name(), "catalog1"), EntityType.CATALOG));
    } finally {
      FieldUtils.writeField(
          GravitinoEnv.getInstance(), "catalogManager", originalEnvCatalogManager, true);
    }
  }

  @Test
  public void testForceDropRestoresDisabledMetalakeWhenDeleteFails() throws Exception {
    CatalogManager catalogManager = Mockito.mock(CatalogManager.class);
    Object originalEnvCatalogManager =
        FieldUtils.readField(GravitinoEnv.getInstance(), "catalogManager", true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);
    try {
      EntityStore spyStore = Mockito.spy(entityStore);
      MetalakeManager manager =
          new MetalakeManager(spyStore, new RandomIdGenerator(), catalogManager);
      NameIdentifier ident = NameIdentifier.of("metalake_force_drop_delete_failure");
      manager.createMetalake(ident, "comment", ImmutableMap.of());
      manager.disableMetalake(ident);
      Assertions.assertFalse(MetalakeManager.metalakeInUse(spyStore, ident));

      // No catalogs, so phase-1 catalog cleanup succeeds and re-enables the metalake; make the
      // phase-2 metalake delete fail so the temporary enable outlives the cleanup handler.
      Mockito.doThrow(new IOException("metalake delete failed"))
          .when(spyStore)
          .delete(ident, EntityType.METALAKE, false);

      Assertions.assertThrows(RuntimeException.class, () -> manager.dropMetalake(ident, true));

      Assertions.assertFalse(
          MetalakeManager.metalakeInUse(spyStore, ident),
          "a force drop whose metalake delete fails must keep the user-disabled metalake disabled");
    } finally {
      FieldUtils.writeField(
          GravitinoEnv.getInstance(), "catalogManager", originalEnvCatalogManager, true);
    }
  }

  @Test
  public void testFailedForceDropDoesNotDisableMetalakeItDidNotEnable() throws Exception {
    CatalogManager catalogManager = Mockito.mock(CatalogManager.class);
    Object originalEnvCatalogManager =
        FieldUtils.readField(GravitinoEnv.getInstance(), "catalogManager", true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);
    try {
      MetalakeManager manager =
          new MetalakeManager(entityStore, new RandomIdGenerator(), catalogManager);
      NameIdentifier ident = NameIdentifier.of("metalake_force_drop_already_enabled");
      manager.createMetalake(ident, "comment", ImmutableMap.of());
      // Left enabled: this stands in for a metalake a concurrent user has enabled. The force drop
      // does not enable it, so a failure must not re-disable it and clobber that user's enable.
      Assertions.assertTrue(MetalakeManager.metalakeInUse(entityStore, ident));

      entityStore.put(
          CatalogEntity.builder()
              .withId(new RandomIdGenerator().nextId())
              .withName("catalog1")
              .withNamespace(Namespace.of(ident.name()))
              .withType(Catalog.Type.RELATIONAL)
              .withProvider("hive")
              .withAuditInfo(
                  AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
              .build(),
          false);

      Mockito.doThrow(new RuntimeException("catalog drop failed"))
          .when(catalogManager)
          .dropCatalog(Mockito.any(), Mockito.anyBoolean());

      Assertions.assertThrows(RuntimeException.class, () -> manager.dropMetalake(ident, true));

      Assertions.assertTrue(
          MetalakeManager.metalakeInUse(entityStore, ident),
          "a failed force drop must not disable a metalake it did not enable");
    } finally {
      FieldUtils.writeField(
          GravitinoEnv.getInstance(), "catalogManager", originalEnvCatalogManager, true);
    }
  }

  @Test
  public void testFailedForceDropRestoresWhenTemporaryEnableFailsMidway() throws Exception {
    CatalogManager catalogManager = Mockito.mock(CatalogManager.class);
    Object originalEnvCatalogManager =
        FieldUtils.readField(GravitinoEnv.getInstance(), "catalogManager", true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);
    try {
      MetalakeManager manager =
          new MetalakeManager(entityStore, new RandomIdGenerator(), catalogManager);
      NameIdentifier ident = NameIdentifier.of("metalake_force_drop_enable_midfail");
      manager.createMetalake(ident, "comment", ImmutableMap.of());
      manager.disableMetalake(ident);
      Assertions.assertFalse(MetalakeManager.metalakeInUse(entityStore, ident));

      entityStore.put(
          CatalogEntity.builder()
              .withId(new RandomIdGenerator().nextId())
              .withName("catalog1")
              .withNamespace(Namespace.of(ident.name()))
              .withType(Catalog.Type.RELATIONAL)
              .withProvider("hive")
              .withAuditInfo(
                  AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
              .build(),
          false);

      // The temporary enable flips the metalake in-use, then fails while propagating that to the
      // catalog. A metalake this force drop enabled must not be left enabled.
      Mockito.doThrow(new RuntimeException("catalog in-use update failed"))
          .when(catalogManager)
          .setMetalakeInUseStatus(Mockito.any(), Mockito.anyBoolean());

      Assertions.assertThrows(RuntimeException.class, () -> manager.dropMetalake(ident, true));

      Assertions.assertFalse(
          MetalakeManager.metalakeInUse(entityStore, ident),
          "a temporary enable that fails partway must not leave the metalake enabled");
    } finally {
      FieldUtils.writeField(
          GravitinoEnv.getInstance(), "catalogManager", originalEnvCatalogManager, true);
    }
  }

  @Test
  public void testForceDropDeleteFailureDoesNotDisableAlreadyEnabledMetalake() throws Exception {
    CatalogManager catalogManager = Mockito.mock(CatalogManager.class);
    Object originalEnvCatalogManager =
        FieldUtils.readField(GravitinoEnv.getInstance(), "catalogManager", true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);
    try {
      EntityStore spyStore = Mockito.spy(entityStore);
      MetalakeManager manager =
          new MetalakeManager(spyStore, new RandomIdGenerator(), catalogManager);
      NameIdentifier ident = NameIdentifier.of("metalake_force_drop_enabled_delete_fail");
      manager.createMetalake(ident, "comment", ImmutableMap.of());
      // Left enabled (a concurrent user's enable); no catalogs, so phase 1 succeeds without this
      // operation enabling it, then the phase-2 metalake delete fails.
      Assertions.assertTrue(MetalakeManager.metalakeInUse(spyStore, ident));

      Mockito.doThrow(new IOException("metalake delete failed"))
          .when(spyStore)
          .delete(ident, EntityType.METALAKE, false);

      Assertions.assertThrows(RuntimeException.class, () -> manager.dropMetalake(ident, true));

      Assertions.assertTrue(
          MetalakeManager.metalakeInUse(spyStore, ident),
          "a delete-failed force drop must not disable a metalake it did not enable");
    } finally {
      FieldUtils.writeField(
          GravitinoEnv.getInstance(), "catalogManager", originalEnvCatalogManager, true);
    }
  }

  @Test
  void testForceDropDispatchesCleanupBeforeDeleteAndCanRetry() throws Exception {
    Config catalogConfig = new Config(false) {};
    catalogConfig.set(Configs.CATALOG_LOAD_ISOLATED, false);
    try (InMemoryEntityStore store = new InMemoryEntityStore()) {
      store.initialize(catalogConfig);
      try (CatalogManager catalogs =
          new CatalogManager(
              catalogConfig, store, new RandomIdGenerator(), new SecretManager(catalogConfig))) {
        Object previous = FieldUtils.readField(GravitinoEnv.getInstance(), "catalogManager", true);
        FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogs, true);
        try {
          NameIdentifier parent = NameIdentifier.of("drop_retry");
          NameIdentifier child = NameIdentifier.of(parent.name(), "warehouse");
          EventBus bus = Mockito.mock(EventBus.class);
          MetalakeManager manager =
              new MetalakeManager(
                  store,
                  new RandomIdGenerator(),
                  new CatalogEventDispatcher(
                      bus, new CatalogNormalizeDispatcher(new CatalogHookDispatcher(catalogs))));
          AuthorizationPlugin plugin = Mockito.mock(AuthorizationPlugin.class);
          Set<String> grants = new HashSet<>(Set.of(child.name()));
          Mockito.when(plugin.onMetadataUpdated(Mockito.any(MetadataObjectChange[].class)))
              .thenReturn(false)
              .thenAnswer(
                  call -> {
                    MetadataObjectChange.RemoveMetadataObject removal = call.getArgument(0);
                    return grants.remove(removal.metadataObject().name());
                  });
          manager.createMetalake(parent, "original", Map.of());
          catalogs.createCatalog(
              child,
              Catalog.Type.RELATIONAL,
              "test",
              "comment",
              ImmutableMap.of(
                  "provider", "test", "key1", "value1", "key2", "value2", "key5-1", "value3"));
          manager.disableMetalake(parent);
          // Enabling the metalake invalidates its catalog wrappers. Install the test plugin on the
          // fresh wrapper each time the dispatcher enters a drop.
          Mockito.doAnswer(
                  call -> {
                    catalogs.doWithCatalog(
                        child,
                        catalog -> {
                          FieldUtils.writeField(catalog, "authorizationPlugin", plugin, true);
                          return null;
                        });
                    return null;
                  })
              .when(bus)
              .dispatchEvent(Mockito.any(DropCatalogPreEvent.class));
          AuthorizationPluginException error =
              Assertions.assertThrows(
                  AuthorizationPluginException.class, () -> manager.dropMetalake(parent, true));
          Assertions.assertTrue(error.getMessage().contains(child.name()));
          Assertions.assertTrue(store.exists(child, EntityType.CATALOG));
          Assertions.assertFalse(MetalakeManager.metalakeInUse(store, parent));
          Mockito.verify(bus, Mockito.never()).dispatchEvent(Mockito.any(DropCatalogEvent.class));

          Assertions.assertTrue(manager.dropMetalake(parent, true));
          InOrder ordered = Mockito.inOrder(bus, plugin);
          ordered.verify(bus).dispatchEvent(Mockito.any(DropCatalogPreEvent.class));
          ordered.verify(plugin).onMetadataUpdated(Mockito.any(MetadataObjectChange[].class));
          ordered.verify(bus).dispatchEvent(Mockito.any(DropCatalogFailureEvent.class));
          ordered.verify(bus).dispatchEvent(Mockito.any(DropCatalogPreEvent.class));
          ordered.verify(plugin).onMetadataUpdated(Mockito.any(MetadataObjectChange[].class));

          ordered.verify(bus).dispatchEvent(Mockito.any(DropCatalogEvent.class));
          manager.createMetalake(parent, "replacement", Map.of());
          store.put(childCatalog(child, 102L), false);
          Assertions.assertFalse(grants.contains(child.name()));
        } finally {
          FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", previous, true);
        }
      }
    }
  }

  @Test
  void testForceDropDoesNotCascadeOverConcurrentCatalog() throws Exception {
    try (InMemoryEntityStore store = new InMemoryEntityStore()) {
      store.initialize(config);
      CatalogManager catalogs = Mockito.mock(CatalogManager.class);
      MetalakeManager manager = new MetalakeManager(store, new RandomIdGenerator(), catalogs);
      NameIdentifier parent = NameIdentifier.of("concurrent_catalog");
      NameIdentifier first = NameIdentifier.of(parent.name(), "first");
      NameIdentifier late = NameIdentifier.of(parent.name(), "late");
      manager.createMetalake(parent, "comment", Map.of());
      store.put(childCatalog(first, 103L), false);
      Mockito.when(catalogs.dropCatalog(first, true))
          .thenAnswer(
              call -> {
                store.put(childCatalog(late, 104L), false);
                return store.delete(first, EntityType.CATALOG, true);
              });
      Assertions.assertThrows(
          NonEmptyMetalakeException.class, () -> manager.dropMetalake(parent, true));
      Assertions.assertTrue(store.exists(late, EntityType.CATALOG));
      Assertions.assertTrue(store.exists(parent, EntityType.METALAKE));
    }
  }

  @Test
  void testForceDropRetryOnlyDispatchesRemainingCatalogs() throws Exception {
    try (InMemoryEntityStore store = new InMemoryEntityStore()) {
      store.initialize(config);
      NameIdentifier parent = NameIdentifier.of("partial_drop");
      CatalogManager catalogs = Mockito.mock(CatalogManager.class);
      MetalakeManager manager = new MetalakeManager(store, new RandomIdGenerator(), catalogs);
      manager.createMetalake(parent, "comment", Map.of());
      store.put(childCatalog(NameIdentifier.of(parent.name(), "one"), 105L), false);
      store.put(childCatalog(NameIdentifier.of(parent.name(), "two"), 106L), false);
      List<NameIdentifier> attempts = new ArrayList<>();
      Mockito.when(catalogs.dropCatalog(Mockito.any(), Mockito.eq(true)))
          .thenAnswer(
              call -> {
                NameIdentifier child = call.getArgument(0);
                attempts.add(child);
                if (attempts.size() == 2) {
                  throw new AuthorizationPluginException("catalog cleanup failed");
                }
                return store.delete(child, EntityType.CATALOG, true);
              });
      Assertions.assertThrows(
          AuthorizationPluginException.class, () -> manager.dropMetalake(parent, true));
      Assertions.assertTrue(store.exists(parent, EntityType.METALAKE));
      Assertions.assertFalse(store.exists(attempts.get(0), EntityType.CATALOG));
      Assertions.assertTrue(store.exists(attempts.get(1), EntityType.CATALOG));
      Assertions.assertTrue(manager.dropMetalake(parent, true));
      Assertions.assertEquals(3, attempts.size());
      Assertions.assertEquals(attempts.get(1), attempts.get(2));
    }
  }

  private void testProperties(Map<String, String> expectedProps, Map<String, String> testProps) {
    expectedProps.forEach(
        (k, v) -> {
          Assertions.assertEquals(v, testProps.get(k));
        });

    Assertions.assertFalse(testProps.containsKey(StringIdentifier.ID_KEY));
  }

  @Test
  void testForceDropKeepsPublishersUntilHiveConsumersAreGone() throws Exception {
    try (InMemoryEntityStore store = Mockito.spy(new InMemoryEntityStore())) {
      store.initialize(config);
      NameIdentifier parent = NameIdentifier.of("publisher_order");
      Namespace ns = Namespace.of(parent.name());
      CatalogManager catalogs = Mockito.mock(CatalogManager.class);
      MetalakeManager manager = new MetalakeManager(store, new RandomIdGenerator(), catalogs);
      manager.createMetalake(parent, "comment", Map.of());
      Map<String, String> hdfs =
          Map.of(
              Catalog.AUTHORIZATION_PROVIDER,
              "ranger",
              "authorization.ranger.service.type",
              "HDFS");
      CatalogEntity files =
          childCatalog(NameIdentifier.of(parent.name(), "files"), 107L, "hadoop", hdfs);
      CatalogEntity publisher =
          childCatalog(NameIdentifier.of(parent.name(), "publisher"), 108L, "hive", hdfs);
      CatalogEntity consumer =
          childCatalog(NameIdentifier.of(parent.name(), "consumer"), 109L, "hive", Map.of());
      CatalogEntity sql =
          childCatalog(
              NameIdentifier.of(parent.name(), "sql"),
              110L,
              "hive",
              Map.of(
                  Catalog.AUTHORIZATION_PROVIDER,
                  "ranger",
                  "authorization.ranger.service.type",
                  "HadoopSQL"));
      Mockito.doReturn(List.of(files, publisher, consumer, sql))
          .doReturn(List.of())
          .when(store)
          .list(ns, CatalogEntity.class, EntityType.CATALOG);
      Assertions.assertTrue(manager.dropMetalake(parent, true));
      InOrder order = Mockito.inOrder(catalogs);
      order.verify(catalogs).dropCatalog(consumer.nameIdentifier(), true);
      order.verify(catalogs).dropCatalog(sql.nameIdentifier(), true);
      order.verify(catalogs).dropCatalog(publisher.nameIdentifier(), true);
      order.verify(catalogs).dropCatalog(files.nameIdentifier(), true);
    }
  }

  private static CatalogEntity childCatalog(NameIdentifier ident, long id) {
    return childCatalog(ident, id, "test", Map.of());
  }

  private static CatalogEntity childCatalog(
      NameIdentifier ident, long id, String provider, Map<String, String> properties) {
    return CatalogEntity.builder()
        .withId(id)
        .withName(ident.name())
        .withNamespace(ident.namespace())
        .withType(Catalog.Type.RELATIONAL)
        .withProvider(provider)
        .withProperties(properties)
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
        .build();
  }
}
