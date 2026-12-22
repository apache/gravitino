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
package org.apache.gravitino.flink.connector.catalog;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.base.FinalizableReferenceQueue;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.net.URL;
import java.net.URLClassLoader;
import java.security.PrivilegedAction;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.CatalogDescriptor;
import org.apache.flink.table.catalog.CatalogManager;
import org.apache.flink.table.catalog.CatalogStore;
import org.apache.flink.table.catalog.CatalogStoreHolder;
import org.apache.flink.table.catalog.CommonCatalogOptions;
import org.apache.flink.table.catalog.GenericInMemoryCatalog;
import org.apache.flink.table.catalog.listener.CatalogModificationListenerFactory;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.factories.CatalogStoreFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.factories.TableFactoryUtil;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.SupportsSchemas;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.client.KerberosTokenProvider;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.jdbc.GravitinoJdbcCatalogFactory;
import org.apache.gravitino.flink.connector.jdbc.JdbcPropertiesConstants;
import org.apache.gravitino.flink.connector.store.GravitinoCatalogStore;
import org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactory;
import org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions;
import org.apache.gravitino.flink.connector.utils.CatalogCompat;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

/**
 * Tests that a shared catalog manager stays open until its last factory releases it, including when
 * factories open or close concurrently.
 */
public class TestGravitinoCatalogManagerHolders {

  private static final String URI = "http://127.0.0.1:1";
  private static final String METALAKE = "metalake";
  private static final String OTHER_METALAKE = "other_metalake";
  private static final String MULTIPLE = "Multiple GravitinoCatalogManagers are registered";

  @AfterEach
  void tearDown() {
    CatalogManagerBinding.clearPendingStoreBinding();
    for (CatalogManagerHold hold : snapshotTrackedHolds()) {
      hold.close();
    }
    // Close until no manager is registered: a test that failed may have left holds behind.
    while (true) {
      List<GravitinoCatalogManager> registered;
      synchronized (lockOfManager()) {
        registered = new ArrayList<>(registeredManagers().values());
      }
      if (registered.isEmpty()) {
        return;
      }
      registered.forEach(GravitinoCatalogManager::release);
    }
  }

  @Test
  void testTheManagerStaysOpenForItsOtherHolder() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogManager first =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoCatalogManager second =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoCatalogManager third =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoAdminClient client = construction.constructed().get(0);

      // All three calls got the one manager, and its client was built once.
      assertSame(first, second);
      assertSame(first, third);
      assertEquals(1, construction.constructed().size());

      // Two create calls still hold the manager after the first close, and one after the second:
      // the manager is registered and its client is open.
      first.close();
      assertSame(third, GravitinoCatalogManager.get());
      second.close();
      assertSame(third, GravitinoCatalogManager.get());
      verify(client, never()).close();

      // The last hold is gone: the client is closed.
      third.close();
      verify(client).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testFailedMetalakeLookupClosesTheClientAndAllowsRetry() {
    NoSuchMetalakeException missing = new NoSuchMetalakeException("Metalake is missing");
    try (MockedConstruction<GravitinoAdminClient> construction =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> {
              stub(client, context);
              // Only the first client fails, so the retry uses the same settings and key.
              if (context.getCount() == 1) {
                when(client.loadMetalake(METALAKE)).thenThrow(missing);
              }
            })) {
      assertSame(
          missing,
          assertThrows(
              NoSuchMetalakeException.class,
              () -> GravitinoCatalogManager.create(URI, METALAKE, config("alice"))));
      verify(construction.constructed().get(0)).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);

      GravitinoCatalogManager retry =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      try {
        assertSame(retry, GravitinoCatalogManager.get());
      } finally {
        retry.close();
      }
      verify(construction.constructed().get(1)).close();
    }
  }

  @Test
  void testTwoCreatesThatBothFindNoManagerGetTheSameManagerAndTheSpareClientIsClosed()
      throws Exception {
    CountDownLatch building = new CountDownLatch(2);
    CountDownLatch release = new CountDownLatch(1);
    List<GravitinoAdminClient> clientsOfFirst = Collections.synchronizedList(new ArrayList<>());
    List<GravitinoAdminClient> clientsOfSecond = Collections.synchronizedList(new ArrayList<>());
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<GravitinoCatalogManager> first =
          executor.submit(
              () -> createHeldWhileTheClientIsBuilt(building, release, clientsOfFirst, "alice"));
      Future<GravitinoCatalogManager> second =
          executor.submit(
              () -> createHeldWhileTheClientIsBuilt(building, release, clientsOfSecond, "alice"));
      // Both calls found no manager and are building one.
      assertTrue(building.await(30, TimeUnit.SECONDS), "both calls are building a manager");
      release.countDown();
      GravitinoCatalogManager manager = first.get(30, TimeUnit.SECONDS);

      // One manager serves both calls. Two clients were built; the one that does not belong to
      // the registered manager is closed.
      assertSame(manager, second.get(30, TimeUnit.SECONDS));
      List<GravitinoAdminClient> builtClients = new ArrayList<>(clientsOfFirst);
      builtClients.addAll(clientsOfSecond);
      assertEquals(2, builtClients.size());
      assertEquals(1, closedClients(builtClients));
      assertSame(manager, GravitinoCatalogManager.get());

      // Two create calls hold the manager: the client is closed by the second close.
      manager.close();
      assertEquals(1, closedClients(builtClients));
      manager.close();
      assertEquals(2, closedClients(builtClients));
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    } finally {
      release.countDown();
      executor.shutdownNow();
      executor.awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void testConcurrentCreatesWithDifferentConfigurationsGetSeparateManagers() throws Exception {
    CountDownLatch building = new CountDownLatch(2);
    CountDownLatch release = new CountDownLatch(1);
    List<GravitinoAdminClient> clientsOfFirst = Collections.synchronizedList(new ArrayList<>());
    List<GravitinoAdminClient> clientsOfSecond = Collections.synchronizedList(new ArrayList<>());
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<GravitinoCatalogManager> first =
          executor.submit(
              () -> createHeldWhileTheClientIsBuilt(building, release, clientsOfFirst, "alice"));
      Future<GravitinoCatalogManager> second =
          executor.submit(
              () -> createHeldWhileTheClientIsBuilt(building, release, clientsOfSecond, "bob"));
      assertTrue(building.await(30, TimeUnit.SECONDS), "both calls are building a manager");
      release.countDown();
      GravitinoCatalogManager alice = first.get(30, TimeUnit.SECONDS);
      GravitinoCatalogManager bob = second.get(30, TimeUnit.SECONDS);

      assertNotSame(alice, bob);
      assertEquals(config("alice"), alice.getGravitinoClientConfig());
      assertEquals(config("bob"), bob.getGravitinoClientConfig());
      assertEquals(2, registeredManagerCount());
      IllegalStateException ambiguous =
          assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
      assertTrue(ambiguous.getMessage().contains(MULTIPLE), ambiguous::getMessage);
      assertFalse(ambiguous.getMessage().contains("a-password"));
      assertEquals(0, closedClients(new ArrayList<>(clientsOfFirst)));
      assertEquals(0, closedClients(new ArrayList<>(clientsOfSecond)));

      alice.close();
      assertEquals(1, closedClients(new ArrayList<>(clientsOfFirst)));
      assertSame(bob, GravitinoCatalogManager.get());
      bob.close();
      assertEquals(1, closedClients(new ArrayList<>(clientsOfSecond)));
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    } finally {
      release.countDown();
      executor.shutdownNow();
      executor.awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void testAStoreFactoryKeepsTheManagerWhileAnotherFactoryHoldsIt() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogStoreFactory first = openFactory("alice");
      GravitinoCatalogStoreFactory second = openFactory("alice");
      GravitinoAdminClient client = construction.constructed().get(0);

      // The second factory got the manager of the first one: one client was built.
      assertEquals(1, construction.constructed().size());
      // The second factory still holds the manager, and the manager works.
      GravitinoCatalogManager manager = GravitinoCatalogManager.get();
      first.close();
      assertSame(manager, GravitinoCatalogManager.get());
      assertEquals(Sets.newHashSet("catalog"), second.createCatalogStore().listCatalogs());
      verify(client, never()).close();

      second.close();
      verify(client).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  @SuppressWarnings("deprecation")
  void testDirectlyRegisteredCatalogKeepsTheManagerItOpenedWithWhenAnotherOpens() {
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class, TestGravitinoCatalogManagerHolders::stubCatalog)) {
      TableEnvironmentImpl environment = environmentWithListener("alice");
      try {
        BaseCatalog catalog = catalogWith(new GenericInMemoryCatalog("detached", "default"));
        // Registering opens the catalog, and the open binds the only manager. No request has
        // reached the catalog yet, so a lazy bind cannot stand in for it.
        environment.registerCatalog("detached", catalog);

        // Another metalake gets its own manager, and the catalog keeps the one it bound to.
        TableEnvironmentImpl other = environmentWithListener("alice", OTHER_METALAKE);
        try {
          assertEquals(2, registeredManagerCount());
          assertEquals(List.of("original_schema"), catalog.listDatabases());
        } finally {
          other.getCatalogManager().close();
        }
      } finally {
        environment.getCatalogManager().close();
      }
    }
  }

  @Test
  void testMissingListenerFactoryDoesNotAcquireManager() {
    Configuration configuration = factoryConfiguration("alice");
    configuration.set(
        TableConfigOptions.TABLE_CATALOG_MODIFICATION_LISTENERS,
        List.of("missing-gravitino-test-listener"));
    CatalogStoreFactory.Context context =
        TableFactoryUtil.buildCatalogStoreFactoryContext(
            configuration, getClass().getClassLoader());
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogStoreFactory factory = new GravitinoCatalogStoreFactory();
      try {
        ValidationException failure =
            assertThrows(ValidationException.class, () -> factory.open(context));
        assertTrue(
            failure.getMessage().contains(CatalogModificationListenerFactory.class.getName()),
            failure::getMessage);
        assertTrue(construction.constructed().isEmpty());
        assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
      } finally {
        factory.close();
      }
    }
  }

  @Test
  void testAnAbandonedStoreFactoryReleasesItsManagerHold() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogStoreFactory working = openFactory("alice");
      GravitinoAdminClient client = construction.constructed().get(0);
      try {
        // Simulate Flink dropping an opened factory without closing it.
        openFactory("alice");
        assertEquals(Sets.newHashSet("catalog"), working.createCatalogStore().listCatalogs());
        verify(client, never()).close();
      } finally {
        working.close();
      }

      await()
          .atMost(Duration.ofSeconds(10))
          .untilAsserted(
              () -> {
                System.gc();
                assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
                verify(client).close();
              });
    }
  }

  @Test
  void testDetachedCatalogKeepsItsManagerAfterTableEnvironmentIsCollected() {
    try (MockedConstruction<GravitinoAdminClient> clients =
        mockConstruction(
            GravitinoAdminClient.class, TestGravitinoCatalogManagerHolders::stubCatalog)) {
      AtomicReference<WeakReference<TableEnvironment>> environment = new AtomicReference<>();
      BaseCatalog catalog = catalogFromTableEnvironment(environment);
      GravitinoCatalogManager original = GravitinoCatalogManager.get();
      try {
        await()
            .atMost(Duration.ofSeconds(10))
            .untilAsserted(
                () -> {
                  System.gc();
                  assertNull(environment.get().get());
                });
        await()
            .during(Duration.ofMillis(300))
            .atMost(Duration.ofSeconds(5))
            .untilAsserted(
                () -> {
                  assertSame(original, GravitinoCatalogManager.get());
                  assertEquals(List.of("original_schema"), catalog.listDatabases());
                });
        GravitinoCatalogManager other =
            GravitinoCatalogManager.create(URI, OTHER_METALAKE, config("alice"));
        try {
          assertNotSame(original, other);
          assertEquals(List.of("original_schema"), catalog.listDatabases());
        } finally {
          other.close();
        }
      } finally {
        catalog.close();
      }

      await()
          .atMost(Duration.ofSeconds(10))
          .untilAsserted(
              () -> {
                System.gc();
                assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
              });
      verify(clients.constructed().get(0)).close();

      GravitinoCatalogManager replacement =
          GravitinoCatalogManager.create(URI, "other_metalake", config("alice"));
      try {
        assertThrows(IllegalStateException.class, catalog::listDatabases);
        assertThrows(IllegalStateException.class, catalog::open);
        assertThrows(IllegalStateException.class, catalog::listDatabases);

        BaseCatalog replacementCatalog =
            catalogWith(new GenericInMemoryCatalog("detached", "default"));
        replacementCatalog.open();
        try {
          assertEquals(List.of("other_schema"), replacementCatalog.listDatabases());
        } finally {
          replacementCatalog.close();
        }
      } finally {
        replacement.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);

      GravitinoCatalogManager sameConfiguration =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      try {
        catalog.open();
        try {
          assertEquals(List.of("original_schema"), catalog.listDatabases());
        } finally {
          catalog.close();
        }
      } finally {
        sameConfiguration.close();
      }
    }
  }

  @Test
  void testRetainedCatalogManagerIsNotSharedWithAnotherHadoopUser() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogManager original = createAsHadoopUser("catalog_user");
      BaseCatalog catalog = catalogWith(new GenericInMemoryCatalog("detached", "default"));
      try {
        catalog.open();
      } finally {
        original.close();
      }

      try {
        GravitinoCatalogManager sameUser = createAsHadoopUser("catalog_user");
        try {
          assertSame(original, sameUser);
        } finally {
          sameUser.close();
        }
        GravitinoCatalogManager differentUser = createAsHadoopUser("different_user");
        try {
          assertNotSame(original, differentUser);
          assertEquals(2, construction.constructed().size());
        } finally {
          differentUser.close();
        }
        verify(construction.constructed().get(0), never()).close();
      } finally {
        catalog.close();
      }
      verify(construction.constructed().get(0)).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testKerberosLoginsGetSeparateManagersAndCatalogCanReopenAfterNewLogin() {
    String principal = "catalog_user";
    UserGroupInformation firstLogin = UserGroupInformation.createRemoteUser(principal);
    UserGroupInformation secondLogin = UserGroupInformation.createRemoteUser(principal);
    firstLogin.setAuthenticationMethod(AuthenticationMethod.KERBEROS);
    secondLogin.setAuthenticationMethod(AuthenticationMethod.KERBEROS);
    try (MockedStatic<UserGroupInformation> hadoop =
            mockStatic(UserGroupInformation.class, CALLS_REAL_METHODS);
        MockedStatic<KerberosTokenProvider> kerberos = mockStatic(KerberosTokenProvider.class);
        MockedConstruction<GravitinoAdminClient> construction = clients()) {
      hadoop.when(UserGroupInformation::isSecurityEnabled).thenReturn(true);
      KerberosTokenProvider.Builder builder = mock(KerberosTokenProvider.Builder.class);
      kerberos.when(KerberosTokenProvider::builder).thenReturn(builder);
      when(builder.build()).thenReturn(mock(KerberosTokenProvider.class));

      GravitinoCatalogManager original = createAsHadoopUser(firstLogin, Collections.emptyMap());
      BaseCatalog catalog = catalogWith(new GenericInMemoryCatalog("detached", "default"));
      try {
        catalog.open();
      } finally {
        original.close();
      }

      try {
        GravitinoCatalogManager sameLogin = createAsHadoopUser(firstLogin, Collections.emptyMap());
        try {
          assertSame(original, sameLogin);
        } finally {
          sameLogin.close();
        }
        GravitinoCatalogManager otherLogin =
            createAsHadoopUser(secondLogin, Collections.emptyMap());
        try {
          assertNotSame(original, otherLogin);
          assertEquals(2, construction.constructed().size());
        } finally {
          otherLogin.close();
        }
      } finally {
        catalog.close();
      }

      GravitinoCatalogManager replacement = createAsHadoopUser(secondLogin, Collections.emptyMap());
      try {
        catalog.open();
        assertEquals(3, construction.constructed().size());
      } finally {
        catalog.close();
        replacement.close();
      }
    }
  }

  @Test
  void testExplicitAuthenticationCanShareManagerAcrossHadoopUsers() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      Map<String, String> explicitConfig = config("explicit_user");
      GravitinoCatalogManager first = createAsHadoopUser("catalog_user", explicitConfig);
      try {
        GravitinoCatalogManager second = createAsHadoopUser("different_user", explicitConfig);
        try {
          assertSame(first, second);
          assertEquals(1, construction.constructed().size());
        } finally {
          second.close();
        }
      } finally {
        first.close();
      }
    }
  }

  @Test
  void testCatalogCannotReopenAgainstAnotherHadoopUsersManager() {
    try (MockedConstruction<GravitinoAdminClient> ignored = clients()) {
      BaseCatalog catalog = catalogWith(new GenericInMemoryCatalog("detached", "default"));
      GravitinoCatalogManager original = createAsHadoopUser("catalog_user");
      try {
        catalog.open();
        catalog.close();
      } finally {
        original.close();
      }

      GravitinoCatalogManager replacement = createAsHadoopUser("different_user");
      try {
        assertThrows(IllegalStateException.class, catalog::open);
      } finally {
        catalog.close();
        replacement.close();
      }
    }
  }

  @Test
  void testFailedCatalogOpenDoesNotKeepManagerRegistered() {
    try (MockedConstruction<GravitinoAdminClient> clients = clients()) {
      GravitinoCatalogStoreFactory factory = openFactory("alice");
      AbstractCatalog nativeCatalog = mock(AbstractCatalog.class);
      IllegalStateException failure = new IllegalStateException("native open failed");
      doThrow(failure).when(nativeCatalog).open();
      BaseCatalog catalog = catalogWith(nativeCatalog);
      try {
        assertSame(failure, assertThrows(IllegalStateException.class, catalog::open));
      } finally {
        factory.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
      verify(clients.constructed().get(0)).close();

      GravitinoCatalogManager replacement =
          GravitinoCatalogManager.create(URI, "other_metalake", config("alice"));
      try {
        assertThrows(IllegalStateException.class, catalog::open);
        verify(nativeCatalog).open();
      } finally {
        replacement.close();
      }
    }
  }

  @Test
  void testCatalogOpenedBeforeTheStoreBindsOnFirstGravitinoRequest() {
    try (MockedConstruction<GravitinoAdminClient> clients =
        mockConstruction(
            GravitinoAdminClient.class, TestGravitinoCatalogManagerHolders::stubCatalog)) {
      BaseCatalog catalog = catalogWith(new GenericInMemoryCatalog("detached", "default"));
      catalog.open();
      try {
        GravitinoCatalogStoreFactory factory = openFactory("alice");
        try {
          assertEquals(List.of("original_schema"), catalog.listDatabases());
        } finally {
          factory.close();
        }
        assertEquals(List.of("original_schema"), catalog.listDatabases());
        verify(clients.constructed().get(0), never()).close();
      } finally {
        catalog.close();
      }
      verify(clients.constructed().get(0)).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testFailedCatalogCloseStillReleasesItsHold() {
    try (MockedConstruction<GravitinoAdminClient> clients = clients()) {
      GravitinoCatalogStoreFactory factory = openFactory("alice");
      AbstractCatalog nativeCatalog = mock(AbstractCatalog.class);
      BaseCatalog catalog = catalogWith(nativeCatalog);
      try {
        catalog.open();
      } finally {
        factory.close();
      }
      IllegalStateException failure = new IllegalStateException("native close failed");
      doThrow(failure).when(nativeCatalog).close();
      assertSame(failure, assertThrows(IllegalStateException.class, catalog::close));
      verify(clients.constructed().get(0)).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testAbandonedCatalogReleasesTheManagerAfterFactoryCloses() {
    try (MockedConstruction<GravitinoAdminClient> clients = clients()) {
      GravitinoCatalogStoreFactory factory = openFactory("alice");
      AtomicReference<BaseCatalog> catalog =
          new AtomicReference<>(catalogWith(new GenericInMemoryCatalog("detached", "default")));
      try {
        catalog.get().open();
      } finally {
        factory.close();
      }
      verify(clients.constructed().get(0), never()).close();
      catalog.set(null);

      await()
          .atMost(Duration.ofSeconds(10))
          .untilAsserted(
              () -> {
                System.gc();
                assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
                verify(clients.constructed().get(0)).close();
              });
    }
  }

  @Test
  void testLastFactoryClosesItsReferenceQueueAndReopenStartsANewQueue() {
    try (MockedConstruction<GravitinoAdminClient> ignored = clients();
        MockedConstruction<FinalizableReferenceQueue> queues =
            mockConstruction(FinalizableReferenceQueue.class)) {
      GravitinoCatalogStoreFactory first = openFactory("alice");
      GravitinoCatalogStoreFactory second = openFactory("alice");
      FinalizableReferenceQueue queue;
      try {
        assertEquals(1, queues.constructed().size());
        queue = queues.constructed().get(0);
        first.close();
        verify(queue, never()).close();
      } finally {
        first.close();
        second.close();
      }
      verify(queue).close();

      GravitinoCatalogStoreFactory reopened = openFactory("bob");
      try {
        assertEquals(2, queues.constructed().size());
      } finally {
        reopened.close();
      }
      verify(queues.constructed().get(1)).close();
    }
  }

  @Test
  void testAFactoryThatClosesTwiceReleasesOneHoldOnly() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogStoreFactory first = openFactory("alice");
      GravitinoCatalogStoreFactory second = openFactory("alice");
      GravitinoAdminClient client = construction.constructed().get(0);
      assertEquals(1, construction.constructed().size());

      first.close();
      first.close();

      // The hold of the second factory is still there.
      GravitinoCatalogManager manager = GravitinoCatalogManager.get();
      assertEquals(Sets.newHashSet("catalog"), manager.listCatalogs());
      verify(client, never()).close();
      second.close();
      verify(client).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testConcurrentClosesOfOneHoldReleaseItOnce() throws Exception {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      Object owner = new Object();
      CatalogManagerHold first =
          CatalogManagerHold.acquire(
              owner, CatalogManagerSettings.of(URI, METALAKE, config("alice")));
      GravitinoCatalogStoreFactory second = openFactory("alice");
      GravitinoAdminClient client = construction.constructed().get(0);
      assertEquals(1, construction.constructed().size());
      FutureTask<Void> firstClose = new FutureTask<>(first::close, null);
      FutureTask<Void> secondClose = new FutureTask<>(first::close, null);
      Thread firstCloser = new Thread(firstClose);
      Thread secondCloser = new Thread(secondClose);

      // Both closes run at once. While the manager lock is held, the one that removed the hold
      // ends up waiting for it, and the other returns, so the manager sees a single release.
      synchronized (lockOfManager()) {
        firstCloser.start();
        secondCloser.start();
        awaitOneBlockedAndOneDone(firstCloser, secondCloser);
      }
      firstClose.get(30, TimeUnit.SECONDS);
      secondClose.get(30, TimeUnit.SECONDS);
      CatalogManagerHold.keepAlive(owner);

      assertEquals(Sets.newHashSet("catalog"), second.createCatalogStore().listCatalogs());
      verify(client, never()).close();
      second.close();
      verify(client).close();
    }
  }

  @Test
  void testClosingAnUnregisteredManagerDoesNotReleaseTheNewerOne() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogManager first =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      first.close();
      // Same settings, so the newer manager is registered under the key of the unregistered one.
      GravitinoCatalogManager second =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      assertNotSame(first, second);
      GravitinoAdminClient clientOfSecond = construction.constructed().get(1);

      first.close();
      // A stale internal release, as from a hold of the first manager, finds another manager
      // under its key and does nothing.
      first.release();

      // The second manager is held once, by its own create call, and that hold is still there.
      assertSame(second, GravitinoCatalogManager.get());
      verify(clientOfSecond, never()).close();
      second.close();
      verify(clientOfSecond).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testFactoriesWithDifferentConfigurationsGetSeparateManagers() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogStoreFactory first = openFactory("alice");
      GravitinoCatalogStoreFactory second = openFactory("bob");
      try {
        assertEquals(2, construction.constructed().size());
        assertEquals(2, registeredManagerCount());
        assertEquals(Sets.newHashSet("catalog"), second.createCatalogStore().listCatalogs());
      } finally {
        first.close();
      }
      verify(construction.constructed().get(0)).close();
      verify(construction.constructed().get(1), never()).close();
      second.close();
      verify(construction.constructed().get(1)).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testAmbiguousLookupOmitsCredentials() {
    try (MockedConstruction<GravitinoAdminClient> ignored = clients()) {
      GravitinoCatalogManager manager =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      Map<String, String> requested =
          ImmutableMap.<String, String>builder()
              .putAll(config("bob"))
              .put(GravitinoCatalogStoreFactoryOptions.OAUTH2_CREDENTIAL, "requested-oauth-secret")
              .put(
                  GravitinoCatalogStoreFactoryOptions.GRAVITINO_CLIENT_REQUEST_HEADER_PREFIX
                      + "X-Credential",
                  "requested-header-secret")
              .build();
      GravitinoCatalogManager other =
          GravitinoCatalogManager.create(
              "http://other:requested-uri-secret@127.0.0.1:1", METALAKE, requested);
      try {
        BaseCatalog catalog = catalogWith(new GenericInMemoryCatalog("detached", "default"));
        IllegalStateException ambiguous = assertThrows(IllegalStateException.class, catalog::open);
        assertTrue(ambiguous.getMessage().contains(MULTIPLE), ambiguous::getMessage);
        for (String secret :
            List.of(
                "a-password",
                "requested-oauth-secret",
                "requested-header-secret",
                "requested-uri-secret")) {
          assertFalse(ambiguous.getMessage().contains(secret));
          assertFalse(other.toString().contains(secret));
        }
      } finally {
        other.close();
        manager.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testAnAbandonedStoreDoesNotBlockAnotherMetalake() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogStoreFactory working = openFactory("alice");
      // Flink abandons a factory after a failed session setup without closing it. Keeping it
      // reachable shows that the retry does not depend on collection.
      GravitinoCatalogStoreFactory abandoned = openFactory("alice");
      working.close();
      verify(construction.constructed().get(0), never()).close();

      GravitinoCatalogStoreFactory retry = openFactory("alice", OTHER_METALAKE);
      try {
        assertEquals(2, construction.constructed().size());
        assertEquals(Sets.newHashSet("catalog"), retry.createCatalogStore().listCatalogs());
      } finally {
        retry.close();
        abandoned.close();
      }
      verify(construction.constructed().get(0)).close();
      verify(construction.constructed().get(1)).close();
    }
  }

  @Test
  void testCatalogWithSessionStoreSettingsUsesTheManagerOfThoseSettings() {
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class, TestGravitinoCatalogManagerHolders::stubCatalog)) {
      GravitinoCatalogStoreFactory original = openFactory("alice");
      GravitinoCatalogStoreFactory other = openFactory("alice", OTHER_METALAKE);
      BaseCatalog originalCatalog = catalogOfSession("alice", METALAKE);
      BaseCatalog otherCatalog = catalogOfSession("alice", OTHER_METALAKE);
      try {
        originalCatalog.open();
        otherCatalog.open();
        assertEquals(List.of("original_schema"), originalCatalog.listDatabases());
        assertEquals(List.of("other_schema"), otherCatalog.listDatabases());

        // A catalog created outside a store cannot choose between the two managers.
        BaseCatalog detached = catalogWith(new GenericInMemoryCatalog("detached", "default"));
        IllegalStateException ambiguous = assertThrows(IllegalStateException.class, detached::open);
        assertTrue(ambiguous.getMessage().contains(MULTIPLE), ambiguous::getMessage);
      } finally {
        originalCatalog.close();
        otherCatalog.close();
        original.close();
        other.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testCatalogOfAStoreWithoutARegisteredManagerBindsOnFirstRequest() {
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class, TestGravitinoCatalogManagerHolders::stubCatalog)) {
      BaseCatalog catalog = catalogOfSession("alice", OTHER_METALAKE);
      GravitinoCatalogStoreFactory original = openFactory("alice");
      try {
        catalog.open();
        assertThrows(IllegalStateException.class, catalog::listDatabases);
        GravitinoCatalogStoreFactory other = openFactory("alice", OTHER_METALAKE);
        try {
          assertEquals(List.of("other_schema"), catalog.listDatabases());
        } finally {
          other.close();
        }
      } finally {
        catalog.close();
        original.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testCatalogOfAStoreChoosesTheManagerOfTheCallersHadoopUser() {
    // Both directions, so that the choice cannot come from the iteration order of the registry.
    assertCatalogUsesTheManagerOf("first_user", 0);
    assertCatalogUsesTheManagerOf("second_user", 1);
  }

  @Test
  void testAHoldBoundWhileReopeningIsReleasedOnClose() {
    try (MockedConstruction<GravitinoAdminClient> construction =
        mockConstruction(
            GravitinoAdminClient.class, TestGravitinoCatalogManagerHolders::stubCatalog)) {
      AtomicReference<GravitinoCatalogManager> manager = new AtomicReference<>();
      AtomicBoolean reopening = new AtomicBoolean(false);
      GenericInMemoryCatalog nativeCatalog = new GenericInMemoryCatalog("detached", "default");
      BaseCatalog catalog =
          new BaseCatalog("detached", Map.of(), "default", null, null) {
            @Override
            protected AbstractCatalog realCatalog() {
              return nativeCatalog;
            }

            @Override
            protected void openCatalog() {
              super.openCatalog();
              if (reopening.get()) {
                // A manager is registered after open() looked for one, and the native open
                // reaches the Gravitino catalog.
                manager.set(GravitinoCatalogManager.create(URI, METALAKE, config("alice")));
                catalog();
              }
            }

            @Override
            protected CatalogCompat catalogCompat() {
              return null;
            }
          };
      // No manager is registered at the first open, so the catalog holds none.
      catalog.open();
      reopening.set(true);
      catalog.open();
      catalog.close();
      manager.get().close();

      // The hold that the reopen took was released with the catalog.
      assertEquals(1, closedClients(construction.constructed()));
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testCatalogCloseKeepsTheNativeFailureWhenReleasingTheHoldFails() {
    try (MockedConstruction<GravitinoAdminClient> construction =
        mockConstruction(
            GravitinoAdminClient.class, TestGravitinoCatalogManagerHolders::stubCatalog)) {
      GravitinoCatalogManager manager =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoAdminClient client = construction.constructed().get(0);
      AbstractCatalog nativeCatalog = mock(AbstractCatalog.class);
      IllegalStateException nativeFailure = new IllegalStateException("native close failed");
      doThrow(nativeFailure).when(nativeCatalog).close();
      BaseCatalog catalog = catalogWith(nativeCatalog);
      catalog.open();
      // The catalog now holds the last hold, so its release closes the client.
      manager.close();
      IllegalStateException clientFailure = new IllegalStateException("client close failed");
      doThrow(clientFailure).when(client).close();

      IllegalStateException thrown = assertThrows(IllegalStateException.class, catalog::close);

      assertSame(nativeFailure, thrown);
      assertEquals(List.of(clientFailure), List.of(thrown.getSuppressed()));
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testClosingAManagerFromGetDoesNotReleaseTheHoldOfAStore() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogStoreFactory factory = openFactory("alice");
      try {
        GravitinoCatalogManager.get().close();
        GravitinoCatalogManager.get().close();

        assertEquals(0, closedClients(construction.constructed()));
        assertEquals(Sets.newHashSet("catalog"), factory.createCatalogStore().listCatalogs());
      } finally {
        factory.close();
      }
      assertEquals(1, closedClients(construction.constructed()));
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testTheClientIsClosedAfterTheManagerIsUnregisteredAndOutsideTheLock() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogManager manager =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoAdminClient client = construction.constructed().get(0);
      // While the client is closed, another thread looks the manager up. Recorded, not asserted,
      // in the answer: an exception from there would keep the manager registered for later tests.
      List<String> messagesOfGet = Collections.synchronizedList(new ArrayList<>());
      doAnswer(
              invocation -> {
                FutureTask<String> lookup =
                    new FutureTask<>(
                        () -> {
                          try {
                            GravitinoCatalogManager.get();
                            return "no exception";
                          } catch (IllegalStateException e) {
                            return e.getMessage();
                          }
                        });
                new Thread(lookup).start();
                try {
                  messagesOfGet.add(lookup.get(10, TimeUnit.SECONDS));
                } catch (TimeoutException e) {
                  messagesOfGet.add("blocked");
                }
                return null;
              })
          .when(client)
          .close();

      manager.close();

      // The other thread was not blocked, and found no manager.
      assertEquals(
          Collections.singletonList("GravitinoCatalogManager has not created yet"), messagesOfGet);
      // After the close call, no manager is registered.
      IllegalStateException unregistered =
          assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
      assertEquals("GravitinoCatalogManager has not created yet", unregistered.getMessage());
    }
  }

  @Test
  void testChangingTableConfigBeforeGetCatalogCannotRedirectToAnotherMetalake() {
    String sharedCatalog = "shared_catalog";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> stubSharedStoreCatalog(client, sharedCatalog))) {
      TableEnvironmentImpl original = tableEnvironmentFor("alice", METALAKE);
      TableEnvironmentImpl other = tableEnvironmentFor("alice", OTHER_METALAKE);
      try {
        original
            .getConfig()
            .getConfiguration()
            .setString("table.catalog-store.gravitino.gravitino.metalake", OTHER_METALAKE);

        org.apache.flink.table.catalog.Catalog loadedFromOriginal =
            original.getCatalog(sharedCatalog).orElseThrow();
        org.apache.flink.table.catalog.Catalog loadedFromOther =
            other.getCatalog(sharedCatalog).orElseThrow();

        assertEquals(List.of("original_schema"), loadedFromOriginal.listDatabases());
        assertEquals(List.of("other_schema"), loadedFromOther.listDatabases());
      } finally {
        original.getCatalogManager().close();
        other.getCatalogManager().close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testChangingTableConfigStoreKindBeforeGetCatalogStillBindsToOriginalStore() {
    String sharedCatalog = "shared_catalog";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> stubSharedStoreCatalog(client, sharedCatalog))) {
      TableEnvironmentImpl original = tableEnvironmentFor("alice", METALAKE);
      TableEnvironmentImpl other = tableEnvironmentFor("alice", OTHER_METALAKE);
      try {
        original
            .getConfig()
            .getConfiguration()
            .setString("table.catalog-store.kind", "generic_in_memory");
        original
            .getConfig()
            .getConfiguration()
            .setString("table.catalog-store.gravitino.gravitino.metalake", OTHER_METALAKE);

        org.apache.flink.table.catalog.Catalog loadedFromOriginal =
            original.getCatalog(sharedCatalog).orElseThrow();

        assertEquals(List.of("original_schema"), loadedFromOriginal.listDatabases());
      } finally {
        original.getCatalogManager().close();
        other.getCatalogManager().close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testChangingTableConfigBeforeCreateCatalogCannotRedirectToAnotherMetalake() {
    String createdCatalog = "created_catalog";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> {
              GravitinoMetalake originalMetalake =
                  metalakeWithStoreCatalog(createdCatalog, "original_schema", false);
              GravitinoMetalake otherMetalake =
                  metalakeWithStoreCatalog(createdCatalog, "other_schema", false);
              when(client.loadMetalake(METALAKE)).thenReturn(originalMetalake);
              when(client.loadMetalake(OTHER_METALAKE)).thenReturn(otherMetalake);
            })) {
      TableEnvironmentImpl original = tableEnvironmentFor("alice", METALAKE);
      TableEnvironmentImpl other = tableEnvironmentFor("alice", OTHER_METALAKE);
      try {
        original
            .getConfig()
            .getConfiguration()
            .setString("table.catalog-store.gravitino.gravitino.metalake", OTHER_METALAKE);

        Configuration descriptorConfig = new Configuration();
        descriptorConfig.setString(
            CommonCatalogOptions.CATALOG_TYPE.key(), StoreBoundTestCatalogFactory.IDENTIFIER);
        original.createCatalog(
            createdCatalog, CatalogDescriptor.of(createdCatalog, descriptorConfig));

        org.apache.flink.table.catalog.Catalog loaded =
            original.getCatalog(createdCatalog).orElseThrow();
        assertEquals(List.of("original_schema"), loaded.listDatabases());
      } finally {
        original.getCatalogManager().close();
        other.getCatalogManager().close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testDescriptorLookupDoesNotBindACatalogOfAnotherEnvironment() {
    String sharedCatalog = "shared_catalog";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> stubSharedStoreCatalog(client, sharedCatalog))) {
      TableEnvironmentImpl original = tableEnvironmentFor("alice", METALAKE);
      TableEnvironmentImpl other = tableEnvironmentFor("alice", OTHER_METALAKE);
      TableEnvironmentImpl inMemory = inMemoryStoreTableEnvironment();
      try {
        assertCatalogOfInMemoryEnvironmentIsUnbound(original, inMemory, sharedCatalog, true);
      } finally {
        inMemory.getCatalogManager().close();
        original.getCatalogManager().close();
        other.getCatalogManager().close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testDescriptorLookupOfASuppliedStoreDoesNotBindACatalogOfAnotherEnvironment() {
    String sharedCatalog = "shared_catalog";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> stubSharedStoreCatalog(client, sharedCatalog))) {
      GravitinoCatalogManager originalManager =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoCatalogManager otherManager =
          GravitinoCatalogManager.create(URI, OTHER_METALAKE, config("alice"));
      TableEnvironmentImpl original =
          (TableEnvironmentImpl)
              TableEnvironment.create(
                  EnvironmentSettings.newInstance()
                      .inBatchMode()
                      .withCatalogStore(new GravitinoCatalogStore(originalManager))
                      .build());
      TableEnvironmentImpl inMemory = inMemoryStoreTableEnvironment();
      try {
        assertCatalogOfInMemoryEnvironmentIsUnbound(original, inMemory, sharedCatalog, false);
      } finally {
        inMemory.getCatalogManager().close();
        original.getCatalogManager().close();
        originalManager.close();
        otherManager.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testStoreCatalogBindingPreservesHadoopUserIdentityAcrossCallers() {
    String sharedCatalog = "shared_catalog";
    AtomicInteger clientIndex = new AtomicInteger();
    try (MockedConstruction<GravitinoAdminClient> construction =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> {
              String schemaName =
                  clientIndex.getAndIncrement() == 0 ? "first_user_schema" : "second_user_schema";
              GravitinoMetalake metalake =
                  metalakeWithStoreCatalog(sharedCatalog, schemaName, true);
              when(client.loadMetalake(METALAKE)).thenReturn(metalake);
            })) {
      TableEnvironmentImpl firstEnv = tableEnvironmentAsHadoopUser("first_user");
      TableEnvironmentImpl secondEnv = tableEnvironmentAsHadoopUser("second_user");
      try {
        org.apache.flink.table.catalog.Catalog loadedFromFirst =
            UserGroupInformation.createRemoteUser("second_user")
                .doAs(
                    (PrivilegedAction<org.apache.flink.table.catalog.Catalog>)
                        () -> firstEnv.getCatalog(sharedCatalog).orElseThrow());

        assertEquals(List.of("first_user_schema"), loadedFromFirst.listDatabases());
        assertEquals(
            List.of("second_user_schema"),
            secondEnv.getCatalog(sharedCatalog).orElseThrow().listDatabases());
        assertEquals(2, construction.constructed().size());
      } finally {
        firstEnv.getCatalogManager().close();
        secondEnv.getCatalogManager().close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testStoreCatalogBindingPreservesKerberosLoginAcrossCallers() {
    String sharedCatalog = "shared_catalog";
    String principal = "catalog_user";
    UserGroupInformation firstLogin = UserGroupInformation.createRemoteUser(principal);
    UserGroupInformation secondLogin = UserGroupInformation.createRemoteUser(principal);
    firstLogin.setAuthenticationMethod(AuthenticationMethod.KERBEROS);
    secondLogin.setAuthenticationMethod(AuthenticationMethod.KERBEROS);
    AtomicInteger clientIndex = new AtomicInteger();
    try (MockedStatic<UserGroupInformation> hadoop =
            mockStatic(UserGroupInformation.class, CALLS_REAL_METHODS);
        MockedStatic<KerberosTokenProvider> kerberos = mockStatic(KerberosTokenProvider.class);
        MockedConstruction<GravitinoAdminClient> construction =
            mockConstruction(
                GravitinoAdminClient.class,
                (client, context) -> {
                  String schemaName =
                      clientIndex.getAndIncrement() == 0
                          ? "first_login_schema"
                          : "second_login_schema";
                  GravitinoMetalake metalake =
                      metalakeWithStoreCatalog(sharedCatalog, schemaName, true);
                  when(client.loadMetalake(METALAKE)).thenReturn(metalake);
                })) {
      hadoop.when(UserGroupInformation::isSecurityEnabled).thenReturn(true);
      KerberosTokenProvider.Builder builder = mock(KerberosTokenProvider.Builder.class);
      kerberos.when(KerberosTokenProvider::builder).thenReturn(builder);
      when(builder.build()).thenReturn(mock(KerberosTokenProvider.class));

      TableEnvironmentImpl firstEnv = tableEnvironmentAsHadoopUser(firstLogin);
      TableEnvironmentImpl secondEnv = tableEnvironmentAsHadoopUser(secondLogin);
      try {
        org.apache.flink.table.catalog.Catalog loadedFromFirst =
            secondLogin.doAs(
                (PrivilegedAction<org.apache.flink.table.catalog.Catalog>)
                    () -> firstEnv.getCatalog(sharedCatalog).orElseThrow());

        assertEquals(List.of("first_login_schema"), loadedFromFirst.listDatabases());
        assertEquals(
            List.of("second_login_schema"),
            secondEnv.getCatalog(sharedCatalog).orElseThrow().listDatabases());
        assertEquals(2, construction.constructed().size());
      } finally {
        firstEnv.getCatalogManager().close();
        secondEnv.getCatalogManager().close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testPendingStoreBindingIsClearedOnCloseAndRequiresMatchingOptions() throws Exception {
    String sharedCatalog = "shared_catalog";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> stubSharedStoreCatalog(client, sharedCatalog))) {
      GravitinoCatalogStoreFactory factory = openFactory("alice", METALAKE);
      try {
        Optional<CatalogDescriptor> descriptor =
            factory.createCatalogStore().getCatalog(sharedCatalog);
        assertTrue(descriptor.isPresent());

        // Mismatched options do not receive the pending binding and clear it from the thread.
        CatalogFactory.Context mismatchedContext =
            new FactoryUtil.DefaultCatalogContext(
                sharedCatalog,
                Collections.singletonMap("other-option", "value"),
                new Configuration(),
                getClass().getClassLoader());
        assertNull(CatalogManagerBinding.fromCatalogContext(mismatchedContext));

        // A different session class loader must not receive the pending binding either.
        assertTrue(factory.createCatalogStore().getCatalog(sharedCatalog).isPresent());
        try (URLClassLoader otherClassLoader =
            new URLClassLoader(new URL[0], getClass().getClassLoader())) {
          CatalogFactory.Context otherClassLoaderContext =
              new FactoryUtil.DefaultCatalogContext(
                  sharedCatalog, Collections.emptyMap(), new Configuration(), otherClassLoader);
          assertNull(CatalogManagerBinding.fromCatalogContext(otherClassLoaderContext));
        }

        // Closing the store from another thread still invalidates this thread's pending binding.
        // Another factory keeps the manager open, so only the store's release rejects it.
        GravitinoCatalogStoreFactory keepsManagerOpen = openFactory("alice", METALAKE);
        try {
          assertTrue(factory.createCatalogStore().getCatalog(sharedCatalog).isPresent());
          Thread closer = new Thread(factory::close);
          closer.start();
          closer.join(TimeUnit.SECONDS.toMillis(10));
          assertFalse(closer.isAlive());

          CatalogFactory.Context afterCloseContext =
              new FactoryUtil.DefaultCatalogContext(
                  sharedCatalog,
                  Collections.emptyMap(),
                  new Configuration(),
                  getClass().getClassLoader());
          assertNull(CatalogManagerBinding.fromCatalogContext(afterCloseContext));
        } finally {
          keepsManagerOpen.close();
        }
      } finally {
        factory.close();
      }
    }
  }

  @Test
  void testALeftoverPendingBindingDoesNotKeepTheClientConfiguration() {
    Object store = new Object();
    CatalogManagerBinding binding =
        CatalogManagerBinding.fromSettings(
            CatalogManagerSettings.of(URI, METALAKE, config("alice")));
    WeakReference<CatalogManagerBinding> collected = new WeakReference<>(binding);
    CatalogManagerBinding.recordPendingStoreBinding(
        store, new AtomicBoolean(false), getClass().getClassLoader(), "leftover", binding, null);
    binding = null;

    // Nothing consumes the binding, as after DESCRIBE CATALOG. Once the store no longer refers
    // to the binding, the thread must not keep it, and with it the client credentials.
    await()
        .atMost(Duration.ofSeconds(30))
        .pollInterval(Duration.ofMillis(100))
        .until(
            () -> {
              System.gc();
              return collected.get() == null;
            });
    assertTrue(CatalogManagerBinding.hasPendingStoreBinding(store, "leftover"));
    CatalogManagerHold.keepAlive(store);
  }

  @Test
  void testFromSettingsFallbackDoesNotBindToAnotherHadoopUsersManager() {
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class, TestGravitinoCatalogManagerHolders::stubCatalog)) {
      GravitinoCatalogManager alice = createAsHadoopUser("alice_user");
      BaseCatalog bobCatalog =
          BaseCatalog.withManagerBinding(
              catalogWith(new GenericInMemoryCatalog("detached", "default")),
              CatalogManagerBinding.fromSettings(
                  CatalogManagerSettings.of(URI, METALAKE, Collections.emptyMap())));
      try {
        UserGroupInformation.createRemoteUser("bob_user")
            .doAs(
                (PrivilegedAction<Void>)
                    () -> {
                      bobCatalog.open();
                      IllegalStateException unbound =
                          assertThrows(IllegalStateException.class, bobCatalog::listDatabases);
                      assertTrue(
                          unbound.getMessage().contains("No GravitinoCatalogManager is registered"),
                          unbound::getMessage);
                      return null;
                    });
      } finally {
        bobCatalog.close();
        alice.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testResettingStoreKindBeforeCreateCatalogStillBindsToOriginalStore() {
    String createdCatalog = "created_catalog";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> {
              GravitinoMetalake originalMetalake =
                  metalakeWithStoreCatalog(createdCatalog, "original_schema", false);
              GravitinoMetalake otherMetalake =
                  metalakeWithStoreCatalog(createdCatalog, "other_schema", false);
              when(client.loadMetalake(METALAKE)).thenReturn(originalMetalake);
              when(client.loadMetalake(OTHER_METALAKE)).thenReturn(otherMetalake);
            })) {
      TableEnvironmentImpl original = tableEnvironmentFor("alice", METALAKE);
      TableEnvironmentImpl other = tableEnvironmentFor("alice", OTHER_METALAKE);
      try {
        original
            .getConfig()
            .getConfiguration()
            .setString("table.catalog-store.kind", "generic_in_memory");
        original
            .getConfig()
            .getConfiguration()
            .setString("table.catalog-store.gravitino.gravitino.metalake", OTHER_METALAKE);

        Configuration descriptorConfig = new Configuration();
        descriptorConfig.setString(
            CommonCatalogOptions.CATALOG_TYPE.key(), StoreBoundTestCatalogFactory.IDENTIFIER);
        original.createCatalog(
            createdCatalog, CatalogDescriptor.of(createdCatalog, descriptorConfig));

        org.apache.flink.table.catalog.Catalog loaded =
            original.getCatalog(createdCatalog).orElseThrow();
        assertEquals(List.of("original_schema"), loaded.listDatabases());
      } finally {
        original.getCatalogManager().close();
        other.getCatalogManager().close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testAlterCatalogFlowAfterMutatingStoreKindKeepsOriginalStoreBinding() {
    String sharedCatalog = "shared_catalog";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> stubSharedStoreCatalog(client, sharedCatalog))) {
      GravitinoCatalogStoreFactory originalFactory = openFactory("alice", METALAKE);
      GravitinoCatalogStoreFactory otherFactory = openFactory("alice", OTHER_METALAKE);
      try {
        CatalogStore store = originalFactory.createCatalogStore();
        // Flink's CatalogManager.alterCatalog calls getCatalog, then contains, then initCatalog
        // with modified descriptor options.
        assertTrue(store.getCatalog(sharedCatalog).isPresent());
        assertTrue(store.contains(sharedCatalog));

        Configuration mutatedConfig = factoryConfiguration("alice", OTHER_METALAKE);
        mutatedConfig.setString("table.catalog-store.kind", "generic_in_memory");
        CatalogFactory.Context alteredContext =
            new FactoryUtil.DefaultCatalogContext(
                sharedCatalog,
                Collections.singletonMap("altered-key", "new-value"),
                mutatedConfig,
                getClass().getClassLoader());
        CatalogManagerBinding resolved = CatalogManagerBinding.fromCatalogContext(alteredContext);
        assertEquals(
            CatalogManagerSettings.of(URI, METALAKE, config("alice")), resolved.settings());
      } finally {
        originalFactory.close();
        otherFactory.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testSessionCatalogAlterToGravitinoTypeBindsToOriginalStore() {
    String catalogName = "session_to_gravitino";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> {
              GravitinoMetalake original =
                  metalakeWithStoreCatalog(catalogName, "original_schema", false);
              GravitinoMetalake other =
                  metalakeWithStoreCatalog(catalogName, "other_schema", false);
              when(client.loadMetalake(METALAKE)).thenReturn(original);
              when(client.loadMetalake(OTHER_METALAKE)).thenReturn(other);
            })) {
      GravitinoCatalogStoreFactory originalFactory =
          openFactoryWithSessionCatalog("alice", METALAKE, true);
      GravitinoCatalogStoreFactory otherFactory = openFactory("alice", OTHER_METALAKE);
      try {
        CatalogStore sessionStore = originalFactory.createCatalogStore();
        Configuration inMemory = new Configuration();
        inMemory.setString(CommonCatalogOptions.CATALOG_TYPE.key(), "generic_in_memory");
        sessionStore.storeCatalog(catalogName, CatalogDescriptor.of(catalogName, inMemory));

        // Simulate Flink's alterCatalog converting the in-memory catalog to a Gravitino catalog.
        assertTrue(sessionStore.getCatalog(catalogName).isPresent());
        assertTrue(sessionStore.contains(catalogName));

        CatalogFactory.Context alteredContext =
            new FactoryUtil.DefaultCatalogContext(
                catalogName,
                Collections.singletonMap("altered-key", "value"),
                factoryConfiguration("alice", OTHER_METALAKE),
                getClass().getClassLoader());
        CatalogManagerBinding resolved = CatalogManagerBinding.fromCatalogContext(alteredContext);
        assertEquals(
            CatalogManagerSettings.of(URI, METALAKE, config("alice")), resolved.settings());
      } finally {
        originalFactory.close();
        otherFactory.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testStoreCatalogAfterInitCatalogAndShadowedContainsDoNotLeaveDanglingBindings() {
    String catalogName = "dangling_check";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> stubSharedStoreCatalog(client, catalogName))) {
      GravitinoCatalogStoreFactory factory = openFactoryWithSessionCatalog("alice", METALAKE, true);
      try {
        CatalogStore sessionStore = factory.createCatalogStore();
        // Shadowed Gravitino catalog: contains returns false and must not leave a pending binding.
        assertFalse(sessionStore.contains(catalogName));
        CatalogFactory.Context emptyContext =
            new FactoryUtil.DefaultCatalogContext(
                catalogName,
                Collections.emptyMap(),
                new Configuration(),
                getClass().getClassLoader());
        assertNull(CatalogManagerBinding.fromCatalogContext(emptyContext));

        // storeCatalog without a preceding contains (as on Flink 1.19/2.1/2.2 after initCatalog)
        // must not leave a pending binding behind.
        GravitinoCatalogStoreFactory plainFactory = openFactory("alice", OTHER_METALAKE);
        try {
          Configuration conf = new Configuration();
          conf.setString(
              CommonCatalogOptions.CATALOG_TYPE.key(), StoreBoundTestCatalogFactory.IDENTIFIER);
          plainFactory
              .createCatalogStore()
              .storeCatalog(catalogName, CatalogDescriptor.of(catalogName, conf));
          assertNull(CatalogManagerBinding.fromCatalogContext(emptyContext));
        } finally {
          plainFactory.close();
        }
      } finally {
        factory.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testAcquireReleasesHoldWhenDuplicateClientCloseThrows() throws Exception {
    CountDownLatch building = new CountDownLatch(2);
    CountDownLatch releaseFirst = new CountDownLatch(1);
    CountDownLatch releaseSecond = new CountDownLatch(1);
    IllegalStateException closeFailure = new IllegalStateException("close failed");
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<GravitinoCatalogManager> first =
          executor.submit(
              () -> {
                try (MockedConstruction<GravitinoAdminClient> ignored =
                    clients(building, releaseFirst)) {
                  return GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
                }
              });
      Future<GravitinoCatalogManager> second =
          executor.submit(
              () -> {
                try (MockedConstruction<GravitinoAdminClient> ignored =
                    mockConstruction(
                        GravitinoAdminClient.class,
                        (client, context) -> {
                          stub(client, context);
                          doThrow(closeFailure).when(client).close();
                          building.countDown();
                          assertTrue(releaseSecond.await(30, TimeUnit.SECONDS));
                        })) {
                  return GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
                }
              });
      assertTrue(building.await(30, TimeUnit.SECONDS));

      // Let first register first so second deterministically loses the race and hits the
      // duplicate-client close rollback path.
      releaseFirst.countDown();
      GravitinoCatalogManager winner = first.get(30, TimeUnit.SECONDS);

      releaseSecond.countDown();
      Exception failure = assertThrows(Exception.class, () -> second.get(30, TimeUnit.SECONDS));
      assertSame(closeFailure, failure.getCause());

      // The loser rolled back its hold, so a single close on winner unregisters the manager.
      winner.close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    } finally {
      releaseFirst.countDown();
      releaseSecond.countDown();
      executor.shutdownNow();
      executor.awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void testFailedCatalogOpenClearsLoadedCatalogAndDirectStoreCloseInvalidatesBinding() {
    String sharedCatalog = "shared_catalog";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> stubSharedStoreCatalog(client, sharedCatalog))) {
      // This hold keeps the manager open, so only the store's own close can reject its binding.
      GravitinoCatalogManager manager =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoCatalogStoreFactory factory = openFactory("alice");
      try {
        GravitinoCatalogStore factoryStore = (GravitinoCatalogStore) factory.createCatalogStore();
        assertTrue(factoryStore.getCatalog(sharedCatalog).isPresent());
        assertTrue(CatalogManagerBinding.hasPendingStoreBinding(factoryStore, sharedCatalog));
        // Closed directly on this thread, without closing its factory.
        factoryStore.close();

        CatalogFactory.Context context =
            new FactoryUtil.DefaultCatalogContext(
                sharedCatalog,
                Collections.emptyMap(),
                new Configuration(),
                getClass().getClassLoader());
        assertNull(CatalogManagerBinding.fromCatalogContext(context));

        // Direct close on a store constructed with an external manager must not close the manager.
        new GravitinoCatalogStore(manager).close();
        assertSame(manager, GravitinoCatalogManager.get());

        // Failed open after catalog() populated loadedCatalog must clear loadedCatalog.
        AbstractCatalog nativeCatalog = mock(AbstractCatalog.class);
        BaseCatalog failingCatalog =
            new BaseCatalog(sharedCatalog, Map.of(), "default", null, null) {
              @Override
              protected AbstractCatalog realCatalog() {
                return nativeCatalog;
              }

              @Override
              protected void openCatalog() {
                catalog();
                throw new IllegalStateException("open failed after load");
              }

              @Override
              protected CatalogCompat catalogCompat() {
                return null;
              }
            };
        assertThrows(IllegalStateException.class, failingCatalog::open);
        assertNull(loadedCatalogOf(failingCatalog));
      } finally {
        factory.close();
        manager.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testStoreFactoryOpenAcceptsNullSessionConfiguration() {
    try (MockedConstruction<GravitinoAdminClient> ignored = clients()) {
      Map<String, String> storeOptions =
          ImmutableMap.of(
              GravitinoCatalogStoreFactoryOptions.GRAVITINO_URI.key(),
              URI,
              GravitinoCatalogStoreFactoryOptions.GRAVITINO_METALAKE.key(),
              METALAKE,
              "gravitino.client.auth.type",
              "basic",
              "gravitino.client.basic.username",
              "alice",
              "gravitino.client.basic.password",
              "a-password");
      CatalogStoreFactory.Context context =
          new FactoryUtil.DefaultCatalogStoreContext(
              storeOptions, null, getClass().getClassLoader());
      GravitinoCatalogStoreFactory factory = new GravitinoCatalogStoreFactory();
      factory.open(context);
      try {
        assertEquals(Sets.newHashSet("catalog"), factory.createCatalogStore().listCatalogs());
      } finally {
        factory.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testJdbcCatalogFactoryConsumesStoreBindingBeforeRemovingDriverOption() {
    String jdbcCatalog = "shared_jdbc";
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(
            GravitinoAdminClient.class,
            (client, context) -> {
              GravitinoMetalake original =
                  metalakeWithStoreCatalog(jdbcCatalog, "original_schema", true);
              GravitinoMetalake other = metalakeWithStoreCatalog(jdbcCatalog, "other_schema", true);
              when(client.loadMetalake(METALAKE)).thenReturn(original);
              when(client.loadMetalake(OTHER_METALAKE)).thenReturn(other);
            })) {
      GravitinoCatalogStoreFactory originalFactory = openFactory("alice", METALAKE);
      GravitinoCatalogStoreFactory otherFactory = openFactory("alice", OTHER_METALAKE);
      try {
        GravitinoCatalogManager originalManager =
            GravitinoCatalogManager.registeredFor(
                CatalogManagerBinding.fromSettings(
                    CatalogManagerSettings.of(URI, METALAKE, config("alice"))));
        Map<String, String> descriptorOptions = new HashMap<>();
        descriptorOptions.put(CommonCatalogOptions.CATALOG_TYPE.key(), "gravitino-jdbc-mysql");
        descriptorOptions.put(JdbcPropertiesConstants.FLINK_DRIVER, "com.mysql.cj.jdbc.Driver");
        descriptorOptions.put(
            JdbcPropertiesConstants.FLINK_JDBC_URL, "jdbc:mysql://localhost:3306");
        // Kept reachable through the factory call, as a store keeps its own binding.
        CatalogManagerBinding storeBinding = CatalogManagerBinding.forManager(originalManager);
        CatalogManagerBinding.recordPendingStoreBinding(
            originalFactory.createCatalogStore(),
            new AtomicBoolean(false),
            getClass().getClassLoader(),
            jdbcCatalog,
            storeBinding,
            descriptorOptions);

        Map<String, String> factoryOptions = new HashMap<>(descriptorOptions);
        factoryOptions.remove(CommonCatalogOptions.CATALOG_TYPE.key());
        CatalogFactory.Context mutatedContext =
            new FactoryUtil.DefaultCatalogContext(
                jdbcCatalog,
                factoryOptions,
                factoryConfiguration("alice", OTHER_METALAKE),
                getClass().getClassLoader());

        GravitinoJdbcCatalogFactory jdbcFactory =
            new GravitinoJdbcCatalogFactory() {
              @Override
              protected SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter() {
                return null;
              }

              @Override
              protected org.apache.flink.table.catalog.Catalog newCatalog(
                  Context context,
                  String defaultDatabase,
                  SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
                  PartitionConverter partitionConverter) {
                return catalogWith(
                    context.getName(), new GenericInMemoryCatalog(context.getName(), "default"));
              }

              @Override
              public String factoryIdentifier() {
                return "gravitino-jdbc-mysql";
              }

              @Override
              public String gravitinoCatalogProvider() {
                return "jdbc-mysql";
              }

              @Override
              public CatalogPropertiesConverter catalogPropertiesConverter() {
                return null;
              }
            };

        BaseCatalog created = (BaseCatalog) jdbcFactory.createCatalog(mutatedContext);
        CatalogManagerHold.keepAlive(storeBinding);
        try {
          created.open();
          assertEquals(List.of("original_schema"), created.listDatabases());
        } finally {
          created.close();
        }
      } finally {
        originalFactory.close();
        otherFactory.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  /**
   * Calls {@link GravitinoCatalogManager#create} and keeps the calling thread in the constructor of
   * the client until {@code release} counts down. The client that the call builds is a mock.
   *
   * @param building counts down when the client of the call is being built
   * @param release lets the call go on when it counts down
   * @param clients receives the clients that were built on the calling thread
   * @param username the user name of the configuration of the call
   * @return the manager of the call
   */
  private static GravitinoCatalogManager createHeldWhileTheClientIsBuilt(
      CountDownLatch building,
      CountDownLatch release,
      List<GravitinoAdminClient> clients,
      String username)
      throws Exception {
    GravitinoCatalogManager manager = null;
    try (MockedConstruction<GravitinoAdminClient> construction = clients(building, release)) {
      manager = GravitinoCatalogManager.create(URI, METALAKE, config(username));
      clients.addAll(construction.constructed());
    }
    return manager;
  }

  /** Mocks the Gravitino client that the manager builds. */
  private static MockedConstruction<GravitinoAdminClient> clients() {
    return mockConstruction(GravitinoAdminClient.class, TestGravitinoCatalogManagerHolders::stub);
  }

  /**
   * Mocks the Gravitino client that the manager builds, and keeps the building thread in the
   * constructor until {@code release} counts down. Mockito's construction mocking is only active on
   * the thread that created it, so a thread that builds a client has to create its own.
   *
   * @param building counts down when a client is being built
   * @param release lets the building threads go on when it counts down
   */
  private static MockedConstruction<GravitinoAdminClient> clients(
      CountDownLatch building, CountDownLatch release) {
    return mockConstruction(
        GravitinoAdminClient.class,
        (client, context) -> {
          stub(client, context);
          building.countDown();
          try {
            assertTrue(release.await(30, TimeUnit.SECONDS), "the calls were not released to go on");
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while building a client", e);
          }
        });
  }

  private static void stub(GravitinoAdminClient client, MockedConstruction.Context context) {
    GravitinoMetalake metalake = mock(GravitinoMetalake.class);
    when(metalake.listCatalogs()).thenReturn(new String[] {"catalog"});
    when(client.loadMetalake(anyString())).thenReturn(metalake);
  }

  private static void stubCatalog(GravitinoAdminClient client, MockedConstruction.Context context) {
    GravitinoMetalake original = metalakeWithSchema("original_schema");
    GravitinoMetalake replacement = metalakeWithSchema("other_schema");
    when(client.loadMetalake(anyString())).thenReturn(original);
    when(client.loadMetalake("other_metalake")).thenReturn(replacement);
  }

  private static GravitinoMetalake metalakeWithSchema(String schemaName) {
    GravitinoMetalake metalake = mock(GravitinoMetalake.class);
    Catalog catalog = mock(Catalog.class);
    SupportsSchemas schemas = mock(SupportsSchemas.class);
    when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(catalog.asSchemas()).thenReturn(schemas);
    when(schemas.listSchemas()).thenReturn(new String[] {schemaName});
    when(metalake.loadCatalog(anyString()))
        .thenAnswer(
            call -> {
              if ("detached".equals(call.getArgument(0))) {
                return catalog;
              }
              throw new NoSuchCatalogException("Catalog is missing");
            });
    return metalake;
  }

  private static TableEnvironmentImpl environmentWithListener(String username) {
    return environmentWithListener(username, METALAKE);
  }

  private static TableEnvironmentImpl environmentWithListener(String username, String metalake) {
    Configuration configuration = factoryConfiguration(username, metalake);
    configuration.set(
        TableConfigOptions.TABLE_CATALOG_MODIFICATION_LISTENERS,
        List.of(NoOpCatalogModificationListenerFactory.IDENTIFIER));
    return (TableEnvironmentImpl)
        TableEnvironment.create(
            EnvironmentSettings.newInstance()
                .inBatchMode()
                .withConfiguration(configuration)
                .build());
  }

  @SuppressWarnings("deprecation")
  private static BaseCatalog catalogFromTableEnvironment(
      AtomicReference<WeakReference<TableEnvironment>> environment) {
    TableEnvironment tableEnvironment =
        TableEnvironment.create(
            EnvironmentSettings.newInstance()
                .inBatchMode()
                .withConfiguration(factoryConfiguration("alice"))
                .build());
    environment.set(new WeakReference<>(tableEnvironment));
    BaseCatalog catalog = catalogWith(new GenericInMemoryCatalog("detached", "default"));
    tableEnvironment.registerCatalog("detached", catalog);
    return (BaseCatalog) tableEnvironment.getCatalog("detached").orElseThrow();
  }

  private static BaseCatalog catalogWith(AbstractCatalog nativeCatalog) {
    return catalogWith("detached", nativeCatalog);
  }

  private static BaseCatalog catalogWith(String catalogName, AbstractCatalog nativeCatalog) {
    return new BaseCatalog(catalogName, Map.of(), "default", null, null) {
      @Override
      protected AbstractCatalog realCatalog() {
        return nativeCatalog;
      }

      @Override
      protected CatalogCompat catalogCompat() {
        return null;
      }
    };
  }

  /** Returns how many of the given clients have been closed. */
  private static int closedClients(List<GravitinoAdminClient> clients) {
    int closed = 0;
    for (GravitinoAdminClient client : clients) {
      boolean isClosed =
          mockingDetails(client).getInvocations().stream()
              .anyMatch(invocation -> invocation.getMethod().getName().equals("close"));
      if (isClosed) {
        closed++;
      }
    }
    return closed;
  }

  /**
   * Returns the lock that {@code create} and {@code close} of the manager take. The lock is private
   * in the manager. Only tests that hold it call this method, so that a manager without such a
   * field fails exactly those tests.
   */
  private static Object lockOfManager() {
    try {
      Field field = GravitinoCatalogManager.class.getDeclaredField("LOCK");
      field.setAccessible(true);
      return field.get(null);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("GravitinoCatalogManager has no lock", e);
    }
  }

  @SuppressWarnings("unchecked")
  private static List<CatalogManagerHold> snapshotTrackedHolds() {
    try {
      Field field = CatalogManagerHold.class.getDeclaredField("HOLDS");
      field.setAccessible(true);
      Set<CatalogManagerHold> holds = (Set<CatalogManagerHold>) field.get(null);
      synchronized (holds) {
        return new ArrayList<>(holds);
      }
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("CatalogManagerHold has no HOLDS set", e);
    }
  }

  private static Object loadedCatalogOf(BaseCatalog catalog) {
    try {
      Field field = BaseCatalog.class.getDeclaredField("loadedCatalog");
      field.setAccessible(true);
      return field.get(catalog);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("BaseCatalog has no loadedCatalog field", e);
    }
  }

  private static GravitinoCatalogStoreFactory openFactoryWithSessionCatalog(
      String username, String metalake, boolean shadowing) {
    Configuration conf = factoryConfiguration(username, metalake);
    String prefix = "table.catalog-store.gravitino.gravitino.";
    conf.setString(prefix + "enableSessionCatalogSupport", "true");
    conf.setString(prefix + "enableSessionCatalogShadowing", String.valueOf(shadowing));
    GravitinoCatalogStoreFactory factory = new GravitinoCatalogStoreFactory();
    factory.open(
        TableFactoryUtil.buildCatalogStoreFactoryContext(
            conf, TestGravitinoCatalogManagerHolders.class.getClassLoader()));
    return factory;
  }

  /** Returns the private registry of the manager. Read it with {@link #lockOfManager()} held. */
  @SuppressWarnings("unchecked")
  private static Map<?, GravitinoCatalogManager> registeredManagers() {
    try {
      Field field = GravitinoCatalogManager.class.getDeclaredField("MANAGERS");
      field.setAccessible(true);
      return (Map<?, GravitinoCatalogManager>) field.get(null);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("GravitinoCatalogManager has no registry", e);
    }
  }

  private static int registeredManagerCount() {
    synchronized (lockOfManager()) {
      return registeredManagers().size();
    }
  }

  /**
   * Waits until one thread has finished and the other is blocked. The blocked state is checked on
   * consecutive polls, because a thread can block briefly on another monitor on its way.
   */
  private static void awaitOneBlockedAndOneDone(Thread first, Thread second)
      throws InterruptedException {
    long started = System.nanoTime();
    int stablePolls = 0;
    while (stablePolls < 50 && System.nanoTime() - started < TimeUnit.SECONDS.toNanos(10)) {
      Set<Thread.State> states = Sets.newHashSet(first.getState(), second.getState());
      boolean settled =
          states.equals(Sets.newHashSet(Thread.State.BLOCKED, Thread.State.TERMINATED));
      stablePolls = settled ? stablePolls + 1 : 0;
      Thread.sleep(1);
    }
    assertEquals(
        Sets.newHashSet(Thread.State.BLOCKED, Thread.State.TERMINATED),
        Sets.newHashSet(first.getState(), second.getState()));
  }

  private static Map<String, String> config(String username) {
    return ImmutableMap.of(
        GravitinoCatalogStoreFactoryOptions.AUTH_TYPE,
        GravitinoCatalogStoreFactoryOptions.BASIC,
        GravitinoCatalogStoreFactoryOptions.BASIC_USERNAME,
        username,
        GravitinoCatalogStoreFactoryOptions.BASIC_PASSWORD,
        "a-password");
  }

  private static GravitinoCatalogManager createAsHadoopUser(String username) {
    return createAsHadoopUser(username, Collections.emptyMap());
  }

  private static GravitinoCatalogManager createAsHadoopUser(
      String username, Map<String, String> clientConfig) {
    return createAsHadoopUser(UserGroupInformation.createRemoteUser(username), clientConfig);
  }

  private static GravitinoCatalogManager createAsHadoopUser(
      UserGroupInformation user, Map<String, String> clientConfig) {
    return user.doAs(
        (PrivilegedAction<GravitinoCatalogManager>)
            () -> GravitinoCatalogManager.create(URI, METALAKE, clientConfig));
  }

  /** Opens a store factory with the given user name in its client configuration. */
  private static GravitinoCatalogStoreFactory openFactory(String username) {
    return openFactory(username, METALAKE);
  }

  private static GravitinoCatalogStoreFactory openFactory(String username, String metalake) {
    Configuration conf = factoryConfiguration(username, metalake);
    GravitinoCatalogStoreFactory factory = new GravitinoCatalogStoreFactory();
    factory.open(
        TableFactoryUtil.buildCatalogStoreFactoryContext(
            conf, TestGravitinoCatalogManagerHolders.class.getClassLoader()));
    return factory;
  }

  /** Returns a catalog as a factory creates it in a session with the given store settings. */
  private static BaseCatalog catalogOfSession(String username, String metalake) {
    CatalogManagerSettings storeSettings =
        CatalogManagerSettings.fromSessionConfiguration(
            factoryConfiguration(username, metalake),
            TestGravitinoCatalogManagerHolders.class.getClassLoader());
    return BaseCatalog.withManagerBinding(
        catalogWith(new GenericInMemoryCatalog("detached", "default")),
        CatalogManagerBinding.fromSettings(storeSettings));
  }

  private static void stubSharedStoreCatalog(GravitinoAdminClient client, String catalogName) {
    GravitinoMetalake original = metalakeWithStoreCatalog(catalogName, "original_schema", true);
    GravitinoMetalake other = metalakeWithStoreCatalog(catalogName, "other_schema", true);
    when(client.loadMetalake(METALAKE)).thenReturn(original);
    when(client.loadMetalake(OTHER_METALAKE)).thenReturn(other);
  }

  private static GravitinoMetalake metalakeWithStoreCatalog(
      String catalogName, String schemaName, boolean exists) {
    GravitinoMetalake metalake = mock(GravitinoMetalake.class);
    Catalog catalog = mock(Catalog.class);
    SupportsSchemas schemas = mock(SupportsSchemas.class);
    when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(catalog.provider()).thenReturn(StoreBoundTestCatalogFactory.PROVIDER);
    when(catalog.properties()).thenReturn(Collections.emptyMap());
    when(catalog.supportsSecrets()).thenThrow(new UnsupportedOperationException());
    when(catalog.supportsCredentials()).thenThrow(new UnsupportedOperationException());
    when(catalog.asSchemas()).thenReturn(schemas);
    when(schemas.listSchemas()).thenReturn(new String[] {schemaName});
    when(metalake.catalogExists(catalogName)).thenReturn(exists);
    when(metalake.loadCatalog(anyString()))
        .thenAnswer(
            call -> {
              if (catalogName.equals(call.getArgument(0))) {
                return catalog;
              }
              throw new NoSuchCatalogException("Catalog is missing");
            });
    when(metalake.createCatalog(eq(catalogName), any(), any(), any(), any())).thenReturn(catalog);
    return metalake;
  }

  private static TableEnvironmentImpl tableEnvironmentFor(String username, String metalake) {
    return (TableEnvironmentImpl)
        TableEnvironment.create(
            EnvironmentSettings.newInstance()
                .inBatchMode()
                .withConfiguration(factoryConfiguration(username, metalake))
                .build());
  }

  /**
   * Opens a catalog with a settings-only binding as the given Hadoop user while managers of
   * "first_user" and "second_user" are registered, and verifies that its requests reach the manager
   * built at the given index.
   */
  private static void assertCatalogUsesTheManagerOf(String hadoopUser, int expectedIndex) {
    try (MockedConstruction<GravitinoAdminClient> construction =
        mockConstruction(
            GravitinoAdminClient.class, TestGravitinoCatalogManagerHolders::stubCatalog)) {
      GravitinoCatalogManager first = createAsHadoopUser("first_user");
      GravitinoCatalogManager second = createAsHadoopUser("second_user");
      BaseCatalog catalog =
          BaseCatalog.withManagerBinding(
              catalogWith(new GenericInMemoryCatalog("detached", "default")),
              CatalogManagerBinding.fromSettings(
                  CatalogManagerSettings.of(URI, METALAKE, Collections.emptyMap())));
      try {
        UserGroupInformation.createRemoteUser(hadoopUser)
            .doAs(
                (PrivilegedAction<Void>)
                    () -> {
                      catalog.open();
                      return null;
                    });
        catalog.listDatabases();
        GravitinoMetalake expected =
            construction.constructed().get(expectedIndex).loadMetalake(METALAKE);
        GravitinoMetalake other =
            construction.constructed().get(1 - expectedIndex).loadMetalake(METALAKE);
        verify(expected).loadCatalog("detached");
        verify(other, never()).loadCatalog("detached");
      } finally {
        catalog.close();
        first.close();
        second.close();
      }
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  private static TableEnvironmentImpl inMemoryStoreTableEnvironment() {
    return (TableEnvironmentImpl)
        TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
  }

  /**
   * Reads the descriptor of a catalog from the store of a Gravitino-backed environment without
   * loading the catalog, as {@code SHOW CREATE CATALOG} does, and then creates a catalog with the
   * same options in an environment that uses Flink's in-memory store. That catalog must not receive
   * the manager of the Gravitino-backed environment while several managers are registered.
   */
  private static void assertCatalogOfInMemoryEnvironmentIsUnbound(
      TableEnvironmentImpl gravitinoBacked,
      TableEnvironmentImpl inMemory,
      String catalogName,
      boolean storeHandsOffBinding) {
    CatalogStore gravitinoStore = catalogStoreOf(gravitinoBacked);
    CatalogDescriptor descriptor = gravitinoStore.getCatalog(catalogName).orElseThrow();
    // A store built with the public constructor knows no session, so it hands off no binding.
    assertEquals(
        storeHandsOffBinding,
        CatalogManagerBinding.hasPendingStoreBinding(gravitinoStore, catalogName));

    // The catalog fails to open or to serve a request; it never reaches the other client.
    IllegalStateException unbound =
        assertThrows(
            IllegalStateException.class,
            () -> {
              inMemory.createCatalog(
                  catalogName, CatalogDescriptor.of(catalogName, descriptor.getConfiguration()));
              inMemory.getCatalog(catalogName).orElseThrow().listDatabases();
            });
    assertTrue(unbound.getMessage().contains(MULTIPLE), unbound.getMessage());
  }

  /** Returns the catalog store of an environment. Flink 1.19 has no public accessor for it. */
  private static CatalogStore catalogStoreOf(TableEnvironmentImpl environment) {
    try {
      Field field = CatalogManager.class.getDeclaredField("catalogStoreHolder");
      field.setAccessible(true);
      return ((CatalogStoreHolder) field.get(environment.getCatalogManager())).catalogStore();
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("CatalogManager has no catalogStoreHolder field", e);
    }
  }

  private static TableEnvironmentImpl tableEnvironmentAsHadoopUser(String username) {
    return tableEnvironmentAsHadoopUser(UserGroupInformation.createRemoteUser(username));
  }

  private static TableEnvironmentImpl tableEnvironmentAsHadoopUser(UserGroupInformation user) {
    Configuration conf = new Configuration();
    String prefix = "table.catalog-store.gravitino.gravitino.";
    conf.setString("table.catalog-store.kind", "gravitino");
    conf.setString(prefix + "uri", URI);
    conf.setString(prefix + "metalake", METALAKE);
    return user.doAs(
        (PrivilegedAction<TableEnvironmentImpl>)
            () ->
                (TableEnvironmentImpl)
                    TableEnvironment.create(
                        EnvironmentSettings.newInstance()
                            .inBatchMode()
                            .withConfiguration(conf)
                            .build()));
  }

  private static Configuration factoryConfiguration(String username) {
    return factoryConfiguration(username, METALAKE);
  }

  private static Configuration factoryConfiguration(String username, String metalake) {
    Configuration conf = new Configuration();
    String prefix = "table.catalog-store.gravitino.gravitino.";
    conf.setString("table.catalog-store.kind", "gravitino");
    conf.setString(prefix + "uri", URI);
    conf.setString(prefix + "metalake", metalake);
    conf.setString(prefix + "client.auth.type", "basic");
    conf.setString(prefix + "client.basic.username", username);
    conf.setString(prefix + "client.basic.password", "a-password");
    return conf;
  }
}
