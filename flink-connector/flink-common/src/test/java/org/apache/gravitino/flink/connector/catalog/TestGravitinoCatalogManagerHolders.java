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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.factories.TableFactoryUtil;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactory;
import org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

/**
 * Tests that holds on {@link GravitinoCatalogManager} are counted: the manager stays open until as
 * many {@code close} calls were made as there were {@code create} calls that got it, whoever makes
 * them. The tests also check that {@code create} and {@code close} take one lock: a call does not
 * go on while another thread holds the lock. The Gravitino client of the manager is a mock: no
 * server is needed, and the tests can see when the client is closed.
 */
public class TestGravitinoCatalogManagerHolders {

  private static final String URI = "http://127.0.0.1:1";
  private static final String METALAKE = "metalake";
  private static final String CONFLICT =
      "Creating GravitinoCatalogManager with different configuration is not supported";

  @AfterEach
  void tearDown() {
    // Close until no manager is registered: a test that failed may have left holds behind.
    for (int i = 0; i < 10; i++) {
      try {
        GravitinoCatalogManager.get().close();
      } catch (IllegalStateException e) {
        // No manager is registered any more.
        return;
      }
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
    }
  }

  @Test
  void testACreateWithAnotherConfigurationWhileAManagerIsBeingBuiltReportsTheConflict()
      throws Exception {
    CountDownLatch building = new CountDownLatch(2);
    CountDownLatch release = new CountDownLatch(1);
    List<GravitinoAdminClient> clientsOfFirst = Collections.synchronizedList(new ArrayList<>());
    List<GravitinoAdminClient> clientsOfSecond = Collections.synchronizedList(new ArrayList<>());
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<Object> first =
          executor.submit(() -> createOrConflict(building, release, clientsOfFirst, "alice"));
      Future<Object> second =
          executor.submit(() -> createOrConflict(building, release, clientsOfSecond, "bob"));
      assertTrue(building.await(30, TimeUnit.SECONDS), "both calls are building a manager");
      release.countDown();
      Object resultOfFirst = first.get(30, TimeUnit.SECONDS);
      Object resultOfSecond = second.get(30, TimeUnit.SECONDS);

      // Whichever call registered its manager first, the other one reports the conflict, and the
      // client it built is closed.
      boolean firstWon = resultOfFirst instanceof GravitinoCatalogManager;
      GravitinoCatalogManager manager =
          assertInstanceOf(
              GravitinoCatalogManager.class, firstWon ? resultOfFirst : resultOfSecond);
      IllegalStateException conflict =
          assertInstanceOf(IllegalStateException.class, firstWon ? resultOfSecond : resultOfFirst);
      List<GravitinoAdminClient> clientsOfWinner = firstWon ? clientsOfFirst : clientsOfSecond;
      List<GravitinoAdminClient> clientsOfLoser = firstWon ? clientsOfSecond : clientsOfFirst;

      assertTrue(conflict.getMessage().contains(CONFLICT), conflict.getMessage());
      assertSame(manager, GravitinoCatalogManager.get());
      assertEquals(config(firstWon ? "alice" : "bob"), manager.getGravitinoClientConfig());
      assertEquals(1, clientsOfWinner.size());
      assertEquals(1, clientsOfLoser.size());
      assertEquals(0, closedClients(new ArrayList<>(clientsOfWinner)));
      assertEquals(1, closedClients(new ArrayList<>(clientsOfLoser)));

      manager.close();
      assertEquals(1, closedClients(new ArrayList<>(clientsOfWinner)));
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    } finally {
      release.countDown();
      executor.shutdownNow();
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
      first.close();
      GravitinoCatalogManager manager = GravitinoCatalogManager.get();
      assertEquals(Sets.newHashSet("catalog"), manager.listCatalogs());
      verify(client, never()).close();

      second.close();
      verify(client).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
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
  void testCloseAndCreateWaitForOneLock() throws Exception {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogManager manager =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoAdminClient client = construction.constructed().get(0);
      Object lock = lockOfManager();
      ExecutorService executor = Executors.newFixedThreadPool(2);
      try {
        Future<?> closed;
        Future<GravitinoCatalogManager> created;
        synchronized (lock) {
          // The calls start while this thread holds the lock.
          closed = executor.submit(manager::close);
          created =
              executor.submit(() -> GravitinoCatalogManager.create(URI, METALAKE, config("alice")));
          // close and create take the lock: neither call finishes while this thread holds it.
          assertThrows(TimeoutException.class, () -> closed.get(1, TimeUnit.SECONDS));
          assertThrows(TimeoutException.class, () -> created.get(1, TimeUnit.SECONDS));
        }
        closed.get(30, TimeUnit.SECONDS);
        GravitinoCatalogManager held = created.get(30, TimeUnit.SECONDS);

        // Two holds before, one close and one create: two holds are left, whichever call got the
        // lock first. The manager is registered and its client is open.
        assertSame(manager, held);
        assertSame(manager, GravitinoCatalogManager.get());
        verify(client, never()).close();
        manager.close();
        verify(client, never()).close();
        manager.close();
        verify(client).close();
        assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
      } finally {
        executor.shutdownNow();
      }
    }
  }

  @Test
  void testACallThatBuiltItsClientWaitsForTheLockBeforeItRegistersTheManager() throws Exception {
    CountDownLatch building = new CountDownLatch(1);
    CountDownLatch releaseBuild = new CountDownLatch(1);
    CountDownLatch locked = new CountDownLatch(1);
    CountDownLatch releaseLock = new CountDownLatch(1);
    List<GravitinoAdminClient> clients = Collections.synchronizedList(new ArrayList<>());
    Object lock = lockOfManager();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<GravitinoCatalogManager> created =
          executor.submit(
              () -> createHeldWhileTheClientIsBuilt(building, releaseBuild, clients, "alice"));
      // The call found no manager and is building its client. It does not hold the lock there, so
      // another thread can take the lock now.
      assertTrue(building.await(30, TimeUnit.SECONDS), "the call is building its client");
      Future<Boolean> holding =
          executor.submit(
              () -> {
                synchronized (lock) {
                  locked.countDown();
                  return releaseLock.await(30, TimeUnit.SECONDS);
                }
              });
      assertTrue(
          locked.await(30, TimeUnit.SECONDS), "the lock was taken while the client is built");
      releaseBuild.countDown();

      // The client is built. The call does not register its manager before the lock is free.
      assertThrows(TimeoutException.class, () -> created.get(1, TimeUnit.SECONDS));
      releaseLock.countDown();
      assertTrue(holding.get(30, TimeUnit.SECONDS), "the lock was held until it was released");

      // The call registered the manager whose client it built, and its hold is the one that is
      // left.
      GravitinoCatalogManager manager = created.get(30, TimeUnit.SECONDS);
      assertEquals(1, clients.size());
      assertSame(manager, GravitinoCatalogManager.get());
      assertEquals(0, closedClients(new ArrayList<>(clients)));
      manager.close();
      assertEquals(1, closedClients(new ArrayList<>(clients)));
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    } finally {
      releaseBuild.countDown();
      releaseLock.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void testACloseMoreThanThereAreCreateCallsReleasesAnotherHoldersHold() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogManager first =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoAdminClient client = construction.constructed().get(0);
      assertEquals(1, construction.constructed().size());

      // Two create calls hold the manager. The manager cannot tell which caller closes it: the
      // first close call from the first caller releases one hold, and the second one the other.
      first.close();
      assertSame(first, GravitinoCatalogManager.get());
      verify(client, never()).close();
      first.close();

      verify(client).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testClosingAnUnregisteredManagerDoesNotReleaseTheNewerOne() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogManager first =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      first.close();
      GravitinoCatalogManager second = GravitinoCatalogManager.create(URI, METALAKE, config("bob"));
      GravitinoAdminClient clientOfSecond = construction.constructed().get(1);

      first.close();

      // The second manager is held once, by its own create call, and that hold is still there.
      assertSame(second, GravitinoCatalogManager.get());
      verify(clientOfSecond, never()).close();
      second.close();
      verify(clientOfSecond).close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testAFactoryWithAnotherConfigurationIsRejected() {
    try (MockedConstruction<GravitinoAdminClient> ignored = clients()) {
      GravitinoCatalogStoreFactory first = openFactory("alice");

      // The hold of the first factory counts: its manager is registered.
      IllegalStateException conflict =
          assertThrows(IllegalStateException.class, () -> openFactory("bob"));
      assertTrue(conflict.getMessage().contains(CONFLICT), conflict.getMessage());
      first.close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testAConflictNamesTheRegisteredManagerAndTheRequestedConfiguration() {
    try (MockedConstruction<GravitinoAdminClient> ignored = clients()) {
      GravitinoCatalogManager manager =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      Map<String, String> requested = config("bob");

      IllegalStateException conflict =
          assertThrows(
              IllegalStateException.class,
              () -> GravitinoCatalogManager.create(URI, METALAKE, requested));

      // The message names the registered manager and the requested configuration, in the text
      // that the unfixed code has as well.
      assertEquals(
          String.format(
              "Creating GravitinoCatalogManager with different configuration is not supported. "
                  + "Current singleton %s. "
                  + "Creating with gravitinoUri=%s, metalakeName=%s, gravitinoClientConfig=%s",
              manager, URI, METALAKE, requested),
          conflict.getMessage());
      manager.close();
      assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
    }
  }

  @Test
  void testGetReportsTheManagerAsClosedWhileItsClientIsClosed() {
    try (MockedConstruction<GravitinoAdminClient> construction = clients()) {
      GravitinoCatalogManager manager =
          GravitinoCatalogManager.create(URI, METALAKE, config("alice"));
      GravitinoAdminClient client = construction.constructed().get(0);
      // The last close call marks the manager as closed before it closes the client, and
      // unregisters the manager afterwards. Recorded, not asserted, while the client is closed:
      // an exception from here would keep the manager registered for the next tests.
      List<String> messagesOfGet = new ArrayList<>();
      doAnswer(
              invocation -> {
                try {
                  GravitinoCatalogManager.get();
                  messagesOfGet.add("no exception");
                } catch (IllegalStateException e) {
                  messagesOfGet.add(e.getMessage());
                }
                return null;
              })
          .when(client)
          .close();

      manager.close();

      // While the client was being closed, get reported the manager as closed.
      assertEquals(
          Collections.singletonList("GravitinoCatalogManager is already closed"), messagesOfGet);
      // After the close call, no manager is registered.
      IllegalStateException unregistered =
          assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
      assertEquals("GravitinoCatalogManager has not created yet", unregistered.getMessage());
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

  /**
   * Calls {@link GravitinoCatalogManager#create} as {@link #createHeldWhileTheClientIsBuilt} does,
   * and returns the {@link IllegalStateException} of a conflict instead of throwing it.
   *
   * @param building counts down when the client of the call is being built
   * @param release lets the call go on when it counts down
   * @param clients receives the clients that were built on the calling thread
   * @param username the user name of the configuration of the call
   * @return the manager of the call, or the {@link IllegalStateException} of a conflict
   */
  private static Object createOrConflict(
      CountDownLatch building,
      CountDownLatch release,
      List<GravitinoAdminClient> clients,
      String username)
      throws Exception {
    Object result;
    try (MockedConstruction<GravitinoAdminClient> construction = clients(building, release)) {
      try {
        result = GravitinoCatalogManager.create(URI, METALAKE, config(username));
      } catch (IllegalStateException e) {
        result = e;
      }
      clients.addAll(construction.constructed());
    }
    return result;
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

  private static Map<String, String> config(String username) {
    return ImmutableMap.of(
        GravitinoCatalogStoreFactoryOptions.AUTH_TYPE,
        GravitinoCatalogStoreFactoryOptions.BASIC,
        GravitinoCatalogStoreFactoryOptions.BASIC_USERNAME,
        username,
        GravitinoCatalogStoreFactoryOptions.BASIC_PASSWORD,
        "a-password");
  }

  /** Opens a store factory with the given user name in its client configuration. */
  private GravitinoCatalogStoreFactory openFactory(String username) {
    Configuration conf = new Configuration();
    String prefix = "table.catalog-store.gravitino.gravitino.";
    conf.setString("table.catalog-store.kind", "gravitino");
    conf.setString(prefix + "uri", URI);
    conf.setString(prefix + "metalake", METALAKE);
    conf.setString(prefix + "client.auth.type", "basic");
    conf.setString(prefix + "client.basic.username", username);
    conf.setString(prefix + "client.basic.password", "a-password");
    GravitinoCatalogStoreFactory factory = new GravitinoCatalogStoreFactory();
    factory.open(
        TableFactoryUtil.buildCatalogStoreFactoryContext(conf, getClass().getClassLoader()));
    return factory;
  }
}
