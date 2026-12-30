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
package org.apache.gravitino.trino.connector.system.table;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.ConnectorIdentity;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.gravitino.Audit;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorManager;
import org.apache.gravitino.trino.connector.catalog.CatalogRegistrationState;
import org.apache.gravitino.trino.connector.metadata.GravitinoCatalog;
import org.junit.jupiter.api.Test;

public class TestGravitinoSystemStatusTables {
  @Test
  void testForwardedCatalogTableFiltersCatalogDetails() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.isUserForwardingEnabled()).thenReturn(true);
    when(manager.getUsedMetalakes()).thenReturn(Set.of("prod"));
    GravitinoMetalake metalake = mock(GravitinoMetalake.class);
    when(manager.getMetalake("prod")).thenReturn(metalake);
    Catalog[] catalogs = new Catalog[2];
    for (int i = 0; i < catalogs.length; i++) {
      String name = i == 0 ? "allowed" : "hidden";
      Catalog catalog = mock(Catalog.class);
      when(catalog.name()).thenReturn(name);
      when(catalog.provider()).thenReturn("memory");
      when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
      when(catalog.properties()).thenReturn(Map.of());
      Audit audit = mock(Audit.class);
      when(audit.createTime()).thenReturn(Instant.now());
      when(catalog.auditInfo()).thenReturn(audit);
      when(manager.getTrinoCatalogName("prod", name)).thenReturn(name);
      catalogs[i] = catalog;
    }
    when(metalake.listCatalogsInfo()).thenReturn(catalogs);
    ConnectorSession session = mock(ConnectorSession.class);
    ConnectorIdentity identity = ConnectorIdentity.ofUser("alice");
    when(session.getIdentity()).thenReturn(identity);
    when(manager.listCatalogsForUser(identity, Set.of("prod")))
        .thenReturn(Map.of("prod", Set.of("allowed")));
    Page page =
        new GravitinoSystemTableFactory(manager, "prod")
            .loadPageData(GravitinoSystemTableCatalog.TABLE_NAME, session);
    assertEquals(1, page.getPositionCount());
    assertEquals("allowed", varchar(page, 0));
  }

  @Test
  void testForwardedStatusRowsFollowTheUserPrivileges() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.isUserForwardingEnabled()).thenReturn(true);
    when(manager.getCatalogRegistrationStates("prod"))
        .thenReturn(
            List.of(
                CatalogRegistrationState.skipped("prod", "allowed", "allowed", "disabled"),
                CatalogRegistrationState.skipped("prod", "hidden", "hidden", "disabled")));
    ConnectorSession session = mock(ConnectorSession.class);
    ConnectorIdentity identity = ConnectorIdentity.ofUser("alice");
    when(session.getIdentity()).thenReturn(identity);
    when(manager.listCatalogsForUser(identity, Set.of("prod")))
        .thenReturn(Map.of("prod", Set.of("allowed")));
    GravitinoSystemTableFactory factory = new GravitinoSystemTableFactory(manager, "prod");
    Page page = factory.loadPageData(GravitinoSystemTableCatalogStatus.TABLE_NAME, session);
    assertEquals(1, page.getPositionCount());
    assertEquals("allowed", varchar(page, 1));
    when(manager.listCatalogsForUser(identity, Set.of("prod")))
        .thenReturn(Map.of("prod", Set.of()));
    assertEquals(
        0,
        factory
            .loadPageData(GravitinoSystemTableCatalogStatus.TABLE_NAME, session)
            .getPositionCount());
  }

  @Test
  void testForwardedCollisionHidesOtherMetalake() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.isUserForwardingEnabled()).thenReturn(true);
    when(manager.getCatalogRegistrationStates("prod"))
        .thenReturn(
            List.of(
                CatalogRegistrationState.failed(
                    "prod",
                    "shared",
                    "shared",
                    null,
                    "Trino catalog name shared is already registered by metalake private")));
    ConnectorSession session = mock(ConnectorSession.class);
    ConnectorIdentity identity = ConnectorIdentity.ofUser("alice");
    when(session.getIdentity()).thenReturn(identity);
    when(manager.listCatalogsForUser(identity, Set.of("prod")))
        .thenReturn(Map.of("prod", Set.of("shared")));
    GravitinoSystemTableFactory factory = new GravitinoSystemTableFactory(manager, "prod");
    Page page = factory.loadPageData(GravitinoSystemTableCatalogStatus.TABLE_NAME, session);
    assertEquals("FAILED", varchar(page, 4));
    assertTrue(page.getBlock(5).isNull(0));
  }

  @Test
  void testForwardedLoadStatusDoesNotExposeServiceErrors() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.isUserForwardingEnabled()).thenReturn(true);
    when(manager.getLoadOutcome())
        .thenReturn(
            new CatalogConnectorManager.LoadOutcome(
                true,
                1L,
                "Failed to register secret_catalog",
                1L,
                Map.of("private", "secret_catalog")));
    GravitinoSystemTableFactory factory = new GravitinoSystemTableFactory(manager, null);
    Page page =
        factory.loadPageData(
            GravitinoSystemTableLoadStatus.TABLE_NAME, mock(ConnectorSession.class));
    assertEquals("Catalog synchronization failed; see the coordinator log", varchar(page, 4));
    assertTrue(page.getBlock(5).isNull(0));
  }

  @Test
  public void testCatalogTableReportsOnlyItsOwnMetalakeInMultiMetalakeMode() {
    // gravitino.system.catalog must report only its entry catalog's metalake, not every metalake
    // the manager happens to have loaded.
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getUsedMetalakes()).thenReturn(Set.of("prod", "dev"));

    GravitinoMetalake prodMetalake = mock(GravitinoMetalake.class);
    Catalog prodCatalog = mock(Catalog.class);
    when(prodCatalog.name()).thenReturn("memory");
    when(prodCatalog.provider()).thenReturn("memory");
    when(prodCatalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(prodCatalog.properties()).thenReturn(Map.of());
    Audit audit = mock(Audit.class);
    when(audit.createTime()).thenReturn(Instant.now());
    when(prodCatalog.auditInfo()).thenReturn(audit);
    when(prodMetalake.listCatalogsInfo()).thenReturn(new Catalog[] {prodCatalog});
    when(manager.getMetalake("prod")).thenReturn(prodMetalake);
    when(manager.getTrinoCatalogName("prod", "memory")).thenReturn("memory");
    when(manager.skipCatalog("memory")).thenReturn(false);

    // "dev" is a used metalake too, but this table instance is scoped to "prod" and must not
    // even look at "dev": leaving its mock unstubbed means any access throws or returns null,
    // which would surface as a test failure instead of silently leaking dev's catalogs in.

    Page page = new GravitinoSystemTableCatalog(manager, "prod").loadPageData();

    assertEquals(1, page.getPositionCount());
    assertEquals("memory", varchar(page, 0));
  }

  @Test
  public void testCatalogTableReportsEveryMetalakeWithoutConfiguredMetalake() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getUsedMetalakes()).thenReturn(Set.of("prod", "dev"));
    for (String metalakeName : List.of("prod", "dev")) {
      GravitinoMetalake metalake = mock(GravitinoMetalake.class);
      Catalog catalog = mock(Catalog.class);
      when(catalog.name()).thenReturn(metalakeName + "_memory");
      when(catalog.provider()).thenReturn("memory");
      when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
      when(catalog.properties()).thenReturn(Map.of());
      Audit audit = mock(Audit.class);
      when(audit.createTime()).thenReturn(Instant.now());
      when(catalog.auditInfo()).thenReturn(audit);
      when(metalake.listCatalogsInfo()).thenReturn(new Catalog[] {catalog});
      when(manager.getMetalake(metalakeName)).thenReturn(metalake);
      when(manager.getTrinoCatalogName(metalakeName, metalakeName + "_memory"))
          .thenReturn(metalakeName + "_memory");
    }

    Page page = new GravitinoSystemTableCatalog(manager, null).loadPageData();

    assertEquals(2, page.getPositionCount());
    assertEquals(
        Set.of("prod_memory", "dev_memory"), Set.of(varchar(page, 0), varchar(page, 0, 1)));
    // The metalake column tells same-named catalogs of different metalakes apart.
    for (int position = 0; position < 2; position++) {
      String name = varchar(page, 0, position);
      assertEquals(name.substring(0, name.indexOf('_')), varchar(page, 3, position));
    }
  }

  @Test
  public void testCatalogStatusTableReportsEveryMetalakeWithoutConfiguredMetalake() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    List<CatalogRegistrationState> states =
        List.of(
            CatalogRegistrationState.failed("prod", "memory", "memory", null, "boom"),
            CatalogRegistrationState.failed("dev", "memory", "memory", null, "boom"));
    when(manager.getCatalogRegistrationStates(null)).thenReturn(states);

    Page page = new GravitinoSystemTableCatalogStatus(manager, null).loadPageData();

    assertEquals(2, page.getPositionCount());
    assertEquals(Set.of("prod", "dev"), Set.of(varchar(page, 0), varchar(page, 0, 1)));
  }

  @Test
  public void testLoadStatusTableReportsEveryMetalakeErrorWithoutConfiguredMetalake() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getLastLoadAttemptTimeMs()).thenReturn(2000L);
    when(manager.getLoadOutcome())
        .thenReturn(
            new CatalogConnectorManager.LoadOutcome(
                true,
                0L,
                "1 of 2 metalakes failed",
                1L,
                Map.of("test", "Connection refused", "dev", "Access Denied")));

    Page page = new GravitinoSystemTableLoadStatus(manager, null).loadPageData();

    assertEquals("{\"dev\":\"Access Denied\",\"test\":\"Connection refused\"}", varchar(page, 5));
  }

  @Test
  public void testCatalogStatusTableRendersRegisteredCatalog() {
    GravitinoCatalog catalog =
        new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L);
    CatalogRegistrationState state = CatalogRegistrationState.succeeded(catalog, "memory");

    Page page = loadCatalogStatusPage(List.of(state));

    assertEquals(1, page.getPositionCount());
    assertEquals(9, page.getChannelCount());
    assertEquals("test", varchar(page, 0));
    assertEquals("memory", varchar(page, 1));
    assertEquals("memory", varchar(page, 2));
    assertEquals("memory", varchar(page, 3));
    assertEquals("REGISTERED", varchar(page, 4));
    // last_error is null for a registered catalog, last_success_time is set.
    assertTrue(page.getBlock(5).isNull(0));
    assertFalse(page.getBlock(7).isNull(0));
    assertEquals(0, BIGINT.getLong(page.getBlock(8), 0));
  }

  @Test
  public void testCatalogStatusTableRendersFailedCatalog() {
    CatalogRegistrationState state =
        CatalogRegistrationState.failed(
            "test", "memory", "memory", null, "Access Denied: Cannot create catalog memory");

    Page page = loadCatalogStatusPage(List.of(state));

    assertEquals("FAILED", varchar(page, 4));
    assertTrue(varchar(page, 5).contains("Access Denied"));
    // The provider is unknown on this path, and the catalog was never registered.
    assertTrue(page.getBlock(3).isNull(0));
    assertTrue(page.getBlock(7).isNull(0));
    assertEquals(1, BIGINT.getLong(page.getBlock(8), 0));
  }

  @Test
  public void testCatalogStatusTableIsEmptyWhenNoCatalogWasSeen() {
    Page page = loadCatalogStatusPage(List.of());
    assertEquals(0, page.getPositionCount());
  }

  @Test
  public void testLoadStatusTableRendersHealthyLoop() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getLastLoadAttemptTimeMs()).thenReturn(1000L);
    when(manager.getLoadOutcome())
        .thenReturn(new CatalogConnectorManager.LoadOutcome(true, 1000L, null, 0L, Map.of()));

    Page page = new GravitinoSystemTableLoadStatus(manager, "test").loadPageData();

    assertEquals(1, page.getPositionCount());
    assertEquals(6, page.getChannelCount());
    assertTrue(BOOLEAN.getBoolean(page.getBlock(0), 0));
    assertEquals("1970-01-01T00:00:01Z", varchar(page, 1));
    assertEquals(0, BIGINT.getLong(page.getBlock(3), 0));
    assertTrue(page.getBlock(4).isNull(0));
    assertTrue(page.getBlock(5).isNull(0));
  }

  @Test
  public void testLoadStatusTableRendersUnreachableServer() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getLastLoadAttemptTimeMs()).thenReturn(2000L);
    when(manager.getLoadOutcome())
        .thenReturn(
            new CatalogConnectorManager.LoadOutcome(
                true, 0L, "Connection refused", 3L, Map.of("test", "Connection refused")));

    Page page = new GravitinoSystemTableLoadStatus(manager, "test").loadPageData();

    // last_success_time stays null while the server is unreachable.
    assertTrue(page.getBlock(2).isNull(0));
    assertEquals(3, BIGINT.getLong(page.getBlock(3), 0));
    assertEquals("Connection refused", varchar(page, 4));
    assertEquals("{\"test\":\"Connection refused\"}", varchar(page, 5));
  }

  @Test
  public void testLoadStatusTableReportsOnlyItsOwnMetalakeErrors() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getLastLoadAttemptTimeMs()).thenReturn(2000L);
    when(manager.getLoadOutcome())
        .thenReturn(
            new CatalogConnectorManager.LoadOutcome(
                true,
                0L,
                "1 of 2 metalakes failed",
                1L,
                Map.of("test", "Connection refused", "dev", "Access Denied")));

    Page page = new GravitinoSystemTableLoadStatus(manager, "test").loadPageData();

    // The loop-wide fields describe the shared load loop, but metalake_errors is narrowed to the
    // metalake this entry catalog reports on.
    assertEquals("1 of 2 metalakes failed", varchar(page, 4));
    assertEquals("{\"test\":\"Connection refused\"}", varchar(page, 5));
  }

  // A healthy loop and a failing one, with every field distinguishable so that a row combining
  // the two is recognizable on sight.
  private static final CatalogConnectorManager.LoadOutcome HEALTHY_OUTCOME =
      new CatalogConnectorManager.LoadOutcome(true, 5000L, null, 0L, Map.of());
  private static final CatalogConnectorManager.LoadOutcome FAILING_OUTCOME =
      new CatalogConnectorManager.LoadOutcome(
          false, 0L, "Connection refused", 3L, Map.of("test", "Connection refused"));

  @Test
  public void testLoadStatusRowComesFromASingleLoadAttempt() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getLastLoadAttemptTimeMs()).thenReturn(2000L);
    // Every read reports a different attempt, the way a load loop completing between two reads
    // would. Rendering must therefore read the outcome exactly once.
    AtomicInteger reads = new AtomicInteger();
    when(manager.getLoadOutcome())
        .thenAnswer(
            invocation -> reads.getAndIncrement() % 2 == 0 ? HEALTHY_OUTCOME : FAILING_OUTCOME);

    Page page = new GravitinoSystemTableLoadStatus(manager, "test").loadPageData();

    verify(manager, times(1)).getLoadOutcome();
    assertConsistentLoadStatusRow(page);
  }

  @Test
  public void testLoadStatusIsConsistentWhileTheLoopFailsAndRecovers() throws Exception {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getLastLoadAttemptTimeMs()).thenReturn(2000L);
    // The load loop keeps flipping between failing and recovering underneath the readers.
    AtomicBoolean failing = new AtomicBoolean();
    when(manager.getLoadOutcome())
        .thenAnswer(invocation -> failing.get() ? FAILING_OUTCOME : HEALTHY_OUTCOME);

    GravitinoSystemTableLoadStatus table = new GravitinoSystemTableLoadStatus(manager, "test");
    int readerCount = 4;
    int rendersPerReader = 200;
    ExecutorService executor = Executors.newFixedThreadPool(readerCount + 1);
    CountDownLatch start = new CountDownLatch(1);
    AtomicBoolean stop = new AtomicBoolean();
    try {
      executor.submit(
          () -> {
            start.await();
            while (!stop.get()) {
              failing.set(!failing.get());
            }
            return null;
          });

      List<Future<?>> readers = new ArrayList<>();
      for (int i = 0; i < readerCount; i++) {
        readers.add(
            executor.submit(
                () -> {
                  start.await();
                  for (int render = 0; render < rendersPerReader; render++) {
                    assertConsistentLoadStatusRow(table.loadPageData());
                  }
                  return null;
                }));
      }

      start.countDown();
      for (Future<?> reader : readers) {
        reader.get(60, TimeUnit.SECONDS);
      }
    } finally {
      stop.set(true);
      executor.shutdownNow();
    }
  }

  /** Asserts that the row describes one load attempt rather than fields taken from two. */
  private static void assertConsistentLoadStatusRow(Page page) {
    assertEquals(1, page.getPositionCount());
    boolean healthy = page.getBlock(4).isNull(0);
    if (healthy) {
      assertTrue(BOOLEAN.getBoolean(page.getBlock(0), 0));
      assertEquals("1970-01-01T00:00:05Z", varchar(page, 2));
      assertEquals(0, BIGINT.getLong(page.getBlock(3), 0));
      // No error, so nothing may claim a metalake produced one.
      assertTrue(page.getBlock(5).isNull(0));
    } else {
      assertFalse(BOOLEAN.getBoolean(page.getBlock(0), 0));
      assertTrue(page.getBlock(2).isNull(0));
      assertEquals(3, BIGINT.getLong(page.getBlock(3), 0));
      assertEquals("Connection refused", varchar(page, 4));
      assertEquals("{\"test\":\"Connection refused\"}", varchar(page, 5));
    }
  }

  @Test
  public void testEachFactoryOwnsItsTables() {
    // The registry used to be static, so a second connector in the same JVM took it over and the
    // system tables reported another manager's state. Each factory must now stand alone.
    CatalogConnectorManager first = mock(CatalogConnectorManager.class);
    when(first.getCatalogRegistrationStates("prod"))
        .thenReturn(
            List.of(
                CatalogRegistrationState.succeeded(
                    new GravitinoCatalog("prod", "memory", "memory", ImmutableMap.of(), 0L),
                    "memory")));
    CatalogConnectorManager second = mock(CatalogConnectorManager.class);
    when(second.getCatalogRegistrationStates("prod")).thenReturn(List.of());

    GravitinoSystemTableFactory firstFactory = new GravitinoSystemTableFactory(first, "prod");
    GravitinoSystemTableFactory secondFactory = new GravitinoSystemTableFactory(second, "prod");

    assertEquals(
        1,
        firstFactory.loadPageData(GravitinoSystemTableCatalogStatus.TABLE_NAME).getPositionCount());
    assertEquals(
        0,
        secondFactory
            .loadPageData(GravitinoSystemTableCatalogStatus.TABLE_NAME)
            .getPositionCount());
    assertTrue(firstFactory.tableExists(GravitinoSystemTableLoadStatus.TABLE_NAME));
    assertEquals(3, firstFactory.listTableNames().size());
  }

  private static Page loadCatalogStatusPage(List<CatalogRegistrationState> states) {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getCatalogRegistrationStates("test")).thenReturn(states);
    return new GravitinoSystemTableCatalogStatus(manager, "test").loadPageData();
  }

  private static String varchar(Page page, int channel) {
    return varchar(page, channel, 0);
  }

  private static String varchar(Page page, int channel, int position) {
    Block block = page.getBlock(channel);
    return VARCHAR.getSlice(block, position).toStringUtf8();
  }
}
