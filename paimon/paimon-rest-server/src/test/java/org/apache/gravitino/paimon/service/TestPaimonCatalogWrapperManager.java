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
package org.apache.gravitino.paimon.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.ws.rs.ClientErrorException;
import javax.ws.rs.core.Response;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.exceptions.CatalogNotInUseException;
import org.apache.gravitino.paimon.common.PaimonCatalogWrapper;
import org.apache.gravitino.paimon.service.PaimonCatalogWrapperManager.CatalogLease;
import org.apache.gravitino.paimon.service.provider.PaimonConfigProvider;
import org.apache.gravitino.paimon.service.provider.PaimonConfigProvider.CatalogConfig;
import org.apache.gravitino.paimon.service.rest.PaimonTableOperations;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.RESTApi;
import org.apache.paimon.rest.exceptions.NoSuchResourceException;
import org.apache.paimon.rest.exceptions.ServiceUnavailableException;
import org.apache.paimon.rest.responses.GetTableTokenResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

/** Tests static catalog routing and credential forwarding without schema access. */
public class TestPaimonCatalogWrapperManager {
  @TempDir Path warehouse;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testInvalidationDuringFirstLoadDiscardsStaleBackend(boolean staleFailure) throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    CountDownLatch captured = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    String next = warehouse.resolve("new").toUri().toString();
    AtomicInteger loads = new AtomicInteger();
    when(provider.getCatalogConfig("sales"))
        .thenAnswer(
            call -> {
              if (loads.incrementAndGet() == 1) {
                CatalogConfig old = config(Map.of());
                captured.countDown();
                assertTrue(resume.await(10, TimeUnit.SECONDS));
                if (staleFailure) {
                  throw new ServiceUnavailableException("Old warehouse unavailable");
                }
                return Optional.of(old);
              }
              return Optional.of(config(Map.of("warehouse", next)));
            });
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try (PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider)) {
      Callable<String> lookup =
          () -> {
            try (CatalogLease lease = manager.acquire("sales")) {
              return lease.wrapper().catalogOptions().get("warehouse");
            }
          };
      Future<String> first = executor.submit(lookup);
      assertTrue(captured.await(10, TimeUnit.SECONDS));
      CountDownLatch waiting = new CountDownLatch(1);
      Future<String> waiter =
          executor.submit(
              () -> {
                waiting.countDown();
                return lookup.call();
              });
      try {
        assertTrue(waiting.await(10, TimeUnit.SECONDS));
        assertThrows(TimeoutException.class, () -> waiter.get(250, TimeUnit.MILLISECONDS));
        manager.invalidate("sales");
        // The second request can use the new registration while the old lookup is still blocked.
        assertEquals(next, waiter.get(5, TimeUnit.SECONDS));
      } finally {
        resume.countDown();
      }
      assertEquals(next, first.get(10, TimeUnit.SECONDS));
      assertEquals(next, lookup.call());
      assertEquals(2, loads.get());
    } finally {
      resume.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void testColdLoadRechecksRegistrationBeforePublishingWithoutInvalidation() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    CatalogConfig old = config(Map.of());
    CatalogConfig replacement =
        config(Map.of("warehouse", warehouse.resolve("new").toUri().toString()));
    when(provider.getCatalogConfig("sales"))
        .thenReturn(Optional.of(old))
        .thenReturn(Optional.of(replacement));
    when(provider.isCatalogStale("sales", old)).thenReturn(true);
    try (MockedConstruction<PaimonCatalogWrapper> wrappers =
            Mockito.mockConstruction(PaimonCatalogWrapper.class);
        PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider)) {
      ClientErrorException error =
          assertThrows(ClientErrorException.class, () -> manager.acquire("sales"));
      assertEquals(409, error.getResponse().getStatus());
      verify(wrappers.constructed().get(0)).close();
      verify(provider).getCatalogConfig("sales");
      try (CatalogLease retry = manager.acquire("sales");
          CatalogLease cached = manager.acquire("sales")) {
        assertSame(wrappers.constructed().get(1), retry.wrapper());
        assertSame(retry.wrapper(), cached.wrapper());
        verify(provider, times(2)).getCatalogConfig("sales");
      }
    }
  }

  @Test
  void testRevalidationFailureClosesBackendAndAllowsRetry() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    CatalogConfig config = config(Map.of());
    when(provider.getCatalogConfig("sales")).thenReturn(Optional.of(config));
    when(provider.isCatalogStale("sales", config))
        .thenThrow(new CatalogNotInUseException("disabled"))
        .thenReturn(false);
    try (MockedConstruction<PaimonCatalogWrapper> wrappers =
            Mockito.mockConstruction(PaimonCatalogWrapper.class);
        PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider)) {
      assertThrows(CatalogNotInUseException.class, () -> manager.acquire("sales"));
      verify(wrappers.constructed().get(0)).close();
      try (CatalogLease retry = manager.acquire("sales")) {
        assertSame(wrappers.constructed().get(1), retry.wrapper());
      }
    }
  }

  @Test
  void testUnverifiableCreationTimeAllowsOneLeasePerLoad() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    CatalogConfig remote = mock(CatalogConfig.class);
    when(remote.properties()).thenReturn(config(Map.of()).properties());
    when(remote.canReuse()).thenReturn(false);
    when(provider.getCatalogConfig("sales"))
        .thenReturn(Optional.of(remote))
        .thenReturn(Optional.of(remote))
        .thenThrow(new AssertionError("Missing creation time must not trigger a retry loop"));
    try (PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider);
        CatalogLease first = manager.acquire("sales");
        CatalogLease second = manager.acquire("sales")) {
      assertTrue(first.wrapper() != second.wrapper());
      verify(provider, times(2)).isCatalogStale("sales", remote);
    }
  }

  @Test
  void testInvalidationDuringRefreshDoesNotResurrectDroppedCatalog() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    Clock clock = mock(Clock.class);
    AtomicLong now = new AtomicLong(1000);
    when(clock.millis()).thenAnswer(call -> now.get());
    try (PaimonCatalogWrapperManager manager =
        new PaimonCatalogWrapperManager(provider, clock, 30000)) {
      when(provider.getCatalogConfig("sales"))
          .thenReturn(Optional.of(config(Map.of())))
          .thenAnswer(
              call -> {
                manager.invalidate("sales");
                return Optional.of(config(Map.of()));
              })
          .thenReturn(Optional.empty());
      try (CatalogLease original = manager.acquire("sales")) {
        now.addAndGet(30001);
        assertThrows(NoSuchResourceException.class, () -> manager.acquire("sales"));
        assertEquals("sales", original.wrapper().name());
      }
      assertThrows(NoSuchResourceException.class, () -> manager.acquire("sales"));
    }
  }

  @Test
  void testConcurrentMissesShareOneLoadAndDoNotBlockOtherKeys() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    int count = 8;
    ExecutorService executor = Executors.newFixedThreadPool(count + 1);
    CountDownLatch starting = new CountDownLatch(count);
    CountDownLatch loading = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    when(provider.getCatalogConfig("sales"))
        .thenAnswer(
            call -> {
              loading.countDown();
              assertTrue(resume.await(10, TimeUnit.SECONDS));
              return Optional.of(config(Map.of()));
            });
    when(provider.getCatalogConfig("other")).thenReturn(Optional.of(config(Map.of())));
    try (PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider)) {
      List<Future<PaimonCatalogWrapper>> calls = new ArrayList<>();
      for (int i = 0; i < count; i++) {
        calls.add(
            executor.submit(
                () -> {
                  starting.countDown();
                  try (CatalogLease lease = manager.acquire("sales")) {
                    return lease.wrapper();
                  }
                }));
      }
      assertTrue(starting.await(10, TimeUnit.SECONDS));
      assertTrue(loading.await(10, TimeUnit.SECONDS));
      Future<String> other =
          executor.submit(
              () -> {
                try (CatalogLease lease = manager.acquire("other")) {
                  return lease.wrapper().name();
                }
              });
      assertEquals("other", other.get(5, TimeUnit.SECONDS));
      resume.countDown();
      PaimonCatalogWrapper first = calls.get(0).get(10, TimeUnit.SECONDS);
      for (Future<PaimonCatalogWrapper> call : calls) {
        assertSame(first, call.get(10, TimeUnit.SECONDS));
      }
      verify(provider).getCatalogConfig("sales");
    } finally {
      resume.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void testSlowBackendInitializationDoesNotExhaustTtl() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    when(provider.getCatalogConfig("sales"))
        .thenReturn(Optional.of(config(Map.of())))
        .thenThrow(new AssertionError("A freshly opened catalog was refreshed"));
    Clock clock = mock(Clock.class);
    AtomicLong now = new AtomicLong(1000);
    when(clock.millis()).thenAnswer(call -> now.get());
    try (MockedConstruction<PaimonCatalogWrapper> wrappers =
            Mockito.mockConstruction(
                PaimonCatalogWrapper.class, (wrapper, context) -> now.addAndGet(60000));
        PaimonCatalogWrapperManager manager =
            new PaimonCatalogWrapperManager(provider, clock, 30000);
        CatalogLease lease = manager.acquire("sales")) {
      assertSame(wrappers.constructed().get(0), lease.wrapper());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testBackendOpeningReachesCredentialSafetyWindow(boolean dataTokens) throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    Clock clock = mock(Clock.class);
    AtomicLong now = new AtomicLong(1000);
    when(clock.millis()).thenAnswer(call -> now.get());
    long safetyWindow =
        TimeUnit.MINUTES.toMillis(1) + (dataTokens ? RESTApi.TOKEN_EXPIRATION_SAFE_TIME_MILLIS : 0);
    CatalogConfig session =
        new CatalogConfig(
            config(Map.of("data-token.enabled", Boolean.toString(dataTokens))).properties(),
            now.get() + safetyWindow + 100);
    when(provider.getCatalogConfig("sales"))
        .thenReturn(Optional.of(session))
        .thenThrow(new AssertionError("Opening the backend must not trigger another lookup"));
    try (MockedConstruction<PaimonCatalogWrapper> wrappers =
            Mockito.mockConstruction(
                PaimonCatalogWrapper.class, (wrapper, context) -> now.addAndGet(100));
        PaimonCatalogWrapperManager manager =
            new PaimonCatalogWrapperManager(provider, clock, 30000)) {
      ServiceUnavailableException error =
          assertThrows(ServiceUnavailableException.class, () -> manager.acquire("sales"));
      assertTrue(error.getMessage().contains("insufficient remaining lifetime"));
      verify(provider).getCatalogConfig("sales");
      assertEquals(1, wrappers.constructed().size());
      verify(wrappers.constructed().get(0)).close();
    }
  }

  @Test
  void testIdleDynamicBackendsAreClosedWithoutAnotherRequest() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    when(provider.getCatalogConfig("sales")).thenReturn(Optional.of(config(Map.of())));
    Clock clock = mock(Clock.class);
    AtomicLong now = new AtomicLong(1000);
    when(clock.millis()).thenAnswer(invocation -> now.get());
    try (MockedConstruction<PaimonCatalogWrapper> wrappers =
            Mockito.mockConstruction(PaimonCatalogWrapper.class);
        PaimonCatalogWrapperManager manager =
            new PaimonCatalogWrapperManager(provider, clock, 100000)) {
      PaimonCatalogWrapper backend;
      try (CatalogLease lease = manager.acquire("sales")) {
        backend = lease.wrapper();
      }
      manager.cleanUpExpiredCatalogs();
      Mockito.verify(backend, never()).close();
      now.addAndGet(100001);
      manager.cleanUpExpiredCatalogs();
      Mockito.verify(backend).close();
      assertEquals(1, wrappers.constructed().size());
    }
  }

  @Test
  void testRetiredBackendLivesUntilItsLastRequestFinishes() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    when(provider.getCatalogConfig("sales")).thenReturn(Optional.of(config(Map.of())));
    Clock clock = mock(Clock.class);
    AtomicLong now = new AtomicLong(1000);
    when(clock.millis()).thenAnswer(invocation -> now.get());
    try (MockedConstruction<PaimonCatalogWrapper> wrappers =
        Mockito.mockConstruction(PaimonCatalogWrapper.class)) {
      PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider, clock, 100);
      CatalogLease first = manager.acquire("sales");
      now.addAndGet(101);
      CatalogLease second = manager.acquire("sales");
      Mockito.verify(first.wrapper(), never()).close();
      first.close();
      first.close();
      Mockito.verify(first.wrapper()).close();
      manager.close();
      Mockito.verify(second.wrapper(), never()).close();
      second.close();
      Mockito.verify(second.wrapper()).close();
      manager.close();
      assertThrows(IllegalStateException.class, () -> manager.acquire("sales"));
      assertEquals(2, wrappers.constructed().size());
    }
  }

  @Test
  void testDisablingCatalogRetiresCachedBackendBeforeTtl() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    when(provider.getCatalogConfig("sales")).thenReturn(Optional.of(config(Map.of())));
    try (PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider);
        CatalogLease reader = manager.acquire("sales")) {
      Mockito.doThrow(new CatalogNotInUseException("disabled"))
          .when(provider)
          .isCatalogStale(eq("sales"), any());
      CatalogNotInUseException failure =
          assertThrows(CatalogNotInUseException.class, () -> manager.acquire("sales"));
      assertEquals(409, new PaimonExceptionMapper().toResponse(failure).getStatus());
      verify(provider).getCatalogConfig("sales");
      Mockito.doReturn(false).when(provider).isCatalogStale(eq("sales"), any());
      try (CatalogLease reopened = manager.acquire("sales")) {
        assertTrue(reader.wrapper() != reopened.wrapper());
      }
    }
  }

  @Test
  void testDynamicCacheTtlInvalidationAndCallerIsolation() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    when(provider.getCatalogConfig("sales")).thenReturn(Optional.of(config(Map.of())));
    Clock clock = mock(Clock.class);
    AtomicLong now = new AtomicLong(10000000);
    when(clock.millis()).thenAnswer(invocation -> now.get());
    try (PaimonCatalogWrapperManager manager =
        new PaimonCatalogWrapperManager(provider, clock, 1000)) {
      PrincipalUtils.doAs(
          new UserPrincipal("alice"),
          () -> {
            try (CatalogLease first = manager.acquire("sales");
                CatalogLease repeated = manager.acquire("sales")) {
              assertTrue(first.wrapper() == repeated.wrapper());
              String changedWarehouse = warehouse.resolve("changed").toUri().toString();
              when(provider.getCatalogConfig("sales"))
                  .thenAnswer(
                      invocation ->
                          Optional.of(
                              config(
                                  Map.of(
                                      "warehouse",
                                      changedWarehouse,
                                      "s3.access-key",
                                      PrincipalUtils.getCurrentUserName()))));
              now.addAndGet(1001);
              PaimonCatalogWrapper aliceBackend;
              try (CatalogLease refreshed = manager.acquire("sales")) {
                assertTrue(first.wrapper() != refreshed.wrapper());
                assertEquals(
                    changedWarehouse, refreshed.wrapper().catalogOptions().get("warehouse"));
                assertEquals("alice", refreshed.wrapper().catalogOptions().get("s3.access-key"));
                aliceBackend = refreshed.wrapper();
              }
              PrincipalUtils.doAs(
                  new UserPrincipal("bob"),
                  () -> {
                    try (CatalogLease other = manager.acquire("sales")) {
                      assertTrue(aliceBackend != other.wrapper());
                      assertEquals("bob", other.wrapper().catalogOptions().get("s3.access-key"));
                    }
                    return null;
                  });
              manager.invalidate("sales");
              when(provider.getCatalogConfig("sales")).thenReturn(Optional.empty());
              assertThrows(NoSuchResourceException.class, () -> manager.acquire("sales"));
            }
            return null;
          });
    }
  }

  @Test
  void testTokenExpiryRefreshBoundaryAndShortLivedCachedCredentials() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    Clock clock = mock(Clock.class);
    AtomicLong now = new AtomicLong(10000000);
    when(clock.millis()).thenAnswer(invocation -> now.get());
    long firstExpiry = now.get() + 7200000;
    when(provider.getCatalogConfig("sales"))
        .thenReturn(
            Optional.of(
                new CatalogConfig(
                    config(Map.of("data-token.enabled", "true", "s3.session-token", "session"))
                        .properties(),
                    firstExpiry)));
    try (PaimonCatalogWrapperManager manager =
        new PaimonCatalogWrapperManager(provider, clock, 10000000)) {
      try (CatalogLease first = manager.acquire("sales")) {
        assertEquals(firstExpiry, first.expiresAtMillis());
        now.addAndGet(3539999);
        try (CatalogLease same = manager.acquire("sales")) {
          assertTrue(first.wrapper() == same.wrapper());
        }
        now.incrementAndGet();
        ServiceUnavailableException error =
            assertThrows(ServiceUnavailableException.class, () -> manager.acquire("sales"));
        assertTrue(error.getMessage().contains("s3-token-expire-in-secs"));
        assertTrue(error.getMessage().contains("oss-token-expire-in-secs"));
        when(provider.getCatalogConfig("sales"))
            .thenReturn(
                Optional.of(
                    new CatalogConfig(
                        config(
                                Map.of(
                                    "data-token.enabled",
                                    "true",
                                    "s3.session-token",
                                    "new-session"))
                            .properties(),
                        now.get() + 7200000)));
        try (CatalogLease refreshed = manager.acquire("sales")) {
          assertTrue(first.wrapper() != refreshed.wrapper());
          assertEquals("new-session", refreshed.wrapper().catalogOptions().get("s3.session-token"));
        }
      }
    }
  }

  @Test
  void testStaticCatalogIsReused() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getCatalogConfig("sales")).thenReturn(Optional.of(config(Map.of())));
    try (PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider);
        CatalogLease first = manager.acquire("sales");
        CatalogLease second = manager.acquire("sales")) {
      assertSame(first.wrapper(), second.wrapper());
      verify(provider).getCatalogConfig("sales");
    }
    verify(provider).close();
  }

  @Test
  void testMissingCatalogDoesNotLoadDefaultAndLookupCanBeRetried() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getCatalogConfig("sales"))
        .thenThrow(new ServiceUnavailableException("upstream unavailable"))
        .thenReturn(Optional.empty())
        .thenReturn(Optional.of(config(Map.of())));
    try (PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider)) {
      assertThrows(ServiceUnavailableException.class, () -> manager.acquire("sales"));
      assertThrows(NoSuchResourceException.class, () -> manager.acquire("sales"));
      try (CatalogLease lease = manager.acquire("sales")) {
        assertEquals("sales", lease.wrapper().name());
      }
      verify(provider, never()).getCatalogConfig("default_catalog");
    }
  }

  @Test
  void testStaticDataTokensRejectTemporaryCredentials() throws Exception {
    for (String tokenKey :
        new String[] {
          "s3.session-token",
          "s3-session-token",
          "s3.session.token",
          "s3a.session-token",
          "s3a.session.token",
          "fs.s3a.session-token",
          "fs.s3a.session.token",
          "fs.oss.securityToken",
          "fs.oss.securitytoken",
          "fs.oss.SecurityToken",
          "fs.oss.SECURITYTOKEN",
          "oss-security-token"
        }) {
      PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
      when(provider.getCatalogConfig("sales"))
          .thenReturn(
              Optional.of(config(Map.of("data-token.enabled", "true", tokenKey, "temporary"))));
      try (PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider)) {
        IllegalArgumentException error =
            assertThrows(IllegalArgumentException.class, () -> manager.acquire("sales"));
        assertTrue(error.getMessage().contains("actual expiry"));
      }
    }
  }

  @Test
  void testTemporaryBackendCredentialsWithoutDataTokens() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getCatalogConfig("sales"))
        .thenReturn(Optional.of(config(Map.of("s3.session-token", "temporary"))));
    try (PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider);
        CatalogLease lease = manager.acquire("sales")) {
      assertEquals("temporary", lease.wrapper().catalogOptions().get("s3.session-token"));
    }
  }

  @Test
  void testRepeatedTokensDoNotLoadTableSchema() throws Exception {
    PaimonCatalogRequest catalogs = mock(PaimonCatalogRequest.class);
    CatalogLease lease = mock(CatalogLease.class);
    PaimonCatalogWrapper wrapper = mock(PaimonCatalogWrapper.class);
    when(catalogs.acquire("sales")).thenReturn(lease);
    when(lease.wrapper()).thenReturn(wrapper);
    when(wrapper.catalogOptions())
        .thenReturn(
            Options.fromMap(
                Map.of(
                    "data-token.enabled",
                    "true",
                    "s3.access-key",
                    "key",
                    "s3.secret-key",
                    "secret")));
    PaimonTableOperations operations = new PaimonTableOperations(catalogs);
    long before = System.currentTimeMillis();
    for (int i = 0; i < 3; i++) {
      try (Response response = operations.loadTableToken("sales/", "db", "events")) {
        GetTableTokenResponse token =
            RESTApi.fromJson((String) response.getEntity(), GetTableTokenResponse.class);
        assertEquals(Map.of("s3.access-key", "key", "s3.secret-key", "secret"), token.getToken());
        assertTrue(
            token.getExpiresAtMillis() >= before + 2 * RESTApi.TOKEN_EXPIRATION_SAFE_TIME_MILLIS);
      }
    }
    verify(wrapper, never()).getFileTable(any(Identifier.class));
    verify(wrapper, never()).getTable(any(Identifier.class));
  }

  @Test
  void testCloseDoesNotBlockOnInFlightLoadAndDiscardsResult() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    when(provider.getCatalogConfig("sales"))
        .thenAnswer(
            call -> {
              started.countDown();
              assertTrue(resume.await(10, TimeUnit.SECONDS));
              return Optional.of(config(Map.of()));
            });
    PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> load = executor.submit(() -> manager.acquire("sales"));
      assertTrue(started.await(10, TimeUnit.SECONDS));
      manager.close();
      verify(provider).close();
      resume.countDown();
      ExecutionException failure =
          assertThrows(ExecutionException.class, () -> load.get(5, TimeUnit.SECONDS));
      assertInstanceOf(IllegalStateException.class, failure.getCause());
    } finally {
      resume.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void testCapacityDoesNotEvictInFlightLoads() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    CountDownLatch started = new CountDownLatch(2);
    CountDownLatch resume = new CountDownLatch(1);
    when(provider.getCatalogConfig(any()))
        .thenAnswer(
            call -> {
              started.countDown();
              assertTrue(resume.await(10, TimeUnit.SECONDS));
              return Optional.of(config(Map.of()));
            });
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try (PaimonCatalogWrapperManager manager =
        new PaimonCatalogWrapperManager(provider, Clock.systemUTC(), 60_000, 1)) {
      Future<CatalogLease> left = executor.submit(() -> manager.acquire("left"));
      Future<CatalogLease> right = executor.submit(() -> manager.acquire("right"));
      assertTrue(started.await(10, TimeUnit.SECONDS));
      manager.cleanUpExpiredCatalogs();
      resume.countDown();
      try (CatalogLease first = left.get(10, TimeUnit.SECONDS);
          CatalogLease second = right.get(10, TimeUnit.SECONDS)) {
        manager.cleanUpExpiredCatalogs();
        assertEquals("left", first.wrapper().name());
        assertEquals("right", second.wrapper().name());
        verify(provider).getCatalogConfig("left");
        verify(provider).getCatalogConfig("right");
      }
    } finally {
      resume.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void testCacheEvictsBeyondMaximumSize() throws Exception {
    PaimonConfigProvider provider = mock(PaimonConfigProvider.class);
    when(provider.getMetalakeName()).thenReturn(Optional.of("ml"));
    when(provider.getCatalogConfig(any())).thenReturn(Optional.of(config(Map.of())));
    try (MockedConstruction<PaimonCatalogWrapper> constructed =
            Mockito.mockConstruction(PaimonCatalogWrapper.class);
        PaimonCatalogWrapperManager manager =
            new PaimonCatalogWrapperManager(provider, Clock.systemUTC(), 60_000, 1)) {
      PaimonCatalogWrapper firstWrapper;
      try (CatalogLease first = manager.acquire("c1")) {
        firstWrapper = first.wrapper();
      }
      try (CatalogLease second = manager.acquire("c2")) {
        manager.cleanUpExpiredCatalogs();
      }
      try (CatalogLease reloaded = manager.acquire("c1")) {
        assertTrue(reloaded.wrapper() != firstWrapper);
      }
      verify(provider, times(2)).getCatalogConfig("c1");
      verify(provider, times(1)).getCatalogConfig("c2");
      verify(firstWrapper, Mockito.timeout(5000)).close();
    }
  }

  private CatalogConfig config(Map<String, String> extra) {
    Map<String, String> options = new HashMap<>(extra);
    options.putIfAbsent("warehouse", warehouse.toUri().toString());
    return new CatalogConfig(options);
  }
}
