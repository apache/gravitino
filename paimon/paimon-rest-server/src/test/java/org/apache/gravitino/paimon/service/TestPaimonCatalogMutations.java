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
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.credential.CredentialOperationDispatcher;
import org.apache.gravitino.exceptions.CatalogNotInUseException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.lock.TreeLock;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.paimon.common.PaimonCatalogWrapper;
import org.apache.gravitino.paimon.service.PaimonCatalogWrapperManager.CatalogLease;
import org.apache.gravitino.paimon.service.provider.DynamicPaimonConfigProvider;
import org.apache.gravitino.paimon.service.rest.PaimonTableOperations;
import org.apache.gravitino.utils.ThrowableFunction;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.rest.exceptions.NoSuchResourceException;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataTypes;
import org.glassfish.jersey.server.CloseableService;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

/** Exercises auxiliary REST writes racing with changes to a registered catalog. */
class TestPaimonCatalogMutations {
  private static final NameIdentifier SALES = NameIdentifier.of("ml", "sales");

  @TempDir Path directory;

  @ParameterizedTest
  @ValueSource(strings = {"warehouse", "recreate", "drop", "disable"})
  void testDropRejectsChangedCatalogBeforeInvalidationArrives(String change) throws Exception {
    GravitinoEnv env = mock(GravitinoEnv.class);
    EntityStore store = mock(EntityStore.class);
    TableDispatcher tables = mock(TableDispatcher.class);
    when(env.entityStore()).thenReturn(store);
    when(env.internalTableDispatcher()).thenReturn(tables);
    CredentialOperationDispatcher credentials = mock(CredentialOperationDispatcher.class);
    when(env.credentialOperationDispatcher()).thenReturn(credentials);
    when(credentials.getCredentials(any(), any())).thenReturn(List.of());
    CatalogManager catalogs = mock(CatalogManager.class);
    when(env.catalogManager()).thenReturn(catalogs);
    BaseCatalog<?> original = catalog(1L, "old");
    boolean dropped = change.equals("drop");
    BaseCatalog<?> replacement =
        change.equals("warehouse") ? catalog(1L, "new") : catalog(2L, "old");
    boolean disabled = change.equals("disable");
    if (disabled) {
      replacement = catalog(1L, "old");
      doThrow(new CatalogNotInUseException("disabled"))
          .when(replacement)
          .checkMetalakeAndCatalogInUse();
    }
    AtomicReference<BaseCatalog<?>> current = new AtomicReference<>(original);
    when(catalogs.doWithCatalog(eq(SALES), any()))
        .thenAnswer(
            call -> {
              ThrowableFunction<BaseCatalog, ?> operation = call.getArgument(1);
              BaseCatalog<?> registered = current.get();
              if (registered == null) {
                throw new NoSuchCatalogException("Missing catalog");
              }
              return operation.apply(registered);
            });

    LockManager locks = new LockManager(new Config(false) {});
    CountDownLatch requestedLock = new CountDownLatch(1);
    LockManager observed = mock(LockManager.class);
    when(env.lockManager()).thenReturn(observed);
    when(observed.createTreeLock(any()))
        .thenAnswer(
            call -> {
              requestedLock.countDown();
              return locks.createTreeLock(call.getArgument(0));
            });
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (MockedStatic<GravitinoEnv> environments = mockStatic(GravitinoEnv.class)) {
      environments.when(GravitinoEnv::getInstance).thenReturn(env);
      DynamicPaimonConfigProvider provider = new DynamicPaimonConfigProvider(true);
      provider.initialize(Map.of("gravitino-metalake", "ml"));
      try (PaimonCatalogWrapperManager manager = new PaimonCatalogWrapperManager(provider);
          CatalogLease reader = manager.acquire("sales")) {
        PaimonCatalogWrapper backend = reader.wrapper();
        Identifier table = Identifier.create("db", "t");
        backend.createDatabase("db", Map.of());
        backend.createTable(table, Schema.newBuilder().column("id", DataTypes.INT()).build());
        String originalId = backend.getTable(table).id();
        TreeLock edit = locks.createTreeLock(SALES);
        edit.lock(LockType.WRITE);
        Future<Integer> drop;
        try {
          drop = executor.submit(() -> dropTable(env, manager));
          assertTrue(requestedLock.await(10, TimeUnit.SECONDS));
          // Model alterCatalog publishing the replacement before the async removal listener runs.
          current.set(dropped ? null : replacement);
        } finally {
          edit.unlock();
        }
        assertEquals(dropped ? 404 : 409, drop.get(10, TimeUnit.SECONDS));
        verifyNoInteractions(store, tables);
        assertEquals(originalId, backend.getTable(table).id());
        if (dropped) {
          assertThrows(NoSuchResourceException.class, () -> manager.acquire("sales"));
          return;
        }
        if (disabled) {
          assertThrows(CatalogNotInUseException.class, () -> manager.acquire("sales"));
          current.set(original);
        }
        try (CatalogLease refreshed = manager.acquire("sales")) {
          assertNotSame(backend, refreshed.wrapper());
          assertEquals(
              replacement.entity().getProperties().get("warehouse"),
              refreshed.wrapper().catalogOptions().get("warehouse"));
        }
      }
    } finally {
      executor.shutdownNow();
    }
  }

  private static int dropTable(GravitinoEnv env, PaimonCatalogWrapperManager manager) {
    CloseableService closeables = mock(CloseableService.class);
    AtomicReference<CatalogLease> lease = new AtomicReference<>();
    when(closeables.add(any()))
        .thenAnswer(
            call -> {
              lease.set(call.getArgument(0));
              return true;
            });
    try (MockedStatic<GravitinoEnv> environments = mockStatic(GravitinoEnv.class);
        MockedStatic<AuthorizationUtils> authorization = mockStatic(AuthorizationUtils.class)) {
      environments.when(GravitinoEnv::getInstance).thenReturn(env);
      PaimonCatalogRequest request =
          new PaimonCatalogRequest(
              manager,
              () -> closeables,
              new PaimonAuthorization(false, "ml"),
              new PaimonMetadataHooks(true, "ml"));
      PaimonTableOperations operations = new PaimonTableOperations(request);
      RuntimeException failure =
          assertThrows(RuntimeException.class, () -> operations.dropTable("sales", "db", "t"));
      authorization.verifyNoInteractions();
      return new PaimonExceptionMapper().toResponse(failure).getStatus();
    } finally {
      if (lease.get() != null) {
        lease.get().close();
      }
    }
  }

  private BaseCatalog<?> catalog(long id, String warehouse) {
    CatalogEntity entity =
        CatalogEntity.builder()
            .withId(id)
            .withNamespace(Namespace.of("ml"))
            .withName("sales")
            .withType(Catalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(
                AuditInfo.builder().withCreator("alice").withCreateTime(Instant.EPOCH).build())
            .withProperties(
                Map.of(
                    "catalog-backend",
                    "filesystem",
                    "warehouse",
                    directory.resolve(warehouse).toUri().toString()))
            .build();
    BaseCatalog<?> catalog = mock(BaseCatalog.class);
    when(catalog.entity()).thenReturn(entity);
    when(catalog.name()).thenReturn(entity.name());
    when(catalog.provider()).thenReturn(entity.getProvider());
    when(catalog.propertiesWithCredentialProviders()).thenReturn(entity.getProperties());
    return catalog;
  }
}
