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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.AccessControlDispatcher;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.cache.NoOpsCache;
import org.apache.gravitino.connector.TestCatalogOperations;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.lock.TreeLockUtils;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.EntityChangeLogPoller;
import org.apache.gravitino.storage.relational.RelationalEntityStore;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.Mockito;

/** Exercises warehouse lookups inside a fenced callback with a concurrent schema writer. */
public class TestWarehouseCallbackRelational extends TestJDBCBackend {
  @TestTemplate
  void testColdWarehouseLookupDoesNotBlockSchemaDrop() throws Exception {
    String metalake = "warehouse_callback";
    createAndInsertMakeLake(metalake);
    Config config = new Config(false) {};
    config.set(Configs.CATALOG_LOAD_ISOLATED, false);
    RelationalEntityStore store = new RelationalEntityStore();
    FieldUtils.writeField(store, "backend", backend, true);
    FieldUtils.writeField(
        store, "entityChangeLogPoller", Mockito.mock(EntityChangeLogPoller.class), true);
    FieldUtils.writeField(store, "cache", new NoOpsCache(config), true);
    GravitinoEnv env = GravitinoEnv.getInstance();
    Map<String, Object> previous = new HashMap<>();
    ExecutorService writer = Executors.newSingleThreadExecutor();
    try (SecretManager secrets = new SecretManager(config);
        CatalogManager catalogs =
            new CatalogManager(config, store, RandomIdGenerator.INSTANCE, secrets)) {
      SchemaOperationDispatcher schemas =
          new SchemaOperationDispatcher(catalogs, store, RandomIdGenerator.INSTANCE, secrets);
      Map<String, Object> settings =
          Map.of(
              "catalogManager",
              catalogs,
              "internalCatalogDispatcher",
              catalogs,
              "internalSchemaDispatcher",
              schemas,
              "internalAccessControlDispatcher",
              Mockito.mock(AccessControlDispatcher.class),
              "lockManager",
              new LockManager(config));
      for (Map.Entry<String, Object> entry : settings.entrySet()) {
        previous.put(entry.getKey(), FieldUtils.readField(env, entry.getKey(), true));
        FieldUtils.writeField(env, entry.getKey(), entry.getValue(), true);
      }
      CatalogEntity hive =
          CatalogEntity.builder()
              .withId(RandomIdGenerator.INSTANCE.nextId())
              .withName("hive")
              .withNamespace(Namespace.of(metalake))
              .withType(Catalog.Type.RELATIONAL)
              .withProvider("hive")
              .withProperties(Map.of())
              .withComment("")
              .withAuditInfo(AUDIT_INFO)
              .build();
      backend.insert(hive, false);
      NameIdentifier id = hive.nameIdentifier();
      CatalogEntity stored = backend.get(id, EntityType.CATALOG);
      CatalogManager.CatalogWrapper wrapper =
          catalogs.createCatalogWrapper(
              stored.toBuilder().withProvider("test").build(), null, false);
      wrapper.catalog().withCatalogEntity(stored);
      catalogs.getCatalogCache().put(id, wrapper);
      TestCatalogOperations source = (TestCatalogOperations) wrapper.catalog().ops();
      NameIdentifier schema = NameIdentifier.of(metalake, id.name(), "default");
      source.createSchema(schema, "", Map.of("location", "/before"));
      assertFalse(store.exists(schema, EntityType.SCHEMA));
      CountDownLatch locked = new CountDownLatch(1);
      store.withWarehouseChange(
          stored,
          () -> {
            assertEquals(
                List.of("/before"),
                AuthorizationUtils.getMetadataObjectLocation(id, EntityType.CATALOG));
            Future<?> drop =
                writer.submit(
                    () ->
                        TreeLockUtils.doWithTreeLock(
                            id,
                            LockType.WRITE,
                            () -> {
                              locked.countDown();
                              assertTrue(schemas.dropSchema(schema, false));
                              source.createSchema(schema, "", Map.of("location", "/after"));
                              return null;
                            }));
            try {
              assertTrue(locked.await(10, TimeUnit.SECONDS));
              List<String> second =
                  AuthorizationUtils.getMetadataObjectLocation(id, EntityType.CATALOG);
              drop.get(10, TimeUnit.SECONDS);
              assertEquals(List.of("/after"), second);
              return null;
            } catch (Exception e) {
              throw new AssertionError(e);
            }
          });
      assertFalse(store.exists(schema, EntityType.SCHEMA));
    } finally {
      writer.shutdownNow();
      for (Map.Entry<String, Object> entry : previous.entrySet()) {
        FieldUtils.writeField(env, entry.getKey(), entry.getValue(), true);
      }
    }
  }
}
