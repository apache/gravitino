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
package org.apache.gravitino.flink.connector.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CatalogDescriptor;
import org.apache.flink.table.catalog.CatalogStore;
import org.apache.flink.table.catalog.GenericInMemoryCatalogStore;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Runtime regressions for SQL/API discovery, local eviction, and same-session recovery. */
public class TestGravitinoCatalogVisibility {
  private final TestStore store = new TestStore();
  private TableEnvironment environment;

  @AfterEach
  void closeEnvironment() {
    if (environment != null) {
      ((TableEnvironmentImpl) environment).getCatalogManager().close();
    }
  }

  @Test
  void testDisableAndRestoreInitializedCurrentCatalogWithoutDeletingRemoteMetadata()
      throws Exception {
    environment = createEnvironment(store);
    environment.useCatalog("managed");
    Catalog initial = environment.getCatalog("managed").get();
    assertVisible(true);

    store.enabled = false;
    assertVisible(false);
    assertFalse(environment.getCatalog("managed").isPresent());
    verify(initial).close();

    store.enabled = true;
    assertVisible(true);
    assertNotSame(initial, environment.getCatalog("managed").get());
    assertEquals("managed", environment.getCurrentCatalog());
    assertEquals(Arrays.asList("default"), Arrays.asList(environment.listDatabases()));
    assertEquals(0, store.deleteCalls);
  }

  @Test
  void testListingAndEvictionShareOneDiscovery() {
    environment = createEnvironment(store);
    Catalog initial = environment.getCatalog("managed").get();
    store.enabled = false;
    store.listCalls = 0;
    store.failAfterFirst = true;
    assertFalse(Arrays.asList(environment.listCatalogs()).contains("managed"));
    assertEquals(1, store.listCalls);
    verify(initial).close();
    assertThrows(CatalogException.class, environment::listCatalogs);
  }

  @Test
  void testInitiallyDisabledAndTransientDiscoveryFailure() throws Exception {
    store.enabled = false;
    environment = createEnvironment(store);
    assertVisible(false);
    store.enabled = true;
    Catalog initial = environment.getCatalog("managed").get();
    store.failDiscovery = true;
    assertThrows(CatalogException.class, environment::listCatalogs);
    store.failDiscovery = false;
    assertSame(initial, environment.getCatalog("managed").get());
    assertVisible(true);
  }

  @Test
  void testNativeSessionCatalogIsPreserved() throws Exception {
    GenericInMemoryCatalogStore memory = new GenericInMemoryCatalogStore();
    memory.open();
    memory.storeCatalog(
        "native_catalog",
        CatalogDescriptor.of(
            "native_catalog", Configuration.fromMap(Map.of("type", "generic_in_memory"))));
    environment = createEnvironment(new GravitinoSessionCatalogStore(store, memory));
    Catalog nativeCatalog = environment.getCatalog("native_catalog").get();
    environment.getCatalog("managed");
    store.enabled = false;
    assertVisible(false);
    assertSame(nativeCatalog, environment.getCatalog("native_catalog").get());
    assertTrue(Arrays.asList(environment.listCatalogs()).contains("native_catalog"));
  }

  @Test
  void testSharedStoreCannotReplaceExistingCallback() throws Exception {
    environment = createEnvironment(store);
    environment.useCatalog("managed");
    TableEnvironment second =
        TableEnvironment.create(
            EnvironmentSettings.newInstance().inStreamingMode().withCatalogStore(store).build());
    try {
      assertThrows(IllegalStateException.class, () -> GravitinoCatalogVisibility.enable(second));
      assertThrows(IllegalStateException.class, () -> GravitinoCatalogVisibility.enable(second));
      store.enabled = false;
      assertVisible(false);
    } finally {
      ((TableEnvironmentImpl) second).getCatalogManager().close();
    }
  }

  @Test
  void testEnvironmentsAreIndependentAndEnableIsIdempotent() throws Exception {
    environment = createEnvironment(store);
    TableEnvironment second = createEnvironment(new TestStore());
    try {
      GravitinoCatalogVisibility.enable(environment);
      store.enabled = false;
      assertVisible(false);
      assertTrue(Arrays.asList(second.listCatalogs()).contains("managed"));
    } finally {
      ((TableEnvironmentImpl) second).getCatalogManager().close();
    }
  }

  private TableEnvironment createEnvironment(CatalogStore catalogStore) {
    TableEnvironment result =
        TableEnvironment.create(
            EnvironmentSettings.newInstance()
                .inStreamingMode()
                .withCatalogStore(catalogStore)
                .build());
    GravitinoCatalogVisibility.enable(result);
    return result;
  }

  private void assertVisible(boolean expected) throws Exception {
    assertEquals(expected, Arrays.asList(environment.listCatalogs()).contains("managed"));
    boolean found = false;
    try (CloseableIterator<Row> rows = environment.executeSql("SHOW CATALOGS").collect()) {
      while (rows.hasNext()) {
        found |= "managed".equals(rows.next().getField(0));
      }
    }
    assertEquals(expected, found);
    assertTrue(Arrays.asList(environment.listCatalogs()).contains("default_catalog"));
  }

  private static class TestStore extends GravitinoCatalogStore {
    private boolean enabled = true;
    private boolean failDiscovery;
    private boolean failAfterFirst;
    private int listCalls;
    private int deleteCalls;

    private TestStore() {
      this(mock(GravitinoCatalogManager.class));
    }

    private TestStore(GravitinoCatalogManager manager) {
      super(manager);
      when(manager.listCatalogs())
          .thenAnswer(
              invocation -> {
                listCalls++;
                if (failDiscovery || (failAfterFirst && listCalls > 1)) {
                  throw new CatalogException("Temporary metadata failure");
                }
                return enabled ? Set.of("managed") : Set.of();
              });
    }

    @Override
    public Optional<CatalogDescriptor> getCatalog(String name) {
      return enabled && "managed".equals(name)
          ? Optional.of(
              CatalogDescriptor.of(
                  name, Configuration.fromMap(Map.of("type", "gravitino-test-visibility"))))
          : Optional.empty();
    }

    @Override
    public void removeCatalog(String name, boolean ignoreIfNotExists) {
      deleteCalls++;
      throw new AssertionError("Local cache eviction must not delete remote catalogs");
    }
  }
}
