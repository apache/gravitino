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

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CatalogManager;
import org.apache.flink.table.catalog.CatalogStore;
import org.apache.flink.table.catalog.CatalogStoreHolder;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.gravitino.flink.connector.catalog.BaseCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Reconciles initialized Flink catalogs with their Gravitino catalog store. */
public final class GravitinoCatalogVisibility {
  private static final Logger LOG = LoggerFactory.getLogger(GravitinoCatalogVisibility.class);

  private GravitinoCatalogVisibility() {}

  /**
   * Enables visibility checks for SQL and Table API discovery in this environment. Call once after
   * creating each environment, before sharing it with other threads.
   *
   * <p>Flink's public unregister operation also deletes the remote catalog. This adapter instead
   * replaces only its local initialized-catalog cache. Unsupported layouts fail explicitly.
   *
   * @param environment environment configured with the Gravitino catalog store
   */
  public static void enable(TableEnvironment environment) {
    if (!(environment instanceof TableEnvironmentImpl)) {
      throw new IllegalArgumentException("Expected a local Flink TableEnvironment");
    }
    CatalogManager manager = ((TableEnvironmentImpl) environment).getCatalogManager();
    synchronized (manager) {
      try {
        Field holderField = CatalogManager.class.getDeclaredField("catalogStoreHolder");
        holderField.setAccessible(true);
        CatalogStore store = ((CatalogStoreHolder) holderField.get(manager)).catalogStore();
        if (!(store instanceof GravitinoCatalogStore)
            && !(store instanceof GravitinoSessionCatalogStore)) {
          throw new IllegalArgumentException("Expected a Gravitino catalog store");
        }
        Field catalogsField = CatalogManager.class.getDeclaredField("catalogs");
        catalogsField.setAccessible(true);
        Object existing = catalogsField.get(manager);
        if (existing instanceof VisibilityCache) {
          return;
        }
        @SuppressWarnings("unchecked")
        Map<String, Catalog> catalogs = (Map<String, Catalog>) existing;
        VisibilityCache cache = new VisibilityCache(catalogs, store);
        catalogsField.set(manager, cache);
        // Flink opens a lazy keySet stream, then lists the store before consuming that stream.
        // Reconcile only after the store has successfully assembled the complete listing.
        if (store instanceof GravitinoSessionCatalogStore) {
          ((GravitinoSessionCatalogStore) store).onCatalogsListed(cache::reconcile);
        } else {
          ((GravitinoCatalogStore) store).onCatalogsListed(cache::reconcile);
        }
      } catch (ReflectiveOperationException | ClassCastException e) {
        throw new IllegalStateException("Unsupported Flink catalog cache layout", e);
      }
    }
  }

  private static final class VisibilityCache extends LinkedHashMap<String, Catalog> {
    private final CatalogStore store;

    private VisibilityCache(Map<String, Catalog> catalogs, CatalogStore store) {
      super(catalogs);
      this.store = store;
    }

    @Override
    public boolean containsKey(Object name) {
      if (super.get(name) instanceof BaseCatalog) {
        store.listCatalogs();
      }
      return super.containsKey(name);
    }

    private void reconcile(Set<String> visible) {
      for (Map.Entry<String, Catalog> entry : new ArrayList<>(super.entrySet())) {
        if (entry.getValue() instanceof BaseCatalog && !visible.contains(entry.getKey())) {
          super.remove(entry.getKey());
          try {
            entry.getValue().close();
          } catch (CatalogException e) {
            LOG.warn("Failed to close disabled catalog {}", entry.getKey(), e);
          }
        }
      }
    }
  }
}
