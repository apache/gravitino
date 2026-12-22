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

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.MetadataObjectChange;
import org.apache.gravitino.catalog.CatalogManager.CatalogWrapper;
import org.apache.gravitino.catalog.hive.HiveConstants;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.exceptions.AuthorizationPluginException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.secret.SecretPropertyUtils;

/** Resolves Hive locations before locking catalog rows and invoking the authorization chain. */
final class HiveCatalogCleanup {
  private static final ThreadLocal<Map<CatalogEntity, String>> WAREHOUSES = new ThreadLocal<>();

  private HiveCatalogCleanup() {}

  static void withWarehouseCache(Runnable drops) {
    Map<CatalogEntity, String> previous = WAREHOUSES.get();
    WAREHOUSES.set(new HashMap<>());
    try {
      drops.run();
    } finally {
      if (previous == null) {
        WAREHOUSES.remove();
      } else {
        WAREHOUSES.set(previous);
      }
    }
  }

  static boolean drop(
      CatalogManager manager,
      EntityStore store,
      NameIdentifier ident,
      CatalogWrapper target,
      AuthorizationPlugin plugin)
      throws IOException {
    List<CatalogEntity> snapshot =
        store.list(ident.namespace(), CatalogEntity.class, EntityType.CATALOG);
    if (!snapshot.contains(target.catalog().entity())) {
      throw new OptimisticLockException("Catalog %s changed before cleanup. Retry the drop", ident);
    }
    String location = warehouse(target);
    Map<String, Set<String>> peers = new HashMap<>();
    for (CatalogEntity peer : snapshot) {
      if (peer.nameIdentifier().equals(ident)
          || !"hive".equals(peer.getProvider())
          || peer.getProperties() == null
          || !peer.getProperties().containsKey(Catalog.AUTHORIZATION_PROVIDER)) {
        continue;
      }
      collectPeer(manager, target, plugin, peer, peers);
    }
    MetadataObjectChange.RemoveMetadataObject removal =
        (MetadataObjectChange.RemoveMetadataObject)
            MetadataObjectChange.remove(
                MetadataObjects.of(null, ident.name(), MetadataObject.Type.CATALOG),
                List.of(location));
    return store.deleteCatalogWithCleanup(
        ident,
        snapshot,
        () -> {
          try {
            Boolean success =
                target.doWithCatalog(catalog -> plugin.onCatalogRemoval(removal, peers));
            if (!Boolean.TRUE.equals(success)) {
              throw new AuthorizationPluginException(
                  "Failed to remove privileges for catalog %s", ident);
            }
          } catch (AuthorizationPluginException e) {
            throw e;
          } catch (Exception e) {
            throw new AuthorizationPluginException(
                e, "Failed to remove privileges for catalog %s", ident);
          }
        });
  }

  private static void collectPeer(
      CatalogManager manager,
      CatalogWrapper target,
      AuthorizationPlugin plugin,
      CatalogEntity peer,
      Map<String, Set<String>> peers) {
    try {
      Map<String, String> identity = new HashMap<>();
      // Only pass routing properties to the target plugin. Never expose peer credentials.
      peer.getProperties()
          .forEach(
              (key, value) -> {
                if (key.equals(Catalog.AUTHORIZATION_PROVIDER)
                    || key.equals("authorization.chain.plugins")
                    || (key.startsWith("authorization.")
                        && (key.endsWith(".provider")
                            || key.endsWith(".service.name")
                            || key.endsWith(".service.type")
                            || key.endsWith(".admin.url")))) {
                  if (SecretPropertyUtils.isSecretProperty(key, value)) {
                    throw new AuthorizationPluginException(
                        "Cannot compare a secret-backed service identifier %s", key);
                  }
                  identity.put(key, value);
                }
              });
      Set<String> common =
          target.doWithCatalog(catalog -> plugin.sharedCatalogLocationServices(identity));
      if (common.isEmpty()) {
        return;
      }
      Map<CatalogEntity, String> cache = WAREHOUSES.get();
      String path = cache == null ? null : cache.get(peer);
      if (path == null) {
        CatalogWrapper reader = manager.createWarehouseReader(peer);
        try {
          path = warehouse(reader);
        } finally {
          reader.close();
        }
      }
      for (String service : common) {
        peers.computeIfAbsent(service, ignored -> new HashSet<>()).add(path);
      }
    } catch (Exception e) {
      throw new AuthorizationPluginException(
          e, "Cannot determine warehouse ownership for catalog %s", peer.nameIdentifier());
    }
  }

  static String warehouse(CatalogWrapper wrapper) {
    CatalogEntity entity = wrapper.catalog().entity();
    Map<CatalogEntity, String> cache = WAREHOUSES.get();
    if (cache != null && cache.containsKey(entity)) {
      return cache.get(entity);
    }
    NameIdentifier id = entity.nameIdentifier();
    try {
      // Reading through the schema dispatcher would import a missing default schema on a peer.
      NameIdentifier schema = NameIdentifier.of(id.namespace().level(0), id.name(), "default");
      String path =
          wrapper.doWithSchemaOps(
              ops -> ops.loadSchema(schema).properties().get(HiveConstants.LOCATION));
      if (path == null || path.isBlank()) {
        throw new IllegalStateException("Missing Hive default schema location");
      }
      if (cache != null) {
        cache.put(entity, path);
      }
      return path;
    } catch (Exception e) {
      throw new AuthorizationPluginException(e, "Cannot resolve Hive warehouse for catalog %s", id);
    }
  }
}
