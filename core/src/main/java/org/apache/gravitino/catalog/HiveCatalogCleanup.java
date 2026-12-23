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
import java.util.ArrayList;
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
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.MetadataObjectChange;
import org.apache.gravitino.catalog.CatalogManager.CatalogWrapper;
import org.apache.gravitino.catalog.hive.HiveConstants;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.exceptions.AuthorizationPluginException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.secret.SecretPropertyUtils;

/** Resolves Hive locations before locking catalog rows and invoking the authorization chain. */
final class HiveCatalogCleanup {

  private HiveCatalogCleanup() {}

  private static final class PeerReader {
    private final Set<String> commonServices;
    private final CatalogWrapper reader;

    private PeerReader(Set<String> commonServices, CatalogWrapper reader) {
      this.commonServices = commonServices;
      this.reader = reader;
    }
  }

  static boolean drop(
      CatalogManager manager,
      EntityStore store,
      NameIdentifier ident,
      CatalogWrapper target,
      AuthorizationPlugin plugin)
      throws IOException {
    List<CatalogEntity> snapshot = listAllCatalogs(store);
    if (!snapshot.contains(target.catalog().entity())) {
      throw new OptimisticLockException("Catalog %s changed before cleanup. Retry the drop", ident);
    }
    // Preflight target warehouse so unreachable HMS fails fast before acquiring database locks.
    warehouse(target);
    List<PeerReader> peerReaders = new ArrayList<>();
    try {
      for (CatalogEntity peer : snapshot) {
        if (peer.nameIdentifier().equals(ident)
            || !"hive".equals(peer.getProvider())
            || peer.getProperties() == null
            || !peer.getProperties().containsKey(Catalog.AUTHORIZATION_PROVIDER)) {
          continue;
        }
        PeerReader peerReader = openMatchingPeer(manager, target, plugin, peer);
        if (peerReader != null) {
          peerReaders.add(peerReader);
          // Preflight peer warehouse before locking database rows.
          warehouse(peerReader.reader);
        }
      }
      return store.deleteCatalogWithCleanup(
          ident,
          snapshot,
          () -> {
            // Re-read target and matching peer warehouses fresh after locking the catalog snapshot
            // so out-of-band HMS default schema location changes between preflight and cleanup
            // cannot revoke grants for a surviving peer.
            String currentLocation = warehouse(target);
            Map<String, Set<String>> currentPeers = new HashMap<>();
            List<String> preCleanupPeerPaths = new ArrayList<>(peerReaders.size());
            for (PeerReader peerReader : peerReaders) {
              String currentPath = warehouse(peerReader.reader);
              preCleanupPeerPaths.add(currentPath);
              for (String service : peerReader.commonServices) {
                currentPeers.computeIfAbsent(service, ignored -> new HashSet<>()).add(currentPath);
              }
            }
            MetadataObjectChange.RemoveMetadataObject removal =
                (MetadataObjectChange.RemoveMetadataObject)
                    MetadataObjectChange.remove(
                        MetadataObjects.of(null, ident.name(), MetadataObject.Type.CATALOG),
                        List.of(currentLocation));
            try {
              Boolean success =
                  target.doWithCatalog(catalog -> plugin.onCatalogRemoval(removal, currentPeers));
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
            // Verify after Ranger cleanup that no matching peer changed its HMS default schema
            // location during the external Ranger call. Because HMS is external to Gravitino's
            // database locks, aborting here surfaces the race instead of silently committing.
            for (int i = 0; i < peerReaders.size(); i++) {
              String postCleanupPath = warehouse(peerReaders.get(i).reader);
              if (!postCleanupPath.equals(preCleanupPeerPaths.get(i))) {
                throw new OptimisticLockException(
                    "Peer Hive warehouse location changed during cleanup for %s. "
                        + "Verify surviving catalog grants and retry the drop",
                    ident);
              }
            }
          });
    } finally {
      for (PeerReader peerReader : peerReaders) {
        peerReader.reader.close();
      }
    }
  }

  private static List<CatalogEntity> listAllCatalogs(EntityStore store) throws IOException {
    List<BaseMetalake> metalakes =
        store.list(Namespace.empty(), BaseMetalake.class, EntityType.METALAKE);
    List<CatalogEntity> allCatalogs = new ArrayList<>();
    for (BaseMetalake metalake : metalakes) {
      allCatalogs.addAll(
          store.list(Namespace.of(metalake.name()), CatalogEntity.class, EntityType.CATALOG));
    }
    return allCatalogs;
  }

  private static PeerReader openMatchingPeer(
      CatalogManager manager,
      CatalogWrapper target,
      AuthorizationPlugin plugin,
      CatalogEntity peer) {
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
        return null;
      }
      return new PeerReader(common, manager.createWarehouseReader(peer));
    } catch (AuthorizationPluginException e) {
      throw e;
    } catch (Exception e) {
      throw new AuthorizationPluginException(
          e, "Cannot determine warehouse ownership for catalog %s", peer.nameIdentifier());
    }
  }

  static String warehouse(CatalogWrapper wrapper) {
    CatalogEntity entity = wrapper.catalog().entity();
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
      return path;
    } catch (Exception e) {
      throw new AuthorizationPluginException(e, "Cannot resolve Hive warehouse for catalog %s", id);
    }
  }
}
