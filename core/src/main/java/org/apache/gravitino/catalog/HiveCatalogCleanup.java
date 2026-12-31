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
import java.util.stream.Collectors;
import javax.annotation.Nullable;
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
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.exceptions.AuthorizationPluginException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.secret.SecretPropertyUtils;

/** Resolves Hive locations before locking catalog rows and invoking the authorization chain. */
final class HiveCatalogCleanup {

  private static final String FILESET_LOCATION_PROPERTY = "location";

  private HiveCatalogCleanup() {}

  private static final class PeerReader {
    private final Set<String> commonServices;
    private final CatalogWrapper reader;

    private PeerReader(Set<String> commonServices, CatalogWrapper reader) {
      this.commonServices = commonServices;
      this.reader = reader;
    }
  }

  private static final class FilesetPeer {
    private final Set<String> commonServices;
    private final CatalogEntity catalog;

    private FilesetPeer(Set<String> commonServices, CatalogEntity catalog) {
      this.commonServices = commonServices;
      this.catalog = catalog;
    }
  }

  private static final class Publisher {
    private final CatalogWrapper wrapper;
    private final AuthorizationPlugin plugin;

    private Publisher(CatalogWrapper wrapper, AuthorizationPlugin plugin) {
      this.wrapper = wrapper;
      this.plugin = plugin;
    }
  }

  static boolean drop(
      CatalogManager manager,
      EntityStore store,
      NameIdentifier ident,
      CatalogWrapper target,
      @Nullable AuthorizationPlugin plugin)
      throws Exception {
    // A metalake grant can reach this warehouse through a sibling catalog's HDFS plugin.
    // Keep plain Hive drops local and independent of HMS when no such publisher exists.
    List<CatalogEntity> local =
        store.list(ident.namespace(), CatalogEntity.class, EntityType.CATALOG);
    List<Publisher> publishers = new ArrayList<>();
    boolean publishes =
        plugin != null && target.doWithCatalog(catalog -> plugin.requiresCatalogLocation());
    if (publishes) {
      publishers.add(new Publisher(target, plugin));
    }
    List<CatalogWrapper> opened = new ArrayList<>();
    try {
      for (CatalogEntity sibling : local) {
        if (ident.equals(sibling.nameIdentifier()) || !publishesWarehouses(sibling)) {
          continue;
        }
        // A direct publisher has only one service. A chain can introduce additional services.
        if ("ranger".equalsIgnoreCase(sibling.getProperties().get(Catalog.AUTHORIZATION_PROVIDER))
            && publishers.stream()
                .anyMatch(p -> !matchingServices(p.wrapper, p.plugin, sibling).isEmpty())) {
          continue;
        }
        try {
          CatalogWrapper wrapper =
              manager.createCatalogWrapper(sibling.withCurrentProvider(), null, false);
          opened.add(wrapper);
          AuthorizationPlugin other = wrapper.doWithCatalog(BaseCatalog::getAuthorizationPlugin);
          if (other == null || !wrapper.doWithCatalog(ignored -> other.requiresCatalogLocation())) {
            throw new IllegalStateException("Warehouse authorization plugin unavailable");
          }
          publishers.add(new Publisher(wrapper, other));
        } catch (Exception e) {
          throw new AuthorizationPluginException(
              e, "Cannot load warehouse publisher %s", sibling.nameIdentifier());
        }
      }
      if (publishers.isEmpty()) {
        if (!local.contains(target.catalog().entity())) {
          throw new OptimisticLockException(
              "Catalog %s changed before deletion. Retry the drop", ident);
        }
        Runnable cleanup =
            plugin == null
                ? () -> {}
                : CatalogManager.catalogPrivilegeRemoval(ident, target, plugin);
        return store.deleteCatalogIfUnchanged(ident, local, cleanup);
      }
      // A SQL-only target must not lose access if a sibling's HDFS preflight or cleanup fails.
      if (!publishes && plugin != null) {
        publishers.add(new Publisher(target, plugin));
      }
      List<CatalogEntity> snapshot = listAllCatalogs(store, ident.namespace(), local);
      return dropWithPublishers(manager, store, ident, target, publishers, snapshot);
    } finally {
      opened.forEach(CatalogWrapper::close);
    }
  }

  static boolean publishesWarehouses(CatalogEntity catalog) {
    Map<String, String> properties = catalog.getProperties();
    if (properties == null) {
      return false;
    }
    String provider = properties.get(Catalog.AUTHORIZATION_PROVIDER);
    if ("ranger".equalsIgnoreCase(provider)) {
      return isHdfs(properties, "authorization.ranger.service.type");
    }
    if ("chain".equalsIgnoreCase(provider)) {
      for (String name : properties.getOrDefault("authorization.chain.plugins", "").split(",")) {
        String prefix = "authorization.chain." + name + ".";
        if ("ranger".equalsIgnoreCase(properties.get(prefix + "provider"))
            && isHdfs(properties, prefix + "ranger.service.type")) {
          return true;
        }
      }
    }
    return false;
  }

  private static boolean isHdfs(Map<String, String> properties, String key) {
    String type = properties.get(key);
    if (type != null && SecretPropertyUtils.isSecretProperty(key, type)) {
      throw new AuthorizationPluginException(
          "Cannot compare a secret-backed service identifier %s", key);
    }
    return "hdfs".equalsIgnoreCase(type);
  }

  private static boolean dropWithPublishers(
      CatalogManager manager,
      EntityStore store,
      NameIdentifier ident,
      CatalogWrapper target,
      List<Publisher> publishers,
      List<CatalogEntity> snapshot)
      throws IOException {
    if (!snapshot.contains(target.catalog().entity())) {
      throw new OptimisticLockException("Catalog %s changed before cleanup. Retry the drop", ident);
    }
    // Preflight target warehouse so unreachable HMS fails fast before acquiring database locks.
    warehouse(target);
    // Metalake-wide grants resolve every Hive warehouse, including through an HDFS
    // plugin on a different catalog (for example, a fileset catalog). Surviving fileset
    // catalogs can also publish HDFS grants at the same path on a shared Ranger service.
    Map<Namespace, List<CatalogEntity>> warehouses = new HashMap<>();
    List<FilesetPeer> filesetPeers = new ArrayList<>();
    for (CatalogEntity peer : snapshot) {
      if (peer.nameIdentifier().equals(ident)) {
        continue;
      }
      if ("hive".equals(peer.getProvider())) {
        warehouses
            .computeIfAbsent(peer.nameIdentifier().namespace(), ignored -> new ArrayList<>())
            .add(peer);
      } else if (isFilesetCatalog(peer)
          && peer.getProperties() != null
          && peer.getProperties().containsKey(Catalog.AUTHORIZATION_PROVIDER)) {
        Set<String> common = new HashSet<>();
        for (Publisher owner : publishers) {
          common.addAll(matchingServices(owner.wrapper, owner.plugin, peer));
        }
        if (!common.isEmpty()) {
          filesetPeers.add(new FilesetPeer(common, peer));
        }
      }
    }
    Map<Namespace, Set<String>> services = new HashMap<>();
    for (CatalogEntity publisher : snapshot) {
      Namespace metalake = publisher.nameIdentifier().namespace();
      if (!publisher.nameIdentifier().equals(ident)
          && warehouses.containsKey(metalake)
          && publisher.getProperties() != null
          && publisher.getProperties().containsKey(Catalog.AUTHORIZATION_PROVIDER)) {
        Set<String> common = services.computeIfAbsent(metalake, ignored -> new HashSet<>());
        for (Publisher owner : publishers) {
          common.addAll(matchingServices(owner.wrapper, owner.plugin, publisher));
        }
      }
    }
    List<PeerReader> peerReaders = new ArrayList<>();
    try {
      for (Map.Entry<Namespace, Set<String>> entry : services.entrySet()) {
        if (entry.getValue().isEmpty()) {
          continue;
        }
        for (CatalogEntity peer : warehouses.get(entry.getKey())) {
          CatalogWrapper reader;
          try {
            reader = manager.createWarehouseReader(peer);
          } catch (RuntimeException e) {
            throw new AuthorizationPluginException(
                e, "Cannot open warehouse reader for catalog %s", peer.nameIdentifier());
          }
          peerReaders.add(new PeerReader(entry.getValue(), reader));
          warehouse(reader);
        }
      }
      return store.deleteCatalogWithCleanup(
          ident,
          snapshot,
          () -> {
            String currentLocation = warehouse(target);
            List<String> paths =
                peerReaders.stream()
                    .map(peer -> warehouse(peer.reader))
                    .collect(Collectors.toList());
            // Fileset HDFS grant callbacks are fenced by the metalake lock held by
            // deleteCatalogWithCleanup, so reading surviving fileset locations once here
            // captures every fileset path that can hold managed Ranger grants.
            Map<String, Set<String>> currentPeers =
                mergePeerLocations(
                    peerLocations(peerReaders, paths),
                    filesetLocations(store, ident, filesetPeers));
            Runnable validateLocations =
                () -> {
                  if (!currentLocation.equals(warehouse(target))
                      || !samePeerLocations(peerReaders, paths)) {
                    throw new OptimisticLockException(
                        "Hive warehouses changed during cleanup for %s. Retry the drop", ident);
                  }
                };
            MetadataObjectChange.RemoveMetadataObject removal =
                (MetadataObjectChange.RemoveMetadataObject)
                    MetadataObjectChange.remove(
                        MetadataObjects.of(null, ident.name(), MetadataObject.Type.CATALOG),
                        List.of(currentLocation));
            for (Publisher publisher : publishers) {
              try {
                Boolean success =
                    publisher.wrapper.doWithCatalog(
                        catalog ->
                            publisher.wrapper == target
                                ? publisher.plugin.onCatalogRemoval(
                                    removal, currentPeers, validateLocations)
                                : publisher.plugin.onWarehouseRemoval(
                                    removal, currentPeers, validateLocations));
                if (!Boolean.TRUE.equals(success)) {
                  throw new AuthorizationPluginException(
                      "Failed to remove privileges for catalog %s", ident);
                }
              } catch (AuthorizationPluginException | OptimisticLockException e) {
                throw e;
              } catch (Exception e) {
                throw new AuthorizationPluginException(
                    e, "Failed to remove privileges for catalog %s", ident);
              }
            }
            // Direct HMS writers do not participate in Gravitino locks. Ranger changes
            // cannot be rolled back with the local transaction.
            if (!currentLocation.equals(warehouse(target))
                || !samePeerLocations(peerReaders, paths)) {
              throw new OptimisticLockException(
                  "Hive warehouse location changed during cleanup for %s. Verify surviving catalog grants and retry the drop",
                  ident);
            }
          });
    } finally {
      for (PeerReader peerReader : peerReaders) {
        peerReader.reader.close();
      }
    }
  }

  private static boolean samePeerLocations(List<PeerReader> readers, List<String> paths) {
    for (int i = 0; i < readers.size(); i++) {
      if (!paths.get(i).equals(warehouse(readers.get(i).reader))) {
        return false;
      }
    }
    return true;
  }

  private static Map<String, Set<String>> peerLocations(
      List<PeerReader> readers, List<String> paths) {
    Map<String, Set<String>> locations = new HashMap<>();
    for (int i = 0; i < readers.size(); i++) {
      String path = paths.get(i);
      for (String service : readers.get(i).commonServices) {
        locations.computeIfAbsent(service, ignored -> new HashSet<>()).add(path);
      }
    }
    return locations;
  }

  private static Map<String, Set<String>> mergePeerLocations(
      Map<String, Set<String>> warehouses, Map<String, Set<String>> filesets) {
    Map<String, Set<String>> merged = new HashMap<>();
    warehouses.forEach(
        (service, paths) ->
            merged.computeIfAbsent(service, ignored -> new HashSet<>()).addAll(paths));
    filesets.forEach(
        (service, paths) ->
            merged.computeIfAbsent(service, ignored -> new HashSet<>()).addAll(paths));
    return merged;
  }

  private static boolean isFilesetCatalog(CatalogEntity catalog) {
    return catalog.getType() == Catalog.Type.FILESET
        || "fileset".equalsIgnoreCase(catalog.getProvider())
        || "hadoop".equalsIgnoreCase(catalog.getProvider());
  }

  private static Map<String, Set<String>> filesetLocations(
      EntityStore store, NameIdentifier targetIdent, List<FilesetPeer> filesetPeers) {
    Map<String, Set<String>> locations = new HashMap<>();
    for (FilesetPeer peer : filesetPeers) {
      Set<String> catalogLocations = new HashSet<>();
      collectFilesetCatalogLocations(store, targetIdent, peer.catalog, catalogLocations);
      if (!catalogLocations.isEmpty()) {
        for (String service : peer.commonServices) {
          locations.computeIfAbsent(service, ignored -> new HashSet<>()).addAll(catalogLocations);
        }
      }
    }
    return locations;
  }

  private static void collectFilesetCatalogLocations(
      EntityStore store, NameIdentifier targetIdent, CatalogEntity catalog, Set<String> locations) {
    Map<String, String> catalogProps = catalog.getProperties();
    addPropertyLocations(catalogProps, locations);
    String defaultCatalogLocation =
        catalogProps == null ? null : catalogProps.get(FILESET_LOCATION_PROPERTY);
    String metalake = catalog.nameIdentifier().namespace().level(0);
    String catalogName = catalog.nameIdentifier().name();
    Namespace catalogNs = Namespace.of(metalake, catalogName);
    List<SchemaEntity> schemas;
    try {
      schemas = store.list(catalogNs, SchemaEntity.class, EntityType.SCHEMA);
    } catch (NoSuchEntityException e) {
      throw new OptimisticLockException(
          "Fileset metadata changed during cleanup for %s. Retry the drop", targetIdent);
    } catch (IOException e) {
      throw new AuthorizationPluginException(
          e, "Cannot list schemas for fileset catalog %s", catalog.nameIdentifier());
    }
    if (schemas == null) {
      return;
    }
    for (SchemaEntity schema : schemas) {
      Map<String, String> schemaProps = schema.properties();
      addPropertyLocations(schemaProps, locations);
      String schemaLocation =
          schemaProps == null ? null : schemaProps.get(FILESET_LOCATION_PROPERTY);
      if ((schemaLocation == null || schemaLocation.isBlank())
          && defaultCatalogLocation != null
          && !defaultCatalogLocation.isBlank()) {
        String base =
            defaultCatalogLocation.equals("/")
                ? ""
                : defaultCatalogLocation.replaceFirst("/+$", "");
        locations.add(base + "/" + schema.name());
      }
      Namespace schemaNs = Namespace.of(metalake, catalogName, schema.name());
      List<FilesetEntity> filesets;
      try {
        filesets = store.list(schemaNs, FilesetEntity.class, EntityType.FILESET);
      } catch (NoSuchEntityException e) {
        throw new OptimisticLockException(
            "Fileset metadata changed during cleanup for %s. Retry the drop", targetIdent);
      } catch (IOException e) {
        throw new AuthorizationPluginException(e, "Cannot list filesets for schema %s", schemaNs);
      }
      if (filesets != null) {
        for (FilesetEntity fileset : filesets) {
          Map<String, String> storageLocations = fileset.storageLocations();
          if (storageLocations != null) {
            for (String path : storageLocations.values()) {
              if (path != null && !path.isBlank()) {
                locations.add(path);
              }
            }
          }
        }
      }
    }
  }

  private static void addPropertyLocations(
      @Nullable Map<String, String> properties, Set<String> locations) {
    if (properties == null) {
      return;
    }
    properties.forEach(
        (key, value) -> {
          if ((FILESET_LOCATION_PROPERTY.equals(key)
                  || key.startsWith(Fileset.PROPERTY_MULTIPLE_LOCATIONS_PREFIX))
              && value != null
              && !value.isBlank()) {
            locations.add(value);
          }
        });
  }

  private static List<CatalogEntity> listAllCatalogs(
      EntityStore store, Namespace localNamespace, List<CatalogEntity> local) throws IOException {
    List<BaseMetalake> metalakes =
        store.list(Namespace.empty(), BaseMetalake.class, EntityType.METALAKE);
    List<CatalogEntity> allCatalogs = new ArrayList<>();
    for (BaseMetalake metalake : metalakes) {
      Namespace ns = Namespace.of(metalake.name());
      allCatalogs.addAll(
          ns.equals(localNamespace)
              ? local
              : store.list(ns, CatalogEntity.class, EntityType.CATALOG));
    }
    return allCatalogs;
  }

  private static Set<String> matchingServices(
      CatalogWrapper target, AuthorizationPlugin plugin, CatalogEntity peer) {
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
      return target.doWithCatalog(catalog -> plugin.sharedCatalogLocationServices(identity));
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
