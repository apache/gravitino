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
package org.apache.gravitino.iceberg.common.utils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.gravitino.iceberg.common.ops.IcebergCatalogWrapper;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;

/**
 * Resolves live Iceberg catalog tables whose storage locations overlap requested table paths
 * ({@code location}, {@code write.data.path}, and {@code write.metadata.path}).
 *
 * <p>This class only discovers identities. Privilege checks belong in the authorization layers for
 * Iceberg REST and the Gravitino server API.
 */
public final class IcebergTableLocationResolver {

  private IcebergTableLocationResolver() {}

  /**
   * Extracts non-blank storage locations from an explicit table location and/or table properties
   * ({@code write.data.path} and {@code write.metadata.path}), deduplicated by normalized form.
   *
   * @param location explicit table location, possibly {@code null}
   * @param properties table properties, possibly {@code null}
   * @return deduplicated non-blank storage locations in encounter order
   */
  public static List<String> extractStorageLocations(
      @Nullable String location, @Nullable Map<String, String> properties) {
    Map<String, String> unique = new LinkedHashMap<>();
    addLocationIfPresent(unique, location);
    if (properties != null) {
      addLocationIfPresent(unique, properties.get(TableProperties.WRITE_DATA_LOCATION));
      addLocationIfPresent(unique, properties.get(TableProperties.WRITE_METADATA_LOCATION));
    }
    return new ArrayList<>(unique.values());
  }

  /**
   * Finds tables other than {@code target} whose storage locations overlap the registered table's
   * {@code location}, {@code write.data.path}, {@code write.metadata.path}, or {@code
   * metadataLocation}.
   *
   * @param catalogWrapper catalog to scan
   * @param target register destination table
   * @param metadataLocation metadata file from the register request
   * @param metadata parsed metadata at that location
   * @return matching live table identities
   */
  public static List<TableIdentifier> findSourceTables(
      IcebergCatalogWrapper catalogWrapper,
      TableIdentifier target,
      String metadataLocation,
      TableMetadata metadata) {
    List<String> locations = extractStorageLocations(metadata.location(), metadata.properties());
    return findOverlappingTables(catalogWrapper, target, locations, metadataLocation);
  }

  /**
   * Finds tables other than {@code target} whose storage locations overlap {@code location}.
   *
   * @param catalogWrapper catalog to query
   * @param target destination to exclude
   * @param location requested storage location
   * @return overlapping live table identities
   */
  public static List<TableIdentifier> findOverlappingTables(
      IcebergCatalogWrapper catalogWrapper, TableIdentifier target, String location) {
    return findOverlappingTables(
        catalogWrapper, target, location == null ? List.of() : List.of(location), null);
  }

  /**
   * Finds tables other than {@code target} whose storage locations overlap any path in {@code
   * locations} (or exact {@code metadataLocation} if provided).
   *
   * @param catalogWrapper catalog to query
   * @param target destination to exclude
   * @param locations requested storage locations
   * @param metadataLocation optional metadata file pointer for exact pointer matching
   * @return deduplicated overlapping live table identities
   */
  public static List<TableIdentifier> findOverlappingTables(
      IcebergCatalogWrapper catalogWrapper,
      TableIdentifier target,
      Collection<String> locations,
      @Nullable String metadataLocation) {
    Map<String, String> unique = new LinkedHashMap<>();
    if (locations != null) {
      for (String location : locations) {
        addLocationIfPresent(unique, location);
      }
    }
    if (unique.isEmpty()) {
      return List.of();
    }

    Set<TableIdentifier> matches = new LinkedHashSet<>();
    boolean first = true;
    for (String location : unique.values()) {
      String pointerToMatch = first ? metadataLocation : null;
      first = false;
      collectOverlappingForLocation(catalogWrapper, target, location, pointerToMatch, matches);
    }
    return List.copyOf(matches);
  }

  private static void addLocationIfPresent(Map<String, String> unique, @Nullable String location) {
    String normalized = IcebergTableLocationUtils.normalize(location);
    if (!normalized.isEmpty()) {
      unique.putIfAbsent(normalized, location);
    }
  }

  private static void collectOverlappingForLocation(
      IcebergCatalogWrapper catalogWrapper,
      TableIdentifier target,
      String location,
      @Nullable String metadataLocation,
      Set<TableIdentifier> matches) {
    Optional<Map<TableIdentifier, String>> candidates =
        metadataLocation == null
            ? catalogWrapper.getTableMetadataLocationCandidates(location)
            : catalogWrapper.getTableMetadataLocationCandidates(location, metadataLocation);
    if (candidates.isPresent()) {
      candidates
          .get()
          .forEach(
              (identifier, pointer) -> {
                if (!identifier.equals(target)
                    && matchesPointer(pointer, location, metadataLocation)) {
                  matches.add(identifier);
                }
              });
      return;
    }
    collectMatchingTables(
        catalogWrapper, Namespace.empty(), target, location, metadataLocation, matches);
  }

  private static void collectMatchingTables(
      IcebergCatalogWrapper catalogWrapper,
      Namespace parent,
      TableIdentifier target,
      String tableLocation,
      @Nullable String metadataLocation,
      Set<TableIdentifier> matches) {
    List<Namespace> children;
    List<TableIdentifier> tables;
    try {
      children = catalogWrapper.listNamespace(parent).namespaces();
      // Catalogs such as JDBC reject listing tables in the root namespace, and tables always live
      // in a named namespace, so only list tables below the root.
      tables = parent.isEmpty() ? List.of() : catalogWrapper.listTable(parent).identifiers();
    } catch (NoSuchNamespaceException e) {
      // The namespace was dropped while scanning.
      return;
    }
    for (Namespace child : children) {
      collectMatchingTables(
          catalogWrapper, child, target, tableLocation, metadataLocation, matches);
    }
    for (TableIdentifier identifier : tables) {
      if (identifier.equals(target) || matches.contains(identifier)) {
        continue;
      }
      if (matchesSource(catalogWrapper, identifier, tableLocation, metadataLocation)) {
        matches.add(identifier);
      }
    }
  }

  private static boolean matchesSource(
      IcebergCatalogWrapper catalogWrapper,
      TableIdentifier identifier,
      String tableLocation,
      @Nullable String metadataLocation) {
    Optional<String> currentMeta = catalogWrapper.getTableMetadataLocation(identifier);
    if (currentMeta.isPresent()) {
      return matchesPointer(currentMeta.get(), tableLocation, metadataLocation);
    }
    try {
      TableMetadata existing = catalogWrapper.loadTableMetadata(identifier);
      return IcebergTableLocationUtils.overlaps(tableLocation, existing.location());
    } catch (NoSuchTableException e) {
      return false;
    }
  }

  private static boolean matchesPointer(
      String pointer, String location, @Nullable String metadataLocation) {
    if (metadataLocation != null
        && IcebergTableLocationUtils.normalize(pointer)
            .equals(IcebergTableLocationUtils.normalize(metadataLocation))) {
      return true;
    }
    return IcebergTableLocationUtils.tableLocation(pointer)
        .map(root -> IcebergTableLocationUtils.overlaps(root, location))
        .orElse(false);
  }
}
