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
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.iceberg.common.ops.IcebergCatalogWrapper;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;

/**
 * Resolves live Iceberg catalog tables whose effective storage roots ({@code location}, {@code
 * write.data.path}, and {@code write.metadata.path}) overlap requested table paths, or whose
 * current metadata pointer matches a requested registration metadata file.
 *
 * <p>This class only discovers identities. Privilege checks belong in the authorization layers for
 * Iceberg REST and the Gravitino server API.
 */
public final class IcebergTableLocationResolver {

  private IcebergTableLocationResolver() {}

  /**
   * Extracts non-blank effective storage roots from table metadata ({@code location}, {@code
   * write.data.path}, and {@code write.metadata.path}), deduplicated by normalized form. This is
   * the same set of storage roots used when vending table credentials.
   *
   * @param metadata table metadata, possibly {@code null}
   * @return deduplicated non-blank storage roots in encounter order
   */
  public static List<String> extractStorageLocations(@Nullable TableMetadata metadata) {
    return metadata == null
        ? List.of()
        : extractStorageLocations(metadata.location(), metadata.properties());
  }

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
   * Finds tables other than {@code target} whose effective storage roots overlap the registered
   * table's {@code location}, {@code write.data.path}, {@code write.metadata.path}, or whose
   * current metadata file matches {@code metadataLocation}.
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
    List<String> locations = extractStorageLocations(metadata);
    return findOverlappingTables(catalogWrapper, target, locations, metadataLocation);
  }

  /**
   * Finds tables other than {@code target} whose effective storage roots overlap {@code location}.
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
   * Finds tables other than {@code target} whose effective storage roots overlap any path in {@code
   * locations} (or exact {@code metadataLocation} if provided) in a single discovery pass.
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
    String normalizedMetadataLocation =
        StringUtils.isBlank(metadataLocation)
            ? null
            : IcebergTableLocationUtils.normalize(metadataLocation);
    if (unique.isEmpty() && normalizedMetadataLocation == null) {
      return List.of();
    }

    List<String> normalizedRequested = new ArrayList<>(unique.keySet());
    Set<TableIdentifier> matches = new LinkedHashSet<>();

    // Single discovery pass: use bulk table-pointer enumeration when the backend supports it
    // (avoiding recursive namespace/table listing), otherwise walk namespaces once.
    Optional<Map<TableIdentifier, String>> allPointers =
        catalogWrapper.getAllTableMetadataLocations();
    if (allPointers.isPresent()) {
      allPointers
          .get()
          .forEach(
              (identifier, pointer) -> {
                if (!identifier.equals(target)
                    && matchesTable(
                        catalogWrapper,
                        identifier,
                        pointer,
                        normalizedRequested,
                        normalizedMetadataLocation)) {
                  matches.add(identifier);
                }
              });
      return List.copyOf(matches);
    }

    collectMatchingTables(
        catalogWrapper,
        Namespace.empty(),
        target,
        normalizedRequested,
        normalizedMetadataLocation,
        matches);
    return List.copyOf(matches);
  }

  private static void addLocationIfPresent(Map<String, String> unique, @Nullable String location) {
    String normalized = IcebergTableLocationUtils.normalize(location);
    if (!normalized.isEmpty()) {
      unique.putIfAbsent(normalized, location);
    }
  }

  private static void collectMatchingTables(
      IcebergCatalogWrapper catalogWrapper,
      Namespace parent,
      TableIdentifier target,
      List<String> normalizedRequested,
      @Nullable String normalizedMetadataLocation,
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
          catalogWrapper, child, target, normalizedRequested, normalizedMetadataLocation, matches);
    }
    for (TableIdentifier identifier : tables) {
      if (identifier.equals(target) || matches.contains(identifier)) {
        continue;
      }
      String currentPointer = catalogWrapper.getTableMetadataLocation(identifier).orElse(null);
      if (matchesTable(
          catalogWrapper,
          identifier,
          currentPointer,
          normalizedRequested,
          normalizedMetadataLocation)) {
        matches.add(identifier);
      }
    }
  }

  private static boolean matchesTable(
      IcebergCatalogWrapper catalogWrapper,
      TableIdentifier identifier,
      @Nullable String currentPointer,
      List<String> normalizedRequested,
      @Nullable String normalizedMetadataLocation) {
    // Fast path: match exact registration metadata pointer or standard-layout table root directly
    // from the pointer without reading table metadata from storage.
    if (currentPointer != null
        && matchesPointer(currentPointer, normalizedRequested, normalizedMetadataLocation)) {
      return true;
    }

    // Even when the metadata pointer itself does not match, an existing table may have custom
    // write.data.path or write.metadata.path roots that differ from the pointer's parent directory.
    // Check immutable cached roots first, then load table metadata to inspect all effective roots.
    if (currentPointer != null) {
      Optional<List<String>> cachedRoots =
          catalogWrapper.getCachedTableStorageLocations(currentPointer);
      if (cachedRoots.isPresent()) {
        return anyOverlaps(normalizedRequested, cachedRoots.get());
      }
    }

    TableMetadata existing;
    try {
      existing = catalogWrapper.loadTableMetadata(identifier);
    } catch (NoSuchTableException e) {
      return false;
    }
    if (normalizedMetadataLocation != null
        && existing.metadataFileLocation() != null
        && IcebergTableLocationUtils.normalize(existing.metadataFileLocation())
            .equals(normalizedMetadataLocation)) {
      return true;
    }
    List<String> existingRoots = extractStorageLocations(existing);
    String cacheKey = currentPointer != null ? currentPointer : existing.metadataFileLocation();
    catalogWrapper.cacheTableStorageLocations(cacheKey, existingRoots);
    return anyOverlaps(normalizedRequested, existingRoots);
  }

  private static boolean matchesPointer(
      String pointer,
      List<String> normalizedRequested,
      @Nullable String normalizedMetadataLocation) {
    if (normalizedMetadataLocation != null
        && IcebergTableLocationUtils.normalize(pointer).equals(normalizedMetadataLocation)) {
      return true;
    }
    Optional<String> inferredRoot = IcebergTableLocationUtils.tableLocation(pointer);
    if (inferredRoot.isEmpty()) {
      return false;
    }
    String root = inferredRoot.get();
    for (String requested : normalizedRequested) {
      if (IcebergTableLocationUtils.overlaps(root, requested)) {
        return true;
      }
    }
    return false;
  }

  private static boolean anyOverlaps(List<String> requestedLocations, List<String> existingRoots) {
    for (String requested : requestedLocations) {
      for (String existingRoot : existingRoots) {
        if (IcebergTableLocationUtils.overlaps(requested, existingRoot)) {
          return true;
        }
      }
    }
    return false;
  }
}
