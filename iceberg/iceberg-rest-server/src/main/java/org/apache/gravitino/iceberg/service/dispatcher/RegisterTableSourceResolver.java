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
package org.apache.gravitino.iceberg.service.dispatcher;

import java.util.Collection;
import java.util.List;
import org.apache.gravitino.iceberg.common.ops.IcebergCatalogWrapper;
import org.apache.gravitino.iceberg.common.utils.IcebergTableLocationResolver;
import org.apache.gravitino.iceberg.common.utils.IcebergTableLocationUtils;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;

/**
 * Resolves live catalog tables that share a register-table metadata file or overlap requested table
 * storage paths ({@code location}, {@code write.data.path}, {@code write.metadata.path}).
 *
 * <p>This class only discovers identities. Privilege checks belong in the Iceberg metadata
 * authorization interceptor handlers.
 */
public final class RegisterTableSourceResolver {
  private RegisterTableSourceResolver() {}

  /**
   * Finds tables other than {@code target} whose storage locations overlap the registered table.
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
    return IcebergTableLocationResolver.findSourceTables(
        catalogWrapper, target, metadataLocation, metadata);
  }

  /**
   * Finds overlapping tables using a bulk pointer lookup when the backend supports it. Pointer
   * inference requires the standard {@code <table>/metadata/<file>} layout. Non-JDBC backends
   * retain namespace discovery. Unreadable metadata propagates the failure instead of bypassing
   * source authorization.
   *
   * @param catalogWrapper catalog to query
   * @param target destination to exclude
   * @param location requested table location
   * @return overlapping live table identities
   */
  public static List<TableIdentifier> findOverlappingTables(
      IcebergCatalogWrapper catalogWrapper, TableIdentifier target, String location) {
    return IcebergTableLocationResolver.findOverlappingTables(catalogWrapper, target, location);
  }

  /**
   * Finds overlapping tables for multiple requested storage paths (table location, {@code
   * write.data.path}, {@code write.metadata.path}).
   *
   * @param catalogWrapper catalog to query
   * @param target destination to exclude
   * @param locations requested storage locations
   * @return deduplicated overlapping live table identities
   */
  public static List<TableIdentifier> findOverlappingTables(
      IcebergCatalogWrapper catalogWrapper, TableIdentifier target, Collection<String> locations) {
    return IcebergTableLocationResolver.findOverlappingTables(
        catalogWrapper, target, locations, null);
  }

  /** Normalizes path strings so {@code file:/} and {@code file:///} compare equal. */
  public static String normalizePath(String path) {
    return IcebergTableLocationUtils.normalize(path);
  }
}
