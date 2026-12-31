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
package org.apache.gravitino.server.web.filter.authorization;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.CapabilityHelpers;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.connector.SupportsSystemTable;
import org.apache.gravitino.exceptions.IllegalMetadataObjectException;
import org.apache.gravitino.exceptions.IllegalNameIdentifierException;
import org.apache.gravitino.utils.NameIdentifierUtil;

/** Shared helpers for table authorization executors. */
final class TableAuthorizationHelper {

  private TableAuthorizationHelper() {}

  /**
   * Returns an authorization metadata context whose {@link Entity.EntityType#TABLE} entry points to
   * the owning base table when the requested table is a catalog system (or branch) table; otherwise
   * returns {@code metadataContext} unchanged.
   *
   * <p>Identifiers are validated before any catalog lookup, and ordinary table names that cannot
   * denote a derived system table return immediately without touching {@link CatalogManager}.
   */
  static Map<Entity.EntityType, NameIdentifier> resolveSystemTableContext(
      Map<Entity.EntityType, NameIdentifier> metadataContext) {
    validateMetadataIdentifiers(metadataContext);
    NameIdentifier tableIdent = metadataContext.get(Entity.EntityType.TABLE);
    if (!SupportsSystemTable.mayBeSystemTable(tableIdent)) {
      return metadataContext;
    }
    CatalogManager catalogManager = catalogManagerOrNull();
    Optional<NameIdentifier> baseTable =
        CapabilityHelpers.resolveSystemTableBase(tableIdent, catalogManager);
    if (baseTable.isEmpty()) {
      return metadataContext;
    }
    Map<Entity.EntityType, NameIdentifier> resolved = new HashMap<>(metadataContext);
    resolved.put(Entity.EntityType.TABLE, baseTable.get());
    return resolved;
  }

  private static void validateMetadataIdentifiers(
      Map<Entity.EntityType, NameIdentifier> metadataContext) {
    metadataContext.forEach(
        (type, ident) -> {
          if (isMetadataType(type)) {
            try {
              NameIdentifierUtil.toMetadataObjectForRead(ident, type);
            } catch (IllegalNameIdentifierException e) {
              throw e;
            } catch (IllegalArgumentException e) {
              throw new IllegalMetadataObjectException(e, "%s", e.getMessage());
            }
          }
        });
  }

  private static boolean isMetadataType(Entity.EntityType type) {
    return Arrays.stream(MetadataObject.Type.values())
        .anyMatch(e -> Objects.equals(e.name(), type.name()));
  }

  @Nullable
  private static CatalogManager catalogManagerOrNull() {
    GravitinoEnv env = GravitinoEnv.getInstance();
    if (env == null) {
      return null;
    }
    try {
      return env.catalogManager();
    } catch (IllegalArgumentException e) {
      // GravitinoEnv is not initialized (for example in isolated unit tests).
      return null;
    }
  }
}
