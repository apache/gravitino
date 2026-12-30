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

import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.catalog.CapabilityHelpers;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.SupportsTableLocationOverlap;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.NotInUseException;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.utils.NameIdentifierUtil;

/** Shared helpers for table authorization executors. */
final class TableAuthorizationHelper {

  private TableAuthorizationHelper() {}

  /**
   * Returns an authorization metadata context whose {@link Entity.EntityType#TABLE} entry points to
   * the owning base table when the requested table is a catalog system (or branch) table; otherwise
   * returns {@code metadataContext} unchanged.
   */
  static Map<Entity.EntityType, NameIdentifier> resolveSystemTableContext(
      Map<Entity.EntityType, NameIdentifier> metadataContext) {
    NameIdentifier tableIdent = metadataContext.get(Entity.EntityType.TABLE);
    if (tableIdent == null) {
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

  /**
   * Authorizes every live table in the same catalog whose storage location overlaps the candidate
   * location properties supplied by a create or alter request.
   */
  static boolean authorizeOverlappingLocations(
      Map<String, Object> pathParams,
      AuthorizationRequestContext authorizationRequestContext,
      NameIdentifier targetTable,
      List<Map<String, String>> propertyBatches) {
    if (targetTable == null || propertyBatches == null || propertyBatches.isEmpty()) {
      return true;
    }
    CatalogManager catalogManager = catalogManagerOrNull();
    if (catalogManager == null) {
      return true;
    }

    NameIdentifier catalogIdent = NameIdentifierUtil.getCatalogIdentifier(targetTable);
    List<NameIdentifier> overlappingTables;
    try {
      overlappingTables =
          Optional.ofNullable(
                  catalogManager.doWithCatalog(
                      catalogIdent,
                      catalog -> {
                        CatalogOperations ops = catalog.ops();
                        if (!(ops instanceof SupportsTableLocationOverlap)) {
                          return List.<NameIdentifier>of();
                        }
                        SupportsTableLocationOverlap checker = (SupportsTableLocationOverlap) ops;
                        Set<NameIdentifier> matches = new LinkedHashSet<>();
                        for (Map<String, String> batch : propertyBatches) {
                          if (batch != null && !batch.isEmpty()) {
                            List<NameIdentifier> found =
                                checker.findOverlappingTables(targetTable, batch);
                            if (found != null) {
                              matches.addAll(found);
                            }
                          }
                        }
                        return List.copyOf(matches);
                      }))
              .orElse(List.of());
    } catch (NotFoundException | NotInUseException e) {
      return true;
    }

    if (overlappingTables.isEmpty()) {
      return true;
    }

    AuthorizationExpressionEvaluator loadTableEvaluator =
        new AuthorizationExpressionEvaluator(LOAD_TABLE_AUTHORIZATION_EXPRESSION);
    for (NameIdentifier sourceTable : overlappingTables) {
      Map<Entity.EntityType, NameIdentifier> sourceContext = new HashMap<>();
      sourceContext.put(
          Entity.EntityType.METALAKE,
          NameIdentifierUtil.ofMetalake(sourceTable.namespace().level(0)));
      sourceContext.put(
          Entity.EntityType.CATALOG, NameIdentifierUtil.getCatalogIdentifier(sourceTable));
      sourceContext.put(
          Entity.EntityType.SCHEMA, NameIdentifierUtil.getSchemaIdentifier(sourceTable));
      sourceContext.put(Entity.EntityType.TABLE, sourceTable);

      boolean allowed =
          loadTableEvaluator.evaluate(
              sourceContext,
              pathParams,
              authorizationRequestContext,
              Optional.of(Entity.EntityType.TABLE.name()));
      if (!allowed) {
        authorizationRequestContext.setOriginalAuthorizationExpression(
            LOAD_TABLE_AUTHORIZATION_EXPRESSION);
        return false;
      }
    }
    return true;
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
