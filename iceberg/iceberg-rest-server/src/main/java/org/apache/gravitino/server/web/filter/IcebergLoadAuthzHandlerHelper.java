/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package org.apache.gravitino.server.web.filter;

import java.lang.reflect.Parameter;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.iceberg.common.ops.IcebergCatalogWrapper;
import org.apache.gravitino.iceberg.service.CatalogWrapperForREST;
import org.apache.gravitino.iceberg.service.IcebergRESTUtils;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.AuthorizationMetadata;
import org.apache.gravitino.server.authorization.annotations.IcebergAuthorizationMetadata;
import org.apache.gravitino.server.authorization.annotations.IcebergAuthorizationMetadata.RequestType;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.rest.RESTUtil;

/** Shared authorization and existence checks for Iceberg table and view requests. */
final class IcebergLoadAuthzHandlerHelper {

  private IcebergLoadAuthzHandlerHelper() {}

  static LoadTarget extractLoadTarget(
      Parameter[] parameters, Object[] args, RequestType requestType) {
    String targetName = null;
    Namespace namespace = null;

    for (int i = 0; i < parameters.length; i++) {
      Parameter parameter = parameters[i];

      IcebergAuthorizationMetadata icebergMetadata =
          parameter.getAnnotation(IcebergAuthorizationMetadata.class);
      if (icebergMetadata != null && icebergMetadata.type() == requestType) {
        targetName = RESTUtil.decodeString(String.valueOf(args[i]));
      }

      AuthorizationMetadata authMetadata = parameter.getAnnotation(AuthorizationMetadata.class);
      if (authMetadata != null && authMetadata.type() == EntityType.SCHEMA) {
        namespace =
            RESTUtil.decodeNamespace(
                String.valueOf(args[i]), IcebergRESTUtils.NAMESPACE_SEPARATOR_URLENCODED_UTF_8);
      }
    }

    return new LoadTarget(targetName, namespace);
  }

  static LoadContext extractLoadContext(
      Map<EntityType, NameIdentifier> nameIdentifierMap,
      Supplier<RuntimeException> missingContextException) {
    NameIdentifier catalogId = nameIdentifierMap.get(EntityType.CATALOG);
    NameIdentifier schemaId = nameIdentifierMap.get(EntityType.SCHEMA);

    if (catalogId == null || schemaId == null) {
      throw missingContextException.get();
    }

    return new LoadContext(catalogId.namespace().level(0), catalogId.name(), schemaId.name());
  }

  static CatalogWrapperForREST getCatalogWrapper(
      String catalog, Map<EntityType, NameIdentifier> nameIdentifierMap) {
    try {
      return IcebergRESTServerContext.getInstance()
          .catalogWrapperManager()
          .getCatalogWrapper(catalog);
    } catch (NoSuchCatalogException | IllegalArgumentException e) {
      // A load handler resolves the backend before evaluating table/view privileges. Do not
      // disclose catalog existence or its provider to a caller who cannot see the catalog.
      if (!isAllowed(
          nameIdentifierMap,
          AuthorizationExpressionConstants.LOAD_CATALOG_AUTHORIZATION_EXPRESSION)) {
        throw new ForbiddenException("Not authorized to access catalog '%s'", catalog);
      }
      if (e instanceof NoSuchCatalogException) {
        throw new NoSuchNamespaceException(e, "No Iceberg configuration for catalog '%s'", catalog);
      }
      throw new BadRequestException(e, "%s", e.getMessage());
    }
  }

  static boolean mayBeMetadataTable(TableIdentifier id) {
    return id.namespace().length() > 1 && MetadataTableType.from(id.name()) != null;
  }

  // tableExists also returns true for virtual tables such as db.t.files. For ambiguous
  // names, load once to distinguish the metadata table from a physical table named files.
  static boolean physicalTableExists(IcebergCatalogWrapper catalog, TableIdentifier id) {
    if (!mayBeMetadataTable(id)) {
      return catalog.tableExists(id);
    }
    try {
      return !catalog.resolvesToMetadataTable(id);
    } catch (NoSuchTableException e) {
      return false;
    }
  }

  static String resolveExpression(
      AuthorizationExpression authorizationExpression, String defaultExpression) {
    if (authorizationExpression != null
        && authorizationExpression.expression() != null
        && !authorizationExpression.expression().isBlank()) {
      return authorizationExpression.expression();
    }
    return defaultExpression;
  }

  static String resolveAllowCheckExistenceExpression(
      AuthorizationExpression authorizationExpression, String defaultExpression) {
    if (authorizationExpression != null) {
      String expr = authorizationExpression.allowCheckExistence();
      if (expr != null && !expr.isBlank()) {
        return expr;
      }
    }
    return defaultExpression;
  }

  static boolean isAllowed(Map<EntityType, NameIdentifier> nameIdentifierMap, String expression) {
    return isAllowed(nameIdentifierMap, expression, new AuthorizationRequestContext());
  }

  static boolean isAllowed(
      Map<EntityType, NameIdentifier> nameIdentifierMap,
      String expression,
      AuthorizationRequestContext requestContext) {
    return new AuthorizationExpressionEvaluator(expression)
        .evaluate(nameIdentifierMap, Collections.emptyMap(), requestContext, Optional.empty());
  }

  // Only the primary expression can authorize the operation. An existence check may change
  // a denial to a not-found response, but must never let the operation proceed.
  static void authorizeEntity(
      Map<EntityType, NameIdentifier> nameIdentifierMap,
      String primaryExpression,
      String allowCheckExistenceExpression,
      BooleanSupplier exists,
      Supplier<RuntimeException> notFoundException,
      String operation,
      NameIdentifier entityId) {
    AuthorizationRequestContext requestContext = new AuthorizationRequestContext();
    if (isAllowed(nameIdentifierMap, primaryExpression, requestContext)) {
      return;
    }

    if (isAllowed(nameIdentifierMap, allowCheckExistenceExpression, requestContext)
        && !exists.getAsBoolean()) {
      throw notFoundException.get();
    }

    String currentUser = PrincipalUtils.getCurrentUserName();
    throw new ForbiddenException(
        "User '%s' is not authorized to %s '%s'", currentUser, operation, entityId);
  }

  static final class LoadTarget {
    private final String name;
    private final Namespace namespace;

    private LoadTarget(String name, Namespace namespace) {
      this.name = name;
      this.namespace = namespace;
    }

    boolean hasMissingPart() {
      return name == null || namespace == null;
    }

    String name() {
      return name;
    }

    Namespace namespace() {
      return namespace;
    }
  }

  static final class LoadContext {
    private final String metalakeName;
    private final String catalog;
    private final String schema;

    private LoadContext(String metalakeName, String catalog, String schema) {
      this.metalakeName = metalakeName;
      this.catalog = catalog;
      this.schema = schema;
    }

    String metalakeName() {
      return metalakeName;
    }

    String catalog() {
      return catalog;
    }

    String schema() {
      return schema;
    }
  }
}
