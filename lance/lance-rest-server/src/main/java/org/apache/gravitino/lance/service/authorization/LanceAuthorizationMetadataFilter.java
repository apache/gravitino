/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.lance.service.authorization;

import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.lance.common.ops.LanceMetadataFilter;
import org.apache.gravitino.meta.EntityIdResolver;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.storage.relational.RelationalEntityStoreIdResolver;
import org.apache.gravitino.utils.NameIdentifierUtil;

/** Removes the catalogs, schemas, and tables the caller may not see from a Lance listing. */
public class LanceAuthorizationMetadataFilter implements LanceMetadataFilter {

  private final String metalakeName;
  private final EntityIdResolver idResolver;

  /**
   * Creates a filter bound to a metalake.
   *
   * @param metalakeName the metalake Lance REST is bound to.
   */
  public LanceAuthorizationMetadataFilter(String metalakeName) {
    this(metalakeName, new RelationalEntityStoreIdResolver());
  }

  LanceAuthorizationMetadataFilter(String metalakeName, EntityIdResolver idResolver) {
    this.metalakeName = metalakeName;
    this.idResolver = idResolver;
  }

  @Override
  public List<String> filterCatalogs(List<String> catalogNames) {
    return filter(
        catalogNames,
        Entity.EntityType.CATALOG,
        AuthorizationExpressionConstants.LOAD_CATALOG_AUTHORIZATION_EXPRESSION,
        name -> NameIdentifierUtil.ofCatalog(metalakeName, name));
  }

  @Override
  public List<String> filterSchemas(String catalogName, List<String> schemaNames) {
    return filter(
        schemaNames,
        Entity.EntityType.SCHEMA,
        AuthorizationExpressionConstants.FILTER_SCHEMA_AUTHORIZATION_EXPRESSION,
        name -> NameIdentifierUtil.ofSchema(metalakeName, catalogName, name));
  }

  @Override
  public List<String> filterTables(String catalogName, String schemaName, List<String> tableNames) {
    return filter(
        tableNames,
        Entity.EntityType.TABLE,
        AuthorizationExpressionConstants.FILTER_TABLE_AUTHORIZATION_EXPRESSION,
        name -> NameIdentifierUtil.ofTable(metalakeName, catalogName, schemaName, name));
  }

  @Override
  public TableSecretAccess tableSecretAccess(
      String catalogName, String schemaName, String tableName, long registrationId) {
    GravitinoAuthorizer authorizer =
        GravitinoAuthorizerProvider.getInstance().getGravitinoAuthorizer();
    if (!authorizer.supportsResolvedTargetAuthorization()) {
      return TableSecretAccess.NONE;
    }
    NameIdentifier identifier =
        NameIdentifierUtil.ofTable(metalakeName, catalogName, schemaName, tableName);
    var ids = idResolver.getEntityIds(identifier, Entity.EntityType.TABLE);
    if (ids.entityId() != registrationId) {
      return TableSecretAccess.NONE;
    }
    long[] parents = ids.namespaceIds();
    Map<MetadataObject, Long> scopes =
        Map.of(
            MetadataObjects.of(null, metalakeName, MetadataObject.Type.METALAKE),
            parents[0],
            MetadataObjects.of(null, catalogName, MetadataObject.Type.CATALOG),
            parents[1],
            MetadataObjects.of(catalogName, schemaName, MetadataObject.Type.SCHEMA),
            parents[2],
            MetadataObjects.of(
                List.of(catalogName, schemaName, tableName), MetadataObject.Type.TABLE),
            registrationId);
    AuthorizationRequestContext context =
        new AuthorizationRequestContext(
            metalakeName, scope -> Optional.ofNullable(scopes.get(scope)));
    if (!MetadataAuthzHelper.checkAccess(
            identifier, Entity.EntityType.TABLE, LOAD_TABLE_AUTHORIZATION_EXPRESSION, context)
        || !MetadataAuthzHelper.checkAccess(
            identifier,
            Entity.EntityType.TABLE,
            AuthorizationExpressionConstants.FILTER_USE_SECRET_AUTHORIZATION_EXPRESSION,
            context)) {
      return TableSecretAccess.NONE;
    }
    return MetadataAuthzHelper.checkAccess(
            identifier,
            Entity.EntityType.TABLE,
            AuthorizationExpressionConstants
                .FILTER_INCLUDE_CREDENTIAL_SECRETS_AUTHORIZATION_EXPRESSION,
            context)
        ? TableSecretAccess.ALL
        : TableSecretAccess.NON_STATIC;
  }

  @Override
  public boolean canUseSecrets(Entity.EntityType entityType, String... names) {
    return MetadataAuthzHelper.checkAccess(
        toIdentifier(entityType, names),
        entityType,
        AuthorizationExpressionConstants.FILTER_USE_SECRET_AUTHORIZATION_EXPRESSION);
  }

  @Override
  public boolean canIncludeCredentialSecrets(Entity.EntityType entityType, String... names) {
    return MetadataAuthzHelper.checkAccess(
        toIdentifier(entityType, names),
        entityType,
        AuthorizationExpressionConstants
            .FILTER_INCLUDE_CREDENTIAL_SECRETS_AUTHORIZATION_EXPRESSION);
  }

  private NameIdentifier toIdentifier(Entity.EntityType entityType, String... names) {
    return switch (entityType) {
      case CATALOG -> NameIdentifierUtil.ofCatalog(metalakeName, names[0]);
      case SCHEMA -> NameIdentifierUtil.ofSchema(metalakeName, names[0], names[1]);
      case TABLE -> NameIdentifierUtil.ofTable(metalakeName, names[0], names[1], names[2]);
      default ->
          throw new IllegalArgumentException(
              "Unsupported entity type for Lance secret authorization: " + entityType);
    };
  }

  private List<String> filter(
      List<String> names,
      Entity.EntityType entityType,
      String expression,
      Function<String, NameIdentifier> toIdentifier) {
    NameIdentifier[] identifiers = names.stream().map(toIdentifier).toArray(NameIdentifier[]::new);
    NameIdentifier[] authorized =
        MetadataAuthzHelper.filterByExpression(metalakeName, expression, entityType, identifiers);
    return Arrays.stream(authorized).map(NameIdentifier::name).collect(Collectors.toList());
  }
}
