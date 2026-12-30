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

import com.google.common.annotations.VisibleForTesting;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nullable;
import javax.ws.rs.DELETE;
import javax.ws.rs.HeaderParam;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.core.UriInfo;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.IllegalNameIdentifierException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.iceberg.service.CatalogWrapperForREST;
import org.apache.gravitino.iceberg.service.IcebergCatalogWrapperManager;
import org.apache.gravitino.iceberg.service.IcebergExceptionMapper;
import org.apache.gravitino.iceberg.service.IcebergRESTUtils;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.iceberg.service.idempotency.IcebergIdempotencyManager;
import org.apache.gravitino.iceberg.service.rest.IcebergTableOperations;
import org.apache.gravitino.listener.api.event.EventSource;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.AuthorizationMetadata;
import org.apache.gravitino.server.authorization.annotations.IcebergAuthorizationMetadata;
import org.apache.gravitino.server.authorization.annotations.IcebergAuthorizationMetadata.RequestType;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;

/**
 * Through dynamic proxy, obtain the annotations on the method and parameter list to perform
 * metadata authorization.
 */
public class IcebergMetadataAuthorizationMethodInterceptor
    extends BaseMetadataAuthorizationMethodInterceptor implements MethodInterceptor {
  private final String metalakeName = IcebergRESTServerContext.getInstance().metalakeName();
  @Nullable private final IcebergIdempotencyManager idempotencyManager;

  @VisibleForTesting
  IcebergMetadataAuthorizationMethodInterceptor() {
    this(null);
  }

  IcebergMetadataAuthorizationMethodInterceptor(
      @Nullable IcebergIdempotencyManager idempotencyManager) {
    this.idempotencyManager = idempotencyManager;
  }

  @Override
  public Object invoke(MethodInvocation methodInvocation) throws Throwable {
    return authorizeMethod(
        methodInvocation.getMethod(), methodInvocation.getArguments(), methodInvocation::proceed);
  }

  @Override
  protected AuthorizationTarget resolveAuthorizationTarget(
      Method method, AuthorizationExpression annotation, Parameter[] parameters, Object[] args) {
    Map<Entity.EntityType, NameIdentifier> nameIdentifierMap =
        extractNameIdentifierFromParameters(parameters, args);
    return new AuthorizationTarget(
        nameIdentifierMap, EntityType.valueOf(annotation.accessMetadataType().name()));
  }

  /**
   * Extracts Gravitino identifiers from Iceberg REST path parameters.
   *
   * @param parameters invoked method parameters
   * @param args invoked method arguments
   * @return identifiers keyed by entity type
   */
  protected Map<Entity.EntityType, NameIdentifier> extractNameIdentifierFromParameters(
      Parameter[] parameters, Object[] args) {
    Map<Entity.EntityType, NameIdentifier> nameIdentifierMap = new HashMap<>();
    nameIdentifierMap.put(Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake(metalakeName));
    String catalog = null;
    String schema = null;
    Namespace rawNamespace = null;
    String separator = HierarchicalSchemaUtil.schemaSeparator();
    for (int i = 0; i < parameters.length; i++) {
      Parameter parameter = parameters[i];
      AuthorizationMetadata authorizeResource =
          parameter.getAnnotation(AuthorizationMetadata.class);
      IcebergAuthorizationMetadata icebergResource =
          parameter.getAnnotation(IcebergAuthorizationMetadata.class);
      EntityType type =
          authorizeResource != null
              ? authorizeResource.type()
              : icebergResource != null && icebergResource.type() == RequestType.LOAD_TABLE
                  ? EntityType.TABLE
                  : null;
      if (type != null) {
        String value = String.valueOf(args[i]);
        switch (type) {
          case CATALOG:
            // A path prefix ends with '/'; the config endpoint's warehouse is a plain catalog name.
            catalog =
                StringUtils.isBlank(value) || value.endsWith("/")
                    ? IcebergRESTUtils.getCatalogName(value)
                    : value;
            if (catalog.contains(".")) {
              // CatalogNormalizeDispatcher rejects dots when creating or renaming catalogs.
              throw new BadRequestException(
                  "Invalid catalog prefix '%s': use a catalog name without '.'", catalog);
            }
            nameIdentifierMap.put(
                Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog(metalakeName, catalog));
            break;
          case SCHEMA:
            rawNamespace =
                RESTUtil.decodeNamespace(
                    value, IcebergRESTUtils.NAMESPACE_SEPARATOR_URLENCODED_UTF_8);
            IcebergRESTUtils.checkNamespaceLevels(rawNamespace);
            schema = String.join(separator, rawNamespace.levels());
            nameIdentifierMap.put(
                Entity.EntityType.SCHEMA,
                NameIdentifierUtil.ofSchema(metalakeName, catalog, schema));
            break;
          case TABLE:
            nameIdentifierMap.put(
                EntityType.TABLE,
                NameIdentifierUtil.ofTable(
                    metalakeName, catalog, schema, RESTUtil.decodeString(value)));
            break;
          case VIEW:
            String decodedViewName = RESTUtil.decodeString(value);
            nameIdentifierMap.put(
                EntityType.VIEW,
                NameIdentifierUtil.ofView(metalakeName, catalog, schema, decodedViewName));
            // Also register as TABLE so ANY_SELECT_TABLE in
            // ICEBERG_LOAD_VIEW_AUTHORIZATION_EXPRESSION
            // matches when Spark probes viewExists(tableName) during table resolution.
            nameIdentifierMap.put(
                EntityType.TABLE,
                NameIdentifierUtil.ofTable(metalakeName, catalog, schema, decodedViewName));
            break;
          default:
            break;
        }
        continue;
      }
    }
    return nameIdentifierMap;
  }

  @Override
  protected Object toErrorResponse(Method method, Object[] args, Throwable throwable) {
    // A creator's missing DROP ends here, before the REST method can record its response.
    // A retry after creation may pass the owner check and must replay this same 404.
    if (idempotencyManager != null
        && method.isAnnotationPresent(DELETE.class)
        && (throwable instanceof NoSuchTableException
            || throwable instanceof NoSuchViewException)) {
      String key = null;
      UriInfo uriInfo = null;
      Parameter[] parameters = method.getParameters();
      for (int i = 0; i < parameters.length; i++) {
        HeaderParam header = parameters[i].getAnnotation(HeaderParam.class);
        if (header != null && IcebergIdempotencyManager.IDEMPOTENCY_KEY.equals(header.value())) {
          key = (String) args[i];
        } else if (parameters[i].getType() == UriInfo.class) {
          uriInfo = (UriInfo) args[i];
        }
      }
      return idempotencyManager.replayOrExecute(
          key,
          IcebergIdempotencyManager.operationBinding(HttpMethod.DELETE, uriInfo),
          () -> IcebergExceptionMapper.toRESTResponse(throwable));
    }
    return IcebergExceptionMapper.toRESTResponse(throwable);
  }

  /**
   * Creates an authorization handler for Iceberg-specific operations that require custom logic
   * beyond standard annotation-based authorization.
   */
  @Override
  protected Optional<AuthorizationHandler> createAuthorizationHandler(
      Method method,
      Parameter[] parameters,
      Object[] args,
      Map<Entity.EntityType, NameIdentifier> nameIdentifierMap) {
    AuthorizationExpression authExpr = method.getAnnotation(AuthorizationExpression.class);
    for (int i = 0; i < parameters.length; i++) {
      Parameter parameter = parameters[i];
      IcebergAuthorizationMetadata icebergMetadata =
          parameter.getAnnotation(IcebergAuthorizationMetadata.class);
      if (icebergMetadata != null) {
        // Create handler with parameters and args for processing
        RequestType type = icebergMetadata.type();
        switch (type) {
          case LOAD_TABLE:
            return Optional.of(new LoadTableAuthzHandler(authExpr, parameters, args));
          case LOAD_VIEW:
            return Optional.of(new LoadViewAuthzHandler(authExpr, parameters, args));
          case DROP_TABLE:
          case DROP_VIEW:
            return Optional.of(new DropEntityAuthzHandler(authExpr, parameters, args, type));
          case RENAME_TABLE:
            return Optional.of(new RenameTableAuthzHandler(parameters, args));
          case RENAME_VIEW:
            return Optional.of(new RenameViewAuthzHandler(parameters, args));
          case CREATE_NAMESPACE:
            return Optional.of(new CreateNamespaceAuthzHandler(parameters, args));
          case CREATE_TABLE:
            return Optional.of(new CreateTableAuthzHandler((CreateTableRequest) args[i]));
          case UPDATE_TABLE:
            return Optional.of(new UpdateTableAuthzHandler((UpdateTableRequest) args[i]));
          case REGISTER_TABLE:
            return Optional.of(new RegisterTableAuthzHandler(parameters, args, nameIdentifierMap));
          default:
            break;
        }
      }
    }
    return Optional.empty();
  }

  @Override
  protected Optional<EventSource> authorizationDenialEventSource() {
    return Optional.of(EventSource.GRAVITINO_ICEBERG_REST_SERVER);
  }

  @Override
  protected boolean isExceptionPropagate(Exception exception) {
    return exception instanceof IllegalNameIdentifierException
        || exception.getClass().getName().startsWith("org.apache.iceberg.exceptions");
  }

  /**
   * Skip local authorization only when this server proxies requests to another Gravitino-backed
   * Iceberg REST catalog. In that topology, the downstream REST backend performs authorization and
   * this interceptor avoids duplicate checks.
   */
  @Override
  protected boolean shouldSkipAuthorization(Map<EntityType, NameIdentifier> nameIdentifierMap) {
    if (!IcebergRESTServerContext.getInstance().skipAuthorizationForRestBackend()) {
      return false;
    }

    NameIdentifier catalogId = nameIdentifierMap.get(EntityType.CATALOG);
    if (catalogId == null) {
      return false;
    }

    IcebergCatalogWrapperManager wrapperManager =
        IcebergRESTServerContext.getInstance().catalogWrapperManager();
    if (wrapperManager == null) {
      return false;
    }

    CatalogWrapperForREST catalogWrapper;
    try {
      catalogWrapper = wrapperManager.getCatalogWrapper(catalogId.name());
    } catch (NoSuchCatalogException | IllegalArgumentException e) {
      // A missing catalog, or a catalog that is not an Iceberg catalog, is not a REST backend:
      // authorize the request normally. A caller without access gets 403 whatever the name
      // refers to, and an authorized caller gets the operation's own error.
      return false;
    }
    // When IRC2 is another Gravitino server, IRC1 acts as a proxy and does not perform
    // authorization. IRC2 handles authorization. A REST backend connected as a service account is
    // never skipped: the remote catalog sees only the service account, so IRC1 must authorize.
    return catalogWrapper.forwardsUserToken();
  }

  /** Metrics are stored locally, so a downstream REST catalog cannot authorize the report. */
  @Override
  protected boolean shouldSkipAuthorization(
      Method method, Map<EntityType, NameIdentifier> nameIdentifierMap) {
    if (method.getDeclaringClass() == IcebergTableOperations.class
        && method.getName().equals("reportTableMetrics")) {
      return false;
    }
    return super.shouldSkipAuthorization(method, nameIdentifierMap);
  }
}
