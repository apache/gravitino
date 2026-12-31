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

import static org.apache.gravitino.server.web.filter.ParameterUtil.extractFromParameters;

import java.lang.reflect.Parameter;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.connector.SupportsTableLocationOverlap;
import org.apache.gravitino.dto.requests.TableCreateRequest;
import org.apache.gravitino.utils.NameIdentifierUtil;

/**
 * Authorization executor for {@code createTable} operations. After destination schema authorization
 * passes, verifies read access to any existing table whose storage location overlaps the requested
 * location properties (for catalogs implementing {@link SupportsTableLocationOverlap}).
 */
public class CreateTableAuthorizationExecutor extends CommonAuthorizerExecutor {
  private final Parameter[] parameters;
  private final Object[] args;

  /**
   * Creates an authorization executor for table creation.
   *
   * @param expression the destination schema authorization expression
   * @param metadataContext metadata identifiers extracted from the request path
   * @param pathParams request path parameters
   * @param entityType optional metadata object type
   * @param parameters intercepted method parameters
   * @param args intercepted method arguments
   */
  public CreateTableAuthorizationExecutor(
      String expression,
      Map<Entity.EntityType, NameIdentifier> metadataContext,
      Map<String, Object> pathParams,
      Optional<String> entityType,
      Parameter[] parameters,
      Object[] args) {
    super(expression, metadataContext, pathParams, entityType);
    this.parameters = parameters;
    this.args = args;
  }

  /** {@inheritDoc} */
  @Override
  public boolean execute(AuthorizationRequestContext authorizationRequestContext) throws Exception {
    if (!super.execute(authorizationRequestContext)) {
      return false;
    }

    Object body = extractFromParameters(parameters, args);
    if (!(body instanceof TableCreateRequest request)
        || StringUtils.isBlank(request.getName())
        || request.getProperties() == null
        || request.getProperties().isEmpty()) {
      return true;
    }

    NameIdentifier schemaIdent = metadataContext.get(Entity.EntityType.SCHEMA);
    if (schemaIdent == null) {
      return true;
    }
    NameIdentifier targetTable =
        NameIdentifierUtil.ofTable(
            schemaIdent.namespace().level(0),
            schemaIdent.namespace().level(1),
            schemaIdent.name(),
            request.getName());
    return TableAuthorizationHelper.authorizeOverlappingLocations(
        pathParams, authorizationRequestContext, targetTable, List.of(request.getProperties()));
  }
}
