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
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.dto.requests.TableUpdateRequest;
import org.apache.gravitino.dto.requests.TableUpdatesRequest;

/**
 * Authorization executor for {@code alterTable} operations. Resolves catalog system tables to their
 * owning base table for privilege evaluation and verifies read access to any existing table whose
 * storage location overlaps requested location property updates.
 */
public class AlterTableAuthorizationExecutor extends CommonAuthorizerExecutor {
  private final Parameter[] parameters;
  private final Object[] args;

  /**
   * Creates an authorization executor for table alter requests.
   *
   * @param expression the table modify authorization expression
   * @param metadataContext metadata identifiers extracted from the request path
   * @param pathParams request path parameters
   * @param entityType optional metadata object type
   * @param parameters intercepted method parameters
   * @param args intercepted method arguments
   */
  public AlterTableAuthorizationExecutor(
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
    Map<Entity.EntityType, NameIdentifier> authzContext =
        TableAuthorizationHelper.resolveSystemTableContext(metadataContext);
    authorizationRequestContext.setOriginalAuthorizationExpression(expression);
    if (!authorizationExpressionEvaluator.evaluate(
        authzContext, pathParams, authorizationRequestContext, entityType)) {
      return false;
    }

    Object body = extractFromParameters(parameters, args);
    if (!(body instanceof TableUpdatesRequest request)
        || request.getUpdates() == null
        || request.getUpdates().isEmpty()) {
      return true;
    }

    List<Map<String, String>> batches = extractPropertyBatches(request);
    if (batches.isEmpty()) {
      return true;
    }

    NameIdentifier targetTable = metadataContext.get(Entity.EntityType.TABLE);
    return TableAuthorizationHelper.authorizeOverlappingLocations(
        pathParams, authorizationRequestContext, targetTable, batches);
  }

  private static List<Map<String, String>> extractPropertyBatches(TableUpdatesRequest request) {
    List<Map<String, String>> batches = new ArrayList<>();
    Map<String, String> current = new LinkedHashMap<>();
    for (TableUpdateRequest update : request.getUpdates()) {
      if (update instanceof TableUpdateRequest.SetTablePropertyRequest setProp
          && StringUtils.isNotBlank(setProp.getProperty())
          && StringUtils.isNotBlank(setProp.getValue())) {
        if (current.containsKey(setProp.getProperty())) {
          batches.add(current);
          current = new LinkedHashMap<>();
        }
        current.put(setProp.getProperty(), setProp.getValue());
      }
    }
    if (!current.isEmpty()) {
      batches.add(current);
    }
    return batches;
  }
}
