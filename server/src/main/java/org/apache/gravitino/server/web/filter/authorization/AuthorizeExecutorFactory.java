/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *  http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.gravitino.server.web.filter.authorization;

import java.lang.reflect.Parameter;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.server.authorization.annotations.AuthorizationRequest;
import org.apache.gravitino.server.authorization.annotations.ExpressionCondition;

public class AuthorizeExecutorFactory {

  public static AuthorizationExecutor create(
      String expression,
      AuthorizationRequest.RequestType requestType,
      Map<Entity.EntityType, NameIdentifier> metadataContext,
      Map<String, Object> pathParams,
      Optional<String> entityType,
      Parameter[] parameters,
      Object[] args,
      String secondaryExpression,
      ExpressionCondition secondaryExpressionCondition,
      String allowCheckExistenceExpression) {
    return switch (requestType) {
      case COMMON ->
          new CommonAuthorizerExecutor(expression, metadataContext, pathParams, entityType);
      case GET_CREDENTIALS ->
          new CredentialAuthorizationExecutor(
              expression,
              metadataContext,
              pathParams,
              entityType,
              secondaryExpression,
              secondaryExpressionCondition);
      case ASSOCIATE_TAG ->
          new AssociateTagAuthorizationExecutor(
              expression, parameters, args, metadataContext, pathParams, entityType);
      case BIND_TAG_POLICY ->
          new BindTagPolicyAuthorizationExecutor(
              expression, metadataContext, pathParams, entityType, parameters, args, true);
      case UNBIND_TAG_POLICY ->
          new BindTagPolicyAuthorizationExecutor(
              expression, metadataContext, pathParams, entityType, parameters, args, false);
      case CREATE_POLICY ->
          new CreatePolicyAuthorizationExecutor(
              expression, metadataContext, pathParams, entityType, parameters, args);
      case ALTER_POLICY ->
          new AlterPolicyAuthorizationExecutor(
              expression, metadataContext, pathParams, entityType, parameters, args);
      case RUN_JOB ->
          new RunJobAuthorizationExecutor(
              parameters, args, expression, metadataContext, pathParams, entityType);
      case LINEAGE -> new LineageAuthorizationExecutor(parameters, args, expression);
      case LOAD_TABLE ->
          new LoadTableAuthorizationExecutor(
              parameters,
              args,
              expression,
              metadataContext,
              pathParams,
              entityType,
              secondaryExpression,
              secondaryExpressionCondition,
              allowCheckExistenceExpression);
      case CREATE_TABLE ->
          new CreateTableAuthorizationExecutor(
              expression, metadataContext, pathParams, entityType, parameters, args);
      case ALTER_TABLE ->
          new AlterTableAuthorizationExecutor(
              expression, metadataContext, pathParams, entityType, parameters, args);
      case DROP_TABLE ->
          new DropTableAuthorizationExecutor(expression, metadataContext, pathParams, entityType);
      case LOAD_VIEW ->
          new LoadViewAuthorizationExecutor(
              expression, metadataContext, pathParams, entityType, allowCheckExistenceExpression);
      case CREATE_SCHEMA ->
          new CreateSchemaAuthorizationExecutor(
              parameters, args, expression, metadataContext, pathParams, entityType);
      case ALTER_SEMANTIC_MODEL ->
          new AlterSemanticModelAuthorizationExecutor(
              expression, metadataContext, pathParams, entityType, parameters, args);
      case TEST_CATALOG_CONNECTION ->
          new CatalogConnectionTestAuthorizationExecutor(
              parameters,
              args,
              expression,
              metadataContext,
              pathParams,
              entityType,
              secondaryExpression,
              secondaryExpressionCondition);
    };
  }
}
