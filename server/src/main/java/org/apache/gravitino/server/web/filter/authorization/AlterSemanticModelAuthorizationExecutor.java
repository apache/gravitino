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

import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.CREATE_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION;
import static org.apache.gravitino.server.web.filter.ParameterUtil.extractFromParameters;

import com.google.common.annotations.VisibleForTesting;
import java.lang.reflect.Parameter;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.dto.requests.SemanticModelUpdateRequest;
import org.apache.gravitino.dto.requests.SemanticModelUpdatesRequest;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.server.authorization.MetadataIdConverter;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.utils.NameIdentifierUtil;

/**
 * Authorizes Semantic Model alters. A rename that moves the model to another schema also needs the
 * privilege to create a Semantic Model in the target schema, so a move cannot place a model where
 * the caller could not have created it.
 */
public class AlterSemanticModelAuthorizationExecutor extends CommonAuthorizerExecutor {
  private final Parameter[] parameters;
  private final Object[] args;

  @VisibleForTesting
  AuthorizationExpressionEvaluator targetSchemaEvaluator =
      new AuthorizationExpressionEvaluator(CREATE_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION);

  /**
   * Creates an authorization executor for Semantic Model alters.
   *
   * @param expression the alter expression evaluated against the current model
   * @param metadataContext metadata identifiers from the request path
   * @param pathParams request path parameters
   * @param entityType metadata type
   * @param parameters method parameters
   * @param args method arguments
   */
  public AlterSemanticModelAuthorizationExecutor(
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
  public boolean execute(AuthorizationRequestContext context) throws Exception {
    if (!super.execute(context)) {
      return false;
    }

    Optional<String> targetSchema = targetSchema();
    if (targetSchema.isEmpty()) {
      return true;
    }
    NameIdentifier schemaIdent = metadataContext.get(Entity.EntityType.SCHEMA);
    Map<Entity.EntityType, NameIdentifier> targetContext = new HashMap<>(metadataContext);
    targetContext.remove(Entity.EntityType.SEMANTIC_MODEL);
    targetContext.put(
        Entity.EntityType.SCHEMA,
        NameIdentifierUtil.ofSchema(
            schemaIdent.namespace().level(0),
            schemaIdent.namespace().level(1),
            targetSchema.get()));
    context.setOriginalAuthorizationExpression(CREATE_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION);
    return targetSchemaEvaluator.evaluate(targetContext, pathParams, context, entityType);
  }

  /**
   * Returns the schema a rename moves the model to. A move must be the only update, so any other
   * request returns empty and reaches request validation, which reports it as a bad request rather
   * than an authorization failure.
   */
  private Optional<String> targetSchema() {
    Object body = extractFromParameters(parameters, args);
    NameIdentifier schemaIdent = metadataContext.get(Entity.EntityType.SCHEMA);
    if (!(body instanceof SemanticModelUpdatesRequest request)
        || request.getUpdates() == null
        || request.getUpdates().size() != 1
        || schemaIdent == null) {
      return Optional.empty();
    }
    if (request.getUpdates().get(0)
            instanceof SemanticModelUpdateRequest.RenameSemanticModelRequest rename
        && StringUtils.isNotBlank(rename.getNewSchemaName())
        && !isSameSchema(schemaIdent, rename.getNewSchemaName())) {
      return Optional.of(rename.getNewSchemaName());
    }
    return Optional.empty();
  }

  /**
   * Compares schemas by the catalog's naming rules, as the execution layer does, so a case-only
   * difference in a case-insensitive catalog is not treated as a move.
   */
  private static boolean isSameSchema(NameIdentifier schemaIdent, String targetSchema) {
    String metalake = schemaIdent.namespace().level(0);
    String catalog = schemaIdent.namespace().level(1);
    try {
      MetadataObject current =
          MetadataIdConverter.normalizeMetadataObject(
              NameIdentifierUtil.toMetadataObject(schemaIdent, Entity.EntityType.SCHEMA), metalake);
      MetadataObject target =
          MetadataIdConverter.normalizeMetadataObject(
              NameIdentifierUtil.toMetadataObject(
                  NameIdentifierUtil.ofSchema(metalake, catalog, targetSchema),
                  Entity.EntityType.SCHEMA),
              metalake);
      return current.fullName().equals(target.fullName());
    } catch (NotFoundException e) {
      return schemaIdent.name().equals(targetSchema);
    }
  }
}
