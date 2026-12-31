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
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.ViewDispatcher;
import org.apache.gravitino.exceptions.BadRequestException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.NotInUseException;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.annotations.ExpressionCondition;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.server.web.filter.ParameterUtil;
import org.apache.gravitino.server.web.filter.RequestValidation;

/**
 * Authorization executor for load table operations.
 *
 * <p>This executor uses secondaryExpression and secondaryExpressionCondition from the annotation to
 * determine authorization: if the condition is met (e.g., client requests MODIFY_TABLE privilege),
 * the secondaryExpression is used for stricter authorization, otherwise the default expression is
 * used (e.g., SELECT_TABLE).
 *
 * <p><b>Security Limitation:</b> This is a trust-based model. The client declares intended
 * privileges, and the server trusts this declaration without validation. A malicious or modified
 * client could request only SELECT_TABLE privileges to bypass MODIFY_TABLE authorization checks.
 * Legacy clients without the `privileges` parameter will use default authorization.
 */
public class LoadTableAuthorizationExecutor extends CommonAuthorizerExecutor {
  private final AuthorizationExpressionEvaluator allowCheckExistenceEvaluator;

  public LoadTableAuthorizationExecutor(
      Parameter[] parameters,
      Object[] args,
      String expression,
      Map<Entity.EntityType, NameIdentifier> metadataContext,
      Map<String, Object> pathParams,
      Optional<String> entityType,
      String secondaryExpression,
      ExpressionCondition secondaryExpressionCondition,
      String allowCheckExistenceExpression) {
    super(expression, metadataContext, pathParams, entityType);
    this.allowCheckExistenceEvaluator =
        StringUtils.isBlank(allowCheckExistenceExpression)
            ? null
            : new AuthorizationExpressionEvaluator(allowCheckExistenceExpression);

    if (!shouldCheckModifyTablePrivilege(secondaryExpression, secondaryExpressionCondition)) {
      return;
    }

    String privileges = (String) ParameterUtil.extractFromParameters(parameters, args);
    if (containsModifyTablePrivilege(privileges)) {
      this.expression = secondaryExpression;
      this.authorizationExpressionEvaluator =
          new AuthorizationExpressionEvaluator(secondaryExpression);
    }
  }

  @Override
  public boolean execute(AuthorizationRequestContext authorizationRequestContext) throws Exception {
    if (super.execute(authorizationRequestContext)) {
      return true;
    }

    if (allowCheckExistenceEvaluator == null) {
      return false;
    }

    NameIdentifier tableIdentifier = metadataContext.get(Entity.EntityType.TABLE);
    if (allowCheckExistenceEvaluator.evaluate(
        metadataContext, pathParams, authorizationRequestContext, entityType)) {
      if (tableIdentifier != null) {
        GravitinoEnv.getInstance().internalTableDispatcher().loadTable(tableIdentifier);
      }
      return false;
    }

    // Connectors such as Spark and Flink resolve relation names by calling loadTable first and
    // falling back to loadView only on 404. If the requested name is a view that this caller is
    // authorized to load (for example via SELECT_VIEW or VIEW::OWNER), report NoSuchTableException
    // so the connector can fall back without requiring schema-wide PROBE_TABLE_LIKE and without
    // disclosing whether non-view table names exist.
    if (isVisibleView(tableIdentifier, authorizationRequestContext)) {
      throw new NoSuchTableException("Table %s does not exist", tableIdentifier);
    }
    return false;
  }

  private boolean isVisibleView(
      @Nullable NameIdentifier tableIdentifier,
      AuthorizationRequestContext authorizationRequestContext) {
    if (tableIdentifier == null) {
      return false;
    }
    GravitinoAuthorizer authorizer =
        GravitinoAuthorizerProvider.getInstance().getGravitinoAuthorizer();
    if (authorizer == null) {
      return false;
    }
    Map<Entity.EntityType, NameIdentifier> viewContext = new HashMap<>(metadataContext);
    viewContext.remove(Entity.EntityType.TABLE);
    viewContext.put(Entity.EntityType.VIEW, tableIdentifier);
    AuthorizationExpressionEvaluator loadViewEvaluator =
        new AuthorizationExpressionEvaluator(
            AuthorizationExpressionConstants.LOAD_VIEW_AUTHORIZATION_EXPRESSION, authorizer);
    if (!loadViewEvaluator.evaluate(
        viewContext,
        pathParams,
        authorizationRequestContext,
        Optional.of(Entity.EntityType.VIEW.name()))) {
      return false;
    }
    ViewDispatcher viewDispatcher = internalViewDispatcherOrNull();
    if (viewDispatcher == null) {
      return false;
    }
    try {
      return viewDispatcher.viewExists(tableIdentifier);
    } catch (NotFoundException | NotInUseException | UnsupportedOperationException e) {
      // Preserve the primary denial when the catalog does not support views or cannot probe them.
      return false;
    }
  }

  @Nullable
  private static ViewDispatcher internalViewDispatcherOrNull() {
    GravitinoEnv env = GravitinoEnv.getInstance();
    if (env == null) {
      return null;
    }
    try {
      return env.internalViewDispatcher();
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  private static boolean shouldCheckModifyTablePrivilege(
      String secondaryExpression, ExpressionCondition secondaryExpressionCondition) {
    return StringUtils.isNotBlank(secondaryExpression)
        && secondaryExpressionCondition == ExpressionCondition.REQUIRED_MODIFY_PRIVILEGES;
  }

  private static boolean containsModifyTablePrivilege(String privileges) {
    if (StringUtils.isBlank(privileges)) {
      return false;
    }

    return Arrays.stream(privileges.split(","))
        .map(String::trim)
        .filter(StringUtils::isNotBlank)
        .map(
            privilege ->
                RequestValidation.parse(
                    () -> Privilege.Name.valueOf(privilege),
                    e -> new BadRequestException(e, "Invalid privilege: %s", privilege)))
        .toList()
        .contains(Privilege.Name.MODIFY_TABLE);
  }
}
