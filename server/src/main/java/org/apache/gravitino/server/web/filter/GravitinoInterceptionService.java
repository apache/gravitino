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

package org.apache.gravitino.server.web.filter;

import static org.apache.gravitino.server.web.filter.ParameterUtil.extractAuthorizationRequestTypeFromParameters;
import static org.apache.gravitino.server.web.filter.ParameterUtil.extractMetadataObjectTypeFromParameters;
import static org.apache.gravitino.server.web.filter.ParameterUtil.extractNameIdentifierFromParameters;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.ws.rs.core.Response;
import org.aopalliance.intercept.ConstructorInterceptor;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.auth.ActiveRoles;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.exceptions.BadRequestException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.IllegalMetadataObjectException;
import org.apache.gravitino.exceptions.IllegalNameIdentifierException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchPolicyException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.lineage.source.rest.LineageOperations;
import org.apache.gravitino.listener.api.event.server.AuthorizationDenialFailureEvent;
import org.apache.gravitino.server.authorization.AuthorizationRequestScope;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.AuthorizationRequest;
import org.apache.gravitino.server.authorization.annotations.ExpressionCondition;
import org.apache.gravitino.server.web.Utils;
import org.apache.gravitino.server.web.filter.authorization.AuthorizationExecutor;
import org.apache.gravitino.server.web.filter.authorization.AuthorizeExecutorFactory;
import org.apache.gravitino.server.web.rest.ArticleOperations;
import org.apache.gravitino.server.web.rest.BulkMetadataObjectTagOperations;
import org.apache.gravitino.server.web.rest.BulkOperations;
import org.apache.gravitino.server.web.rest.CatalogOperations;
import org.apache.gravitino.server.web.rest.DomainMembershipOperations;
import org.apache.gravitino.server.web.rest.DomainOperations;
import org.apache.gravitino.server.web.rest.ExceptionHandlers;
import org.apache.gravitino.server.web.rest.FilesetOperations;
import org.apache.gravitino.server.web.rest.FunctionOperations;
import org.apache.gravitino.server.web.rest.GroupOperations;
import org.apache.gravitino.server.web.rest.JobOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectCredentialOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectDomainOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectPolicyOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectSecretOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectSemanticModelOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectTagOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectTermOperations;
import org.apache.gravitino.server.web.rest.MetalakeOperations;
import org.apache.gravitino.server.web.rest.ModelOperations;
import org.apache.gravitino.server.web.rest.OntologyMappingOperations;
import org.apache.gravitino.server.web.rest.OntologyOperations;
import org.apache.gravitino.server.web.rest.OperationType;
import org.apache.gravitino.server.web.rest.OwnerOperations;
import org.apache.gravitino.server.web.rest.PartitionOperations;
import org.apache.gravitino.server.web.rest.PermissionOperations;
import org.apache.gravitino.server.web.rest.PolicyOperations;
import org.apache.gravitino.server.web.rest.RoleOperations;
import org.apache.gravitino.server.web.rest.SchemaOperations;
import org.apache.gravitino.server.web.rest.SecretsProviderOperations;
import org.apache.gravitino.server.web.rest.SemanticModelMetricOperations;
import org.apache.gravitino.server.web.rest.SemanticModelOperations;
import org.apache.gravitino.server.web.rest.StatisticOperations;
import org.apache.gravitino.server.web.rest.TableOperations;
import org.apache.gravitino.server.web.rest.TagOperations;
import org.apache.gravitino.server.web.rest.TermOperations;
import org.apache.gravitino.server.web.rest.TopicOperations;
import org.apache.gravitino.server.web.rest.UserOperations;
import org.apache.gravitino.server.web.rest.ViewOperations;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NameValidationUtils;
import org.apache.gravitino.utils.PrincipalUtils;
import org.glassfish.hk2.api.Descriptor;
import org.glassfish.hk2.api.Filter;
import org.glassfish.hk2.api.InterceptionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * GravitinoInterceptionService defines a method interceptor for REST interfaces to create dynamic
 * proxies. It implements metadata authorization when invoking REST API methods. It needs to be
 * registered in the hk2 bean container when the gravitino server starts.
 */
public class GravitinoInterceptionService implements InterceptionService {

  @Override
  public Filter getDescriptorFilter() {
    return new ClassListFilter(
        ImmutableSet.of(
            MetalakeOperations.class.getName(),
            CatalogOperations.class.getName(),
            SchemaOperations.class.getName(),
            TableOperations.class.getName(),
            ViewOperations.class.getName(),
            ModelOperations.class.getName(),
            FunctionOperations.class.getName(),
            SemanticModelOperations.class.getName(),
            OntologyOperations.class.getName(),
            OntologyMappingOperations.class.getName(),
            SemanticModelMetricOperations.class.getName(),
            MetadataObjectSemanticModelOperations.class.getName(),
            TopicOperations.class.getName(),
            FilesetOperations.class.getName(),
            BulkOperations.class.getName(),
            UserOperations.class.getName(),
            GroupOperations.class.getName(),
            PermissionOperations.class.getName(),
            RoleOperations.class.getName(),
            OwnerOperations.class.getName(),
            StatisticOperations.class.getName(),
            PartitionOperations.class.getName(),
            MetadataObjectTagOperations.class.getName(),
            BulkMetadataObjectTagOperations.class.getName(),
            TagOperations.class.getName(),
            DomainOperations.class.getName(),
            TermOperations.class.getName(),
            MetadataObjectTermOperations.class.getName(),
            ArticleOperations.class.getName(),
            DomainMembershipOperations.class.getName(),
            MetadataObjectDomainOperations.class.getName(),
            PolicyOperations.class.getName(),
            MetadataObjectPolicyOperations.class.getName(),
            JobOperations.class.getName(),
            MetadataObjectCredentialOperations.class.getName(),
            MetadataObjectSecretOperations.class.getName(),
            SecretsProviderOperations.class.getName(),
            LineageOperations.class.getName()));
  }

  @Override
  public List<MethodInterceptor> getMethodInterceptors(Method method) {
    return ImmutableList.of(new MetadataAuthorizationMethodInterceptor());
  }

  @Override
  public List<ConstructorInterceptor> getConstructorInterceptors(Constructor<?> constructor) {
    return Collections.emptyList();
  }

  /**
   * Through dynamic proxy, obtain the annotations on the method and parameter list to perform
   * metadata authorization.
   */
  private static class MetadataAuthorizationMethodInterceptor implements MethodInterceptor {
    private static final Logger LOG =
        LoggerFactory.getLogger(MetadataAuthorizationMethodInterceptor.class);

    /**
     * Determine whether authorization is required and the rules via the authorization annotation ,
     * and obtain the metadata ID that requires authorization via the authorization annotation.
     *
     * @param methodInvocation methodInvocation with the Method object
     * @return the return result of the original method.
     * @throws Throwable throw an exception when authorization fails.
     */
    @Override
    public Object invoke(MethodInvocation methodInvocation) throws Throwable {
      Method method = methodInvocation.getMethod();
      Parameter[] parameters = method.getParameters();
      AuthorizationExpression expressionAnnotation =
          method.getAnnotation(AuthorizationExpression.class);

      try (AuthorizationRequestScope scope = AuthorizationRequestScope.open()) {
        AuthorizationExecutor executor = null;
        if (expressionAnnotation != null) {
          String expression = expressionAnnotation.expression();
          Object[] args = methodInvocation.getArguments();
          Optional<String> entityType = extractMetadataObjectTypeFromParameters(parameters, args);
          Map<String, Object> pathParams = Utils.extractPathParamsFromParameters(parameters, args);
          // Grant and owner expressions may resolve this path before the resource method runs.
          Object objectType =
              pathParams.getOrDefault("p_metadataObjectType", pathParams.get("p_type"));
          if ("domain".equalsIgnoreCase(String.valueOf(objectType))
              && pathParams.containsKey("p_fullName")) {
            try {
              NameValidationUtils.validateName("domain", (String) pathParams.get("p_fullName"));
            } catch (IllegalArgumentException e) {
              return Utils.illegalArguments(e.getMessage(), e);
            }
          }
          Map<Entity.EntityType, NameIdentifier> metadataContext =
              extractNameIdentifierFromParameters(parameters, args);

          AuthorizationRequestContext authorizationRequestContext =
              new AuthorizationRequestContext();

          Optional<String> authorizationMetalake = Optional.empty();
          NameIdentifier metalakeIdent = metadataContext.get(Entity.EntityType.METALAKE);
          if (metalakeIdent != null) {
            authorizationMetalake = Optional.of(metalakeIdent.name());
            Optional<Response> validationFailure =
                validateCurrentUserAndActiveRoles(
                    metalakeIdent, authorizationRequestContext, method, expression);
            if (validationFailure.isPresent()) {
              return validationFailure.get();
            }
          }

          // If expression is empty, skip authorization check (method handles its own filtering)
          if (StringUtils.isNotBlank(expression)) {
            AuthorizationRequest.RequestType requestType =
                extractAuthorizationRequestTypeFromParameters(parameters);
            String secondaryExpression = expressionAnnotation.secondaryExpression();
            ExpressionCondition secondaryExpressionCondition =
                expressionAnnotation.secondaryExpressionCondition();
            executor =
                AuthorizeExecutorFactory.create(
                    expression,
                    requestType,
                    metadataContext,
                    pathParams,
                    entityType,
                    parameters,
                    args,
                    secondaryExpression,
                    secondaryExpressionCondition,
                    expressionAnnotation.allowCheckExistence());
            Optional<String> dynamicMetalake;
            try {
              dynamicMetalake = executor.getAuthorizationMetalake();
              if (dynamicMetalake.isPresent()
                  && authorizationMetalake.isPresent()
                  && !dynamicMetalake.get().equals(authorizationMetalake.get())) {
                throw new IllegalArgumentException(
                    String.format(
                        "Authorization request metalake '%s' does not match path metalake '%s'",
                        dynamicMetalake.get(), authorizationMetalake.get()));
              }
            } catch (IllegalArgumentException exception) {
              LOG.warn("Invalid authorization request", exception);
              return Utils.illegalArguments(exception.getMessage(), exception);
            }

            if (dynamicMetalake.isPresent() && authorizationMetalake.isEmpty()) {
              Optional<Response> validationFailure =
                  validateCurrentUserAndActiveRoles(
                      NameIdentifier.of(dynamicMetalake.get()),
                      authorizationRequestContext,
                      method,
                      expression);
              if (validationFailure.isPresent()) {
                return validationFailure.get();
              }
            }
          }

          if (executor != null) {
            boolean authorizeResult;
            try {
              authorizeResult = executor.execute(authorizationRequestContext);
            } catch (NoSuchTagException exception) {
              return ExceptionHandlers.handleTagException(
                  OperationType.ASSOCIATE,
                  "",
                  metalakeIdent == null ? "" : metalakeIdent.name(),
                  exception);
            } catch (NoSuchPolicyException exception) {
              return ExceptionHandlers.handlePolicyException(
                  OperationType.ASSOCIATE,
                  "",
                  metalakeIdent == null ? "" : metalakeIdent.name(),
                  exception);
            } catch (NoSuchTableException exception) {
              NameIdentifier tableIdent = metadataContext.get(Entity.EntityType.TABLE);
              if (tableIdent == null) {
                throw exception;
              }
              return ExceptionHandlers.handleTableException(
                  OperationType.LOAD,
                  tableIdent.name(),
                  NameIdentifierUtil.getSchemaIdentifier(tableIdent).name(),
                  exception);
            } catch (NoSuchViewException exception) {
              NameIdentifier viewIdent = metadataContext.get(Entity.EntityType.VIEW);
              if (viewIdent == null) {
                throw exception;
              }
              // An authorized absence probe must terminate before the resource can load a view.
              return ExceptionHandlers.handleViewException(
                  OperationType.LOAD,
                  viewIdent.name(),
                  NameIdentifierUtil.getSchemaIdentifier(viewIdent).name(),
                  exception);
            }
            if (!authorizeResult) {
              MetadataObject.Type type = expressionAnnotation.accessMetadataType();
              NameIdentifier accessMetadataName =
                  metadataContext.get(Entity.EntityType.valueOf(type.name()));
              // An executor can evaluate a request-specific expression, such as the secondary
              // expression, so report the expression it evaluated when it recorded one.
              String evaluatedExpression =
                  StringUtils.defaultIfBlank(
                      authorizationRequestContext.getOriginalAuthorizationExpression(), expression);
              dispatchAuthzDenialEvent(
                  PrincipalUtils.getCurrentUserName(),
                  accessMetadataName,
                  method.getName(),
                  evaluatedExpression);
              return buildNoAuthResponse(
                  expressionAnnotation, metadataContext, method, evaluatedExpression);
            }
          }
          scope.bindIfRead(method, metalakeIdent, authorizationRequestContext);
        }
        return methodInvocation.proceed();
      } catch (NoSuchCatalogException ex) {
        return Utils.notFound(ex.getMessage(), ex);
      } catch (BadRequestException ex) {
        LOG.warn("Invalid authorization request", ex);
        return Utils.illegalArguments(ex.getMessage(), ex);
      } catch (IllegalMetadataObjectException ex) {
        LOG.warn("Invalid metadata object during authorization", ex);
        return Utils.illegalArguments(
            IllegalArgumentException.class.getSimpleName(), ex.getMessage(), ex);
      } catch (IllegalNameIdentifierException ex) {
        LOG.warn("Invalid metadata object identifier during authorization", ex);
        return Utils.illegalArguments(ex.getMessage(), ex);
      } catch (Exception ex) {
        String currentUser = PrincipalUtils.getCurrentUserName();
        String methodName = methodInvocation.getMethod().getName();

        LOG.error(
            "System internal error during authorization - User: {}, Operation: {}",
            currentUser,
            methodName,
            ex);
        return Utils.internalError(
            "Authorization failed due to system internal error. Please contact administrator.", ex);
      }
    }

    private Optional<Response> validateCurrentUserAndActiveRoles(
        NameIdentifier metalakeIdent,
        AuthorizationRequestContext authorizationRequestContext,
        Method method,
        String expression) {
      String currentUser = PrincipalUtils.getCurrentUserName();
      try {
        AuthorizationUtils.checkCurrentUser(
            metalakeIdent.name(), currentUser, authorizationRequestContext);
      } catch (NoSuchMetalakeException e) {
        // A custom authorizer may report a missing metalake directly; JCasbin reports it as
        // non-membership instead.
        LOG.warn("Metalake {} does not exist when validating user {}", metalakeIdent, currentUser);
        // A missing metalake is not an authorization denial, so skip the denial event. Return the
        // same client-visible response as a failed membership check to avoid exposing existence.
        return Optional.of(metalakeMembershipFailure(currentUser, metalakeIdent.name()));
      } catch (ForbiddenException ex) {
        LOG.warn(
            "User validation failed - User: {}, Metalake: {}, Reason: {}",
            currentUser,
            metalakeIdent.name(),
            ex.getMessage(),
            ex);
        dispatchAuthzDenialEvent(currentUser, metalakeIdent, method.getName(), expression);
        return Optional.of(metalakeMembershipFailure(currentUser, metalakeIdent.name()));
      } catch (Exception ex) {
        LOG.error(
            "Unexpected error during user validation - User: {}, Metalake: {}",
            currentUser,
            metalakeIdent.name(),
            ex);
        return Optional.of(Utils.internalError("Failed to validate user", ex));
      }

      // Role assumption: reject a NAMED declaration that names roles the caller does not hold
      // (403); ALL/NONE need no membership check.
      ActiveRoles activeRoles = authorizationRequestContext.getActiveRoles();
      if (activeRoles.mode() == ActiveRoles.Mode.NAMED) {
        Set<String> unheldRoles =
            GravitinoAuthorizerProvider.getInstance()
                .getGravitinoAuthorizer()
                .findUnheldRoles(
                    PrincipalUtils.getCurrentPrincipal(),
                    metalakeIdent.name(),
                    activeRoles.roleNames(),
                    authorizationRequestContext);
        if (!unheldRoles.isEmpty()) {
          dispatchAuthzDenialEvent(currentUser, metalakeIdent, method.getName(), expression);
          return Optional.of(
              Utils.forbidden(
                  String.format(
                      "User '%s' cannot assume active role(s) that are not held: %s",
                      currentUser, unheldRoles),
                  null));
        }
      }
      return Optional.empty();
    }

    private Response metalakeMembershipFailure(String user, String metalake) {
      return Utils.forbidden(
          AuthorizationUtils.metalakeMembershipFailureMessage(metalake, user), null);
    }

    private Response buildNoAuthResponse(
        AuthorizationExpression expressionAnnotation,
        Map<Entity.EntityType, NameIdentifier> metadataContext,
        Method method,
        String expression) {
      MetadataObject.Type type = expressionAnnotation.accessMetadataType();
      NameIdentifier accessMetadataName =
          metadataContext.get(Entity.EntityType.valueOf(type.name()));
      String errorMessage = expressionAnnotation.errorMessage();
      String currentUser = PrincipalUtils.getCurrentUserName();
      String methodName = method.getName();

      LOG.warn(
          "Authorization failed - User: {}, Operation: {}, Metadata: {}, Expression: {}",
          currentUser,
          methodName,
          accessMetadataName,
          expression);

      return buildNoAuthResponse(errorMessage, accessMetadataName, currentUser, methodName);
    }

    private void dispatchAuthzDenialEvent(
        String user, NameIdentifier accessMetadataName, String methodName, String expression) {
      try {
        AuthorizationDenialFailureEvent event =
            new AuthorizationDenialFailureEvent(user, accessMetadataName, methodName, expression);
        GravitinoEnv.getInstance().eventBus().dispatchEvent(event);
      } catch (Exception e) {
        LOG.error(
            "Failed to dispatch authorization denial event for user {} on operation {}",
            user,
            methodName,
            e);
      }
    }

    private Response buildNoAuthResponse(
        String errorMessage,
        NameIdentifier accessMetadataName,
        String currentUser,
        String methodName) {
      String contextualMessage;
      String accessMetadataMessage =
          accessMetadataName != null
              ? String.format("on metadata '%s'", accessMetadataName.toString())
              : "";
      if (StringUtils.isNotBlank(errorMessage)) {
        contextualMessage =
            String.format(
                "User '%s' is not authorized to perform operation '%s' %s: %s",
                currentUser, methodName, accessMetadataMessage, errorMessage);
      } else {
        contextualMessage =
            String.format(
                "User '%s' is not authorized to perform operation '%s' %s",
                currentUser, methodName, accessMetadataMessage);
      }
      return Utils.forbidden(contextualMessage, null);
    }
  }

  private record ClassListFilter(Set<String> targetClasses) implements Filter {
    private ClassListFilter(Set<String> targetClasses) {
      this.targetClasses = new HashSet<>(targetClasses);
    }

    @Override
    public boolean matches(Descriptor descriptor) {
      String implementation = descriptor.getImplementation();
      return targetClasses.contains(implementation);
    }
  }
}
