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

import com.google.common.base.Preconditions;
import java.lang.reflect.Parameter;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.dto.requests.JobRunRequest;
import org.apache.gravitino.exceptions.BadRequestException;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.server.web.filter.RequestValidation;
import org.apache.gravitino.utils.NameIdentifierUtil;

/**
 * Authorizes {@code POST /jobs/runs}.
 *
 * <p>The annotated expression still requires {@code RUN_JOB} and {@code USE_JOB_TEMPLATE}. After
 * that succeeds, {@link RunJobModifyTableAuthorizationExecutor} applies the extra {@code
 * MODIFY_TABLE} check for built-in Iceberg templates.
 */
public class RunJobAuthorizationExecutor implements AuthorizationExecutor {
  private final Parameter[] parameters;
  private final Object[] args;
  private final Map<Entity.EntityType, NameIdentifier> metadataContext;
  private final AuthorizationExpressionEvaluator authorizationExpressionEvaluator;
  private final Map<String, Object> pathParams;
  private final Optional<String> entityType;
  private final String expression;

  /**
   * Creates an executor for a {@code runJob} request.
   *
   * @param parameters method parameters
   * @param args method arguments
   * @param expression annotated {@code RUN_JOB} authorization expression
   * @param metadataContext metadata identifiers extracted from the request path
   * @param pathParams path parameters
   * @param entityType optional entity type from the authorization annotation
   */
  public RunJobAuthorizationExecutor(
      Parameter[] parameters,
      Object[] args,
      String expression,
      Map<Entity.EntityType, NameIdentifier> metadataContext,
      Map<String, Object> pathParams,
      Optional<String> entityType) {
    this.parameters = parameters;
    this.args = args;
    this.expression = expression;
    this.metadataContext = metadataContext;
    this.authorizationExpressionEvaluator = new AuthorizationExpressionEvaluator(expression);
    this.pathParams = pathParams;
    this.entityType = entityType;
  }

  @Override
  public boolean execute(AuthorizationRequestContext context) throws Exception {
    JobRunRequest request = readJobRunRequest();
    bindJobTemplate(request);

    context.setOriginalAuthorizationExpression(expression);
    if (!authorizationExpressionEvaluator.evaluate(
        metadataContext, pathParams, context, entityType)) {
      return false;
    }
    return new RunJobModifyTableAuthorizationExecutor(request, metadataContext, pathParams)
        .execute(context);
  }

  private JobRunRequest readJobRunRequest() {
    Object request = extractFromParameters(parameters, args);
    if (request == null) {
      // Match JobOperations.runJob: a missing body is a client error, not an auth denial.
      throw new BadRequestException("Request body cannot be null");
    }

    Preconditions.checkArgument(
        request instanceof JobRunRequest,
        "Expected JobRunRequest but found %s",
        request.getClass().getSimpleName());
    JobRunRequest jobRunRequest = (JobRunRequest) request;
    RequestValidation.validate(jobRunRequest::validate);
    return jobRunRequest;
  }

  private void bindJobTemplate(JobRunRequest request) {
    NameIdentifier metalake = metadataContext.get(Entity.EntityType.METALAKE);
    metadataContext.put(
        Entity.EntityType.JOB_TEMPLATE,
        NameIdentifierUtil.ofJobTemplate(metalake.name(), request.getJobTemplateName()));
  }
}
