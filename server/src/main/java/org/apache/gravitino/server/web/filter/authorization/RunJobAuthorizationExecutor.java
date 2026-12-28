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
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
import java.lang.reflect.Parameter;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.dto.requests.JobRunRequest;
import org.apache.gravitino.exceptions.BadRequestException;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.server.web.filter.RequestValidation;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;

/**
 * Authorizes {@code POST /jobs/runs}.
 *
 * <p>The annotated expression still requires {@code RUN_JOB} and {@code USE_JOB_TEMPLATE}. Built-in
 * Iceberg templates that mutate a table or write table statistics also require {@code MODIFY_TABLE}
 * on the target table from {@code jobConf}.
 */
public class RunJobAuthorizationExecutor implements AuthorizationExecutor {
  private static final String CATALOG_NAME_KEY = "catalog_name";
  private static final String TABLE_IDENTIFIER_KEY = "table_identifier";

  private static final Set<String> MODIFY_TABLE_TEMPLATES =
      ImmutableSet.of(
          "builtin-iceberg-rewrite-data-files",
          "builtin-iceberg-rewrite-manifests",
          "builtin-iceberg-expire-snapshots",
          "builtin-iceberg-remove-orphan-files",
          "builtin-iceberg-update-stats");

  private final Parameter[] parameters;
  private final Object[] args;
  private final Map<Entity.EntityType, NameIdentifier> metadataContext;
  private final AuthorizationExpressionEvaluator authorizationExpressionEvaluator;
  private final AuthorizationExpressionEvaluator modifyTableExpressionEvaluator;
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
    this.modifyTableExpressionEvaluator =
        new AuthorizationExpressionEvaluator(
            AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION);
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
    return authorizeModifyTableIfNeeded(request, context);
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

  private boolean authorizeModifyTableIfNeeded(
      JobRunRequest request, AuthorizationRequestContext context) {
    if (!MODIFY_TABLE_TEMPLATES.contains(request.getJobTemplateName())) {
      return true;
    }

    bindTargetTable(request);
    context.setOriginalAuthorizationExpression(
        AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION);
    return modifyTableExpressionEvaluator.evaluate(
        metadataContext, pathParams, context, Optional.of(Entity.EntityType.TABLE.name()));
  }

  private void bindTargetTable(JobRunRequest request) {
    NameIdentifier metalake = metadataContext.get(Entity.EntityType.METALAKE);
    NameIdentifier table =
        parseTargetTable(metalake.name(), request.getJobTemplateName(), request.getJobConf());
    metadataContext.putAll(
        NameIdentifierUtil.splitNameIdentifier(metalake.name(), Entity.EntityType.TABLE, table));
  }

  private static NameIdentifier parseTargetTable(
      String metalake, String jobTemplateName, @Nullable Map<String, String> jobConf) {
    Map<String, String> conf = jobConf != null ? jobConf : Collections.emptyMap();
    String catalogName = conf.get(CATALOG_NAME_KEY);
    String tableIdentifier = conf.get(TABLE_IDENTIFIER_KEY);
    if (Strings.isNullOrEmpty(catalogName) || catalogName.trim().isEmpty()) {
      throw new BadRequestException(
          "Job template %s requires jobConf key '%s'", jobTemplateName, CATALOG_NAME_KEY);
    }
    if (Strings.isNullOrEmpty(tableIdentifier) || tableIdentifier.trim().isEmpty()) {
      throw new BadRequestException(
          "Job template %s requires jobConf key '%s'", jobTemplateName, TABLE_IDENTIFIER_KEY);
    }

    String sparkTableIdentifier = tableIdentifier.trim();
    String[] levels = sparkTableIdentifier.split("\\.", -1);
    if (levels.length < 2) {
      throw new BadRequestException(
          "Job template %s table_identifier must be schema.table, but got: %s",
          jobTemplateName, sparkTableIdentifier);
    }
    for (String level : levels) {
      if (Strings.isNullOrEmpty(level)) {
        throw new BadRequestException(
            "Job template %s table_identifier contains an empty level: %s",
            jobTemplateName, sparkTableIdentifier);
      }
    }

    String table = levels[levels.length - 1];
    String schema =
        String.join(
            HierarchicalSchemaUtil.schemaSeparator(), Arrays.copyOf(levels, levels.length - 1));
    return NameIdentifierUtil.ofTable(metalake, catalogName.trim(), schema, table);
  }
}
