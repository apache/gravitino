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

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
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
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;

/**
 * Authorizes {@code MODIFY_TABLE} for built-in Iceberg {@code runJob} templates.
 *
 * <p>{@link RunJobAuthorizationExecutor} evaluates {@code RUN_JOB} first, then delegates here.
 * Templates that mutate a table or write table statistics must pass {@code MODIFY_TABLE} on the
 * target table from {@code jobConf}. Other templates skip this check.
 */
public class RunJobModifyTableAuthorizationExecutor implements AuthorizationExecutor {
  private static final String CATALOG_NAME_KEY = "catalog_name";
  private static final String TABLE_IDENTIFIER_KEY = "table_identifier";

  private static final Set<String> MODIFY_TABLE_TEMPLATES =
      ImmutableSet.of(
          "builtin-iceberg-rewrite-data-files",
          "builtin-iceberg-rewrite-manifests",
          "builtin-iceberg-expire-snapshots",
          "builtin-iceberg-remove-orphan-files",
          "builtin-iceberg-update-stats");

  private final JobRunRequest request;
  private final Map<Entity.EntityType, NameIdentifier> metadataContext;
  private final AuthorizationExpressionEvaluator modifyTableExpressionEvaluator;
  private final Map<String, Object> pathParams;

  /**
   * Creates an executor for the {@code MODIFY_TABLE} check of a {@code runJob} request.
   *
   * @param request validated job run request
   * @param metadataContext metadata identifiers for the current authorization
   * @param pathParams path parameters
   */
  public RunJobModifyTableAuthorizationExecutor(
      JobRunRequest request,
      Map<Entity.EntityType, NameIdentifier> metadataContext,
      Map<String, Object> pathParams) {
    this.request = request;
    this.metadataContext = metadataContext;
    this.modifyTableExpressionEvaluator =
        new AuthorizationExpressionEvaluator(
            AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION);
    this.pathParams = pathParams;
  }

  @Override
  public boolean execute(AuthorizationRequestContext context) {
    if (!MODIFY_TABLE_TEMPLATES.contains(request.getJobTemplateName())) {
      return true;
    }

    bindTargetTable();
    context.setOriginalAuthorizationExpression(
        AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION);
    return modifyTableExpressionEvaluator.evaluate(
        metadataContext, pathParams, context, Optional.of(Entity.EntityType.TABLE.name()));
  }

  private void bindTargetTable() {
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
