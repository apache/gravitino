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
package org.apache.gravitino.server.web.rest;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;

/**
 * Authorizes REST submits of built-in Iceberg maintenance jobs that mutate table data or metadata.
 *
 * <p>This check applies only to {@code POST /jobs/runs}. Scheduled and commit-triggered maintenance
 * submits use a dedicated job submitter identity and do not go through this helper.
 */
final class BuiltinIcebergMaintenanceJobAuthorizer {

  /** JobConf key for the Iceberg catalog name used by standalone built-in templates. */
  static final String CATALOG_NAME_KEY = "catalog_name";

  /** JobConf key for the Iceberg table identifier used by standalone built-in templates. */
  static final String TABLE_IDENTIFIER_KEY = "table_identifier";

  /** JobConf key for the chained maintenance task list. */
  static final String TASKS_KEY = "tasks";

  /**
   * Nested {@code tasks[]} object that holds {@link #CATALOG_NAME_KEY} and {@link
   * #TABLE_IDENTIFIER_KEY}.
   */
  static final String PARAMS_KEY = "params";

  private static final String REWRITE_DATA_FILES_TEMPLATE = "builtin-iceberg-rewrite-data-files";
  private static final String REWRITE_MANIFESTS_TEMPLATE = "builtin-iceberg-rewrite-manifests";
  private static final String EXPIRE_SNAPSHOTS_TEMPLATE = "builtin-iceberg-expire-snapshots";
  private static final String REMOVE_ORPHAN_FILES_TEMPLATE = "builtin-iceberg-remove-orphan-files";
  private static final String MAINTENANCE_TASK_TEMPLATE = "builtin-iceberg-maintenance-task";

  private static final Set<String> STANDALONE_MUTATING_TEMPLATES =
      ImmutableSet.of(
          REWRITE_DATA_FILES_TEMPLATE,
          REWRITE_MANIFESTS_TEMPLATE,
          EXPIRE_SNAPSHOTS_TEMPLATE,
          REMOVE_ORPHAN_FILES_TEMPLATE);

  private BuiltinIcebergMaintenanceJobAuthorizer() {}

  /**
   * Requires {@code MODIFY_TABLE} on every target table of a mutating built-in Iceberg job.
   *
   * <p>The check is skipped when authorization is disabled, and for templates that do not mutate
   * table data or metadata. Unparseable catalog or table values fail the request instead of
   * skipping authorization.
   *
   * @param metalake metalake name
   * @param jobTemplateName job template being run
   * @param jobConf job configuration from the REST request
   * @throws IllegalArgumentException if the template requires table targets that cannot be parsed
   * @throws ForbiddenException if the caller cannot modify a target table
   */
  static void authorize(String metalake, String jobTemplateName, Map<String, String> jobConf) {
    if (!authorizationEnabled() || !requiresModifyTable(jobTemplateName)) {
      return;
    }

    List<NameIdentifier> tables = parseTargetTables(metalake, jobTemplateName, jobConf);
    for (NameIdentifier table : tables) {
      if (!MetadataAuthzHelper.checkAccess(
          table,
          Entity.EntityType.TABLE,
          AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION)) {
        throw new ForbiddenException(
            "User is not authorized to run job template %s: MODIFY_TABLE is required on table %s",
            jobTemplateName, table);
      }
    }
  }

  /**
   * Returns whether running {@code jobTemplateName} through REST also requires {@code
   * MODIFY_TABLE}.
   *
   * @param jobTemplateName job template name
   * @return {@code true} for the five mutating built-in Iceberg maintenance templates
   */
  @VisibleForTesting
  static boolean requiresModifyTable(@Nullable String jobTemplateName) {
    return STANDALONE_MUTATING_TEMPLATES.contains(jobTemplateName)
        || MAINTENANCE_TASK_TEMPLATE.equals(jobTemplateName);
  }

  /**
   * Parses target tables from jobConf for a mutating built-in Iceberg template.
   *
   * @param metalake metalake name
   * @param jobTemplateName job template name
   * @param jobConf job configuration
   * @return table identifiers that must pass {@code MODIFY_TABLE}
   * @throws IllegalArgumentException if catalog or table values cannot be parsed
   */
  @VisibleForTesting
  static List<NameIdentifier> parseTargetTables(
      String metalake, String jobTemplateName, @Nullable Map<String, String> jobConf) {
    Map<String, String> conf = jobConf != null ? jobConf : Collections.emptyMap();
    if (MAINTENANCE_TASK_TEMPLATE.equals(jobTemplateName)) {
      return parseMaintenanceTaskTables(metalake, conf.get(TASKS_KEY));
    }
    if (STANDALONE_MUTATING_TEMPLATES.contains(jobTemplateName)) {
      return Collections.singletonList(
          toTableIdentifier(
              metalake,
              conf.get(CATALOG_NAME_KEY),
              conf.get(TABLE_IDENTIFIER_KEY),
              jobTemplateName));
    }
    return Collections.emptyList();
  }

  private static boolean authorizationEnabled() {
    Config config = GravitinoEnv.getInstance().config();
    return config != null && Boolean.TRUE.equals(config.get(Configs.ENABLE_AUTHORIZATION));
  }

  private static List<NameIdentifier> parseMaintenanceTaskTables(
      String metalake, @Nullable String tasksJson) {
    if (Strings.isNullOrEmpty(tasksJson) || tasksJson.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "Job template builtin-iceberg-maintenance-task requires jobConf key 'tasks'");
    }

    List<Map<String, Object>> tasks;
    try {
      tasks =
          JsonUtils.anyFieldMapper()
              .readValue(tasksJson, new TypeReference<List<Map<String, Object>>>() {});
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException(
          "Job template builtin-iceberg-maintenance-task has invalid tasks JSON", e);
    }
    if (tasks == null || tasks.isEmpty()) {
      throw new IllegalArgumentException(
          "Job template builtin-iceberg-maintenance-task requires a non-empty tasks array");
    }

    Set<NameIdentifier> tables = Sets.newLinkedHashSet();
    for (int i = 0; i < tasks.size(); i++) {
      Map<String, Object> task = tasks.get(i);
      if (task == null) {
        throw new IllegalArgumentException(
            "Job template builtin-iceberg-maintenance-task tasks[" + i + "] must not be null");
      }
      Object paramsRaw = task.get(PARAMS_KEY);
      if (!(paramsRaw instanceof Map)) {
        throw new IllegalArgumentException(
            "Job template builtin-iceberg-maintenance-task tasks["
                + i
                + "] requires params with catalog_name and table_identifier");
      }
      Map<?, ?> params = (Map<?, ?>) paramsRaw;
      tables.add(
          toTableIdentifier(
              metalake,
              stringValue(params.get(CATALOG_NAME_KEY)),
              stringValue(params.get(TABLE_IDENTIFIER_KEY)),
              MAINTENANCE_TASK_TEMPLATE));
    }
    return List.copyOf(tables);
  }

  private static NameIdentifier toTableIdentifier(
      String metalake,
      @Nullable String catalogName,
      @Nullable String tableIdentifier,
      String jobTemplateName) {
    if (Strings.isNullOrEmpty(catalogName) || catalogName.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "Job template " + jobTemplateName + " requires jobConf key '" + CATALOG_NAME_KEY + "'");
    }
    if (Strings.isNullOrEmpty(tableIdentifier) || tableIdentifier.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "Job template "
              + jobTemplateName
              + " requires jobConf key '"
              + TABLE_IDENTIFIER_KEY
              + "'");
    }

    String sparkTableIdentifier = tableIdentifier.trim();
    String[] levels = sparkTableIdentifier.split("\\.", -1);
    if (levels.length < 2) {
      throw new IllegalArgumentException(
          "Job template "
              + jobTemplateName
              + " table_identifier must be schema.table, but got: "
              + sparkTableIdentifier);
    }
    for (String level : levels) {
      if (Strings.isNullOrEmpty(level)) {
        throw new IllegalArgumentException(
            "Job template "
                + jobTemplateName
                + " table_identifier contains an empty level: "
                + sparkTableIdentifier);
      }
    }

    String table = levels[levels.length - 1];
    String schema =
        String.join(
            HierarchicalSchemaUtil.schemaSeparator(), Arrays.copyOf(levels, levels.length - 1));
    return NameIdentifierUtil.ofTable(metalake, catalogName.trim(), schema, table);
  }

  @Nullable
  private static String stringValue(@Nullable Object value) {
    return value == null ? null : String.valueOf(value);
  }
}
