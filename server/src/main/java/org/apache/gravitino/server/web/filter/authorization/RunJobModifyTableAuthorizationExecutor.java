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

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.ImmutableSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.dto.requests.JobRunRequest;
import org.apache.gravitino.exceptions.BadRequestException;
import org.apache.gravitino.json.JsonUtils;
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
 *
 * <p>{@code catalog_name} is the Spark catalog alias. For Iceberg REST catalogs the Gravitino
 * catalog is the effective warehouse, which {@code spark_conf} may override. An empty REST
 * warehouse, or the {@code default_catalog} alias, selects the Iceberg REST default catalog.
 * Statistics templates also write through {@code catalog_name}, so both catalogs are checked when
 * they differ.
 */
public class RunJobModifyTableAuthorizationExecutor implements AuthorizationExecutor {
  private static final String CATALOG_NAME_KEY = "catalog_name";
  private static final String TABLE_IDENTIFIER_KEY = "table_identifier";
  private static final String CATALOG_TYPE_KEY = "catalog_type";
  private static final String WAREHOUSE_LOCATION_KEY = "warehouse_location";
  private static final String SPARK_CONF_KEY = "spark_conf";
  private static final String SPARK_SQL_CATALOG_PREFIX = "spark.sql.catalog.";
  private static final String CATALOG_TYPE_REST = "rest";
  private static final String ICEBERG_REST_DEFAULT_CATALOG = "default_catalog";
  private static final String ICEBERG_REST_DEFAULT_CATALOG_NAME_KEY =
      "gravitino.iceberg-rest.default-catalog-name";
  private static final String DEPRECATED_ICEBERG_REST_DEFAULT_CATALOG_NAME_KEY =
      "gravitino.auxService.iceberg-rest.default-catalog-name";
  private static final String UPDATE_STATS_TEMPLATE = "builtin-iceberg-update-stats";
  private static final String UPDATE_MANIFEST_STATS_TEMPLATE =
      "builtin-iceberg-update-manifest-stats";

  private static final Set<String> MODIFY_TABLE_TEMPLATES =
      ImmutableSet.of(
          "builtin-iceberg-rewrite-data-files",
          "builtin-iceberg-rewrite-manifests",
          "builtin-iceberg-expire-snapshots",
          "builtin-iceberg-remove-orphan-files",
          UPDATE_STATS_TEMPLATE,
          UPDATE_MANIFEST_STATS_TEMPLATE);

  private static final Set<String> STATS_TEMPLATES =
      ImmutableSet.of(UPDATE_STATS_TEMPLATE, UPDATE_MANIFEST_STATS_TEMPLATE);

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

    List<NameIdentifier> tables =
        parseTargetTables(
            metadataContext.get(Entity.EntityType.METALAKE).name(),
            request.getJobTemplateName(),
            request.getJobConf());
    context.setOriginalAuthorizationExpression(
        AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION);
    for (NameIdentifier table : tables) {
      bindTargetTable(table);
      if (!modifyTableExpressionEvaluator.evaluate(
          metadataContext, pathParams, context, Optional.of(Entity.EntityType.TABLE.name()))) {
        return false;
      }
    }
    return true;
  }

  private void bindTargetTable(NameIdentifier table) {
    NameIdentifier metalake = metadataContext.get(Entity.EntityType.METALAKE);
    metadataContext.putAll(
        NameIdentifierUtil.splitNameIdentifier(metalake.name(), Entity.EntityType.TABLE, table));
  }

  private static List<NameIdentifier> parseTargetTables(
      String metalake, String jobTemplateName, @Nullable Map<String, String> jobConf) {
    Map<String, String> conf = jobConf != null ? jobConf : Collections.emptyMap();
    String catalogName = conf.get(CATALOG_NAME_KEY);
    String tableIdentifier = conf.get(TABLE_IDENTIFIER_KEY);
    if (StringUtils.isBlank(catalogName)) {
      throw new BadRequestException(
          "Job template %s requires jobConf key '%s'", jobTemplateName, CATALOG_NAME_KEY);
    }
    if (StringUtils.isBlank(tableIdentifier)) {
      throw new BadRequestException(
          "Job template %s requires jobConf key '%s'", jobTemplateName, TABLE_IDENTIFIER_KEY);
    }

    String sparkCatalogName = catalogName.trim();
    String sparkTableIdentifier = tableIdentifier.trim();
    String[] levels = sparkTableIdentifier.split("\\.", -1);
    if (levels.length < 2) {
      throw new BadRequestException(
          "Job template %s table_identifier must be schema.table, but got: %s",
          jobTemplateName, sparkTableIdentifier);
    }
    for (String level : levels) {
      if (StringUtils.isBlank(level)) {
        throw new BadRequestException(
            "Job template %s table_identifier contains an empty level: %s",
            jobTemplateName, sparkTableIdentifier);
      }
    }

    String table = levels[levels.length - 1];
    String schema =
        String.join(
            HierarchicalSchemaUtil.schemaSeparator(), Arrays.copyOf(levels, levels.length - 1));
    Set<String> catalogs = new LinkedHashSet<>();
    catalogs.add(resolveIcebergCatalog(jobTemplateName, sparkCatalogName, conf));
    if (STATS_TEMPLATES.contains(jobTemplateName)) {
      catalogs.add(sparkCatalogName);
    }

    List<NameIdentifier> tables = new ArrayList<>(catalogs.size());
    for (String catalog : catalogs) {
      tables.add(NameIdentifierUtil.ofTable(metalake, catalog, schema, table));
    }
    return tables;
  }

  /**
   * Returns the Gravitino catalog that Spark opens for this job.
   *
   * <p>Iceberg REST catalogs select the Gravitino catalog with the warehouse. An empty REST
   * warehouse, or the {@code default_catalog} alias, uses the Iceberg REST default catalog. Hadoop
   * and Hive jobs keep using {@code catalog_name}. A non-blank {@code spark_conf} value overrides
   * the matching {@code jobConf} catalog setting, the same way the built-in jobs apply {@code
   * spark_conf}.
   */
  private static String resolveIcebergCatalog(
      String jobTemplateName, String sparkCatalogName, Map<String, String> conf) {
    Map<String, String> sparkConf = parseSparkConf(jobTemplateName, conf.get(SPARK_CONF_KEY));
    String catalogPrefix = SPARK_SQL_CATALOG_PREFIX + sparkCatalogName;
    String catalogType =
        firstNonBlank(sparkConf.get(catalogPrefix + ".type"), conf.get(CATALOG_TYPE_KEY));
    String warehouse =
        firstNonBlank(
            sparkConf.get(catalogPrefix + ".warehouse"), conf.get(WAREHOUSE_LOCATION_KEY));
    if (CATALOG_TYPE_REST.equals(catalogType.toLowerCase(Locale.ROOT))) {
      if (StringUtils.isBlank(warehouse) || ICEBERG_REST_DEFAULT_CATALOG.equals(warehouse)) {
        return icebergRestDefaultCatalog();
      }
      if (isGravitinoCatalogName(warehouse)) {
        return warehouse;
      }
    }
    return sparkCatalogName;
  }

  /**
   * Returns the Iceberg REST default catalog used when {@code warehouse} is empty or {@code
   * default_catalog}.
   *
   * <p>Reads {@code gravitino.iceberg-rest.default-catalog-name}, then the deprecated {@code
   * gravitino.auxService.iceberg-rest.default-catalog-name}. The built-in fallback is {@code
   * default_catalog}.
   */
  private static String icebergRestDefaultCatalog() {
    Config config = GravitinoEnv.getInstance().config();
    if (config == null) {
      return ICEBERG_REST_DEFAULT_CATALOG;
    }
    return firstNonBlank(
        config.getRawString(ICEBERG_REST_DEFAULT_CATALOG_NAME_KEY),
        firstNonBlank(
            config.getRawString(DEPRECATED_ICEBERG_REST_DEFAULT_CATALOG_NAME_KEY),
            ICEBERG_REST_DEFAULT_CATALOG));
  }

  private static Map<String, String> parseSparkConf(
      String jobTemplateName, @Nullable String sparkConfJson) {
    if (StringUtils.isBlank(sparkConfJson)) {
      return new LinkedHashMap<>();
    }

    JsonNode root;
    try {
      root = JsonUtils.anyFieldMapper().readTree(sparkConfJson);
    } catch (Exception e) {
      throw new BadRequestException(
          e, "Job template %s spark_conf is not valid JSON", jobTemplateName);
    }
    if (root == null || !root.isObject()) {
      throw new BadRequestException(
          "Job template %s spark_conf must be a flat JSON map", jobTemplateName);
    }

    Map<String, String> sparkConf = new LinkedHashMap<>();
    for (Map.Entry<String, JsonNode> entry : root.properties()) {
      JsonNode value = entry.getValue();
      if (value != null && (value.isObject() || value.isArray())) {
        throw new BadRequestException(
            "Job template %s spark_conf must be a flat JSON map, but key '%s' has a"
                + " non-scalar value",
            jobTemplateName, entry.getKey());
      }
      sparkConf.put(entry.getKey(), value == null || value.isNull() ? "" : value.asText());
    }
    return sparkConf;
  }

  private static boolean isGravitinoCatalogName(String warehouse) {
    return StringUtils.isNotBlank(warehouse)
        && !warehouse.contains("://")
        && !warehouse.contains("/")
        && !warehouse.contains("\\");
  }

  private static String firstNonBlank(@Nullable String first, @Nullable String second) {
    if (StringUtils.isNotBlank(first)) {
      return first.trim();
    }
    if (StringUtils.isNotBlank(second)) {
      return second.trim();
    }
    return "";
  }
}
