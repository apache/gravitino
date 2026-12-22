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
package org.apache.gravitino.iceberg.service.rest;

import com.codahale.metrics.annotation.ResponseMetered;
import com.codahale.metrics.annotation.Timed;
import com.google.common.collect.ImmutableList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.inject.Inject;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.Consumes;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.iceberg.service.CatalogWrapperForREST;
import org.apache.gravitino.iceberg.service.IcebergCatalogWrapperManager;
import org.apache.gravitino.iceberg.service.IcebergRESTUtils;
import org.apache.gravitino.iceberg.service.idempotency.IcebergIdempotencyManager;
import org.apache.gravitino.metrics.MetricNames;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.AuthorizationMetadata;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.responses.ConfigResponse;

@Path("/v1/config")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public class IcebergConfigOperations {

  @SuppressWarnings("UnusedVariable")
  @Context
  private HttpServletRequest httpRequest;

  private final IcebergCatalogWrapperManager catalogWrapperManager;
  private final IcebergIdempotencyManager idempotencyManager;

  private static final List<Endpoint> DEFAULT_ENDPOINTS =
      ImmutableList.<Endpoint>builder()
          .add(Endpoint.V1_LIST_NAMESPACES)
          .add(Endpoint.V1_LOAD_NAMESPACE)
          .add(Endpoint.V1_CREATE_NAMESPACE)
          .add(Endpoint.V1_UPDATE_NAMESPACE)
          .add(Endpoint.V1_DELETE_NAMESPACE)
          .add(Endpoint.V1_NAMESPACE_EXISTS)
          .add(Endpoint.V1_LIST_TABLES)
          .add(Endpoint.V1_LOAD_TABLE)
          .add(Endpoint.V1_CREATE_TABLE)
          .add(Endpoint.V1_UPDATE_TABLE)
          .add(Endpoint.V1_DELETE_TABLE)
          .add(Endpoint.V1_RENAME_TABLE)
          .add(Endpoint.V1_TABLE_EXISTS)
          .add(Endpoint.V1_REGISTER_TABLE)
          .add(Endpoint.V1_REPORT_METRICS)
          .add(Endpoint.V1_TABLE_CREDENTIALS)
          .build();

  private static final List<Endpoint> SCAN_PLAN_ENDPOINTS =
      ImmutableList.of(Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN);

  private static final List<Endpoint> DEFAULT_VIEW_ENDPOINTS =
      ImmutableList.<Endpoint>builder()
          .add(Endpoint.V1_LIST_VIEWS)
          .add(Endpoint.V1_LOAD_VIEW)
          .add(Endpoint.V1_CREATE_VIEW)
          .add(Endpoint.V1_UPDATE_VIEW)
          .add(Endpoint.V1_DELETE_VIEW)
          .add(Endpoint.V1_RENAME_VIEW)
          .add(Endpoint.V1_VIEW_EXISTS)
          .add(Endpoint.V1_REGISTER_VIEW)
          .build();

  @Inject
  public IcebergConfigOperations(
      IcebergCatalogWrapperManager catalogWrapperManager,
      IcebergIdempotencyManager idempotencyManager) {
    this.catalogWrapperManager = catalogWrapperManager;
    this.idempotencyManager = idempotencyManager;
  }

  @GET
  @Produces(MediaType.APPLICATION_JSON)
  @Timed(name = "config." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "config", absolute = true)
  @AuthorizationExpression(
      expression = AuthorizationExpressionConstants.LOAD_CATALOG_AUTHORIZATION_EXPRESSION,
      accessMetadataType = MetadataObject.Type.CATALOG)
  public Response getConfig(
      @AuthorizationMetadata(type = Entity.EntityType.CATALOG)
          @DefaultValue("")
          @QueryParam("warehouse")
          String warehouse) {
    String catalogName = getCatalogName(warehouse);
    CatalogWrapperForREST catalogWrapper = getCatalogWrapper(catalogName);
    boolean supportsView = catalogWrapper.supportsViewOperations();
    boolean supportsScanPlan = catalogWrapper.supportsScanPlanOperations();
    ConfigResponse.Builder builder = ConfigResponse.builder();
    builder
        .withDefaults(getDefaultConfig(catalogName))
        .withEndpoints(
            getEndpoints(supportsView, supportsScanPlan, catalogWrapper.supportsFetchScanTasks()));
    if (StringUtils.isNotBlank(warehouse)) {
      builder.withDefault("prefix", warehouse);
    }
    // Advertised only when idempotency is enabled: the Iceberg REST spec reads the absence of this
    // field as "the server does not support Idempotency-Key semantics".
    idempotencyManager.advertisedKeyLifetime().ifPresent(builder::withIdempotencyKeyLifetime);
    return IcebergRESTUtils.ok(builder.build());
  }

  private List<Endpoint> getEndpoints(
      boolean supportsViewOperations,
      boolean supportsScanPlanOperations,
      boolean supportsFetchScanTasks) {
    Stream<Endpoint> endpoints = DEFAULT_ENDPOINTS.stream();
    if (supportsScanPlanOperations) {
      endpoints = Stream.concat(endpoints, SCAN_PLAN_ENDPOINTS.stream());
    }
    if (supportsFetchScanTasks) {
      endpoints = Stream.concat(endpoints, Stream.of(Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS));
    }
    if (supportsViewOperations) {
      endpoints = Stream.concat(endpoints, DEFAULT_VIEW_ENDPOINTS.stream());
    }
    return endpoints.collect(Collectors.toList());
  }

  private Map<String, String> getCatalogConfig(String catalogName) {
    Map<String, String> configs = new HashMap<>();
    CatalogWrapperForREST catalogWrapper = getCatalogWrapper(catalogName);
    configs.putAll(catalogWrapper.getCatalogConfigToClient());
    return configs;
  }

  private String getCatalogName(String warehouse) {
    if (StringUtils.isBlank(warehouse)) {
      // The same default catalog an empty prefix resolves to, and that the request is authorized
      // against.
      return IcebergRESTUtils.getCatalogName(warehouse);
    } else {
      return warehouse;
    }
  }

  private CatalogWrapperForREST getCatalogWrapper(String catalogName) {
    return catalogWrapperManager.getCatalogWrapper(catalogName);
  }

  protected Map<String, String> getDefaultConfig(String catalogName) {
    return getCatalogConfig(catalogName);
  }

  protected ConfigResponse.Builder getConfigResponseBuilder(boolean supportsViewOperations) {
    return ConfigResponse.builder();
  }
}
