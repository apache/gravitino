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

import com.codahale.metrics.annotation.ResponseMetered;
import com.codahale.metrics.annotation.Timed;
import com.google.common.base.Preconditions;
import java.util.List;
import java.util.Locale;
import javax.annotation.Nullable;
import javax.inject.Inject;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.Consumes;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.Response;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.dto.glossary.TermDTO;
import org.apache.gravitino.dto.requests.TermsAssociateRequest;
import org.apache.gravitino.dto.responses.NameListResponse;
import org.apache.gravitino.dto.responses.ObjectTermsResponse;
import org.apache.gravitino.dto.responses.TermListResponse;
import org.apache.gravitino.glossary.GlossaryTerm;
import org.apache.gravitino.glossary.GlossaryTermViews;
import org.apache.gravitino.metrics.MetricNames;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.AuthorizationMetadata;

/**
 * Reverse glossary binding reads and writes. Target authorization runs before child enumeration.
 */
@Path("/metalakes/{metalake}/objects/{type}/{fullName}")
@Produces({"application/json", TermOperations.V1_JSON})
public class MetadataObjectTermOperations {
  private final GlossaryTermViews views;
  @Context private HttpServletRequest httpRequest;

  /** Creates the resource backed by the server's glossary manager. */
  @Inject
  public MetadataObjectTermOperations(GlossaryTermViews views) {
    this.views = views;
  }

  /**
   * Lists direct terms and optionally the visible terms of table columns, view outputs or
   * semantic-model metrics.
   */
  @GET
  @Path("terms")
  @Timed(name = "list-object-terms." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "list-object-terms", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response listObjectTerms(
      @PathParam("metalake") @AuthorizationMetadata(type = EntityType.METALAKE) String metalake,
      @PathParam("type") String type,
      @PathParam("fullName") String fullName,
      @QueryParam("details") @DefaultValue("false") String details,
      @QueryParam("children") @DefaultValue("false") String children,
      @QueryParam("status") String status) {
    return list(metalake, type, fullName, null, null, details, children, status);
  }

  /** Lists the caller-visible glossary terms of an exact metric name. */
  @GET
  @Path("metrics/{metric}/terms")
  @Timed(name = "list-metric-terms." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "list-metric-terms", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response listMetricTerms(
      @PathParam("metalake") @AuthorizationMetadata(type = EntityType.METALAKE) String metalake,
      @PathParam("type") String type,
      @PathParam("fullName") String fullName,
      @PathParam("metric") String metric,
      @QueryParam("details") @DefaultValue("false") String details,
      @QueryParam("children") @DefaultValue("false") String children,
      @QueryParam("status") String status) {
    return list(
        metalake,
        type,
        fullName,
        MetadataObject.Type.SEMANTIC_MODEL,
        metric,
        details,
        children,
        status);
  }

  /** Lists the caller-visible glossary terms of an exact view output name. */
  @GET
  @Path("column-terms")
  @Timed(name = "list-view-column-terms." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "list-view-column-terms", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response listViewColumnTerms(
      @PathParam("metalake") @AuthorizationMetadata(type = EntityType.METALAKE) String metalake,
      @PathParam("type") String type,
      @PathParam("fullName") String fullName,
      @QueryParam("viewColumn") List<String> columns,
      @QueryParam("details") @DefaultValue("false") String details,
      @QueryParam("children") @DefaultValue("false") String children,
      @QueryParam("status") String status) {
    return list(
        metalake,
        type,
        fullName,
        MetadataObject.Type.VIEW,
        singleColumn(columns),
        details,
        children,
        status);
  }

  /** Atomically adds and removes terms on an implemented-by metadata object. */
  @POST
  @Path("terms")
  @Consumes("application/json")
  @Timed(name = "associate-object-terms." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "associate-object-terms", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response associateObjectTerms(
      @PathParam("metalake") @AuthorizationMetadata(type = EntityType.METALAKE) String metalake,
      @PathParam("type") String type,
      @PathParam("fullName") String fullName,
      TermsAssociateRequest request) {
    return associate(metalake, type, fullName, null, null, request);
  }

  /** Atomically adds and removes terms on a semantic-model metric. */
  @POST
  @Path("metrics/{metric}/terms")
  @Consumes("application/json")
  @Timed(name = "associate-metric-terms." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "associate-metric-terms", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response associateMetricTerms(
      @PathParam("metalake") @AuthorizationMetadata(type = EntityType.METALAKE) String metalake,
      @PathParam("type") String type,
      @PathParam("fullName") String fullName,
      @PathParam("metric") String metric,
      TermsAssociateRequest request) {
    return associate(metalake, type, fullName, MetadataObject.Type.SEMANTIC_MODEL, metric, request);
  }

  /** Atomically adds and removes terms on a view output. */
  @POST
  @Path("column-terms")
  @Consumes("application/json")
  @Timed(name = "associate-view-column-terms." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "associate-view-column-terms", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response associateViewColumnTerms(
      @PathParam("metalake") @AuthorizationMetadata(type = EntityType.METALAKE) String metalake,
      @PathParam("type") String type,
      @PathParam("fullName") String fullName,
      @QueryParam("viewColumn") List<String> columns,
      TermsAssociateRequest request) {
    return associate(
        metalake, type, fullName, MetadataObject.Type.VIEW, singleColumn(columns), request);
  }

  private Response list(
      String metalake,
      String type,
      String fullName,
      @Nullable MetadataObject.Type parentType,
      @Nullable String childName,
      String details,
      String children,
      @Nullable String status) {
    return TermOperations.execute(
        httpRequest,
        OperationType.LIST,
        metalake,
        fullName,
        () -> {
          MetadataObject object = target(type, fullName, parentType, childName);
          boolean expand = flag("children", children);
          boolean detailed = flag("details", details);
          Preconditions.checkArgument(
              !expand
                  || childName == null
                      && (object.type() == MetadataObject.Type.TABLE
                          || object.type() == MetadataObject.Type.VIEW
                          || object.type() == MetadataObject.Type.SEMANTIC_MODEL),
              "children requires a table, view or semantic model");
          GlossaryTerm.Status filter = TermOperations.parseStatus(status);
          if (expand) {
            return Response.ok(views.listTargetTermsWithChildren(metalake, object, filter)).build();
          }
          if (!detailed) {
            return Response.ok(
                    new NameListResponse(
                        views.listTargetTermNames(metalake, object, childName, filter)))
                .build();
          }
          TermDTO[] terms = views.listDirectTargetTerms(metalake, object, childName, filter);
          return Response.ok(
                  childName == null
                      ? new ObjectTermsResponse(terms, List.of())
                      : new TermListResponse(terms))
              .build();
        });
  }

  private Response associate(
      String metalake,
      String type,
      String fullName,
      @Nullable MetadataObject.Type parentType,
      @Nullable String childName,
      TermsAssociateRequest request) {
    return TermOperations.execute(
        httpRequest,
        OperationType.ASSOCIATE,
        metalake,
        fullName,
        () -> {
          Preconditions.checkArgument(request != null, "A terms association request is required");
          request.validate();
          return Response.ok(
                  new NameListResponse(
                      views.associateTerms(
                          metalake,
                          target(type, fullName, parentType, childName),
                          childName,
                          request.getTermsToAdd(),
                          request.getTermsToRemove())))
              .build();
        });
  }

  @Nullable
  private static String singleColumn(List<String> columns) {
    return columns.size() == 1 ? columns.get(0) : null;
  }

  private static MetadataObject target(
      String type,
      String fullName,
      @Nullable MetadataObject.Type parentType,
      @Nullable String childName) {
    // A missing or repeated output name must never turn a child write into a whole-view write.
    if (parentType == MetadataObject.Type.VIEW) {
      Preconditions.checkArgument(
          childName != null && !childName.isBlank(), "Specify exactly one nonblank viewColumn");
    }
    MetadataObject.Type objectType = MetadataObject.Type.valueOf(type.toUpperCase(Locale.ROOT));
    Preconditions.checkArgument(
        parentType == null || objectType == parentType, "Expected a %s target", parentType);
    return MetadataObjects.parse(fullName, objectType);
  }

  private static boolean flag(String name, String value) {
    Preconditions.checkArgument(
        "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value),
        "%s must be true or false",
        name);
    return Boolean.parseBoolean(value);
  }
}
