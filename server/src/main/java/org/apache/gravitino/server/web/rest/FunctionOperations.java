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
import java.util.Arrays;
import javax.annotation.Nullable;
import javax.inject.Inject;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.DELETE;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.Response;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.FunctionDispatcher;
import org.apache.gravitino.dto.function.FunctionDTO;
import org.apache.gravitino.dto.function.FunctionDefinitionDTO;
import org.apache.gravitino.dto.requests.FunctionRegisterRequest;
import org.apache.gravitino.dto.requests.FunctionUpdateRequest;
import org.apache.gravitino.dto.requests.FunctionUpdatesRequest;
import org.apache.gravitino.dto.responses.DropResponse;
import org.apache.gravitino.dto.responses.EntityListResponse;
import org.apache.gravitino.dto.responses.FunctionListResponse;
import org.apache.gravitino.dto.responses.FunctionResponse;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.function.Function;
import org.apache.gravitino.function.FunctionChange;
import org.apache.gravitino.function.FunctionDefinition;
import org.apache.gravitino.metrics.MetricNames;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.AuthorizationMetadata;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.web.Utils;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** REST operations for function management. */
@Path("metalakes/{metalake}/catalogs/{catalog}/schemas/{schema}/functions")
public class FunctionOperations {

  private static final Logger LOG = LoggerFactory.getLogger(FunctionOperations.class);

  private final FunctionDispatcher dispatcher;

  @Context private HttpServletRequest httpRequest;

  @Inject
  public FunctionOperations(FunctionDispatcher dispatcher) {
    this.dispatcher = dispatcher;
  }

  @GET
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "list-function." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "list-function", absolute = true)
  @AuthorizationExpression(
      expression = AuthorizationExpressionConstants.LOAD_SCHEMA_AUTHORIZATION_EXPRESSION,
      accessMetadataType = MetadataObject.Type.SCHEMA)
  public Response listFunctions(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @PathParam("catalog") @AuthorizationMetadata(type = Entity.EntityType.CATALOG) String catalog,
      @PathParam("schema") @AuthorizationMetadata(type = Entity.EntityType.SCHEMA) String schema,
      @QueryParam("details") @DefaultValue("false") boolean details) {
    return listFunctions(metalake, catalog, schema, details, null);
  }

  /**
   * Lists visible function names matching the requested spelling, preferring an exact match. The
   * caller must still load the selected function with its registered name.
   */
  @GET
  @Path("{function}/candidates")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "list-function-candidates." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "list-function-candidates", absolute = true)
  @AuthorizationExpression(
      expression = AuthorizationExpressionConstants.LOAD_SCHEMA_AUTHORIZATION_EXPRESSION,
      accessMetadataType = MetadataObject.Type.SCHEMA)
  public Response listFunctionCandidates(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @PathParam("catalog") @AuthorizationMetadata(type = Entity.EntityType.CATALOG) String catalog,
      @PathParam("schema") @AuthorizationMetadata(type = Entity.EntityType.SCHEMA) String schema,
      @PathParam("function") String function) {
    return listFunctions(metalake, catalog, schema, false, function);
  }

  @POST
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "register-function." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "register-function", absolute = true)
  @AuthorizationExpression(
      expression =
          """
                      ANY(OWNER, METALAKE, CATALOG) ||
                      SCHEMA_OWNER_WITH_USE_CATALOG ||
                      ANY_USE_CATALOG && ANY_USE_SCHEMA && ANY_REGISTER_FUNCTION
                      """,
      accessMetadataType = MetadataObject.Type.SCHEMA)
  public Response registerFunction(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @PathParam("catalog") @AuthorizationMetadata(type = Entity.EntityType.CATALOG) String catalog,
      @PathParam("schema") @AuthorizationMetadata(type = Entity.EntityType.SCHEMA) String schema,
      FunctionRegisterRequest request) {
    if (request == null) {
      LOG.warn("Received register function request with null request body");
      return ExceptionHandlers.handleFunctionException(
          OperationType.REGISTER,
          "",
          schema,
          new IllegalArgumentException("Request body cannot be null"));
    }

    String functionName = request.getName();
    LOG.info(
        "Received register function request: {}.{}.{}.{}", metalake, catalog, schema, functionName);
    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            request.validate();
            NameIdentifier ident =
                NameIdentifierUtil.ofFunction(metalake, catalog, schema, request.getName());

            FunctionDefinition[] definitions =
                Arrays.stream(request.getDefinitions())
                    .map(FunctionDefinitionDTO::toFunctionDefinition)
                    .toArray(FunctionDefinition[]::new);

            Function function =
                dispatcher.registerFunction(
                    ident,
                    request.getComment(),
                    request.getFunctionType(),
                    request.isDeterministic(),
                    definitions);

            Response response = Utils.ok(new FunctionResponse(DTOConverters.toDTO(function)));
            LOG.info(
                "Function registered: {}.{}.{}.{}", metalake, catalog, schema, request.getName());
            return response;
          });
    } catch (Exception e) {
      return ExceptionHandlers.handleFunctionException(
          OperationType.REGISTER, functionName, schema, e);
    }
  }

  @GET
  @Path("{function}")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "get-function." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "get-function", absolute = true)
  @AuthorizationExpression(
      expression = AuthorizationExpressionConstants.LOAD_FUNCTION_AUTHORIZATION_EXPRESSION,
      accessMetadataType = MetadataObject.Type.FUNCTION)
  public Response getFunction(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @PathParam("catalog") @AuthorizationMetadata(type = Entity.EntityType.CATALOG) String catalog,
      @PathParam("schema") @AuthorizationMetadata(type = Entity.EntityType.SCHEMA) String schema,
      @PathParam("function") @AuthorizationMetadata(type = Entity.EntityType.FUNCTION)
          String function) {
    LOG.info("Received get function request: {}.{}.{}.{}", metalake, catalog, schema, function);
    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            NameIdentifier ident =
                NameIdentifierUtil.ofFunction(metalake, catalog, schema, function);
            Function f = dispatcher.getFunction(ident);
            Response response = Utils.ok(new FunctionResponse(DTOConverters.toDTO(f)));
            LOG.info("Function loaded: {}.{}.{}.{}", metalake, catalog, schema, function);
            return response;
          });
    } catch (Exception e) {
      return ExceptionHandlers.handleFunctionException(OperationType.LOAD, function, schema, e);
    }
  }

  @PUT
  @Path("{function}")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "alter-function." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "alter-function", absolute = true)
  @AuthorizationExpression(
      expression =
          """
                      ANY(OWNER, METALAKE, CATALOG) ||
                      SCHEMA_OWNER_WITH_USE_CATALOG ||
                      ANY_USE_CATALOG && ANY_USE_SCHEMA && (FUNCTION::OWNER || ANY_MODIFY_FUNCTION)
                      """,
      accessMetadataType = MetadataObject.Type.FUNCTION)
  public Response alterFunction(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @PathParam("catalog") @AuthorizationMetadata(type = Entity.EntityType.CATALOG) String catalog,
      @PathParam("schema") @AuthorizationMetadata(type = Entity.EntityType.SCHEMA) String schema,
      @PathParam("function") @AuthorizationMetadata(type = Entity.EntityType.FUNCTION)
          String function,
      FunctionUpdatesRequest request) {
    LOG.info("Received alter function request: {}.{}.{}.{}", metalake, catalog, schema, function);
    if (request == null) {
      return ExceptionHandlers.handleFunctionException(
          OperationType.ALTER,
          function,
          schema,
          new IllegalArgumentException("Request body cannot be null"));
    }

    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            request.validate();
            NameIdentifier ident =
                NameIdentifierUtil.ofFunction(metalake, catalog, schema, function);
            FunctionChange[] changes =
                request.getUpdates().stream()
                    .map(FunctionUpdateRequest::functionChange)
                    .toArray(FunctionChange[]::new);
            Function f = dispatcher.alterFunction(ident, changes);
            Response response = Utils.ok(new FunctionResponse(DTOConverters.toDTO(f)));
            LOG.info("Function altered: {}.{}.{}.{}", metalake, catalog, schema, f.name());
            return response;
          });
    } catch (Exception e) {
      return ExceptionHandlers.handleFunctionException(OperationType.ALTER, function, schema, e);
    }
  }

  @DELETE
  @Path("{function}")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "drop-function." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "drop-function", absolute = true)
  @AuthorizationExpression(
      expression =
          """
                      ANY(OWNER, METALAKE, CATALOG) ||
                      SCHEMA_OWNER_WITH_USE_CATALOG ||
                      ANY_USE_CATALOG && ANY_USE_SCHEMA && FUNCTION::OWNER
                      """,
      accessMetadataType = MetadataObject.Type.FUNCTION)
  public Response dropFunction(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      @PathParam("catalog") @AuthorizationMetadata(type = Entity.EntityType.CATALOG) String catalog,
      @PathParam("schema") @AuthorizationMetadata(type = Entity.EntityType.SCHEMA) String schema,
      @PathParam("function") @AuthorizationMetadata(type = Entity.EntityType.FUNCTION)
          String function) {
    LOG.info("Received drop function request: {}.{}.{}.{}", metalake, catalog, schema, function);
    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            NameIdentifier ident =
                NameIdentifierUtil.ofFunction(metalake, catalog, schema, function);
            boolean dropped = dispatcher.dropFunction(ident);
            if (!dropped) {
              LOG.warn("Cannot find to be dropped function {} under schema {}", function, schema);
            } else {
              LOG.info("Function dropped: {}.{}.{}.{}", metalake, catalog, schema, function);
            }
            Response response = Utils.ok(new DropResponse(dropped));
            return response;
          });
    } catch (Exception e) {
      return ExceptionHandlers.handleFunctionException(OperationType.DROP, function, schema, e);
    }
  }

  private Response listFunctions(
      String metalake, String catalog, String schema, boolean details, @Nullable String requested) {
    try {
      LOG.info("Received list functions request for schema: {}.{}.{}", metalake, catalog, schema);
      return Utils.doAs(
          httpRequest,
          () -> {
            Namespace namespace = NamespaceUtil.ofFunction(metalake, catalog, schema);
            if (!details) {
              NameIdentifier[] identifiers = dispatcher.listFunctions(namespace);
              identifiers = identifiers == null ? new NameIdentifier[0] : identifiers;
              if (requested != null) {
                // A hidden exact match must shadow other spellings before authorization filters it.
                boolean exact =
                    Arrays.stream(identifiers).anyMatch(id -> requested.equals(id.name()));
                identifiers =
                    Arrays.stream(identifiers)
                        .filter(
                            id ->
                                exact
                                    ? requested.equals(id.name())
                                    : requested.equalsIgnoreCase(id.name()))
                        .toArray(NameIdentifier[]::new);
              }
              identifiers =
                  MetadataAuthzHelper.filterByExpression(
                      metalake,
                      AuthorizationExpressionConstants.FILTER_FUNCTION_AUTHORIZATION_EXPRESSION,
                      Entity.EntityType.FUNCTION,
                      identifiers);
              LOG.info(
                  "List {} function names under schema: {}.{}.{}",
                  identifiers.length,
                  metalake,
                  catalog,
                  schema);
              return Utils.ok(new EntityListResponse(identifiers));
            }

            Function[] functions = dispatcher.listFunctionInfos(namespace);
            functions = functions == null ? new Function[0] : functions;
            functions =
                MetadataAuthzHelper.filterByExpression(
                    metalake,
                    AuthorizationExpressionConstants.FILTER_FUNCTION_AUTHORIZATION_EXPRESSION,
                    Entity.EntityType.FUNCTION,
                    functions,
                    f -> NameIdentifier.of(namespace, f.name()));
            FunctionDTO[] functionDTOs =
                Arrays.stream(functions)
                    .map(DTOConverters::toDTO)
                    .toList()
                    .toArray(new FunctionDTO[0]);
            LOG.info(
                "List {} function definitions under schema: {}.{}.{}",
                functionDTOs.length,
                metalake,
                catalog,
                schema);
            return Utils.ok(new FunctionListResponse(functionDTOs));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handleFunctionException(OperationType.LIST, "", schema, e);
    }
  }
}
