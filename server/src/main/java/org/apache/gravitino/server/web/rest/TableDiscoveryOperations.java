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
import java.util.List;
import javax.inject.Inject;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.Response;
import org.apache.gravitino.discovery.TableAccessRequest;
import org.apache.gravitino.discovery.TableSummary;
import org.apache.gravitino.dto.discovery.TableSummaryDTO;
import org.apache.gravitino.dto.responses.TableAccessRequestResponse;
import org.apache.gravitino.dto.responses.TableSummaryListResponse;
import org.apache.gravitino.metrics.MetricNames;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.web.Utils;

/** REST endpoints for {@code BROWSE} table summary discovery and access request routing. */
@Path("/metalakes/{metalake}/discovery")
public class TableDiscoveryOperations {

  private final TableDiscoveryService discoveryService;

  @Context private HttpServletRequest httpRequest;

  /**
   * Creates {@link TableDiscoveryOperations}.
   *
   * @param discoveryService The table discovery service.
   */
  @Inject
  public TableDiscoveryOperations(TableDiscoveryService discoveryService) {
    this.discoveryService = discoveryService;
  }

  /**
   * Searches approved table summaries visible to the caller via {@code BROWSE} or read access.
   *
   * @param metalake The metalake name.
   * @param query Optional search query matching qualified table name or approved description.
   * @param catalog Optional catalog filter.
   * @param schema Optional schema filter.
   * @param limit Maximum number of summaries to return.
   * @return Response containing matching {@link TableSummaryDTO} entries.
   */
  @GET
  @Path("/tables")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "discover-tables." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "discover-tables", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response searchTableSummaries(
      @PathParam("metalake") String metalake,
      @QueryParam("query") String query,
      @QueryParam("catalog") String catalog,
      @QueryParam("schema") String schema,
      @QueryParam("limit") @DefaultValue("50") int limit) {
    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            List<TableSummary> summaries =
                discoveryService.searchTableSummaries(metalake, query, catalog, schema, limit);
            return Utils.ok(
                new TableSummaryListResponse(
                    summaries.stream()
                        .map(
                            s ->
                                new TableSummaryDTO(
                                    s.identifier().toString(),
                                    s.approvedDescription().orElse(null)))
                        .toList()));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handleTableException(OperationType.LIST, "", metalake, e);
    }
  }

  /**
   * Routes an access request for a discoverable table to an administrator-configured approval
   * destination.
   *
   * @param metalake The metalake name.
   * @param catalog The catalog name.
   * @param schema The schema name.
   * @param table The table name.
   * @param action The requested action (defaults to {@code SELECT_TABLE}).
   * @return Response containing the approval URL (if configured) and missing-privilege explanation.
   */
  @GET
  @Path("/tables/{catalog}/{schema}/{table}/access-request")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "route-table-access-request." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "route-table-access-request", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response routeAccessRequest(
      @PathParam("metalake") String metalake,
      @PathParam("catalog") String catalog,
      @PathParam("schema") String schema,
      @PathParam("table") String table,
      @QueryParam("action") @DefaultValue("SELECT_TABLE") String action) {
    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            TableAccessRequest req =
                discoveryService.routeAccessRequest(metalake, catalog, schema, table, action);
            return Utils.ok(
                new TableAccessRequestResponse(
                    req.tableIdentifier().toString(),
                    req.requestedAction(),
                    req.destinationConfigured(),
                    req.approvalUrl().orElse(null),
                    req.missingPrivileges(),
                    req.message()));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handleTableException(OperationType.LOAD, table, schema, e);
    }
  }
}
