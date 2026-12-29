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
import java.util.Locale;
import javax.inject.Inject;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.classification.ColumnTagFinding;
import org.apache.gravitino.classification.ColumnTagFindingService;
import org.apache.gravitino.classification.FindingStatus;
import org.apache.gravitino.dto.classification.ColumnTagFindingDTO;
import org.apache.gravitino.dto.responses.ColumnTagFindingListResponse;
import org.apache.gravitino.dto.responses.ColumnTagFindingResponse;
import org.apache.gravitino.metrics.MetricNames;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.web.Utils;
import org.apache.gravitino.tag.TagDispatcher;
import org.apache.gravitino.utils.PrincipalUtils;

/** REST endpoints for reviewing lineage-inferred sensitive column tag findings. */
@Path("/metalakes/{metalake}/classification/tag-findings")
public class ColumnTagFindingOperations {

  private final TableDispatcher tables;
  private final TagDispatcher tags;
  private final ColumnTagFindingService findingService;

  @Context private HttpServletRequest httpRequest;

  /**
   * Creates {@link ColumnTagFindingOperations}.
   *
   * @param tables The table dispatcher.
   * @param tags The tag dispatcher.
   */
  @Inject
  public ColumnTagFindingOperations(TableDispatcher tables, TagDispatcher tags) {
    this.tables = tables;
    this.tags = tags;
    this.findingService = ColumnTagFindingService.getInstance();
  }

  /**
   * Lists column tag findings visible to authorized reviewers.
   *
   * @param metalake The metalake name.
   * @param status Optional status filter.
   * @return Response containing matching findings.
   */
  @GET
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "list-tag-findings." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "list-tag-findings", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response listFindings(
      @PathParam("metalake") String metalake, @QueryParam("status") String status) {
    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            FindingStatus statusFilter =
                StringUtils.isBlank(status)
                    ? null
                    : FindingStatus.valueOf(status.trim().toUpperCase(Locale.ROOT));
            List<ColumnTagFinding> findings =
                findingService.listFindings(
                    metalake,
                    statusFilter,
                    GravitinoAuthorizerProvider.getInstance().getGravitinoAuthorizer(),
                    PrincipalUtils.getCurrentPrincipal());
            return Utils.ok(
                new ColumnTagFindingListResponse(
                    findings.stream().map(ColumnTagFindingOperations::toDTO).toList()));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handleTagException(OperationType.LIST, "", metalake, e);
    }
  }

  /**
   * Accepts a column tag finding after rechecking destination column identity.
   *
   * @param metalake The metalake name.
   * @param findingId The finding ID.
   * @return Response containing the updated finding.
   */
  @POST
  @Path("/{findingId}/accept")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "accept-tag-finding." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "accept-tag-finding", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response acceptFinding(
      @PathParam("metalake") String metalake, @PathParam("findingId") String findingId) {
    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            ColumnTagFinding updated =
                findingService.acceptFinding(
                    metalake,
                    findingId,
                    PrincipalUtils.getCurrentUserName(),
                    tables,
                    tags,
                    GravitinoAuthorizerProvider.getInstance().getGravitinoAuthorizer(),
                    PrincipalUtils.getCurrentPrincipal());
            return Utils.ok(new ColumnTagFindingResponse(toDTO(updated)));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handleTagException(OperationType.ALTER, findingId, metalake, e);
    }
  }

  /**
   * Rejects a column tag finding.
   *
   * @param metalake The metalake name.
   * @param findingId The finding ID.
   * @return Response containing the updated finding.
   */
  @POST
  @Path("/{findingId}/reject")
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "reject-tag-finding." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "reject-tag-finding", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response rejectFinding(
      @PathParam("metalake") String metalake, @PathParam("findingId") String findingId) {
    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            ColumnTagFinding updated =
                findingService.rejectFinding(
                    metalake,
                    findingId,
                    PrincipalUtils.getCurrentUserName(),
                    GravitinoAuthorizerProvider.getInstance().getGravitinoAuthorizer(),
                    PrincipalUtils.getCurrentPrincipal());
            return Utils.ok(new ColumnTagFindingResponse(toDTO(updated)));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handleTagException(OperationType.ALTER, findingId, metalake, e);
    }
  }

  private static ColumnTagFindingDTO toDTO(ColumnTagFinding finding) {
    return new ColumnTagFindingDTO(
        finding.findingId(),
        finding.sourceTable().toString(),
        finding.sourceColumn(),
        finding.destinationTable().toString(),
        finding.destinationColumn(),
        finding.suggestedTag(),
        finding.runId(),
        finding.eventTime(),
        finding.status(),
        finding.reviewedBy().orElse(null),
        finding.reviewedAt().orElse(null));
  }
}
