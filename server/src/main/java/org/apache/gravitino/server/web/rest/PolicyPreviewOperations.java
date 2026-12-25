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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import javax.inject.Inject;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.Response;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.dto.requests.PolicyPreviewRequest;
import org.apache.gravitino.dto.responses.PolicyPreviewResponse;
import org.apache.gravitino.dto.tag.MetadataObjectDTO;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.metrics.MetricNames;
import org.apache.gravitino.policy.PolicyImpactPreviewer;
import org.apache.gravitino.policy.ProposedChange;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.AuthorizationMetadata;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.web.Utils;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Previews the effect of a policy or tag binding change. It has its own path because anything under
 * {@code policies/} would collide with a policy name.
 */
@Path("metalakes/{metalake}/policy-previews")
public class PolicyPreviewOperations {

  private static final Logger LOG = LoggerFactory.getLogger(PolicyPreviewOperations.class);

  private final TableDispatcher tableDispatcher;

  @Context private HttpServletRequest httpRequest;

  @Inject
  public PolicyPreviewOperations(TableDispatcher tableDispatcher) {
    this.tableDispatcher = tableDispatcher;
  }

  @POST
  @Produces("application/vnd.gravitino.v1+json")
  @Timed(name = "preview-policy-impact." + MetricNames.HTTP_PROCESS_DURATION, absolute = true)
  @ResponseMetered(name = "preview-policy-impact", absolute = true)
  @AuthorizationExpression(expression = "")
  public Response previewPolicyImpact(
      @PathParam("metalake") @AuthorizationMetadata(type = Entity.EntityType.METALAKE)
          String metalake,
      PolicyPreviewRequest request) {
    LOG.info("Received policy impact preview request under metalake: {}", metalake);
    try {
      return Utils.doAs(
          httpRequest,
          () -> {
            if (request == null) {
              throw new IllegalArgumentException("Request body cannot be null");
            }
            request.validate();
            ProposedChange change = toChange(metalake, request);
            checkCanMake(metalake, change);
            Map<NameIdentifier, Column[]> tables = loadTables(metalake, request.getTables());
            EntityStore entityStore = GravitinoEnv.getInstance().entityStore();
            return Utils.ok(
                toResponse(
                    metalake,
                    new PolicyImpactPreviewer(entityStore).preview(metalake, change, tables)));
          });
    } catch (Exception e) {
      return ExceptionHandlers.handlePolicyException(OperationType.LOAD, "", metalake, e);
    }
  }

  private static ProposedChange toChange(String metalake, PolicyPreviewRequest request) {
    ProposedChange change =
        ProposedChange.of(
            Arrays.stream(ProposedChange.Type.values())
                .filter(type -> type.name().equalsIgnoreCase(request.getChangeType()))
                .findFirst()
                .orElseThrow(
                    () ->
                        new IllegalArgumentException(
                            "Unsupported changeType: " + request.getChangeType())),
            request.getPolicy(),
            request.getTag(),
            request.getValue(),
            request.getSelector() == null ? null : request.getSelector().toSelector(),
            toObject(request.getObject()));
    if (change.tag() != null) {
      TagOperations.checkVisibleTag(metalake, change.tag());
    }
    return change;
  }

  @Nullable
  private static MetadataObject toObject(@Nullable MetadataObjectDTO object) {
    if (object == null) {
      return null;
    }
    if (object.type() == null || object.name() == null) {
      throw new IllegalArgumentException("object needs a type and a fullName");
    }
    return MetadataObjects.parse(object.fullName(), object.type());
  }

  /** A caller may preview only a change they are allowed to make. */
  private static void checkCanMake(String metalake, ProposedChange change) {
    boolean allowed;
    switch (change.type()) {
      case ADD_POLICY_TO_TAG:
      case REMOVE_POLICY_FROM_TAG:
        allowed =
            canApplyTag(metalake, change.tag())
                && has(
                    metalake,
                    "METALAKE::OWNER || POLICY::OWNER || ANY_APPLY_POLICY",
                    Entity.EntityType.POLICY,
                    NameIdentifierUtil.ofPolicy(metalake, change.policy()));
        break;
      case ENABLE_POLICY:
      case DISABLE_POLICY:
        allowed =
            has(
                metalake,
                "METALAKE::OWNER || POLICY::OWNER",
                Entity.EntityType.POLICY,
                NameIdentifierUtil.ofPolicy(metalake, change.policy()));
        break;
      default:
        allowed =
            canApplyTag(metalake, change.tag())
                && MetadataAuthzHelper.filterMetadataObject(
                            metalake, new MetadataObject[] {change.object()})
                        .length
                    == 1;
    }
    if (!allowed) {
      throw new ForbiddenException("Not allowed to make the change being previewed");
    }
  }

  private static boolean canApplyTag(String metalake, String tag) {
    return has(
        metalake,
        AuthorizationExpressionConstants.APPLY_TAG_AUTHORIZATION_EXPRESSION,
        Entity.EntityType.TAG,
        NameIdentifierUtil.ofTag(metalake, tag));
  }

  private static boolean has(
      String metalake, String expression, Entity.EntityType type, NameIdentifier identifier) {
    return MetadataAuthzHelper.filterByExpression(
                metalake, expression, type, new NameIdentifier[] {identifier})
            .length
        == 1;
  }

  private Map<NameIdentifier, Column[]> loadTables(String metalake, String[] fullNames) {
    NameIdentifier[] identifiers =
        Arrays.stream(fullNames)
            .map(
                fullName ->
                    MetadataObjectUtil.toEntityIdent(
                        metalake, MetadataObjects.parse(fullName, MetadataObject.Type.TABLE)))
            .distinct()
            .toArray(NameIdentifier[]::new);
    // Checked before loading so a caller cannot probe which tables exist.
    if (MetadataAuthzHelper.filterByExpression(
                metalake,
                AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION,
                Entity.EntityType.TABLE,
                identifiers)
            .length
        != identifiers.length) {
      throw new ForbiddenException("Not allowed to load every requested table");
    }
    Map<NameIdentifier, Column[]> tables = new LinkedHashMap<>();
    for (NameIdentifier identifier : identifiers) {
      tables.put(identifier, tableDispatcher.loadTable(identifier).columns());
    }
    return tables;
  }

  /** Builds the response, leaving out the names of policies the caller cannot view. */
  private static PolicyPreviewResponse toResponse(
      String metalake, List<PolicyImpactPreviewer.TargetImpact> impacts) {
    String[] names =
        impacts.stream()
            .flatMap(impact -> Stream.concat(impact.current().stream(), impact.proposed().stream()))
            .map(PolicyEntity::name)
            .distinct()
            .toArray(String[]::new);
    Set<String> visible =
        Arrays.stream(
                MetadataAuthzHelper.filterByExpression(
                    metalake,
                    AuthorizationExpressionConstants.LOAD_POLICY_AUTHORIZATION_EXPRESSION,
                    Entity.EntityType.POLICY,
                    names,
                    name -> NameIdentifierUtil.ofPolicy(metalake, name)))
            .collect(Collectors.toSet());

    // Everything in an entry is derived from the visible policies only, so a hidden one cannot be
    // inferred from a changed flag, a problem or an otherwise empty entry.
    List<PolicyPreviewResponse.Impact> dtos = new ArrayList<>();
    for (PolicyImpactPreviewer.TargetImpact impact : impacts) {
      PolicyPreviewResponse.Match[] current = toMatches(impact.current(), visible);
      PolicyPreviewResponse.Match[] proposed = toMatches(impact.proposed(), visible);
      if (current.length == 0 && proposed.length == 0) {
        continue;
      }
      NameIdentifier table = impact.table();
      dtos.add(
          new PolicyPreviewResponse.Impact(
              String.join(
                  ".", table.namespace().level(1), table.namespace().level(2), table.name()),
              impact.column(),
              !new HashSet<>(Arrays.asList(current)).equals(new HashSet<>(Arrays.asList(proposed))),
              current,
              proposed,
              impact.problems().stream()
                  .filter(
                      problem ->
                          problem.policies().stream()
                              .allMatch(policy -> visible.contains(policy.name())))
                  .map(PolicyPreviewOperations::toProblem)
                  .toArray(PolicyPreviewResponse.Problem[]::new)));
    }
    return new PolicyPreviewResponse(
        dtos.toArray(new PolicyPreviewResponse.Impact[0]), visible.size() < names.length);
  }

  private static PolicyPreviewResponse.Match[] toMatches(
      List<PolicyEntity> policies, Set<String> visible) {
    return policies.stream()
        .filter(policy -> visible.contains(policy.name()))
        .map(
            policy ->
                new PolicyPreviewResponse.Match(policy.name(), policy.inherited().orElse(false)))
        .toArray(PolicyPreviewResponse.Match[]::new);
  }

  private static PolicyPreviewResponse.Problem toProblem(PolicyImpactPreviewer.Problem problem) {
    return new PolicyPreviewResponse.Problem(
        problem.type().name(),
        problem.policies().stream().map(PolicyEntity::name).toArray(String[]::new),
        problem.parameter());
  }
}
