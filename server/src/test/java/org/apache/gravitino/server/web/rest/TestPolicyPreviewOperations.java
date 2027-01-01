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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.dto.requests.PolicyPreviewRequest;
import org.apache.gravitino.dto.responses.PolicyPreviewResponse;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.PolicyImpactPreviewer;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

public class TestPolicyPreviewOperations {

  private final TableDispatcher tableDispatcher = mock(TableDispatcher.class);
  private final PolicyPreviewOperations operations = new PolicyPreviewOperations(tableDispatcher);

  @BeforeEach
  public void setUp() throws IllegalAccessException {
    FieldUtils.writeField(operations, "httpRequest", mock(HttpServletRequest.class), true);
  }

  @Test
  public void testRejectInvalidRequests() {
    Assertions.assertEquals(400, status(null));
    Assertions.assertEquals(400, status(request("ENABLE_POLICY").withTables(null).build()));
    Assertions.assertEquals(
        400, status(request("ENABLE_POLICY").withTables(new String[101]).build()));
    Assertions.assertEquals(400, status(request("DROP_EVERYTHING").build()));
    // A tag change without the object it applies to.
    Assertions.assertEquals(400, status(request("ASSIGN_TAG").withTag("pii").build()));
    verifyNoInteractions(tableDispatcher);
  }

  @Test
  public void testCallerWhoCannotMakeTheChangeIsRefusedBeforeTablesLoad() {
    try (MockedStatic<MetadataAuthzHelper> authz = mockStatic(MetadataAuthzHelper.class)) {
      authz
          .when(
              () ->
                  MetadataAuthzHelper.filterByExpression(
                      anyString(),
                      anyString(),
                      any(Entity.EntityType.class),
                      any(NameIdentifier[].class)))
          .thenReturn(new NameIdentifier[0]);

      Assertions.assertEquals(403, status(request("ENABLE_POLICY").build()));
    }
    verifyNoInteractions(tableDispatcher);
  }

  @Test
  public void testHiddenPoliciesLeaveNoTraceButTheFlag() throws IllegalAccessException {
    PolicyEntity visible = policy("visible");
    PolicyEntity hidden = policy("hidden");
    // One column governed only by a hidden policy, one by both.
    PolicyImpactPreviewer.TargetImpact secret = impact("secret", hidden);
    PolicyImpactPreviewer.TargetImpact mixed = impact("mixed", visible, hidden);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", mock(EntityStore.class), true);
    when(tableDispatcher.loadTable(any())).thenReturn(mock(Table.class));

    try (MockedStatic<MetadataAuthzHelper> authz = mockStatic(MetadataAuthzHelper.class);
        MockedConstruction<PolicyImpactPreviewer> previewer =
            mockConstruction(
                PolicyImpactPreviewer.class,
                (mock, context) ->
                    when(mock.preview(anyString(), any(), any()))
                        .thenReturn(Arrays.asList(secret, mixed)))) {
      authz
          .when(
              () ->
                  MetadataAuthzHelper.filterByExpression(
                      anyString(),
                      anyString(),
                      any(Entity.EntityType.class),
                      any(NameIdentifier[].class)))
          .thenAnswer(invocation -> invocation.getArgument(3));
      authz
          .when(
              () ->
                  MetadataAuthzHelper.filterByExpression(
                      anyString(),
                      anyString(),
                      any(Entity.EntityType.class),
                      any(String[].class),
                      any()))
          .thenReturn(new String[] {"visible"});

      try (Response response =
          operations.previewPolicyImpact("metalake", request("ENABLE_POLICY").build())) {
        PolicyPreviewResponse body = (PolicyPreviewResponse) response.getEntity();
        Assertions.assertTrue(body.isHasInaccessiblePolicies());
        Assertions.assertEquals(1, body.getImpacts().length);
        Assertions.assertEquals("mixed", body.getImpacts()[0].getColumn());
        Assertions.assertFalse(body.getImpacts()[0].isChanged());
        Assertions.assertEquals(0, body.getImpacts()[0].getProblems().length);
        Assertions.assertFalse(body.toString().contains("policy=hidden"));
      }
    }
  }

  private static PolicyEntity policy(String name) {
    PolicyEntity policy = mock(PolicyEntity.class);
    when(policy.name()).thenReturn(name);
    when(policy.inherited()).thenReturn(Optional.of(false));
    return policy;
  }

  /** A column that gains the last of the given policies, with a problem involving all of them. */
  private static PolicyImpactPreviewer.TargetImpact impact(
      String column, PolicyEntity... policies) {
    PolicyImpactPreviewer.Problem problem = mock(PolicyImpactPreviewer.Problem.class);
    when(problem.type()).thenReturn(PolicyImpactPreviewer.ProblemType.CONFLICT);
    when(problem.policies()).thenReturn(Arrays.asList(policies));
    PolicyImpactPreviewer.TargetImpact impact = mock(PolicyImpactPreviewer.TargetImpact.class);
    when(impact.table()).thenReturn(NameIdentifier.of("metalake", "catalog", "schema", "table"));
    when(impact.column()).thenReturn(column);
    when(impact.current()).thenReturn(Arrays.asList(policies).subList(0, policies.length - 1));
    when(impact.proposed()).thenReturn(Arrays.asList(policies));
    when(impact.problems()).thenReturn(Collections.singletonList(problem));
    return impact;
  }

  private static PolicyPreviewRequest.PolicyPreviewRequestBuilder request(String changeType) {
    return PolicyPreviewRequest.builder()
        .withChangeType(changeType)
        .withPolicy("mask")
        .withTables(new String[] {"catalog.schema.table"});
  }

  private int status(PolicyPreviewRequest request) {
    try (Response response = operations.previewPolicyImpact("metalake", request)) {
      return response.getStatus();
    }
  }
}
