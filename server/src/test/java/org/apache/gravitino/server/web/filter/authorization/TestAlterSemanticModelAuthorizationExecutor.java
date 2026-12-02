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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.dto.requests.SemanticModelUpdateRequest;
import org.apache.gravitino.dto.requests.SemanticModelUpdatesRequest;
import org.apache.gravitino.server.authorization.MetadataIdConverter;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.server.web.rest.SemanticModelOperations;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

/** Tests target-schema authorization for Semantic Model moves. */
public class TestAlterSemanticModelAuthorizationExecutor {
  private static final Map<Entity.EntityType, NameIdentifier> CONTEXT =
      Map.of(
          Entity.EntityType.METALAKE,
          NameIdentifierUtil.ofMetalake("lake"),
          Entity.EntityType.CATALOG,
          NameIdentifierUtil.ofCatalog("lake", "sales"),
          Entity.EntityType.SCHEMA,
          NameIdentifierUtil.ofSchema("lake", "sales", "staging"),
          Entity.EntityType.SEMANTIC_MODEL,
          NameIdentifierUtil.ofSemanticModel("lake", "sales", "staging", "revenue"));

  private MockedStatic<MetadataIdConverter> converter;

  @BeforeEach
  void stubIdentityNormalization() {
    converter = mockStatic(MetadataIdConverter.class);
    converter
        .when(() -> MetadataIdConverter.normalizeMetadataObject(any(), any()))
        .thenAnswer(invocation -> invocation.getArgument(0));
  }

  @AfterEach
  void closeStubs() {
    converter.close();
  }

  @Test
  void testMoveRequiresCreateOnTargetSchema() throws Exception {
    AlterSemanticModelAuthorizationExecutor executor =
        executor(new SemanticModelUpdateRequest.RenameSemanticModelRequest("revenue", "curated"));
    AuthorizationExpressionEvaluator modify = mock(AuthorizationExpressionEvaluator.class);
    AuthorizationExpressionEvaluator target = mock(AuthorizationExpressionEvaluator.class);
    executor.authorizationExpressionEvaluator = modify;
    executor.targetSchemaEvaluator = target;

    when(modify.evaluate(anyMap(), anyMap(), any(), any())).thenReturn(false);
    assertFalse(executor.execute(new AuthorizationRequestContext()));
    verify(target, never()).evaluate(anyMap(), anyMap(), any(), any());

    when(modify.evaluate(anyMap(), anyMap(), any(), any())).thenReturn(true);
    when(target.evaluate(anyMap(), anyMap(), any(), any())).thenReturn(false);
    assertFalse(executor.execute(new AuthorizationRequestContext()));
    when(target.evaluate(anyMap(), anyMap(), any(), any())).thenReturn(true);
    assertTrue(executor.execute(new AuthorizationRequestContext()));

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<Entity.EntityType, NameIdentifier>> captor =
        ArgumentCaptor.forClass(Map.class);
    verify(target, atLeastOnce())
        .evaluate(captor.capture(), eq(Map.of()), any(), eq(Optional.empty()));
    Map<Entity.EntityType, NameIdentifier> targetContext = captor.getValue();
    assertEquals(
        NameIdentifierUtil.ofSchema("lake", "sales", "curated"),
        targetContext.get(Entity.EntityType.SCHEMA));
    assertFalse(targetContext.containsKey(Entity.EntityType.SEMANTIC_MODEL));
    assertEquals(
        CONTEXT.get(Entity.EntityType.CATALOG), targetContext.get(Entity.EntityType.CATALOG));
  }

  @Test
  void testRenameWithinSchemaSkipsTargetCheck() throws Exception {
    for (SemanticModelUpdateRequest update :
        List.<SemanticModelUpdateRequest>of(
            new SemanticModelUpdateRequest.RenameSemanticModelRequest("renamed"),
            new SemanticModelUpdateRequest.RenameSemanticModelRequest("renamed", "staging"),
            new SemanticModelUpdateRequest.UpdateSemanticModelCommentRequest("comment"))) {
      AlterSemanticModelAuthorizationExecutor executor = executor(update);
      AuthorizationExpressionEvaluator modify = mock(AuthorizationExpressionEvaluator.class);
      AuthorizationExpressionEvaluator target = mock(AuthorizationExpressionEvaluator.class);
      executor.authorizationExpressionEvaluator = modify;
      executor.targetSchemaEvaluator = target;
      when(modify.evaluate(anyMap(), anyMap(), any(), any())).thenReturn(true);

      assertTrue(executor.execute(new AuthorizationRequestContext()));
      verify(target, never()).evaluate(anyMap(), anyMap(), any(), any());
    }
  }

  @Test
  void testMoveCombinedWithOtherUpdatesIsLeftToRequestValidation() throws Exception {
    AlterSemanticModelAuthorizationExecutor executor =
        executor(
            new SemanticModelUpdateRequest.RenameSemanticModelRequest("revenue", "curated"),
            new SemanticModelUpdateRequest.UpdateSemanticModelCommentRequest("comment"));
    AuthorizationExpressionEvaluator modify = mock(AuthorizationExpressionEvaluator.class);
    AuthorizationExpressionEvaluator target = mock(AuthorizationExpressionEvaluator.class);
    executor.authorizationExpressionEvaluator = modify;
    executor.targetSchemaEvaluator = target;
    when(modify.evaluate(anyMap(), anyMap(), any(), any())).thenReturn(true);
    when(target.evaluate(anyMap(), anyMap(), any(), any())).thenReturn(false);

    // The invalid combination passes authorization so validation can report it as a bad request.
    assertTrue(executor.execute(new AuthorizationRequestContext()));
    verify(target, never()).evaluate(anyMap(), anyMap(), any(), any());
  }

  @Test
  void testCaseOnlySchemaDifferenceFollowsCatalogRules() throws Exception {
    AlterSemanticModelAuthorizationExecutor executor =
        executor(new SemanticModelUpdateRequest.RenameSemanticModelRequest("renamed", "STAGING"));
    AuthorizationExpressionEvaluator modify = mock(AuthorizationExpressionEvaluator.class);
    AuthorizationExpressionEvaluator target = mock(AuthorizationExpressionEvaluator.class);
    executor.authorizationExpressionEvaluator = modify;
    executor.targetSchemaEvaluator = target;
    when(modify.evaluate(anyMap(), anyMap(), any(), any())).thenReturn(true);
    when(target.evaluate(anyMap(), anyMap(), any(), any())).thenReturn(false);

    // A case-insensitive catalog normalizes both names to the same schema.
    converter
        .when(() -> MetadataIdConverter.normalizeMetadataObject(any(), eq("lake")))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(0);
              return MetadataObjects.parse(
                  object.fullName().toLowerCase(Locale.ROOT), MetadataObject.Type.SCHEMA);
            });
    assertTrue(executor.execute(new AuthorizationRequestContext()));
    verify(target, never()).evaluate(anyMap(), anyMap(), any(), any());

    // A case-sensitive catalog keeps both names, so the rename is a move.
    converter
        .when(() -> MetadataIdConverter.normalizeMetadataObject(any(), eq("lake")))
        .thenAnswer(invocation -> invocation.getArgument(0));
    assertFalse(executor.execute(new AuthorizationRequestContext()));
    verify(target).evaluate(anyMap(), anyMap(), any(), any());
  }

  private static AlterSemanticModelAuthorizationExecutor executor(
      SemanticModelUpdateRequest... updates) throws NoSuchMethodException {
    Method method =
        SemanticModelOperations.class.getMethod(
            "alterSemanticModel",
            String.class,
            String.class,
            String.class,
            String.class,
            SemanticModelUpdatesRequest.class);
    SemanticModelUpdatesRequest request = new SemanticModelUpdatesRequest(List.of(updates));
    return new AlterSemanticModelAuthorizationExecutor(
        "SEMANTIC_MODEL::OWNER",
        CONTEXT,
        Map.of(),
        Optional.empty(),
        method.getParameters(),
        new Object[] {"lake", "sales", "staging", "revenue", request});
  }
}
