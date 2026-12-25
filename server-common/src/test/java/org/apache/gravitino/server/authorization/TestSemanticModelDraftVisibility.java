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
package org.apache.gravitino.server.authorization;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.security.Principal;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executor;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.semantic.SemanticModelDraftVisibilityPolicy;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConverter;
import org.apache.gravitino.storage.relational.service.SemanticModelMetaService;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

/** Tests draft visibility rules for Semantic Models in {@code CAN_ACCESS_METADATA}. */
public class TestSemanticModelDraftVisibility {

  private static final String METALAKE = "testMetalake";
  private static final String CATALOG = "testCatalog";
  private static final String SCHEMA = "testSchema";

  @AfterEach
  public void resetPolicy() {
    SemanticModelDraftAccess.setDraftVisibilityPolicyForTesting(null);
  }

  @Test
  public void testCanAccessMetadataExpressionIncludesReadAndDraftCheck() {
    String expanded =
        AuthorizationExpressionConverter.replaceCanAccessMetadataPrivilege(
            AuthorizationExpressionConstants.CAN_ACCESS_METADATA);
    Assertions.assertTrue(
        expanded.contains(
            AuthorizationExpressionConstants.LOAD_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION));
    Assertions.assertTrue(
        expanded.contains(
            AuthorizationExpressionConstants.MODIFY_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION));
    Assertions.assertTrue(expanded.contains("semanticModelDraftAccess.isPublishedOrMissing("));
    Assertions.assertTrue(expanded.contains("semanticModelDraftAccess.canViewDraft("));
  }

  @Test
  public void testPublishedVisibleAndDraftHiddenForReadOnlyCallerAndBatched() throws Exception {
    MetadataObject published = semanticModel("published");
    MetadataObject draft = semanticModel("draft");
    NameIdentifier publishedId =
        NameIdentifierUtil.ofSemanticModel(METALAKE, CATALOG, SCHEMA, "published");
    NameIdentifier draftId = NameIdentifierUtil.ofSemanticModel(METALAKE, CATALOG, SCHEMA, "draft");

    GravitinoAuthorizer authorizer = mockReadOnlyAuthorizer();
    SemanticModelMetaService service = mock(SemanticModelMetaService.class);
    when(service.getSemanticModelPublishedStates(any()))
        .thenReturn(Map.of(publishedId, true, draftId, false));

    withTestEnv(
        authorizer,
        service,
        () -> {
          MetadataObject[] filtered =
              MetadataAuthzHelper.filterMetadataObject(
                  METALAKE, new MetadataObject[] {published, draft});
          Assertions.assertArrayEquals(new MetadataObject[] {published}, filtered);
          verify(service, times(1)).getSemanticModelPublishedStates(any());
        });
  }

  @Test
  public void testMissingModelKeepsReadCheckResult() throws Exception {
    MetadataObject missing = semanticModel("missing");
    MetadataObject draft = semanticModel("draft");
    NameIdentifier draftId = NameIdentifierUtil.ofSemanticModel(METALAKE, CATALOG, SCHEMA, "draft");

    GravitinoAuthorizer authorizer = mockReadOnlyAuthorizer();
    SemanticModelMetaService service = mock(SemanticModelMetaService.class);
    when(service.getSemanticModelPublishedStates(any())).thenReturn(Map.of(draftId, false));

    withTestEnv(
        authorizer,
        service,
        () -> {
          MetadataObject[] filtered =
              MetadataAuthzHelper.filterMetadataObject(
                  METALAKE, new MetadataObject[] {missing, draft});
          Assertions.assertArrayEquals(new MetadataObject[] {missing}, filtered);
        });
  }

  @Test
  public void testLookupFailureHidesOnlyAffectedSemanticModels() throws Exception {
    MetadataObject model = semanticModel("affected");
    MetadataObject table =
        MetadataObjects.of(List.of(CATALOG, SCHEMA, "orders"), MetadataObject.Type.TABLE);

    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.authorize(any(), eq(METALAKE), any(), any(), any()))
        .thenAnswer(
            inv -> {
              MetadataObject obj = inv.getArgument(2);
              Privilege.Name priv = inv.getArgument(3);
              return (obj.type() == MetadataObject.Type.CATALOG
                      && priv == Privilege.Name.USE_CATALOG)
                  || (obj.type() == MetadataObject.Type.SCHEMA && priv == Privilege.Name.USE_SCHEMA)
                  || (obj.type() == MetadataObject.Type.SEMANTIC_MODEL
                      && priv == Privilege.Name.USE_SEMANTIC_MODEL)
                  || (obj.type() == MetadataObject.Type.TABLE
                      && priv == Privilege.Name.SELECT_TABLE);
            });

    SemanticModelMetaService service = mock(SemanticModelMetaService.class);
    when(service.getSemanticModelPublishedStates(any()))
        .thenThrow(new RuntimeException("database unavailable"));

    withTestEnv(
        authorizer,
        service,
        () -> {
          MetadataObject[] filtered =
              MetadataAuthzHelper.filterMetadataObject(
                  METALAKE, new MetadataObject[] {model, table});
          Assertions.assertArrayEquals(new MetadataObject[] {table}, filtered);
        });
  }

  @Test
  public void testNormalizedIdentifierUsedForPublicationLookup() throws Exception {
    MetadataObject requested =
        MetadataObjects.of(
            List.of(CATALOG, "UPPER_SCHEMA", "model"), MetadataObject.Type.SEMANTIC_MODEL);
    NameIdentifier normalized =
        NameIdentifierUtil.ofSemanticModel(METALAKE, CATALOG, "upper_schema", "model");

    GravitinoAuthorizer authorizer = mockReadOnlyAuthorizer();
    SemanticModelMetaService service = mock(SemanticModelMetaService.class);
    when(service.getSemanticModelPublishedStates(any()))
        .thenAnswer(
            inv -> {
              Collection<NameIdentifier> ids = inv.getArgument(0);
              if (ids.contains(normalized)) {
                return Map.of(normalized, true);
              }
              return Map.of();
            });

    try (MockedStatic<MetadataIdConverter> converterMock = mockStatic(MetadataIdConverter.class)) {
      converterMock
          .when(() -> MetadataIdConverter.normalizeMetadataObject(eq(requested), eq(METALAKE)))
          .thenReturn(
              MetadataObjects.of(
                  List.of(CATALOG, "upper_schema", "model"), MetadataObject.Type.SEMANTIC_MODEL));
      withTestEnvWithoutConverterMock(
          authorizer,
          service,
          () -> {
            MetadataObject[] filtered =
                MetadataAuthzHelper.filterMetadataObject(
                    METALAKE, new MetadataObject[] {requested});
            Assertions.assertArrayEquals(new MetadataObject[] {requested}, filtered);
            verify(service, times(1)).getSemanticModelPublishedStates(List.of(normalized));
          });
    }
  }

  @Test
  public void testPublishedModelVisibleViaTagPolicy() throws Exception {
    MetadataObject published = semanticModel("published");
    MetadataObject draft = semanticModel("draft");
    NameIdentifier publishedId =
        NameIdentifierUtil.ofSemanticModel(METALAKE, CATALOG, SCHEMA, "published");
    NameIdentifier draftId = NameIdentifierUtil.ofSemanticModel(METALAKE, CATALOG, SCHEMA, "draft");

    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.isTagAuthorizationEnabled()).thenReturn(true);
    when(authorizer.authorize(any(), eq(METALAKE), any(), any(), any()))
        .thenAnswer(
            inv -> {
              MetadataObject obj = inv.getArgument(2);
              Privilege.Name priv = inv.getArgument(3);
              return (obj.type() == MetadataObject.Type.CATALOG
                      && priv == Privilege.Name.USE_CATALOG)
                  || (obj.type() == MetadataObject.Type.SCHEMA
                      && priv == Privilege.Name.USE_SCHEMA);
            });
    when(authorizer.matchTagPolicy(
            any(), eq(METALAKE), any(), eq(Privilege.Name.USE_SEMANTIC_MODEL), any()))
        .thenReturn(Optional.of(mock(PolicyEntity.class)));

    SemanticModelMetaService service = mock(SemanticModelMetaService.class);
    when(service.getSemanticModelPublishedStates(any()))
        .thenReturn(Map.of(publishedId, true, draftId, false));

    withTestEnv(
        authorizer,
        service,
        () -> {
          MetadataObject[] filtered =
              MetadataAuthzHelper.filterMetadataObject(
                  METALAKE, new MetadataObject[] {published, draft});
          Assertions.assertArrayEquals(new MetadataObject[] {published}, filtered);
        });
  }

  @Test
  public void testDraftVisibleToModifierByDefault() throws Exception {
    MetadataObject draft = semanticModel("draft");
    NameIdentifier draftId = NameIdentifierUtil.ofSemanticModel(METALAKE, CATALOG, SCHEMA, "draft");

    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.authorize(any(), eq(METALAKE), any(), any(), any()))
        .thenAnswer(
            inv -> {
              MetadataObject obj = inv.getArgument(2);
              Privilege.Name priv = inv.getArgument(3);
              return (obj.type() == MetadataObject.Type.CATALOG
                      && priv == Privilege.Name.USE_CATALOG)
                  || (obj.type() == MetadataObject.Type.SCHEMA && priv == Privilege.Name.USE_SCHEMA)
                  || (obj.type() == MetadataObject.Type.SEMANTIC_MODEL
                      && priv == Privilege.Name.MODIFY_SEMANTIC_MODEL);
            });

    SemanticModelMetaService service = mock(SemanticModelMetaService.class);
    when(service.getSemanticModelPublishedStates(any())).thenReturn(Map.of(draftId, false));

    withTestEnv(
        authorizer,
        service,
        () -> {
          MetadataObject[] filtered =
              MetadataAuthzHelper.filterMetadataObject(METALAKE, new MetadataObject[] {draft});
          Assertions.assertArrayEquals(new MetadataObject[] {draft}, filtered);
        });
  }

  @Test
  public void testDraftVisibleWhenDraftVisibilityPolicyAllowsDraft() throws Exception {
    MetadataObject draft = semanticModel("draft");
    NameIdentifier draftId = NameIdentifierUtil.ofSemanticModel(METALAKE, CATALOG, SCHEMA, "draft");
    SemanticModelDraftVisibilityPolicy policy = (principal, ident) -> draftId.equals(ident);
    SemanticModelDraftAccess.setDraftVisibilityPolicyForTesting(policy);

    GravitinoAuthorizer authorizer = mockReadOnlyAuthorizer();
    SemanticModelMetaService service = mock(SemanticModelMetaService.class);
    when(service.getSemanticModelPublishedStates(any())).thenReturn(Map.of(draftId, false));

    withTestEnv(
        authorizer,
        service,
        () -> {
          MetadataObject[] filtered =
              MetadataAuthzHelper.filterMetadataObject(METALAKE, new MetadataObject[] {draft});
          Assertions.assertArrayEquals(new MetadataObject[] {draft}, filtered);
        });
  }

  @Test
  public void testDraftStillHiddenWithoutReadAccess() throws Exception {
    MetadataObject draft = semanticModel("draft");
    NameIdentifier draftId = NameIdentifierUtil.ofSemanticModel(METALAKE, CATALOG, SCHEMA, "draft");
    SemanticModelDraftAccess.setDraftVisibilityPolicyForTesting((principal, ident) -> true);

    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    SemanticModelMetaService service = mock(SemanticModelMetaService.class);
    when(service.getSemanticModelPublishedStates(any())).thenReturn(Map.of(draftId, false));

    withTestEnv(
        authorizer,
        service,
        () -> {
          MetadataObject[] filtered =
              MetadataAuthzHelper.filterMetadataObject(METALAKE, new MetadataObject[] {draft});
          Assertions.assertEquals(0, filtered.length);
        });
  }

  private static MetadataObject semanticModel(String name) {
    return MetadataObjects.of(List.of(CATALOG, SCHEMA, name), MetadataObject.Type.SEMANTIC_MODEL);
  }

  private static GravitinoAuthorizer mockReadOnlyAuthorizer() {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.authorize(any(), eq(METALAKE), any(), any(), any()))
        .thenAnswer(
            inv -> {
              MetadataObject obj = inv.getArgument(2);
              Privilege.Name priv = inv.getArgument(3);
              return (obj.type() == MetadataObject.Type.CATALOG
                      && priv == Privilege.Name.USE_CATALOG)
                  || (obj.type() == MetadataObject.Type.SCHEMA && priv == Privilege.Name.USE_SCHEMA)
                  || (obj.type() == MetadataObject.Type.SEMANTIC_MODEL
                      && priv == Privilege.Name.USE_SEMANTIC_MODEL);
            });
    return authorizer;
  }

  private static void withTestEnv(
      GravitinoAuthorizer authorizer, SemanticModelMetaService service, Runnable assertions)
      throws Exception {
    try (MockedStatic<MetadataIdConverter> converterMock = mockStatic(MetadataIdConverter.class)) {
      converterMock
          .when(() -> MetadataIdConverter.normalizeMetadataObject(any(), eq(METALAKE)))
          .thenAnswer(inv -> inv.getArgument(0));
      withTestEnvWithoutConverterMock(authorizer, service, assertions);
    }
  }

  private static void withTestEnvWithoutConverterMock(
      GravitinoAuthorizer authorizer, SemanticModelMetaService service, Runnable assertions)
      throws Exception {
    Field executorField = MetadataAuthzHelper.class.getDeclaredField("executor");
    executorField.setAccessible(true);
    executorField.set(null, (Executor) Runnable::run);

    GravitinoEnv env = mock(GravitinoEnv.class);
    Config config = mock(Config.class);
    when(env.config()).thenReturn(config);
    when(config.get(eq(Configs.ENABLE_AUTHORIZATION))).thenReturn(true);

    GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
    when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);

    Principal principal = new UserPrincipal("tester");
    try (MockedStatic<GravitinoEnv> envMock = mockStatic(GravitinoEnv.class);
        MockedStatic<PrincipalUtils> principalMock = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> providerMock =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<SemanticModelMetaService> serviceMock =
            mockStatic(SemanticModelMetaService.class)) {
      envMock.when(GravitinoEnv::getInstance).thenReturn(env);
      principalMock.when(PrincipalUtils::getCurrentPrincipal).thenReturn(principal);
      principalMock.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();
      providerMock.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      serviceMock.when(SemanticModelMetaService::getInstance).thenReturn(service);
      assertions.run();
    }
  }
}
