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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.ViewDispatcher;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.annotations.AuthorizationRequest;
import org.apache.gravitino.server.authorization.annotations.ExpressionCondition;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

public class TestLoadTableAuthorizationExecutor {
  private static final String PRIMARY_EXPRESSION =
      AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION;
  private static final String SECONDARY_EXPRESSION =
      AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION;

  @Test
  public void testUsesSecondaryExpressionForRequiredModifyPrivilege() throws Exception {
    LoadTableAuthorizationExecutor executor =
        createExecutor(
            "SELECT_TABLE, MODIFY_TABLE", ExpressionCondition.REQUIRED_MODIFY_PRIVILEGES);

    assertEquals(SECONDARY_EXPRESSION, expression(executor));
  }

  @Test
  public void testUsesPrimaryExpressionWhenConditionNever() throws Exception {
    LoadTableAuthorizationExecutor executor =
        createExecutor("MODIFY_TABLE", ExpressionCondition.NEVER);

    assertEquals(PRIMARY_EXPRESSION, expression(executor));
  }

  @Test
  public void testUsesPrimaryExpressionWithoutModifyPrivilege() throws Exception {
    LoadTableAuthorizationExecutor executor =
        createExecutor("SELECT_TABLE", ExpressionCondition.REQUIRED_MODIFY_PRIVILEGES);

    assertEquals(PRIMARY_EXPRESSION, expression(executor));
  }

  @Test
  public void testExistenceProbeUsesInternalTableDispatcher() throws Exception {
    Method method = TestOperations.class.getMethod("loadTable", String.class);
    NameIdentifier tableIdentifier = NameIdentifier.of("metalake", "catalog", "schema", "table");
    LoadTableAuthorizationExecutor executor =
        new LoadTableAuthorizationExecutor(
            method.getParameters(),
            new Object[] {"SELECT_TABLE"},
            PRIMARY_EXPRESSION,
            Map.of(Entity.EntityType.TABLE, tableIdentifier),
            Collections.emptyMap(),
            Optional.empty(),
            SECONDARY_EXPRESSION,
            ExpressionCondition.NEVER,
            AuthorizationExpressionConstants.PROBE_TABLE_LIKE_AUTHORIZATION_EXPRESSION);

    AuthorizationExpressionEvaluator primaryEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    AuthorizationExpressionEvaluator existenceEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(primaryEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(false);
    when(existenceEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(true);
    executor.authorizationExpressionEvaluator = primaryEvaluator;
    FieldUtils.writeField(executor, "allowCheckExistenceEvaluator", existenceEvaluator, true);

    GravitinoEnv env = mock(GravitinoEnv.class);
    TableDispatcher internalTableDispatcher = mock(TableDispatcher.class);
    when(env.internalTableDispatcher()).thenReturn(internalTableDispatcher);
    when(internalTableDispatcher.loadTable(tableIdentifier))
        .thenThrow(new NoSuchTableException("Table is absent"));

    try (MockedStatic<GravitinoEnv> mockedEnv = mockStatic(GravitinoEnv.class)) {
      mockedEnv.when(GravitinoEnv::getInstance).thenReturn(env);
      assertThrows(
          NoSuchTableException.class, () -> executor.execute(new AuthorizationRequestContext()));
      doReturn(mock(Table.class)).when(internalTableDispatcher).loadTable(tableIdentifier);
      assertFalse(executor.execute(new AuthorizationRequestContext()));
      IllegalStateException failure = new IllegalStateException("Table backend unavailable");
      doThrow(failure).when(internalTableDispatcher).loadTable(tableIdentifier);
      assertSame(
          failure,
          assertThrows(
              IllegalStateException.class,
              () -> executor.execute(new AuthorizationRequestContext())));
      verify(internalTableDispatcher, times(3)).loadTable(tableIdentifier);
      reset(internalTableDispatcher);
      when(existenceEvaluator.evaluate(anyMap(), anyMap(), any(), any())).thenReturn(false);
      assertFalse(executor.execute(new AuthorizationRequestContext()));
      verifyNoInteractions(internalTableDispatcher);
      when(primaryEvaluator.evaluate(anyMap(), anyMap(), any(), any())).thenReturn(true);
      assertTrue(executor.execute(new AuthorizationRequestContext()));
      verifyNoInteractions(internalTableDispatcher);
    }
  }

  @Test
  public void testVisibleViewReturnsNotFoundWithoutProbingTables() throws Exception {
    Method method = TestOperations.class.getMethod("loadTable", String.class);
    NameIdentifier viewIdent = NameIdentifierUtil.ofTable("metalake", "catalog", "schema", "v1");
    NameIdentifier secretTableIdent =
        NameIdentifierUtil.ofTable("metalake", "catalog", "schema", "t_secret");
    NameIdentifier missingIdent =
        NameIdentifierUtil.ofTable("metalake", "catalog", "schema", "ghost");

    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
    when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);

    // Caller has USE_CATALOG, USE_SCHEMA, and schema-level SELECT_VIEW, but no table privileges
    // and no PROBE_TABLE_LIKE.
    doAnswer(
            call -> {
              Privilege.Name privilege = call.getArgument(3);
              return privilege == Privilege.Name.USE_CATALOG
                  || privilege == Privilege.Name.USE_SCHEMA
                  || privilege == Privilege.Name.SELECT_VIEW;
            })
        .when(authorizer)
        .authorize(any(), any(), any(), any(), any());

    GravitinoEnv env = mock(GravitinoEnv.class);
    TableDispatcher internalTableDispatcher = mock(TableDispatcher.class);
    ViewDispatcher internalViewDispatcher = mock(ViewDispatcher.class);
    when(env.internalTableDispatcher()).thenReturn(internalTableDispatcher);
    when(env.internalViewDispatcher()).thenReturn(internalViewDispatcher);
    when(internalViewDispatcher.viewExists(viewIdent)).thenReturn(true);
    when(internalViewDispatcher.viewExists(secretTableIdent)).thenReturn(false);
    when(internalViewDispatcher.viewExists(missingIdent)).thenReturn(false);

    try (MockedStatic<GravitinoEnv> mockedEnv = mockStatic(GravitinoEnv.class);
        MockedStatic<GravitinoAuthorizerProvider> mockedProvider =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<PrincipalUtils> mockedPrincipal = mockStatic(PrincipalUtils.class)) {
      mockedEnv.when(GravitinoEnv::getInstance).thenReturn(env);
      mockedProvider.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      mockedPrincipal
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("viewer"));
      mockedPrincipal.when(PrincipalUtils::getCurrentUserName).thenReturn("viewer");

      // Existing visible view -> NoSuchTableException (HTTP 404) so connector falls back to
      // loadView.
      LoadTableAuthorizationExecutor viewExecutor =
          newExecutorWithContext(method, viewIdent, "SELECT_TABLE");
      assertThrows(
          NoSuchTableException.class,
          () -> viewExecutor.execute(new AuthorizationRequestContext()));

      // Existing table and absent name BOTH return false (HTTP 403) without probing tables.
      LoadTableAuthorizationExecutor tableExecutor =
          newExecutorWithContext(method, secretTableIdent, "SELECT_TABLE");
      assertFalse(tableExecutor.execute(new AuthorizationRequestContext()));
      LoadTableAuthorizationExecutor missingExecutor =
          newExecutorWithContext(method, missingIdent, "SELECT_TABLE");
      assertFalse(missingExecutor.execute(new AuthorizationRequestContext()));
      verifyNoInteractions(internalTableDispatcher);
    }
  }

  @Test
  public void testViewOwnerReturnsNotFoundAndUnauthorizedUserNeverChecksView() throws Exception {
    Method method = TestOperations.class.getMethod("loadTable", String.class);
    NameIdentifier ownedViewIdent =
        NameIdentifierUtil.ofTable("metalake", "catalog", "schema", "own1");
    NameIdentifier otherViewIdent =
        NameIdentifierUtil.ofTable("metalake", "catalog", "schema", "other_view");

    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
    when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);

    // Caller only has USE_CATALOG, USE_SCHEMA, and owns VIEW "own1".
    doAnswer(
            call -> {
              Privilege.Name privilege = call.getArgument(3);
              return privilege == Privilege.Name.USE_CATALOG
                  || privilege == Privilege.Name.USE_SCHEMA;
            })
        .when(authorizer)
        .authorize(any(), any(), any(), any(), any());
    doAnswer(
            call -> {
              MetadataObject object = call.getArgument(2);
              return object != null
                  && object.type() == MetadataObject.Type.VIEW
                  && "own1".equals(object.name());
            })
        .when(authorizer)
        .isOwner(any(), any(), any(), any());

    GravitinoEnv env = mock(GravitinoEnv.class);
    TableDispatcher internalTableDispatcher = mock(TableDispatcher.class);
    ViewDispatcher internalViewDispatcher = mock(ViewDispatcher.class);
    when(env.internalTableDispatcher()).thenReturn(internalTableDispatcher);
    when(env.internalViewDispatcher()).thenReturn(internalViewDispatcher);
    when(internalViewDispatcher.viewExists(ownedViewIdent)).thenReturn(true);
    when(internalViewDispatcher.viewExists(otherViewIdent)).thenReturn(true);

    try (MockedStatic<GravitinoEnv> mockedEnv = mockStatic(GravitinoEnv.class);
        MockedStatic<GravitinoAuthorizerProvider> mockedProvider =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<PrincipalUtils> mockedPrincipal = mockStatic(PrincipalUtils.class)) {
      mockedEnv.when(GravitinoEnv::getInstance).thenReturn(env);
      mockedProvider.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      mockedPrincipal
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("view_owner"));
      mockedPrincipal.when(PrincipalUtils::getCurrentUserName).thenReturn("view_owner");

      // View owner gets 404 on loadTable so Spark/Flink falls back to loadView.
      LoadTableAuthorizationExecutor ownedExecutor =
          newExecutorWithContext(method, ownedViewIdent, "SELECT_TABLE");
      assertThrows(
          NoSuchTableException.class,
          () -> ownedExecutor.execute(new AuthorizationRequestContext()));

      // Caller cannot see other_view -> returns 403 and never calls viewExists(other_view).
      LoadTableAuthorizationExecutor otherExecutor =
          newExecutorWithContext(method, otherViewIdent, "SELECT_TABLE");
      assertFalse(otherExecutor.execute(new AuthorizationRequestContext()));
      verify(internalViewDispatcher, never()).viewExists(otherViewIdent);

      // Catalog not supporting views preserves primary 403 denial.
      when(internalViewDispatcher.viewExists(ownedViewIdent))
          .thenThrow(new UnsupportedOperationException("Catalog does not support views"));
      assertFalse(ownedExecutor.execute(new AuthorizationRequestContext()));
      verifyNoInteractions(internalTableDispatcher);
    }
  }

  private static LoadTableAuthorizationExecutor newExecutorWithContext(
      Method method, NameIdentifier tableIdent, String privileges) {
    Map<Entity.EntityType, NameIdentifier> context =
        Map.of(
            Entity.EntityType.METALAKE,
            NameIdentifierUtil.ofMetalake(tableIdent.namespace().level(0)),
            Entity.EntityType.CATALOG,
            NameIdentifierUtil.getCatalogIdentifier(tableIdent),
            Entity.EntityType.SCHEMA,
            NameIdentifierUtil.getSchemaIdentifier(tableIdent),
            Entity.EntityType.TABLE,
            tableIdent);
    return new LoadTableAuthorizationExecutor(
        method.getParameters(),
        new Object[] {privileges},
        PRIMARY_EXPRESSION,
        context,
        Collections.emptyMap(),
        Optional.of(Entity.EntityType.TABLE.name()),
        SECONDARY_EXPRESSION,
        ExpressionCondition.REQUIRED_MODIFY_PRIVILEGES,
        AuthorizationExpressionConstants.PROBE_TABLE_LIKE_AUTHORIZATION_EXPRESSION);
  }

  private static LoadTableAuthorizationExecutor createExecutor(
      String privileges, ExpressionCondition condition) throws Exception {
    Method method = TestOperations.class.getMethod("loadTable", String.class);
    return new LoadTableAuthorizationExecutor(
        method.getParameters(),
        new Object[] {privileges},
        PRIMARY_EXPRESSION,
        Collections.<Entity.EntityType, NameIdentifier>emptyMap(),
        Collections.emptyMap(),
        Optional.empty(),
        SECONDARY_EXPRESSION,
        condition,
        "");
  }

  private static String expression(LoadTableAuthorizationExecutor executor) throws Exception {
    Field expressionField = CommonAuthorizerExecutor.class.getDeclaredField("expression");
    expressionField.setAccessible(true);
    return (String) expressionField.get(executor);
  }

  @SuppressWarnings("unused")
  public static class TestOperations {
    public void loadTable(
        @AuthorizationRequest(type = AuthorizationRequest.RequestType.LOAD_TABLE)
            String privileges) {}
  }
}
