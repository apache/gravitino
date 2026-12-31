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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.Map;
import java.util.Optional;
import javax.ws.rs.core.Response;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.SupportsSystemTable;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.exceptions.IllegalNameIdentifierException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.ServiceUnavailableException;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.AuthorizationMetadata;
import org.apache.gravitino.server.authorization.annotations.AuthorizationRequest;
import org.apache.gravitino.server.authorization.annotations.ExpressionCondition;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.web.filter.GravitinoInterceptionService;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.gravitino.utils.ThrowableFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

/**
 * Tests system-table authorization resolution across {@link LoadTableAuthorizationExecutor}, {@link
 * AlterTableAuthorizationExecutor}, {@link DropTableAuthorizationExecutor}, and {@link
 * GravitinoInterceptionService}.
 */
public class TestSystemTableAuthorizationExecutors {

  private static final String METALAKE = "metalake";
  private static final String CATALOG = "paimon_cat";
  private static final String SCHEMA = "db";

  private MockedStatic<GravitinoEnv> envStatic;
  private MockedStatic<GravitinoAuthorizerProvider> providerStatic;
  private MockedStatic<PrincipalUtils> principalStatic;
  private GravitinoAuthorizer authorizer;
  private CatalogManager catalogManager;
  private TableDispatcher internalTableDispatcher;

  private interface SystemCatalogOps extends CatalogOperations, SupportsSystemTable {}

  @BeforeEach
  void setUp() {
    authorizer = mock(GravitinoAuthorizer.class);
    GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
    when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);

    catalogManager = mock(CatalogManager.class);
    internalTableDispatcher = mock(TableDispatcher.class);
    GravitinoEnv env = mock(GravitinoEnv.class);
    when(env.catalogManager()).thenReturn(catalogManager);
    when(env.internalTableDispatcher()).thenReturn(internalTableDispatcher);

    envStatic = mockStatic(GravitinoEnv.class);
    envStatic.when(GravitinoEnv::getInstance).thenReturn(env);

    providerStatic = mockStatic(GravitinoAuthorizerProvider.class);
    providerStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);

    principalStatic = mockStatic(PrincipalUtils.class);
    principalStatic.when(PrincipalUtils::getCurrentPrincipal).thenReturn(new UserPrincipal("u"));
    principalStatic.when(PrincipalUtils::getCurrentUserName).thenReturn("u");
  }

  @AfterEach
  void tearDown() {
    principalStatic.close();
    providerStatic.close();
    envStatic.close();
  }

  @Test
  void testSystemTableAuthorizesAgainstBaseTableForLoadAlterDrop() throws Exception {
    NameIdentifier baseTable = NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, "g1");
    NameIdentifier sysTable = NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, "g1$files");
    SystemCatalogOps ops = mock(SystemCatalogOps.class);
    when(ops.resolveBaseTable(sysTable)).thenReturn(Optional.of(baseTable));
    stubCatalogOps(ops);

    Map<Entity.EntityType, NameIdentifier> context =
        Map.of(
            Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake(METALAKE),
            Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog(METALAKE, CATALOG),
            Entity.EntityType.SCHEMA, NameIdentifierUtil.ofSchema(METALAKE, CATALOG, SCHEMA),
            Entity.EntityType.TABLE, sysTable);

    // Table-level SELECT_TABLE on base table "g1" authorizes load of "g1$files".
    allowTablePrivilege(baseTable.name(), Privilege.Name.SELECT_TABLE);
    LoadTableAuthorizationExecutor loadExecutor =
        new LoadTableAuthorizationExecutor(
            new Parameter[0],
            new Object[0],
            AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION,
            context,
            Map.of(),
            Optional.of(Entity.EntityType.TABLE.name()),
            "",
            ExpressionCondition.NEVER,
            "");
    Assertions.assertTrue(loadExecutor.execute(new AuthorizationRequestContext()));

    // Without SELECT_TABLE on base table "g1" (e.g. DENY SELECT_TABLE), load of "g1$files" is
    // denied.
    allowTablePrivilege("other_table", Privilege.Name.SELECT_TABLE);
    Assertions.assertFalse(loadExecutor.execute(new AuthorizationRequestContext()));

    // Alter & Drop also resolve system table to base table.
    AlterTableAuthorizationExecutor alterExecutor =
        new AlterTableAuthorizationExecutor(
            AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION,
            context,
            Map.of(),
            Optional.of(Entity.EntityType.TABLE.name()));
    DropTableAuthorizationExecutor dropExecutor =
        new DropTableAuthorizationExecutor(
            AuthorizationExpressionConstants.DROP_TABLE_AUTHORIZATION_EXPRESSION,
            context,
            Map.of(),
            Optional.of(Entity.EntityType.TABLE.name()));

    allowTablePrivilege("other_table", Privilege.Name.MODIFY_TABLE);
    Assertions.assertFalse(alterExecutor.execute(new AuthorizationRequestContext()));
    Assertions.assertFalse(dropExecutor.execute(new AuthorizationRequestContext()));

    allowTablePrivilege(baseTable.name(), Privilege.Name.MODIFY_TABLE);
    Assertions.assertTrue(alterExecutor.execute(new AuthorizationRequestContext()));
    Assertions.assertFalse(dropExecutor.execute(new AuthorizationRequestContext()));

    // DROP_TABLE requires ownership on the resolved base table.
    doAnswer(
            call -> {
              MetadataObject obj = call.getArgument(2);
              return obj != null
                  && obj.type() == MetadataObject.Type.TABLE
                  && obj.name().equals(baseTable.name());
            })
        .when(authorizer)
        .isOwner(any(), any(), any(), any());
    Assertions.assertTrue(dropExecutor.execute(new AuthorizationRequestContext()));
  }

  @Test
  void testLoadSystemTableExistenceProbeUsesRequestedSystemTableIdentifier() throws Exception {
    NameIdentifier baseTable = NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, "g1");
    NameIdentifier sysTable = NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, "g1$ro");
    SystemCatalogOps ops = mock(SystemCatalogOps.class);
    when(ops.resolveBaseTable(sysTable)).thenReturn(Optional.of(baseTable));
    stubCatalogOps(ops);

    when(authorizer.authorize(any(), any(), any(), any(), any()))
        .thenAnswer(
            call -> {
              Privilege.Name privilege = call.getArgument(3);
              return privilege == Privilege.Name.USE_CATALOG
                  || privilege == Privilege.Name.USE_SCHEMA;
            });
    when(internalTableDispatcher.loadTable(sysTable))
        .thenThrow(new NoSuchTableException("System table not found"));

    Map<Entity.EntityType, NameIdentifier> context =
        Map.of(
            Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake(METALAKE),
            Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog(METALAKE, CATALOG),
            Entity.EntityType.SCHEMA, NameIdentifierUtil.ofSchema(METALAKE, CATALOG, SCHEMA),
            Entity.EntityType.TABLE, sysTable);

    LoadTableAuthorizationExecutor loadExecutor =
        new LoadTableAuthorizationExecutor(
            new Parameter[0],
            new Object[0],
            AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION,
            context,
            Map.of(),
            Optional.of(Entity.EntityType.TABLE.name()),
            "",
            ExpressionCondition.NEVER,
            "ANY_USE_CATALOG && ANY_USE_SCHEMA");

    Assertions.assertThrows(
        NoSuchTableException.class, () -> loadExecutor.execute(new AuthorizationRequestContext()));
    verify(internalTableDispatcher).loadTable(sysTable);
  }

  @Test
  void testOrdinaryAndDottedTableNamesNeverTouchCatalogManager() throws Exception {
    // Simulate a closed CatalogManager (matching the failure mode in full server test runs).
    when(catalogManager.doWithCatalog(any(), any()))
        .thenThrow(new IllegalStateException("CatalogManager is closed"));

    // 1. Ordinary table name without '$' must not touch CatalogManager.
    NameIdentifier ordinaryTable = NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, "orders");
    allowTablePrivilege(ordinaryTable.name(), Privilege.Name.SELECT_TABLE);
    LoadTableAuthorizationExecutor ordinaryExecutor =
        new LoadTableAuthorizationExecutor(
            new Parameter[0],
            new Object[0],
            AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION,
            Map.of(
                Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake(METALAKE),
                Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog(METALAKE, CATALOG),
                Entity.EntityType.SCHEMA, NameIdentifierUtil.ofSchema(METALAKE, CATALOG, SCHEMA),
                Entity.EntityType.TABLE, ordinaryTable),
            Map.of(),
            Optional.of(Entity.EntityType.TABLE.name()),
            "",
            ExpressionCondition.NEVER,
            "");
    Assertions.assertTrue(ordinaryExecutor.execute(new AuthorizationRequestContext()));
    verify(catalogManager, never()).doWithCatalog(any(), any());

    // 2. Dotted table name (even with '$') must fail identifier validation before touching
    // CatalogManager.
    for (String dottedName : new String[] {"sales.2024", "sales.2024$files"}) {
      NameIdentifier dottedTable =
          NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, dottedName);
      LoadTableAuthorizationExecutor dottedExecutor =
          new LoadTableAuthorizationExecutor(
              new Parameter[0],
              new Object[0],
              AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION,
              Map.of(
                  Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake(METALAKE),
                  Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog(METALAKE, CATALOG),
                  Entity.EntityType.SCHEMA, NameIdentifierUtil.ofSchema(METALAKE, CATALOG, SCHEMA),
                  Entity.EntityType.TABLE, dottedTable),
              Map.of(),
              Optional.of(Entity.EntityType.TABLE.name()),
              "",
              ExpressionCondition.NEVER,
              "");
      Assertions.assertThrows(
          IllegalNameIdentifierException.class,
          () -> dottedExecutor.execute(new AuthorizationRequestContext()));
    }
    verify(catalogManager, never()).doWithCatalog(any(), any());
  }

  @Test
  void testColdCatalogFailureDuringSystemTableLookupMapsToBadGatewayOrServiceUnavailable()
      throws Throwable {
    try (MockedStatic<AuthorizationUtils> authzUtils = mockStatic(AuthorizationUtils.class)) {
      authzUtils
          .when(() -> AuthorizationUtils.checkCurrentUser(any(), any(), any()))
          .thenAnswer(invocation -> null);

      Method method =
          DummyTableOps.class.getMethod(
              "loadTable", String.class, String.class, String.class, String.class);
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);

      // ConnectionFailedException -> 502 Bad Gateway
      doThrow(new ConnectionFailedException("Backend unreachable"))
          .when(catalogManager)
          .doWithCatalog(any(), any());
      MethodInvocation connInvocation = mock(MethodInvocation.class);
      when(connInvocation.getMethod()).thenReturn(method);
      when(connInvocation.getArguments())
          .thenReturn(new Object[] {METALAKE, CATALOG, SCHEMA, "g1$files"});
      Response connResp = (Response) interceptor.invoke(connInvocation);
      Assertions.assertEquals(Response.Status.BAD_GATEWAY.getStatusCode(), connResp.getStatus());
      Assertions.assertEquals(
          "Backend unreachable", ((ErrorResponse) connResp.getEntity()).getMessage());
      verify(connInvocation, never()).proceed();

      // ServiceUnavailableException -> 503 Service Unavailable
      doThrow(new ServiceUnavailableException("Backend temporarily unavailable"))
          .when(catalogManager)
          .doWithCatalog(any(), any());
      MethodInvocation unavailInvocation = mock(MethodInvocation.class);
      when(unavailInvocation.getMethod()).thenReturn(method);
      when(unavailInvocation.getArguments())
          .thenReturn(new Object[] {METALAKE, CATALOG, SCHEMA, "g1$files"});
      Response unavailResp = (Response) interceptor.invoke(unavailInvocation);
      Assertions.assertEquals(
          Response.Status.SERVICE_UNAVAILABLE.getStatusCode(), unavailResp.getStatus());
      Assertions.assertEquals(
          "Backend temporarily unavailable",
          ((ErrorResponse) unavailResp.getEntity()).getMessage());
      verify(unavailInvocation, never()).proceed();
    }
  }

  private void stubCatalogOps(CatalogOperations ops) {
    BaseCatalog<?> baseCatalog = mock(BaseCatalog.class);
    when(baseCatalog.ops()).thenReturn(ops);
    when(catalogManager.doWithCatalog(any(), any()))
        .thenAnswer(
            invocation -> {
              ThrowableFunction<BaseCatalog, ?> fn = invocation.getArgument(1);
              return fn.apply(baseCatalog);
            });
  }

  private void allowTablePrivilege(String tableName, Privilege.Name allowedPrivilege) {
    doAnswer(
            call -> {
              MetadataObject obj = call.getArgument(2);
              Privilege.Name privilege = call.getArgument(3);
              if (privilege == Privilege.Name.USE_CATALOG
                  || privilege == Privilege.Name.USE_SCHEMA) {
                return true;
              }
              return obj != null
                  && obj.type() == MetadataObject.Type.TABLE
                  && obj.name().equals(tableName)
                  && privilege == allowedPrivilege;
            })
        .when(authorizer)
        .authorize(any(), any(), any(), any(), any());
  }

  private static class DummyTableOps {
    @AuthorizationExpression(
        expression = AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION,
        accessMetadataType = MetadataObject.Type.TABLE)
    public Response loadTable(
        @AuthorizationMetadata(type = Entity.EntityType.METALAKE) String metalake,
        @AuthorizationMetadata(type = Entity.EntityType.CATALOG) String catalog,
        @AuthorizationMetadata(type = Entity.EntityType.SCHEMA) String schema,
        @AuthorizationMetadata(type = Entity.EntityType.TABLE)
            @AuthorizationRequest(type = AuthorizationRequest.RequestType.LOAD_TABLE)
            String table) {
      return Response.ok().build();
    }
  }
}
