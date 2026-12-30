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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.lang.reflect.Method;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.SupportsSystemTable;
import org.apache.gravitino.connector.SupportsTableLocationOverlap;
import org.apache.gravitino.dto.requests.TableCreateRequest;
import org.apache.gravitino.dto.requests.TableUpdateRequest;
import org.apache.gravitino.dto.requests.TableUpdatesRequest;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.annotations.ExpressionCondition;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.web.rest.TableOperations;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.gravitino.utils.ThrowableFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

/**
 * Tests table authorization executors for Iceberg location overlap checks through the Gravitino API
 * and Paimon system table base-table authorization.
 */
public class TestTableAuthorizationExecutors {

  private static final String METALAKE = "test_metalake";
  private static final String CATALOG = "test_catalog";
  private static final String SCHEMA = "test_schema";

  private static final String CREATE_TABLE_EXPR =
      "ANY(OWNER, METALAKE, CATALOG) || "
          + "SCHEMA_OWNER_WITH_USE_CATALOG || "
          + "ANY_USE_CATALOG && ANY_USE_SCHEMA && ANY_CREATE_TABLE";

  private GravitinoAuthorizer authorizer;
  private CatalogManager catalogManager;
  private TableDispatcher internalTableDispatcher;
  private MockedStatic<PrincipalUtils> principalUtils;
  private MockedStatic<GravitinoAuthorizerProvider> authorizerProvider;
  private MockedStatic<GravitinoEnv> gravitinoEnvStatic;

  @BeforeEach
  public void setUp() {
    authorizer = mock(GravitinoAuthorizer.class);
    GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
    GravitinoEnv env = mock(GravitinoEnv.class);
    catalogManager = mock(CatalogManager.class);
    internalTableDispatcher = mock(TableDispatcher.class);

    principalUtils = mockStatic(PrincipalUtils.class);
    authorizerProvider = mockStatic(GravitinoAuthorizerProvider.class);
    gravitinoEnvStatic = mockStatic(GravitinoEnv.class);

    principalUtils
        .when(PrincipalUtils::getCurrentPrincipal)
        .thenReturn(new UserPrincipal("tester"));
    principalUtils.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
    authorizerProvider.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
    when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);
    gravitinoEnvStatic.when(GravitinoEnv::getInstance).thenReturn(env);
    when(env.catalogManager()).thenReturn(catalogManager);
    when(env.internalTableDispatcher()).thenReturn(internalTableDispatcher);

    when(authorizer.deny(any(), any(), any(), any(), any())).thenReturn(false);
    when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(false);
  }

  @AfterEach
  public void tearDown() {
    gravitinoEnvStatic.close();
    authorizerProvider.close();
    principalUtils.close();
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testCreateTableChecksOverlappingLocationsForLocationAndWritePaths() throws Exception {
    NameIdentifier victim = NameIdentifierUtil.ofTable(METALAKE, CATALOG, "other_schema", "vic");
    CatalogOperations ops =
        mock(
            CatalogOperations.class,
            withSettings().extraInterfaces(SupportsTableLocationOverlap.class));
    when(((SupportsTableLocationOverlap) ops).findOverlappingTables(any(), any()))
        .thenReturn(List.of(victim));
    stubCatalogOps(ops);

    allow(Privilege.Name.USE_CATALOG, Privilege.Name.USE_SCHEMA, Privilege.Name.CREATE_TABLE);
    Method method =
        TableOperations.class.getMethod(
            "createTable", String.class, String.class, String.class, TableCreateRequest.class);

    for (Map<String, String> props :
        List.of(
            Map.of("location", "s3://bucket/vic"),
            Map.of("write.data.path", "s3://bucket/vic/data"),
            Map.of("write.metadata.path", "s3://bucket/vic/metadata"))) {
      TableCreateRequest request = mock(TableCreateRequest.class);
      when(request.getName()).thenReturn("copy");
      when(request.getProperties()).thenReturn(props);
      CreateTableAuthorizationExecutor executor =
          new CreateTableAuthorizationExecutor(
              CREATE_TABLE_EXPR,
              schemaContext(),
              Collections.emptyMap(),
              Optional.of(Entity.EntityType.SCHEMA.name()),
              method.getParameters(),
              new Object[] {METALAKE, CATALOG, SCHEMA, request});
      assertFalse(executor.execute(new AuthorizationRequestContext()));
    }

    // Granting SELECT_TABLE allows overlapping create
    allow(
        Privilege.Name.USE_CATALOG,
        Privilege.Name.USE_SCHEMA,
        Privilege.Name.CREATE_TABLE,
        Privilege.Name.SELECT_TABLE);
    TableCreateRequest allowedRequest = mock(TableCreateRequest.class);
    when(allowedRequest.getName()).thenReturn("copy");
    when(allowedRequest.getProperties()).thenReturn(Map.of("location", "s3://bucket/vic"));
    CreateTableAuthorizationExecutor allowedExecutor =
        new CreateTableAuthorizationExecutor(
            CREATE_TABLE_EXPR,
            schemaContext(),
            Collections.emptyMap(),
            Optional.of(Entity.EntityType.SCHEMA.name()),
            method.getParameters(),
            new Object[] {METALAKE, CATALOG, SCHEMA, allowedRequest});
    assertTrue(allowedExecutor.execute(new AuthorizationRequestContext()));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testAlterTableChecksOverlappingWritePathsIncludingRepeatedKeys() throws Exception {
    NameIdentifier victim = NameIdentifierUtil.ofTable(METALAKE, CATALOG, "other_schema", "vic");
    CatalogOperations ops =
        mock(
            CatalogOperations.class,
            withSettings().extraInterfaces(SupportsTableLocationOverlap.class));
    when(((SupportsTableLocationOverlap) ops).findOverlappingTables(any(), any()))
        .thenAnswer(
            inv -> {
              Map<String, String> props = inv.getArgument(1);
              return props.values().stream().anyMatch(v -> v.contains("/vic"))
                  ? List.of(victim)
                  : Collections.emptyList();
            });
    stubCatalogOps(ops);

    allowModifyOwnTableOnly("copy");
    Method method =
        TableOperations.class.getMethod(
            "alterTable",
            String.class,
            String.class,
            String.class,
            String.class,
            TableUpdatesRequest.class);

    // Even when a second update overwrites the same key, the first batch is still checked
    TableUpdatesRequest request =
        new TableUpdatesRequest(
            List.of(
                new TableUpdateRequest.SetTablePropertyRequest(
                    "write.data.path", "s3://bucket/vic/data"),
                new TableUpdateRequest.SetTablePropertyRequest(
                    "write.data.path", "s3://bucket/own/data")));
    AlterTableAuthorizationExecutor executor =
        new AlterTableAuthorizationExecutor(
            AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION,
            tableContext("copy"),
            Collections.emptyMap(),
            Optional.of(Entity.EntityType.TABLE.name()),
            method.getParameters(),
            new Object[] {METALAKE, CATALOG, SCHEMA, "copy", request});
    assertFalse(executor.execute(new AuthorizationRequestContext()));

    // Non-overlapping update passes
    TableUpdatesRequest safeRequest =
        new TableUpdatesRequest(
            List.of(
                new TableUpdateRequest.SetTablePropertyRequest(
                    "write.metadata.path", "s3://bucket/own/metadata")));
    AlterTableAuthorizationExecutor safeExecutor =
        new AlterTableAuthorizationExecutor(
            AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION,
            tableContext("copy"),
            Collections.emptyMap(),
            Optional.of(Entity.EntityType.TABLE.name()),
            method.getParameters(),
            new Object[] {METALAKE, CATALOG, SCHEMA, "copy", safeRequest});
    assertTrue(safeExecutor.execute(new AuthorizationRequestContext()));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testPaimonSystemTableDenyOnBaseTableBlocksSystemTables() throws Exception {
    stubSystemTableCatalog();
    // Schema-level SELECT_TABLE allowed, but table-level DENY SELECT_TABLE on base table "g4"
    allow(Privilege.Name.USE_CATALOG, Privilege.Name.USE_SCHEMA, Privilege.Name.SELECT_TABLE);
    doAnswer(
            inv -> {
              MetadataObject obj = inv.getArgument(2);
              Privilege.Name priv = inv.getArgument(3);
              return priv == Privilege.Name.SELECT_TABLE
                  && obj != null
                  && obj.type() == MetadataObject.Type.TABLE
                  && "g4".equals(obj.name());
            })
        .when(authorizer)
        .deny(any(), any(), any(), any(), any());

    Method loadMethod =
        TableOperations.class.getMethod(
            "loadTable", String.class, String.class, String.class, String.class, String.class);

    for (String sysTable :
        List.of("g4$files", "g4$schemas", "g4$snapshots", "g4$ro", "g4$audit_log", "g4$binlog")) {
      LoadTableAuthorizationExecutor executor =
          new LoadTableAuthorizationExecutor(
              loadMethod.getParameters(),
              new Object[] {METALAKE, CATALOG, SCHEMA, sysTable, null},
              AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION,
              tableContext(sysTable),
              Collections.emptyMap(),
              Optional.of(Entity.EntityType.TABLE.name()),
              AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION,
              ExpressionCondition.REQUIRED_MODIFY_PRIVILEGES,
              AuthorizationExpressionConstants.PROBE_TABLE_LIKE_AUTHORIZATION_EXPRESSION);
      assertFalse(executor.execute(new AuthorizationRequestContext()), sysTable);
    }
    verify(internalTableDispatcher, never()).loadTable(any());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testPaimonSystemTableInheritsBaseTableGrantAndProbesSystemTableName()
      throws Exception {
    stubSystemTableCatalog();
    // Table-level SELECT_TABLE granted ONLY on base table "g1" (not on schema or "g1$snapshots")
    doAnswer(
            inv -> {
              MetadataObject obj = inv.getArgument(2);
              Privilege.Name priv = inv.getArgument(3);
              if (priv == Privilege.Name.USE_CATALOG || priv == Privilege.Name.USE_SCHEMA) {
                return true;
              }
              return priv == Privilege.Name.SELECT_TABLE
                  && obj != null
                  && obj.type() == MetadataObject.Type.TABLE
                  && "g1".equals(obj.name());
            })
        .when(authorizer)
        .authorize(any(), any(), any(), any(), any());

    Method loadMethod =
        TableOperations.class.getMethod(
            "loadTable", String.class, String.class, String.class, String.class, String.class);

    for (String sysTable : List.of("g1$snapshots", "g1$files", "g1$ro", "g1$audit_log")) {
      LoadTableAuthorizationExecutor executor =
          new LoadTableAuthorizationExecutor(
              loadMethod.getParameters(),
              new Object[] {METALAKE, CATALOG, SCHEMA, sysTable, null},
              AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION,
              tableContext(sysTable),
              Collections.emptyMap(),
              Optional.of(Entity.EntityType.TABLE.name()),
              AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION,
              ExpressionCondition.REQUIRED_MODIFY_PRIVILEGES,
              AuthorizationExpressionConstants.PROBE_TABLE_LIKE_AUTHORIZATION_EXPRESSION);
      assertTrue(executor.execute(new AuthorizationRequestContext()), sysTable);
    }

    // User with CREATE_TABLE on schema probing g1$audit_log (exists -> 403) and missing$files (404)
    allow(Privilege.Name.USE_CATALOG, Privilege.Name.USE_SCHEMA, Privilege.Name.CREATE_TABLE);
    NameIdentifier existingSys =
        NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, "g1$audit_log");
    NameIdentifier missingSys =
        NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, "missing$files");
    when(internalTableDispatcher.loadTable(existingSys)).thenReturn(mock(Table.class));
    when(internalTableDispatcher.loadTable(missingSys))
        .thenThrow(new NoSuchTableException("missing"));

    LoadTableAuthorizationExecutor probeExisting =
        new LoadTableAuthorizationExecutor(
            loadMethod.getParameters(),
            new Object[] {METALAKE, CATALOG, SCHEMA, "g1$audit_log", null},
            AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION,
            tableContext("g1$audit_log"),
            Collections.emptyMap(),
            Optional.of(Entity.EntityType.TABLE.name()),
            AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION,
            ExpressionCondition.REQUIRED_MODIFY_PRIVILEGES,
            AuthorizationExpressionConstants.PROBE_TABLE_LIKE_AUTHORIZATION_EXPRESSION);
    assertFalse(probeExisting.execute(new AuthorizationRequestContext()));
    verify(internalTableDispatcher).loadTable(existingSys);

    LoadTableAuthorizationExecutor probeMissing =
        new LoadTableAuthorizationExecutor(
            loadMethod.getParameters(),
            new Object[] {METALAKE, CATALOG, SCHEMA, "missing$files", null},
            AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION,
            tableContext("missing$files"),
            Collections.emptyMap(),
            Optional.of(Entity.EntityType.TABLE.name()),
            AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION,
            ExpressionCondition.REQUIRED_MODIFY_PRIVILEGES,
            AuthorizationExpressionConstants.PROBE_TABLE_LIKE_AUTHORIZATION_EXPRESSION);
    assertThrows(
        NoSuchTableException.class, () -> probeMissing.execute(new AuthorizationRequestContext()));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testDropAndCredentialExecutorsResolveSystemTableToBaseTable() throws Exception {
    stubSystemTableCatalog();
    allow(Privilege.Name.USE_CATALOG, Privilege.Name.USE_SCHEMA, Privilege.Name.SELECT_TABLE);
    doAnswer(
            inv -> {
              MetadataObject obj = inv.getArgument(2);
              return obj != null
                  && obj.type() == MetadataObject.Type.TABLE
                  && "g4".equals(obj.name());
            })
        .when(authorizer)
        .deny(any(), any(), any(), any(), any());

    DropTableAuthorizationExecutor dropExecutor =
        new DropTableAuthorizationExecutor(
            AuthorizationExpressionConstants.DROP_TABLE_AUTHORIZATION_EXPRESSION,
            tableContext("g4$files"),
            Collections.emptyMap(),
            Optional.of(Entity.EntityType.TABLE.name()));
    assertFalse(dropExecutor.execute(new AuthorizationRequestContext()));

    CredentialAuthorizationExecutor credExecutor =
        new CredentialAuthorizationExecutor(
            AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION,
            tableContext("g4$files"),
            Collections.emptyMap(),
            Optional.of(Entity.EntityType.TABLE.name()),
            "",
            ExpressionCondition.NEVER);
    assertFalse(credExecutor.execute(new AuthorizationRequestContext()));
  }

  @SuppressWarnings("unchecked")
  private void stubSystemTableCatalog() throws Exception {
    CatalogOperations ops =
        mock(CatalogOperations.class, withSettings().extraInterfaces(SupportsSystemTable.class));
    when(((SupportsSystemTable) ops).resolveBaseTable(any()))
        .thenAnswer(
            inv -> {
              NameIdentifier ident = inv.getArgument(0);
              int idx = ident.name().indexOf('$');
              if (idx > 0) {
                return Optional.of(
                    NameIdentifier.of(ident.namespace(), ident.name().substring(0, idx)));
              }
              return Optional.empty();
            });
    stubCatalogOps(ops);
  }

  @SuppressWarnings("unchecked")
  private void stubCatalogOps(CatalogOperations ops) throws Exception {
    BaseCatalog<?> catalog = mock(BaseCatalog.class);
    when(catalog.ops()).thenReturn(ops);
    doAnswer(inv -> ((ThrowableFunction<BaseCatalog<?>, Object>) inv.getArgument(1)).apply(catalog))
        .when(catalogManager)
        .doWithCatalog(any(), any());
  }

  private Map<Entity.EntityType, NameIdentifier> schemaContext() {
    Map<Entity.EntityType, NameIdentifier> map = new HashMap<>();
    map.put(Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake(METALAKE));
    map.put(Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog(METALAKE, CATALOG));
    map.put(Entity.EntityType.SCHEMA, NameIdentifierUtil.ofSchema(METALAKE, CATALOG, SCHEMA));
    return map;
  }

  private Map<Entity.EntityType, NameIdentifier> tableContext(String tableName) {
    Map<Entity.EntityType, NameIdentifier> map = schemaContext();
    map.put(
        Entity.EntityType.TABLE, NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, tableName));
    return map;
  }

  private void allow(Privilege.Name... privileges) {
    Set<Privilege.Name> allowed = Set.of(privileges);
    doAnswer(inv -> allowed.contains(inv.getArgument(3)))
        .when(authorizer)
        .authorize(any(), any(), any(), any(), any());
  }

  private void allowModifyOwnTableOnly(String ownTable) {
    doAnswer(
            inv -> {
              Privilege.Name priv = inv.getArgument(3);
              if (priv == Privilege.Name.USE_CATALOG || priv == Privilege.Name.USE_SCHEMA) {
                return true;
              }
              MetadataObject obj = inv.getArgument(2);
              return priv == Privilege.Name.MODIFY_TABLE
                  && obj != null
                  && obj.type() == MetadataObject.Type.TABLE
                  && ownTable.equals(obj.name());
            })
        .when(authorizer)
        .authorize(any(), any(), any(), any(), any());
  }
}
