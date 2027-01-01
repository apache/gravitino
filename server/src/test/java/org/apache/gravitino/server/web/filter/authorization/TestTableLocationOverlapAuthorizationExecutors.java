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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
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
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.SupportsTableLocationOverlap;
import org.apache.gravitino.dto.requests.TableCreateRequest;
import org.apache.gravitino.dto.requests.TableUpdateRequest;
import org.apache.gravitino.dto.requests.TableUpdatesRequest;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.annotations.AuthorizationRequest;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.gravitino.utils.ThrowableFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

/**
 * Tests for {@link CreateTableAuthorizationExecutor} and {@link AlterTableAuthorizationExecutor}.
 */
public class TestTableLocationOverlapAuthorizationExecutors {

  private static final String METALAKE = "metalake";
  private static final String CATALOG = "iceberg_cat";
  private static final String SCHEMA = "db";

  private MockedStatic<GravitinoEnv> envStatic;
  private MockedStatic<GravitinoAuthorizerProvider> providerStatic;
  private MockedStatic<PrincipalUtils> principalStatic;
  private GravitinoAuthorizer authorizer;
  private CatalogManager catalogManager;

  private interface OverlapCatalogOps extends CatalogOperations, SupportsTableLocationOverlap {}

  @BeforeEach
  void setUp() {
    authorizer = mock(GravitinoAuthorizer.class);
    GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
    when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);

    catalogManager = mock(CatalogManager.class);
    GravitinoEnv env = mock(GravitinoEnv.class);
    when(env.catalogManager()).thenReturn(catalogManager);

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
  void testCreateTableAuthorizesOverlappingLocations() throws Exception {
    NameIdentifier victim = NameIdentifierUtil.ofTable(METALAKE, CATALOG, "other_db", "vic");
    OverlapCatalogOps ops = mock(OverlapCatalogOps.class);
    NameIdentifier target = NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, "copy");
    Map<String, String> props = Map.of("location", "s3://bucket/warehouse/other_db/vic");
    when(ops.findOverlappingTables(eq(target), eq(List.of(props)))).thenReturn(List.of(victim));
    stubCatalogOps(ops);

    allowSchemaPrivileges(Set.of(Privilege.Name.CREATE_TABLE));

    Method method = DummyOps.class.getMethod("createTable", TableCreateRequest.class);
    TableCreateRequest request = mock(TableCreateRequest.class);
    when(request.getName()).thenReturn("copy");
    when(request.getProperties()).thenReturn(props);

    Map<Entity.EntityType, NameIdentifier> context =
        Map.of(
            Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake(METALAKE),
            Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog(METALAKE, CATALOG),
            Entity.EntityType.SCHEMA, NameIdentifierUtil.ofSchema(METALAKE, CATALOG, SCHEMA));

    CreateTableAuthorizationExecutor executor =
        new CreateTableAuthorizationExecutor(
            AuthorizationExpressionConstants.CREATE_TABLE_AUTHORIZATION_EXPRESSION,
            context,
            Map.of(),
            Optional.of(Entity.EntityType.SCHEMA.name()),
            method.getParameters(),
            new Object[] {request});

    // Denied because caller cannot read the overlapping victim table.
    Assertions.assertFalse(executor.execute(new AuthorizationRequestContext()));

    // Allowed once caller can read the overlapping victim table.
    allowTablePrivilege(victim.name(), Privilege.Name.SELECT_TABLE);
    Assertions.assertTrue(executor.execute(new AuthorizationRequestContext()));
  }

  @Test
  void testCreateTableSkipsOverlapCheckWhenDestinationDenied() throws Exception {
    OverlapCatalogOps ops = mock(OverlapCatalogOps.class);
    stubCatalogOps(ops);

    Method method = DummyOps.class.getMethod("createTable", TableCreateRequest.class);
    TableCreateRequest request = mock(TableCreateRequest.class);
    when(request.getName()).thenReturn("copy");
    when(request.getProperties()).thenReturn(Map.of("location", "s3://bucket/warehouse/db/vic"));

    Map<Entity.EntityType, NameIdentifier> context =
        Map.of(
            Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake(METALAKE),
            Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog(METALAKE, CATALOG),
            Entity.EntityType.SCHEMA, NameIdentifierUtil.ofSchema(METALAKE, CATALOG, SCHEMA));

    CreateTableAuthorizationExecutor executor =
        new CreateTableAuthorizationExecutor(
            AuthorizationExpressionConstants.CREATE_TABLE_AUTHORIZATION_EXPRESSION,
            context,
            Map.of(),
            Optional.of(Entity.EntityType.SCHEMA.name()),
            method.getParameters(),
            new Object[] {request});

    Assertions.assertFalse(executor.execute(new AuthorizationRequestContext()));
    verify(catalogManager, never()).doWithCatalog(any(), any());
  }

  @Test
  void testAlterTableAuthorizesOverlappingWritePathsInSingleDiscoveryPass() throws Exception {
    NameIdentifier target = NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, "copy");
    NameIdentifier victim = NameIdentifierUtil.ofTable(METALAKE, CATALOG, "other_db", "vic");
    OverlapCatalogOps ops = mock(OverlapCatalogOps.class);
    List<Map<String, String>> expectedBatches =
        List.of(
            Map.of(
                "write.data.path", "s3://bucket/other_db/vic/data",
                "write.metadata.path", "s3://bucket/other_db/vic/metadata"),
            Map.of("write.data.path", "s3://bucket/other_db/vic/data2"));
    when(ops.findOverlappingTables(eq(target), eq(expectedBatches))).thenReturn(List.of(victim));
    stubCatalogOps(ops);

    allowSchemaPrivileges(Set.of());
    allowTablePrivilege(target.name(), Privilege.Name.MODIFY_TABLE);

    Method method = DummyOps.class.getMethod("alterTable", TableUpdatesRequest.class);
    TableUpdatesRequest request =
        new TableUpdatesRequest(
            List.of(
                new TableUpdateRequest.SetTablePropertyRequest(
                    "write.data.path", "s3://bucket/other_db/vic/data"),
                new TableUpdateRequest.SetTablePropertyRequest(
                    "write.metadata.path", "s3://bucket/other_db/vic/metadata"),
                new TableUpdateRequest.SetTablePropertyRequest(
                    "write.data.path", "s3://bucket/other_db/vic/data2")));

    Map<Entity.EntityType, NameIdentifier> context =
        Map.of(
            Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake(METALAKE),
            Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog(METALAKE, CATALOG),
            Entity.EntityType.SCHEMA, NameIdentifierUtil.ofSchema(METALAKE, CATALOG, SCHEMA),
            Entity.EntityType.TABLE, target);

    AlterTableAuthorizationExecutor executor =
        new AlterTableAuthorizationExecutor(
            AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION,
            context,
            Map.of(),
            Optional.of(Entity.EntityType.TABLE.name()),
            method.getParameters(),
            new Object[] {request});

    // Denied because caller cannot read the overlapping victim table.
    Assertions.assertFalse(executor.execute(new AuthorizationRequestContext()));
    verify(ops, times(1)).findOverlappingTables(eq(target), eq(expectedBatches));

    // Allowed once caller can read the overlapping victim table.
    allowTablePrivilege(victim.name(), Privilege.Name.SELECT_TABLE);
    Assertions.assertTrue(executor.execute(new AuthorizationRequestContext()));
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

  private void allowSchemaPrivileges(Set<Privilege.Name> extra) {
    doAnswer(
            call -> {
              Privilege.Name privilege = call.getArgument(3);
              return privilege == Privilege.Name.USE_CATALOG
                  || privilege == Privilege.Name.USE_SCHEMA
                  || extra.contains(privilege);
            })
        .when(authorizer)
        .authorize(any(), any(), any(), any(), any());
  }

  private void allowTablePrivilege(String tableName, Privilege.Name allowedPrivilege) {
    doAnswer(
            call -> {
              MetadataObject obj = call.getArgument(2);
              Privilege.Name privilege = call.getArgument(3);
              if (privilege == Privilege.Name.USE_CATALOG
                  || privilege == Privilege.Name.USE_SCHEMA
                  || privilege == Privilege.Name.CREATE_TABLE) {
                return true;
              }
              if (obj != null && obj.type() == MetadataObject.Type.TABLE) {
                if (obj.name().equals("copy") && privilege == Privilege.Name.MODIFY_TABLE) {
                  return true;
                }
                if (obj.name().equals(tableName) && privilege == allowedPrivilege) {
                  return true;
                }
              }
              return false;
            })
        .when(authorizer)
        .authorize(any(), any(), any(), any(), any());
  }

  private static class DummyOps {
    public void createTable(
        @AuthorizationRequest(type = AuthorizationRequest.RequestType.CREATE_TABLE)
            TableCreateRequest request) {}

    public void alterTable(
        @AuthorizationRequest(type = AuthorizationRequest.RequestType.ALTER_TABLE)
            TableUpdatesRequest request) {}
  }
}
