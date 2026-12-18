/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *  http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.gravitino.server.authorization;

import static org.apache.gravitino.server.authorization.PrincipalListTestUtils.principalIdentifiers;
import static org.apache.gravitino.server.authorization.PrincipalListTestUtils.principalListExpression;
import static org.apache.gravitino.server.authorization.PrincipalListTestUtils.principalManagementPrivilege;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.stream.IntStream;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AccessControlDispatcher;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.SchemaDispatcher;
import org.apache.gravitino.dto.tag.MetadataObjectDTO;
import org.apache.gravitino.exceptions.IllegalNameIdentifierException;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;

/** Test of {@link MetadataAuthzHelper} */
public class TestMetadataAuthzHelper {

  private static MockedStatic<GravitinoEnv> mockedStaticGravitinoEnv;
  private static GravitinoEnv gravitinoEnv;

  @BeforeAll
  public static void setup() {
    mockedStaticGravitinoEnv = mockStatic(GravitinoEnv.class);
    gravitinoEnv = mock(GravitinoEnv.class);
    mockedStaticGravitinoEnv.when(GravitinoEnv::getInstance).thenReturn(gravitinoEnv);
    Config configMock = mock(Config.class);
    when(gravitinoEnv.config()).thenReturn(configMock);
    when(configMock.get(eq(Configs.ENABLE_AUTHORIZATION))).thenReturn(true);
  }

  @AfterAll
  public static void stop() {
    if (mockedStaticGravitinoEnv != null) {
      mockedStaticGravitinoEnv.close();
    }
  }

  @Test
  public void testFilterByExpression() {
    makeCompletableFutureUseCurrentThread();
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(new MockGravitinoAuthorizer());
      NameIdentifier[] nameIdentifiers = new NameIdentifier[3];
      nameIdentifiers[0] = NameIdentifierUtil.ofSchema("testMetalake", "testCatalog", "testSchema");
      nameIdentifiers[1] =
          NameIdentifierUtil.ofSchema("testMetalake", "testCatalog", "testSchema2");
      nameIdentifiers[2] =
          NameIdentifierUtil.ofSchema("testMetalake", "testCatalog2", "testSchema");
      NameIdentifier[] filtered =
          MetadataAuthzHelper.filterByExpression(
              "testMetalake",
              "CATALOG::USE_CATALOG && SCHEMA::USE_SCHEMA",
              Entity.EntityType.SCHEMA,
              nameIdentifiers);
      Assertions.assertEquals(1, filtered.length);
      Assertions.assertEquals("testMetalake.testCatalog.testSchema", filtered[0].toString());
      NameIdentifier[] filtered2 =
          MetadataAuthzHelper.filterByExpression(
              "testMetalake", "CATALOG::USE_CATALOG", Entity.EntityType.SCHEMA, nameIdentifiers);
      Assertions.assertEquals(2, filtered2.length);
      Assertions.assertEquals("testMetalake.testCatalog.testSchema", filtered2[0].toString());
      Assertions.assertEquals("testMetalake.testCatalog.testSchema2", filtered2[1].toString());
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Entity.EntityType.class,
      names = {"TABLE", "VIEW"})
  public void testFilterRejectsDottedExternalObjectName(Entity.EntityType entityType) {
    NameIdentifier[] identifiers = {
      NameIdentifier.of("testMetalake", "testCatalog", "testSchema", "object.with.dot")
    };

    IllegalNameIdentifierException exception =
        Assertions.assertThrows(
            IllegalNameIdentifierException.class,
            () ->
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake", "", entityType, identifiers));

    Assertions.assertEquals(
        "The "
            + entityType
            + " name 'object.with.dot' is unsupported because '.' is reserved as the "
            + "qualified-name separator.",
        exception.getMessage());
  }

  /** Dotted legacy names cannot poison the list or bypass its ordinary authorization. */
  @ParameterizedTest
  @EnumSource(
      value = Entity.EntityType.class,
      names = {"TAG", "POLICY"})
  public void testFilterLegacyDottedTagAndPolicyNames(Entity.EntityType type) {
    NameIdentifier[] identifiers = {
      type == Entity.EntityType.TAG
          ? NameIdentifierUtil.ofTag("testMetalake", "valid")
          : NameIdentifierUtil.ofPolicy("testMetalake", "valid"),
      type == Entity.EntityType.TAG
          ? NameIdentifierUtil.ofTag("testMetalake", "legacy.with.dot")
          : NameIdentifierUtil.ofPolicy("testMetalake", "legacy.with.dot")
    };
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(true);
    withAuthorizer(
        authorizer,
        () -> {
          Assertions.assertArrayEquals(
              identifiers,
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake", "ANY(OWNER, METALAKE)", type, identifiers));
          when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(false);
          Assertions.assertEquals(
              0,
              MetadataAuthzHelper.filterByExpression(
                      "testMetalake", "ANY(OWNER, METALAKE)", type, identifiers)
                  .length);
        });
  }

  @Test
  public void testFilterPreservesDottedExternalObjectNameWithoutAuthorization() {
    Config config = gravitinoEnv.config();
    when(config.get(eq(Configs.ENABLE_AUTHORIZATION))).thenReturn(false);
    NameIdentifier[] identifiers = {
      NameIdentifier.of("testMetalake", "testCatalog", "testSchema", "object.with.dot")
    };

    try {
      NameIdentifier[] filtered =
          MetadataAuthzHelper.filterByExpression(
              "testMetalake", "", Entity.EntityType.TABLE, identifiers);

      Assertions.assertSame(identifiers, filtered);
    } finally {
      when(config.get(eq(Configs.ENABLE_AUTHORIZATION))).thenReturn(true);
    }
  }

  @Test
  public void testPreloadUsesInternalDispatchers() throws Exception {
    AccessControlDispatcher accessControlDispatcher = mock(AccessControlDispatcher.class);
    SchemaDispatcher schemaDispatcher = mock(SchemaDispatcher.class);
    NameIdentifier tableIdentifier = NameIdentifier.of("metalake", "catalog", "schema", "table");
    NameIdentifier schemaIdentifier = NameIdentifier.of("metalake", "catalog", "schema");

    when(gravitinoEnv.cacheEnabled()).thenReturn(true);
    when(gravitinoEnv.internalAccessControlDispatcher()).thenReturn(accessControlDispatcher);
    when(gravitinoEnv.internalSchemaDispatcher()).thenReturn(schemaDispatcher);
    when(schemaDispatcher.schemaExists(schemaIdentifier)).thenReturn(false);

    Method preload =
        MetadataAuthzHelper.class.getDeclaredMethod(
            "preloadToCache", Entity.EntityType.class, NameIdentifier[].class);
    preload.setAccessible(true);
    try {
      preload.invoke(
          null, new Object[] {Entity.EntityType.TABLE, new NameIdentifier[] {tableIdentifier}});
      verify(schemaDispatcher).schemaExists(schemaIdentifier);
    } finally {
      when(gravitinoEnv.cacheEnabled()).thenReturn(false);
      when(gravitinoEnv.internalAccessControlDispatcher()).thenReturn(null);
      when(gravitinoEnv.internalSchemaDispatcher()).thenReturn(null);
    }
  }

  @Test
  public void testFilterMetadataObject() {
    makeCompletableFutureUseCurrentThread();
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(new MockGravitinoAuthorizer());

      // Create test MetadataObjectDTO instances
      MetadataObjectDTO[] metadataObjects = new MetadataObjectDTO[3];
      metadataObjects[0] =
          MetadataObjectDTO.builder()
              .withName("testSchema")
              .withParent("testCatalog")
              .withType(MetadataObject.Type.SCHEMA)
              .build();
      metadataObjects[1] =
          MetadataObjectDTO.builder()
              .withName("testSchema2")
              .withParent("testCatalog")
              .withType(MetadataObject.Type.SCHEMA)
              .build();
      metadataObjects[2] =
          MetadataObjectDTO.builder()
              .withName("testSchema3")
              .withParent("testCatalog2")
              .withType(MetadataObject.Type.SCHEMA)
              .build();

      MetadataObjectDTO[] filtered =
          MetadataAuthzHelper.filterMetadataObject("testMetalake", metadataObjects);

      // Based on the MockGravitinoAuthorizer, 2 of the 3 schemas should be accessible
      Assertions.assertEquals(1, filtered.length);
      Assertions.assertEquals("testSchema", filtered[0].name());
    }
  }

  @Test
  public void testFilterMetadataObjectDTO() {
    makeCompletableFutureUseCurrentThread();
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(new MockGravitinoAuthorizer());

      // Create test MetadataObjectDTO instances
      MetadataObjectDTO[] metadataObjects = new MetadataObjectDTO[3];
      metadataObjects[0] =
          MetadataObjectDTO.builder()
              .withName("testSchema")
              .withParent("testCatalog")
              .withType(MetadataObject.Type.SCHEMA)
              .build();
      metadataObjects[1] =
          MetadataObjectDTO.builder()
              .withName("testSchema2")
              .withParent("testCatalog")
              .withType(MetadataObject.Type.SCHEMA)
              .build();
      metadataObjects[2] =
          MetadataObjectDTO.builder()
              .withName("testSchema3")
              .withParent("testCatalog")
              .withType(MetadataObject.Type.SCHEMA)
              .build();

      MetadataObjectDTO[] filtered =
          MetadataAuthzHelper.filterMetadataObject("testMetalake", metadataObjects);

      // Based on the MockGravitinoAuthorizer, 2 of the 3 tables should be accessible
      Assertions.assertEquals(1, filtered.length);
      Assertions.assertEquals("testSchema", filtered[0].name());
    }
  }

  /** Users and groups have no owners, even when the entity cache is enabled. */
  @ParameterizedTest
  @EnumSource(
      value = Entity.EntityType.class,
      names = {"USER", "GROUP"})
  public void testPrincipalListDoesNotPreloadOwners(Entity.EntityType type) {
    EntityStore store = mock(EntityStore.class);
    when(gravitinoEnv.entityStore()).thenReturn(store);
    when(gravitinoEnv.cacheEnabled()).thenReturn(true);
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    NameIdentifier[] identifiers = principalIdentifiers(type, 1003);
    when(authorizer.isSelf(eq(type), eq(identifiers[1]), any())).thenReturn(true);
    try {
      withAuthorizer(
          authorizer,
          () -> {
            NameIdentifier[] filtered =
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake", principalListExpression(type), type, identifiers);
            Assertions.assertArrayEquals(new NameIdentifier[] {identifiers[1]}, filtered);
            verifyNoInteractions(store);
          });
    } finally {
      when(gravitinoEnv.cacheEnabled()).thenReturn(false);
      when(gravitinoEnv.entityStore()).thenReturn(null);
    }
  }

  /** A metalake management grant authorizes the entire list with constant work. */
  @ParameterizedTest
  @EnumSource(
      value = Entity.EntityType.class,
      names = {"USER", "GROUP", "ROLE"})
  public void testPrincipalListManagementGrantSkipsPerObjectWork(Entity.EntityType type) {
    EntityStore store = mock(EntityStore.class);
    when(gravitinoEnv.entityStore()).thenReturn(store);
    when(gravitinoEnv.cacheEnabled()).thenReturn(true);
    Privilege.Name privilege = principalManagementPrivilege(type);
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.METALAKE, privilege);
    NameIdentifier[] identifiers = principalIdentifiers(type, 10000);
    try {
      withAuthorizer(
          authorizer,
          () -> {
            NameIdentifier[] filtered =
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake", principalListExpression(type), type, identifiers);
            Assertions.assertSame(identifiers, filtered);
            verify(authorizer, times(1))
                .authorize(any(), eq("testMetalake"), any(), eq(privilege), any());
            verifyNoInteractions(store);
          });
    } finally {
      when(gravitinoEnv.cacheEnabled()).thenReturn(false);
      when(gravitinoEnv.entityStore()).thenReturn(null);
    }
  }

  /** A possible management deny forces per-object evaluation even if the parent grants access. */
  @ParameterizedTest
  @EnumSource(
      value = Entity.EntityType.class,
      names = {"USER", "GROUP", "ROLE"})
  public void testPrincipalListManagementGrantWithDenyFallsBack(Entity.EntityType type) {
    Privilege.Name privilege = principalManagementPrivilege(type);
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.METALAKE, privilege);
    when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), eq(Set.of(privilege)), any()))
        .thenReturn(true);
    NameIdentifier[] identifiers = principalIdentifiers(type, 3);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake", principalListExpression(type), type, identifiers);
          // A deny elsewhere need not hide these principals, but it must disable the shortcut.
          Assertions.assertArrayEquals(identifiers, filtered);
          Assertions.assertNotSame(identifiers, filtered);
          verify(authorizer).hasDenyPolicy(any(), eq("testMetalake"), eq(Set.of(privilege)), any());
          verify(authorizer, times(identifiers.length + 1))
              .authorize(any(), eq("testMetalake"), any(), eq(privilege), any());
        });
  }

  /** A denied management privilege still permits self or role-membership visibility. */
  @ParameterizedTest
  @EnumSource(
      value = Entity.EntityType.class,
      names = {"USER", "GROUP", "ROLE"})
  public void testPrincipalListDeniedManagementRetainsSelfVisibility(Entity.EntityType type) {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    // authorize() returns false for an effective deny, as well as for an absent grant.
    NameIdentifier[] identifiers = principalIdentifiers(type, 3);
    when(authorizer.isSelf(eq(type), eq(identifiers[1]), any())).thenReturn(true);
    withAuthorizer(
        authorizer,
        () ->
            Assertions.assertArrayEquals(
                new NameIdentifier[] {identifiers[1]},
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake", principalListExpression(type), type, identifiers)));
  }

  /** Without a metalake grant, role ownership and role membership still filter individual roles. */
  @Test
  public void testRoleListRetainsPerRoleVisibility() {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    NameIdentifier[] identifiers = principalIdentifiers(Entity.EntityType.ROLE, 3);
    when(authorizer.isSelf(eq(Entity.EntityType.ROLE), eq(identifiers[1]), any())).thenReturn(true);
    when(authorizer.isOwner(any(), eq("testMetalake"), any(), any()))
        .thenAnswer(
            call -> {
              MetadataObject object = call.getArgument(2);
              return object.type() == MetadataObject.Type.ROLE && object.name().equals("role2");
            });
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake",
                  principalListExpression(Entity.EntityType.ROLE),
                  Entity.EntityType.ROLE,
                  identifiers);
          Assertions.assertArrayEquals(
              new NameIdentifier[] {identifiers[1], identifiers[2]}, filtered);
        });
  }

  /**
   * Owner relations are never batch-loaded ahead of the per-object loop: the entity store no longer
   * caches them, so the batch call was a discarded round trip that resolved every listed
   * identifier's id one by one.
   */
  @Test
  public void testRoleListFallbackDoesNotPreloadOwners() {
    EntityStore store = mock(EntityStore.class);
    SupportsRelationOperations relations = mock(SupportsRelationOperations.class);
    when(gravitinoEnv.entityStore()).thenReturn(store);
    when(gravitinoEnv.cacheEnabled()).thenReturn(true);
    lenient().when(store.relationOperations()).thenReturn(relations);
    NameIdentifier[] identifiers = principalIdentifiers(Entity.EntityType.ROLE, 3);
    try {
      withAuthorizer(
          mock(GravitinoAuthorizer.class),
          () ->
              Assertions.assertEquals(
                  0,
                  MetadataAuthzHelper.filterByExpression(
                          "testMetalake",
                          principalListExpression(Entity.EntityType.ROLE),
                          Entity.EntityType.ROLE,
                          identifiers)
                      .length));
      verifyNoInteractions(relations);
    } finally {
      when(gravitinoEnv.cacheEnabled()).thenReturn(false);
      when(gravitinoEnv.entityStore()).thenReturn(null);
    }
  }

  /**
   * A USE_MODEL grant on the schema makes every model in it visible, so the list returns without
   * touching the entity store or authorizing any single model.
   */
  @Test
  public void testListShortCircuitModelViaSchemaGrant() {
    EntityStore store = mock(EntityStore.class);
    when(gravitinoEnv.entityStore()).thenReturn(store);
    when(gravitinoEnv.cacheEnabled()).thenReturn(true);
    when(gravitinoEnv.internalAccessControlDispatcher())
        .thenReturn(mock(AccessControlDispatcher.class));
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.USE_MODEL);
    NameIdentifier[] models = models(2000);
    try {
      withAuthorizer(
          authorizer,
          () -> {
            NameIdentifier[] filtered =
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake",
                    AuthorizationExpressionConstants.FILTER_MODEL_AUTHORIZATION_EXPRESSION,
                    Entity.EntityType.MODEL,
                    models);
            Assertions.assertSame(models, filtered);
            verify(authorizer, never())
                .authorize(
                    any(),
                    eq("testMetalake"),
                    argThat(object -> object.type() == MetadataObject.Type.MODEL),
                    any(),
                    any());
            verifyNoInteractions(store);
          });
    } finally {
      when(gravitinoEnv.cacheEnabled()).thenReturn(false);
      when(gravitinoEnv.entityStore()).thenReturn(null);
      when(gravitinoEnv.internalAccessControlDispatcher()).thenReturn(null);
    }
  }

  /** A SELECT_VIEW grant on the schema makes every view visible without per-view checks. */
  @Test
  public void testListShortCircuitViewViaSchemaGrant() {
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.SELECT_VIEW);
    NameIdentifier[] identifiers = views(2000);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake",
                  AuthorizationExpressionConstants.FILTER_VIEW_AUTHORIZATION_EXPRESSION,
                  Entity.EntityType.VIEW,
                  identifiers);
          Assertions.assertArrayEquals(identifiers, filtered);
          verify(authorizer, never())
              .isOwner(
                  any(),
                  eq("testMetalake"),
                  argThat(object -> object.type() == MetadataObject.Type.VIEW),
                  any());
        });
  }

  /** A possible SELECT_VIEW deny disables the schema-grant path and each view is checked. */
  @Test
  public void testListShortCircuitViewFallsBackWhenDenyMayExist() {
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.SELECT_VIEW);
    when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any())).thenReturn(true);
    when(authorizer.deny(any(), eq("testMetalake"), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              return object.type() == MetadataObject.Type.VIEW && "v1".equals(object.name());
            });
    NameIdentifier[] identifiers = views(3);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake",
                  AuthorizationExpressionConstants.FILTER_VIEW_AUTHORIZATION_EXPRESSION,
                  Entity.EntityType.VIEW,
                  identifiers);
          Assertions.assertArrayEquals(
              new NameIdentifier[] {identifiers[0], identifiers[2]}, filtered);
          // The shortcut must gate on exactly the SELECT_VIEW deny; a wrong deny set here
          // would over-permit by keeping the shortcut alive under a real deny.
          verify(authorizer)
              .hasDenyPolicy(
                  any(), eq("testMetalake"), eq(Set.of(Privilege.Name.SELECT_VIEW)), any());
        });
  }

  /**
   * An EXECUTE_FUNCTION grant on the schema makes every function visible without per-function
   * checks.
   */
  @Test
  public void testListShortCircuitFunctionViaSchemaGrant() {
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.EXECUTE_FUNCTION);
    NameIdentifier[] identifiers = functions(2000);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake",
                  AuthorizationExpressionConstants.FILTER_FUNCTION_AUTHORIZATION_EXPRESSION,
                  Entity.EntityType.FUNCTION,
                  identifiers);
          Assertions.assertArrayEquals(identifiers, filtered);
          verify(authorizer, never())
              .isOwner(
                  any(),
                  eq("testMetalake"),
                  argThat(object -> object.type() == MetadataObject.Type.FUNCTION),
                  any());
        });
  }

  /**
   * A possible MODIFY_FUNCTION deny disables the schema-grant path and each function is checked;
   * the MODIFY_FUNCTION path is the second parent-scope path of the function entry.
   */
  @Test
  public void testListShortCircuitFunctionFallsBackWhenDenyMayExist() {
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.MODIFY_FUNCTION);
    when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any())).thenReturn(true);
    when(authorizer.deny(any(), eq("testMetalake"), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              return object.type() == MetadataObject.Type.FUNCTION && "f1".equals(object.name());
            });
    NameIdentifier[] identifiers = functions(3);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake",
                  AuthorizationExpressionConstants.FILTER_FUNCTION_AUTHORIZATION_EXPRESSION,
                  Entity.EntityType.FUNCTION,
                  identifiers);
          Assertions.assertArrayEquals(
              new NameIdentifier[] {identifiers[0], identifiers[2]}, filtered);
          // The granted path gates on exactly the MODIFY_FUNCTION deny.
          verify(authorizer)
              .hasDenyPolicy(
                  any(), eq("testMetalake"), eq(Set.of(Privilege.Name.MODIFY_FUNCTION)), any());
        });
  }

  /** A READ_FILESET grant on the schema makes every fileset visible without per-object checks. */
  @Test
  public void testListShortCircuitFilesetViaSchemaGrant() {
    EntityStore store = mock(EntityStore.class);
    SchemaDispatcher schemaDispatcher = mock(SchemaDispatcher.class);
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.READ_FILESET);
    NameIdentifier[] identifiers = filesets(2000);
    withPreloadEnv(
        store,
        schemaDispatcher,
        () ->
            withAuthorizer(
                authorizer,
                () -> {
                  NameIdentifier[] filtered =
                      MetadataAuthzHelper.filterByExpression(
                          "testMetalake",
                          AuthorizationExpressionConstants.FILTER_FILESET_AUTHORIZATION_EXPRESSION,
                          Entity.EntityType.FILESET,
                          identifiers);
                  Assertions.assertArrayEquals(identifiers, filtered);
                  verify(authorizer, never())
                      .isOwner(
                          any(),
                          eq("testMetalake"),
                          argThat(object -> object.type() == MetadataObject.Type.FILESET),
                          any());
                  verifyNoInteractions(store, schemaDispatcher);
                }));
  }

  /**
   * A possible WRITE_FILESET deny disables the schema-grant path and each fileset is checked; the
   * WRITE_FILESET path is the second parent-scope path of the fileset entry.
   */
  @Test
  public void testListShortCircuitFilesetFallsBackWhenDenyMayExist() {
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.WRITE_FILESET);
    when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any())).thenReturn(true);
    when(authorizer.deny(any(), eq("testMetalake"), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              return object.type() == MetadataObject.Type.FILESET && "fs1".equals(object.name());
            });
    NameIdentifier[] identifiers = filesets(3);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake",
                  AuthorizationExpressionConstants.FILTER_FILESET_AUTHORIZATION_EXPRESSION,
                  Entity.EntityType.FILESET,
                  identifiers);
          Assertions.assertArrayEquals(
              new NameIdentifier[] {identifiers[0], identifiers[2]}, filtered);
          // The granted path gates on exactly the WRITE_FILESET deny.
          verify(authorizer)
              .hasDenyPolicy(
                  any(), eq("testMetalake"), eq(Set.of(Privilege.Name.WRITE_FILESET)), any());
        });
  }

  /**
   * A USE_SEMANTIC_MODEL grant on the schema makes every semantic model visible without per-object
   * checks.
   */
  @Test
  public void testListShortCircuitSemanticModelViaSchemaGrant() {
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.USE_SEMANTIC_MODEL);
    NameIdentifier[] identifiers = semanticModels(2000);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake",
                  AuthorizationExpressionConstants.FILTER_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION,
                  Entity.EntityType.SEMANTIC_MODEL,
                  identifiers);
          Assertions.assertArrayEquals(identifiers, filtered);
          verify(authorizer, never())
              .isOwner(
                  any(),
                  eq("testMetalake"),
                  argThat(object -> object.type() == MetadataObject.Type.SEMANTIC_MODEL),
                  any());
        });
  }

  /**
   * A possible MODIFY_SEMANTIC_MODEL deny disables the schema-grant path and each semantic model is
   * checked; the MODIFY_SEMANTIC_MODEL path is the second parent-scope path of the entry.
   */
  @Test
  public void testListShortCircuitSemanticModelFallsBackWhenDenyMayExist() {
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.MODIFY_SEMANTIC_MODEL);
    when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any())).thenReturn(true);
    when(authorizer.deny(any(), eq("testMetalake"), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              return object.type() == MetadataObject.Type.SEMANTIC_MODEL
                  && "sm1".equals(object.name());
            });
    NameIdentifier[] identifiers = semanticModels(3);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake",
                  AuthorizationExpressionConstants.FILTER_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION,
                  Entity.EntityType.SEMANTIC_MODEL,
                  identifiers);
          Assertions.assertArrayEquals(
              new NameIdentifier[] {identifiers[0], identifiers[2]}, filtered);
          // The granted path gates on exactly the MODIFY_SEMANTIC_MODEL deny.
          verify(authorizer)
              .hasDenyPolicy(
                  any(),
                  eq("testMetalake"),
                  eq(Set.of(Privilege.Name.MODIFY_SEMANTIC_MODEL)),
                  any());
        });
  }

  /** A CONSUME_TOPIC grant on the schema makes every topic visible without per-topic checks. */
  @Test
  public void testListShortCircuitTopicViaSchemaGrant() {
    EntityStore store = mock(EntityStore.class);
    SchemaDispatcher schemaDispatcher = mock(SchemaDispatcher.class);
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.CONSUME_TOPIC);
    NameIdentifier[] identifiers = topics(2000);
    withPreloadEnv(
        store,
        schemaDispatcher,
        () ->
            withAuthorizer(
                authorizer,
                () -> {
                  NameIdentifier[] filtered =
                      MetadataAuthzHelper.filterByExpression(
                          "testMetalake",
                          AuthorizationExpressionConstants.FILTER_TOPICS_AUTHORIZATION_EXPRESSION,
                          Entity.EntityType.TOPIC,
                          identifiers);
                  Assertions.assertArrayEquals(identifiers, filtered);
                  verify(authorizer, never())
                      .isOwner(
                          any(),
                          eq("testMetalake"),
                          argThat(object -> object.type() == MetadataObject.Type.TOPIC),
                          any());
                  verifyNoInteractions(store, schemaDispatcher);
                }));
  }

  /**
   * A possible PRODUCE_TOPIC deny disables the schema-grant path and each topic is checked; the
   * PRODUCE_TOPIC path is the second parent-scope path of the topic entry.
   */
  @Test
  public void testListShortCircuitTopicFallsBackWhenDenyMayExist() {
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.PRODUCE_TOPIC);
    when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any())).thenReturn(true);
    when(authorizer.deny(any(), eq("testMetalake"), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              return object.type() == MetadataObject.Type.TOPIC
                  && "orders.created".equals(object.name());
            });
    NameIdentifier[] identifiers = {
      NameIdentifierUtil.ofTopic("testMetalake", "testCatalog", "s1", "orders"),
      NameIdentifierUtil.ofTopic("testMetalake", "testCatalog", "s1", "orders.created"),
      NameIdentifierUtil.ofTopic("testMetalake", "testCatalog", "s1", "orders.created.v1")
    };
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake",
                  AuthorizationExpressionConstants.FILTER_TOPICS_AUTHORIZATION_EXPRESSION,
                  Entity.EntityType.TOPIC,
                  identifiers);
          Assertions.assertArrayEquals(
              new NameIdentifier[] {identifiers[0], identifiers[2]}, filtered);
          // The granted path gates on exactly the PRODUCE_TOPIC deny.
          verify(authorizer)
              .hasDenyPolicy(
                  any(), eq("testMetalake"), eq(Set.of(Privilege.Name.PRODUCE_TOPIC)), any());
        });
  }

  /** A possible USE_MODEL deny disables the schema-grant path and each model is checked. */
  @Test
  public void testListShortCircuitModelFallsBackWhenDenyMayExist() {
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.SCHEMA, Privilege.Name.USE_MODEL);
    when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any())).thenReturn(true);
    when(authorizer.deny(any(), eq("testMetalake"), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              return object.type() == MetadataObject.Type.MODEL && "m1".equals(object.name());
            });
    NameIdentifier[] models = models(3);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake",
                  AuthorizationExpressionConstants.FILTER_MODEL_AUTHORIZATION_EXPRESSION,
                  Entity.EntityType.MODEL,
                  models);
          Assertions.assertArrayEquals(new NameIdentifier[] {models[0], models[2]}, filtered);
        });
  }

  /**
   * Models are not cacheable, so even the per-object fallback never issues the batch get whose
   * result the cache would drop.
   */
  @Test
  public void testModelListFallbackDoesNotBatchLoadEntities() {
    EntityStore store = mock(EntityStore.class);
    when(gravitinoEnv.entityStore()).thenReturn(store);
    when(gravitinoEnv.cacheEnabled()).thenReturn(true);
    when(gravitinoEnv.internalAccessControlDispatcher())
        .thenReturn(mock(AccessControlDispatcher.class));
    NameIdentifier[] models = models(3);
    try {
      withAuthorizer(
          mock(GravitinoAuthorizer.class),
          () -> {
            Assertions.assertEquals(
                0,
                MetadataAuthzHelper.filterByExpression(
                        "testMetalake",
                        AuthorizationExpressionConstants.FILTER_MODEL_AUTHORIZATION_EXPRESSION,
                        Entity.EntityType.MODEL,
                        models)
                    .length);
            verifyNoInteractions(store);
          });
    } finally {
      when(gravitinoEnv.cacheEnabled()).thenReturn(false);
      when(gravitinoEnv.entityStore()).thenReturn(null);
      when(gravitinoEnv.internalAccessControlDispatcher()).thenReturn(null);
    }
  }

  /** A USE_JOB_TEMPLATE grant on the metalake lists every job template with constant work. */
  @Test
  public void testListShortCircuitJobTemplateViaMetalakeGrant() {
    EntityStore store = mock(EntityStore.class);
    when(gravitinoEnv.entityStore()).thenReturn(store);
    when(gravitinoEnv.cacheEnabled()).thenReturn(true);
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.METALAKE, Privilege.Name.USE_JOB_TEMPLATE);
    NameIdentifier[] templates =
        IntStream.range(0, 500)
            .mapToObj(i -> NameIdentifierUtil.ofJobTemplate("testMetalake", "tpl" + i))
            .toArray(NameIdentifier[]::new);
    try {
      withAuthorizer(
          authorizer,
          () -> {
            NameIdentifier[] filtered =
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake",
                    AuthorizationExpressionConstants.LOAD_JOB_TEMPLATE_AUTHORIZATION_EXPRESSION,
                    Entity.EntityType.JOB_TEMPLATE,
                    templates);
            Assertions.assertSame(templates, filtered);
            verify(authorizer, times(1))
                .authorize(
                    any(), eq("testMetalake"), any(), eq(Privilege.Name.USE_JOB_TEMPLATE), any());
            verifyNoInteractions(store);
          });
    } finally {
      when(gravitinoEnv.cacheEnabled()).thenReturn(false);
      when(gravitinoEnv.entityStore()).thenReturn(null);
    }
  }

  /** Without a metalake-scope grant, job templates are still filtered one by one. */
  @Test
  public void testJobTemplateListNoParentGrantFallsBackToPerObject() {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    NameIdentifier[] templates =
        new NameIdentifier[] {
          NameIdentifierUtil.ofJobTemplate("testMetalake", "tpl1"),
          NameIdentifierUtil.ofJobTemplate("testMetalake", "tpl2")
        };
    when(authorizer.isOwner(any(), eq("testMetalake"), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              return object.type() == MetadataObject.Type.JOB_TEMPLATE
                  && "tpl2".equals(object.name());
            });
    withAuthorizer(
        authorizer,
        () ->
            Assertions.assertArrayEquals(
                new NameIdentifier[] {templates[1]},
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake",
                    AuthorizationExpressionConstants.LOAD_JOB_TEMPLATE_AUTHORIZATION_EXPRESSION,
                    Entity.EntityType.JOB_TEMPLATE,
                    templates)));
  }

  /** Built-in job templates have no owner, so metalake users see them without any grant. */
  @Test
  public void testBuiltInJobTemplatesVisibleToMetalakeUsers() {
    NameIdentifier[] templates =
        new NameIdentifier[] {
          NameIdentifierUtil.ofJobTemplate("testMetalake", "builtin-sparkpi"),
          NameIdentifierUtil.ofJobTemplate("testMetalake", "custom-template"),
          NameIdentifierUtil.ofJobTemplate("testMetalake", "builtin-iceberg-expire-snapshots")
        };

    GravitinoAuthorizer metalakeUserAuthorizer = mock(GravitinoAuthorizer.class);
    when(metalakeUserAuthorizer.isMetalakeUser(eq("testMetalake"), any())).thenReturn(true);
    withAuthorizer(
        metalakeUserAuthorizer,
        () ->
            Assertions.assertArrayEquals(
                new NameIdentifier[] {templates[0], templates[2]},
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake",
                    AuthorizationExpressionConstants.LOAD_JOB_TEMPLATE_AUTHORIZATION_EXPRESSION,
                    Entity.EntityType.JOB_TEMPLATE,
                    templates)));

    GravitinoAuthorizer nonMetalakeUserAuthorizer = mock(GravitinoAuthorizer.class);
    withAuthorizer(
        nonMetalakeUserAuthorizer,
        () ->
            Assertions.assertArrayEquals(
                new NameIdentifier[0],
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake",
                    AuthorizationExpressionConstants.LOAD_JOB_TEMPLATE_AUTHORIZATION_EXPRESSION,
                    Entity.EntityType.JOB_TEMPLATE,
                    templates)));
  }

  /** A USE_JOB_TEMPLATE deny hides built-in job templates from metalake users. */
  @Test
  public void testBuiltInJobTemplatesHiddenByDeny() {
    NameIdentifier[] templates =
        new NameIdentifier[] {
          NameIdentifierUtil.ofJobTemplate("testMetalake", "builtin-sparkpi"),
          NameIdentifierUtil.ofJobTemplate("testMetalake", "custom-template")
        };
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.isMetalakeUser(eq("testMetalake"), any())).thenReturn(true);
    when(authorizer.deny(
            any(), eq("testMetalake"), any(), eq(Privilege.Name.USE_JOB_TEMPLATE), any()))
        .thenReturn(true);
    withAuthorizer(
        authorizer,
        () ->
            Assertions.assertArrayEquals(
                new NameIdentifier[0],
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake",
                    AuthorizationExpressionConstants.LOAD_JOB_TEMPLATE_AUTHORIZATION_EXPRESSION,
                    Entity.EntityType.JOB_TEMPLATE,
                    templates)));
  }

  /** A metalake-scope USE_JOB_TEMPLATE grant lists built-in and custom job templates alike. */
  @Test
  public void testListShortCircuitJobTemplateIncludesBuiltIns() {
    NameIdentifier[] templates =
        new NameIdentifier[] {
          NameIdentifierUtil.ofJobTemplate("testMetalake", "builtin-sparkpi"),
          NameIdentifierUtil.ofJobTemplate("testMetalake", "custom-template")
        };
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.METALAKE, Privilege.Name.USE_JOB_TEMPLATE);
    withAuthorizer(
        authorizer,
        () ->
            Assertions.assertArrayEquals(
                templates,
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake",
                    AuthorizationExpressionConstants.LOAD_JOB_TEMPLATE_AUTHORIZATION_EXPRESSION,
                    Entity.EntityType.JOB_TEMPLATE,
                    templates)));
  }

  private static NameIdentifier[] models(int count) {
    return IntStream.range(0, count)
        .mapToObj(i -> NameIdentifierUtil.ofModel("testMetalake", "testCatalog", "s1", "m" + i))
        .toArray(NameIdentifier[]::new);
  }

  private static NameIdentifier[] views(int count) {
    return IntStream.range(0, count)
        .mapToObj(i -> NameIdentifierUtil.ofView("testMetalake", "testCatalog", "s1", "v" + i))
        .toArray(NameIdentifier[]::new);
  }

  private static NameIdentifier[] functions(int count) {
    return IntStream.range(0, count)
        .mapToObj(i -> NameIdentifierUtil.ofFunction("testMetalake", "testCatalog", "s1", "f" + i))
        .toArray(NameIdentifier[]::new);
  }

  private static NameIdentifier[] filesets(int count) {
    return IntStream.range(0, count)
        .mapToObj(i -> NameIdentifierUtil.ofFileset("testMetalake", "testCatalog", "s1", "fs" + i))
        .toArray(NameIdentifier[]::new);
  }

  private static NameIdentifier[] topics(int count) {
    return IntStream.range(0, count)
        .mapToObj(i -> NameIdentifierUtil.ofTopic("testMetalake", "testCatalog", "s1", "t" + i))
        .toArray(NameIdentifier[]::new);
  }

  private static NameIdentifier[] semanticModels(int count) {
    return IntStream.range(0, count)
        .mapToObj(
            i -> NameIdentifierUtil.ofSemanticModel("testMetalake", "testCatalog", "s1", "sm" + i))
        .toArray(NameIdentifier[]::new);
  }

  /** A role expression without MANAGE_GRANTS must not inherit that list shortcut. */
  @Test
  public void testDifferentRoleExpressionDoesNotUseManagementGrant() {
    GravitinoAuthorizer authorizer =
        mockParentGrantAuthorizer(MetadataObject.Type.METALAKE, Privilege.Name.MANAGE_GRANTS);
    NameIdentifier[] identifiers = principalIdentifiers(Entity.EntityType.ROLE, 3);
    when(authorizer.isSelf(eq(Entity.EntityType.ROLE), eq(identifiers[1]), any())).thenReturn(true);
    withAuthorizer(
        authorizer,
        () ->
            Assertions.assertArrayEquals(
                new NameIdentifier[] {identifiers[1]},
                MetadataAuthzHelper.filterByExpression(
                    "testMetalake",
                    "METALAKE::OWNER || ROLE::OWNER || ROLE::SELF",
                    Entity.EntityType.ROLE,
                    identifiers)));
  }

  /** A metalake owner sees every principal without loading per-principal relations. */
  @ParameterizedTest
  @EnumSource(
      value = Entity.EntityType.class,
      names = {"USER", "GROUP", "ROLE"})
  public void testPrincipalListMetalakeOwner(Entity.EntityType type) {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.isOwner(any(), eq("testMetalake"), any(), any()))
        .thenAnswer(
            call -> ((MetadataObject) call.getArgument(2)).type() == MetadataObject.Type.METALAKE);
    when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any())).thenReturn(true);
    NameIdentifier[] identifiers = principalIdentifiers(type, 3);
    withAuthorizer(
        authorizer,
        () -> {
          Assertions.assertSame(
              identifiers,
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake", principalListExpression(type), type, identifiers));
          verify(authorizer, times(1)).isOwner(any(), eq("testMetalake"), any(), any());
          verify(authorizer, times(0)).hasDenyPolicy(any(), any(), anySet(), any());
        });
  }

  /**
   * Builds three table identifiers under the same schema, where a parent (schema) level
   * SELECT_TABLE grant exists and the middle table additionally carries a table-level deny. The
   * deny gate is controlled separately so each branch of the list short-circuit can be exercised.
   */
  private GravitinoAuthorizer mockTableListAuthorizer(boolean owner, boolean denyGate) {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    // Parent-scope SELECT_TABLE grant at the schema level (applies to every table in the schema).
    lenient()
        .when(authorizer.authorize(any(), eq("testMetalake"), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              Privilege.Name privilege = invocation.getArgument(3);
              return object.type() == MetadataObject.Type.SCHEMA
                  && privilege == Privilege.Name.SELECT_TABLE;
            });
    // The middle table (t2) has a table-level deny on SELECT_TABLE.
    lenient()
        .when(authorizer.deny(any(), eq("testMetalake"), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              Privilege.Name privilege = invocation.getArgument(3);
              return object.type() == MetadataObject.Type.TABLE
                  && "t2".equals(object.name())
                  && privilege == Privilege.Name.SELECT_TABLE;
            });
    lenient().when(authorizer.isOwner(any(), eq("testMetalake"), any(), any())).thenReturn(owner);
    lenient()
        .when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any()))
        .thenReturn(denyGate);
    return authorizer;
  }

  /**
   * Builds an authorizer with table privileges granted at the schema scope. Optional use grants
   * satisfy the catalog and schema gates in the table-like list expression, while deny discovery
   * reports a deny only when the short-circuit asks about one of {@code deniedPrivileges}.
   */
  private GravitinoAuthorizer mockTableListRouteAuthorizer(
      Set<Privilege.Name> grantedPrivileges,
      Set<Privilege.Name> deniedPrivileges,
      boolean grantUsePrivileges) {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    lenient()
        .when(authorizer.authorize(any(), eq("testMetalake"), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              Privilege.Name privilege = invocation.getArgument(3);
              if (object.type() == MetadataObject.Type.CATALOG) {
                return grantUsePrivileges && privilege == Privilege.Name.USE_CATALOG;
              }
              if (object.type() == MetadataObject.Type.SCHEMA) {
                return grantedPrivileges.contains(privilege)
                    || grantUsePrivileges && privilege == Privilege.Name.USE_SCHEMA;
              }
              return false;
            });
    lenient()
        .when(authorizer.deny(any(), eq("testMetalake"), any(), any(), any()))
        .thenReturn(false);
    lenient().when(authorizer.isOwner(any(), eq("testMetalake"), any(), any())).thenReturn(false);
    lenient()
        .when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any()))
        .thenAnswer(
            invocation -> {
              Set<Privilege.Name> privileges = invocation.getArgument(2);
              return privileges.stream().anyMatch(deniedPrivileges::contains);
            });
    return authorizer;
  }

  private void withAuthorizer(GravitinoAuthorizer authorizer, Runnable assertions) {
    makeCompletableFutureUseCurrentThread();
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);
      assertions.run();
    }
  }

  /**
   * Builds an authorizer that grants {@code grantPrivilege} at a single ancestor scope ({@code
   * grantType}) and reports no object-level deny, so a list of children under that ancestor is
   * fully visible via the parent-scope short-circuit.
   */
  private GravitinoAuthorizer mockParentGrantAuthorizer(
      MetadataObject.Type grantType, Privilege.Name grantPrivilege) {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    lenient()
        .when(authorizer.authorize(any(), eq("testMetalake"), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              Privilege.Name privilege = invocation.getArgument(3);
              return object.type() == grantType && privilege == grantPrivilege;
            });
    lenient()
        .when(authorizer.deny(any(), eq("testMetalake"), any(), any(), any()))
        .thenReturn(false);
    lenient().when(authorizer.isOwner(any(), eq("testMetalake"), any(), any())).thenReturn(false);
    lenient()
        .when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any()))
        .thenReturn(false);
    return authorizer;
  }

  /**
   * Runs {@code body} with the entity cache enabled and the store and schema dispatcher that the
   * list preload uses replaced by the given mocks.
   */
  private void withPreloadEnv(EntityStore store, SchemaDispatcher schemaDispatcher, Runnable body) {
    when(schemaDispatcher.schemaExists(any())).thenReturn(true);
    when(gravitinoEnv.entityStore()).thenReturn(store);
    when(gravitinoEnv.internalSchemaDispatcher()).thenReturn(schemaDispatcher);
    when(gravitinoEnv.internalAccessControlDispatcher())
        .thenReturn(mock(AccessControlDispatcher.class));
    when(gravitinoEnv.cacheEnabled()).thenReturn(true);
    try {
      body.run();
    } finally {
      when(gravitinoEnv.cacheEnabled()).thenReturn(false);
      when(gravitinoEnv.entityStore()).thenReturn(null);
      when(gravitinoEnv.internalSchemaDispatcher()).thenReturn(null);
      when(gravitinoEnv.internalAccessControlDispatcher()).thenReturn(null);
    }
  }

  @Test
  public void testListShortCircuitSchemaViaCatalogGrant() {
    makeCompletableFutureUseCurrentThread();
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      GravitinoAuthorizer authorizer =
          mockParentGrantAuthorizer(MetadataObject.Type.CATALOG, Privilege.Name.USE_SCHEMA);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      NameIdentifier[] schemas =
          new NameIdentifier[] {
            NameIdentifierUtil.ofSchema("testMetalake", "testCatalog", "s1"),
            NameIdentifierUtil.ofSchema("testMetalake", "testCatalog", "s2")
          };
      NameIdentifier[] filtered =
          MetadataAuthzHelper.filterByExpression(
              "testMetalake",
              AuthorizationExpressionConstants.FILTER_SCHEMA_AUTHORIZATION_EXPRESSION,
              Entity.EntityType.SCHEMA,
              schemas);

      Assertions.assertEquals(2, filtered.length);
    }
  }

  @Test
  public void testListShortCircuitCatalogViaMetalakeGrant() {
    makeCompletableFutureUseCurrentThread();
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      GravitinoAuthorizer authorizer =
          mockParentGrantAuthorizer(MetadataObject.Type.METALAKE, Privilege.Name.USE_CATALOG);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      NameIdentifier[] catalogs =
          new NameIdentifier[] {
            NameIdentifierUtil.ofCatalog("testMetalake", "c1"),
            NameIdentifierUtil.ofCatalog("testMetalake", "c2")
          };
      NameIdentifier[] filtered =
          MetadataAuthzHelper.filterByExpression(
              "testMetalake",
              AuthorizationExpressionConstants.LOAD_CATALOG_AUTHORIZATION_EXPRESSION,
              Entity.EntityType.CATALOG,
              catalogs);

      Assertions.assertEquals(2, filtered.length);
    }
  }

  /**
   * The verbose catalog listing hands this helper {@code Catalog} objects rather than identifiers,
   * so it goes through the generic overload. That overload used to skip the short-circuit, which
   * left every catalog in the metalake on the per-object path.
   *
   * <p>Proving which path ran needs care. Comparing the returned elements does not work, because
   * the metalake-scope grant satisfies the per-object expression too and every catalog comes back
   * either way. Counting authorizer calls does not work either: the per-request cache in {@link
   * org.apache.gravitino.authorization.AuthorizationRequestContext} collapses the repeated
   * metalake-scope check, so the count is the same for three catalogs and for thirty.
   *
   * <p>What does separate them is the array itself. The short-circuit hands back the caller's own
   * array untouched, while the per-object path collects survivors into a new one, so identity says
   * which branch produced the result.
   */
  @Test
  public void testListShortCircuitAppliesToNonIdentifierResults() {
    makeCompletableFutureUseCurrentThread();
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      GravitinoAuthorizer authorizer =
          mockParentGrantAuthorizer(MetadataObject.Type.METALAKE, Privilege.Name.USE_CATALOG);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      // Stands in for the Catalog objects the verbose listing carries: anything that is not a
      // NameIdentifier and needs a mapper to become one.
      String[] catalogNames = new String[] {"c1", "c2", "c3"};

      String[] filtered =
          MetadataAuthzHelper.filterByExpression(
              "testMetalake",
              AuthorizationExpressionConstants.LOAD_CATALOG_AUTHORIZATION_EXPRESSION,
              Entity.EntityType.CATALOG,
              catalogNames,
              name -> NameIdentifierUtil.ofCatalog("testMetalake", name));

      Assertions.assertSame(
          catalogNames,
          filtered,
          "The parent-scope short-circuit must return the caller's array as is; a new array means "
              + "the per-object authorization loop ran for every catalog");
      // Only the short-circuit asks this, and it asks once, after the parent grant is confirmed.
      verify(authorizer, times(1)).hasDenyPolicy(any(), eq("testMetalake"), anySet(), any());
    }
  }

  /**
   * Builds an authorizer that grants {@code SELECT_TABLE} at the schema scope, but only for the
   * schema whose simple name equals {@code grantedSchema}. Used to prove the short-circuit never
   * applies one parent's grant to siblings under a different parent.
   */
  private GravitinoAuthorizer mockSchemaScopedTableAuthorizer(String grantedSchema) {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    lenient()
        .when(authorizer.authorize(any(), eq("testMetalake"), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              Privilege.Name privilege = invocation.getArgument(3);
              return object.type() == MetadataObject.Type.SCHEMA
                  && grantedSchema.equals(object.name())
                  && privilege == Privilege.Name.SELECT_TABLE;
            });
    lenient()
        .when(authorizer.deny(any(), eq("testMetalake"), any(), any(), any()))
        .thenReturn(false);
    lenient().when(authorizer.isOwner(any(), eq("testMetalake"), any(), any())).thenReturn(false);
    lenient()
        .when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any()))
        .thenReturn(false);
    return authorizer;
  }

  /**
   * Builds an authorizer that grants no parent-scope privilege at all and only owns a single table
   * ({@code ownedTable}). No ancestor grant means the short-circuit must not trigger, falling back
   * to per-object filtering that exposes only the owned table.
   */
  private GravitinoAuthorizer mockTableOwnerOnlyAuthorizer(String ownedTable) {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    lenient()
        .when(authorizer.authorize(any(), eq("testMetalake"), any(), any(), any()))
        .thenReturn(false);
    lenient()
        .when(authorizer.deny(any(), eq("testMetalake"), any(), any(), any()))
        .thenReturn(false);
    lenient()
        .when(authorizer.isOwner(any(), eq("testMetalake"), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              return object.type() == MetadataObject.Type.TABLE && ownedTable.equals(object.name());
            });
    lenient()
        .when(authorizer.hasDenyPolicy(any(), eq("testMetalake"), anySet(), any()))
        .thenReturn(false);
    return authorizer;
  }

  @Test
  public void testListShortCircuitDoesNotLeakAcrossParents() {
    makeCompletableFutureUseCurrentThread();
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      // Grant SELECT_TABLE only at schema s1; t2 lives under a different schema s2.
      GravitinoAuthorizer authorizer = mockSchemaScopedTableAuthorizer("s1");
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      NameIdentifier[] tables =
          new NameIdentifier[] {
            NameIdentifierUtil.ofTable("testMetalake", "testCatalog", "s1", "t1"),
            NameIdentifierUtil.ofTable("testMetalake", "testCatalog", "s2", "t2")
          };
      NameIdentifier[] filtered =
          MetadataAuthzHelper.filterByExpression(
              "testMetalake",
              AuthorizationExpressionConstants.FILTER_TABLE_AUTHORIZATION_EXPRESSION,
              Entity.EntityType.TABLE,
              tables);

      // Identifiers span two schemas, so the single-parent short-circuit must not fire. Per-object
      // filtering keeps only t1 (granted via s1) and never leaks t2 from the ungranted schema s2.
      Assertions.assertEquals(1, filtered.length);
      Assertions.assertEquals("t1", filtered[0].name());
    }
  }

  @Test
  public void testListNoParentGrantFallsBackToPerObject() {
    makeCompletableFutureUseCurrentThread();
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      GravitinoAuthorizer authorizer = mockTableOwnerOnlyAuthorizer("t1");
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      NameIdentifier[] filtered =
          MetadataAuthzHelper.filterByExpression(
              "testMetalake",
              AuthorizationExpressionConstants.FILTER_TABLE_AUTHORIZATION_EXPRESSION,
              Entity.EntityType.TABLE,
              threeTables());

      // No ancestor grant exists, so the short-circuit is skipped and per-object filtering returns
      // only the single table the user owns.
      Assertions.assertEquals(1, filtered.length);
      Assertions.assertEquals("t1", filtered[0].name());
    }
  }

  private static NameIdentifier[] threeTables() {
    return new NameIdentifier[] {
      NameIdentifierUtil.ofTable("testMetalake", "testCatalog", "testSchema", "t1"),
      NameIdentifierUtil.ofTable("testMetalake", "testCatalog", "testSchema", "t2"),
      NameIdentifierUtil.ofTable("testMetalake", "testCatalog", "testSchema", "t3")
    };
  }

  @Test
  public void testListShortCircuitParentGrantWithoutDenyReturnsAll() {
    makeCompletableFutureUseCurrentThread();
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      GravitinoAuthorizer authorizer = mockTableListAuthorizer(false, false);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      NameIdentifier[] filtered =
          MetadataAuthzHelper.filterByExpression(
              "testMetalake",
              AuthorizationExpressionConstants.FILTER_TABLE_AUTHORIZATION_EXPRESSION,
              Entity.EntityType.TABLE,
              threeTables());

      // The schema-level grant covers every table and no object-level deny is reported, so the
      // whole list is returned without consulting the per-table deny on t2.
      Assertions.assertEquals(3, filtered.length);
    }
  }

  @Test
  public void testListShortCircuitFallsBackWhenDenyMayExist() {
    makeCompletableFutureUseCurrentThread();
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      GravitinoAuthorizer authorizer = mockTableListAuthorizer(false, true);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      NameIdentifier[] filtered =
          MetadataAuthzHelper.filterByExpression(
              "testMetalake",
              AuthorizationExpressionConstants.FILTER_TABLE_AUTHORIZATION_EXPRESSION,
              Entity.EntityType.TABLE,
              threeTables());

      // A deny may exist, so the short-circuit is disabled and per-table filtering excludes t2.
      Assertions.assertEquals(2, filtered.length);
      Assertions.assertTrue(
          Arrays.stream(filtered).noneMatch(id -> "t2".equals(id.name())),
          "t2 must be filtered out by its table-level deny");
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Privilege.Name.class,
      names = {"PROBE_TABLE_LIKE", "SELECT_TABLE", "MODIFY_TABLE", "CREATE_TABLE", "CREATE_VIEW"})
  public void testListTableLikeShortCircuitSupportsEveryParentPrivilege(Privilege.Name privilege) {
    GravitinoAuthorizer authorizer =
        mockTableListRouteAuthorizer(Set.of(privilege), Set.of(), true);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] tables = threeTables();
          NameIdentifier[] filtered = filterTableLike(tables);

          Assertions.assertSame(tables, filtered);
          verify(authorizer, times(1))
              .hasDenyPolicy(any(), eq("testMetalake"), eq(Set.of(privilege)), any());
        });
  }

  @Test
  public void testListTableLikeShortCircuitIgnoresDenyOnIndependentPath() {
    GravitinoAuthorizer authorizer =
        mockTableListRouteAuthorizer(
            Set.of(Privilege.Name.SELECT_TABLE, Privilege.Name.MODIFY_TABLE),
            Set.of(Privilege.Name.MODIFY_TABLE),
            true);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] tables = threeTables();
          NameIdentifier[] filtered = filterTableLike(tables);

          Assertions.assertSame(
              tables,
              filtered,
              "A MODIFY_TABLE deny must not disable the independent SELECT_TABLE access path");
          verify(authorizer, times(1))
              .hasDenyPolicy(
                  any(), eq("testMetalake"), eq(Set.of(Privilege.Name.SELECT_TABLE)), any());
          verify(authorizer, times(0))
              .hasDenyPolicy(
                  any(), eq("testMetalake"), eq(Set.of(Privilege.Name.MODIFY_TABLE)), any());
        });
  }

  @Test
  public void testListTableLikeShortCircuitTriesNextPathAfterDeny() {
    GravitinoAuthorizer authorizer =
        mockTableListRouteAuthorizer(
            Set.of(Privilege.Name.SELECT_TABLE, Privilege.Name.MODIFY_TABLE),
            Set.of(Privilege.Name.SELECT_TABLE),
            true);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] tables = threeTables();
          NameIdentifier[] filtered = filterTableLike(tables);

          Assertions.assertSame(
              tables,
              filtered,
              "A denied SELECT_TABLE path must not hide a deny-free MODIFY_TABLE path");
          verify(authorizer, times(1))
              .hasDenyPolicy(
                  any(), eq("testMetalake"), eq(Set.of(Privilege.Name.SELECT_TABLE)), any());
          verify(authorizer, times(1))
              .hasDenyPolicy(
                  any(), eq("testMetalake"), eq(Set.of(Privilege.Name.MODIFY_TABLE)), any());
        });
  }

  @Test
  public void testListTableLikeShortCircuitRequiresUsePrivileges() {
    GravitinoAuthorizer authorizer =
        mockTableListRouteAuthorizer(Set.of(Privilege.Name.SELECT_TABLE), Set.of(), false);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] filtered = filterTableLike(threeTables());

          verify(authorizer, times(0)).hasDenyPolicy(any(), eq("testMetalake"), anySet(), any());
          Assertions.assertEquals(
              0,
              filtered.length,
              "The short-circuit must not bypass the table-like expression's use privileges");
        });
  }

  @Test
  public void testListShortCircuitOwnerIgnoresPrivilegeDenies() {
    GravitinoAuthorizer authorizer = mockTableListAuthorizer(true, true);
    withAuthorizer(
        authorizer,
        () -> {
          NameIdentifier[] tables = threeTables();
          NameIdentifier[] filtered =
              MetadataAuthzHelper.filterByExpression(
                  "testMetalake",
                  AuthorizationExpressionConstants.FILTER_TABLE_AUTHORIZATION_EXPRESSION,
                  Entity.EntityType.TABLE,
                  tables);

          Assertions.assertSame(
              tables,
              filtered,
              "Privilege denies do not invalidate an independent ancestor-owner access path");
          verify(authorizer, times(0)).hasDenyPolicy(any(), eq("testMetalake"), anySet(), any());
        });
  }

  private static NameIdentifier[] filterTableLike(NameIdentifier[] tables) {
    return MetadataAuthzHelper.filterByExpression(
        "testMetalake",
        AuthorizationExpressionConstants.LIST_TABLE_LIKE_AUTHORIZATION_EXPRESSION,
        Entity.EntityType.TABLE,
        tables);
  }

  private static void makeCompletableFutureUseCurrentThread() {
    try {
      Executor currentThread = Runnable::run;
      Class<MetadataAuthzHelper> jcasbinAuthorizerClass = MetadataAuthzHelper.class;
      Field field = jcasbinAuthorizerClass.getDeclaredField("executor");
      field.setAccessible(true);
      field.set(null, currentThread);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
