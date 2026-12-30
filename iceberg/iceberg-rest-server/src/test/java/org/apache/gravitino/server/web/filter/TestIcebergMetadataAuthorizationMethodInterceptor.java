/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package org.apache.gravitino.server.web.filter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.UriInfo;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.auth.ActiveRoles;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.iceberg.service.CatalogWrapperForREST;
import org.apache.gravitino.iceberg.service.IcebergCatalogWrapperManager;
import org.apache.gravitino.iceberg.service.IcebergRESTUtils;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.iceberg.service.provider.IcebergConfigProvider;
import org.apache.gravitino.iceberg.service.rest.IcebergConfigOperations;
import org.apache.gravitino.iceberg.service.rest.IcebergNamespaceOperations;
import org.apache.gravitino.iceberg.service.rest.IcebergTableOperations;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.AuthorizationMetadata;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.requests.ReportMetricsRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.glassfish.hk2.api.ActiveDescriptor;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/** Test for {@link IcebergMetadataAuthorizationMethodInterceptor}. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class TestIcebergMetadataAuthorizationMethodInterceptor {

  private static final String TEST_METALAKE = "test_metalake";
  private static final String TEST_CATALOG = "test_catalog";
  private static final String TEST_SCHEMA = "test_schema";

  @BeforeAll
  public void init() {
    // Initialize IcebergRESTServerContext with a mock config provider
    IcebergConfigProvider mockConfigProvider = Mockito.mock(IcebergConfigProvider.class);
    Mockito.when(mockConfigProvider.getMetalakeName()).thenReturn(TEST_METALAKE);
    Mockito.when(mockConfigProvider.getDefaultCatalogName()).thenReturn(TEST_CATALOG);
    IcebergRESTServerContext.create(mockConfigProvider, false, false, true, null);
  }

  @Test
  public void testExtractTableNameIdentifierWithEncodedTableName() throws Exception {
    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();

    // Get the method with annotations
    Method testMethod =
        TestOperations.class.getMethod(
            "testTableOperation", String.class, String.class, String.class);
    Parameter[] parameters = testMethod.getParameters();

    // Test with encoded table name (e.g., table name with special characters)
    String encodedTableName = RESTUtil.encodeString("my-table");
    Object[] args = new Object[] {TEST_CATALOG + "/", TEST_SCHEMA, encodedTableName};

    // Extract name identifiers
    Map<Entity.EntityType, NameIdentifier> nameIdentifierMap =
        interceptor.extractNameIdentifierFromParameters(parameters, args);

    // Verify metalake
    NameIdentifier metalakeId = nameIdentifierMap.get(Entity.EntityType.METALAKE);
    assertNotNull(metalakeId);
    assertEquals(TEST_METALAKE, metalakeId.name());

    // Verify catalog
    NameIdentifier catalogId = nameIdentifierMap.get(Entity.EntityType.CATALOG);
    assertNotNull(catalogId);
    assertEquals(TEST_CATALOG, catalogId.name());
    assertEquals(
        NameIdentifierUtil.ofCatalog(TEST_METALAKE, TEST_CATALOG).toString(), catalogId.toString());

    // Verify schema
    NameIdentifier schemaId = nameIdentifierMap.get(Entity.EntityType.SCHEMA);
    assertNotNull(schemaId);
    assertEquals(TEST_SCHEMA, schemaId.name());
    assertEquals(
        NameIdentifierUtil.ofSchema(TEST_METALAKE, TEST_CATALOG, TEST_SCHEMA).toString(),
        schemaId.toString());

    // Verify table - this tests that RESTUtil.decodeString is properly called on line 81
    NameIdentifier tableId = nameIdentifierMap.get(Entity.EntityType.TABLE);
    assertNotNull(tableId);
    assertEquals("my-table", tableId.name());
    assertEquals(
        NameIdentifierUtil.ofTable(TEST_METALAKE, TEST_CATALOG, TEST_SCHEMA, "my-table").toString(),
        tableId.toString());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "default_catalog", "default_catalog/"})
  void testDefaultCatalogAliasIsAuthorizedAsConfiguredCatalog(String catalogParam)
      throws Exception {
    // The dynamic provider executes the alias on the configured default catalog, so privileges must
    // be checked there and not on a user-created catalog that is named "default_catalog".
    Method method =
        TestOperations.class.getMethod(
            "testTableOperation", String.class, String.class, String.class);

    Map<Entity.EntityType, NameIdentifier> identifiers =
        new IcebergMetadataAuthorizationMethodInterceptor()
            .extractNameIdentifierFromParameters(
                method.getParameters(), new Object[] {catalogParam, TEST_SCHEMA, "tbl"});

    assertEquals(
        NameIdentifierUtil.ofCatalog(TEST_METALAKE, TEST_CATALOG),
        identifiers.get(Entity.EntityType.CATALOG));
    assertEquals(
        NameIdentifierUtil.ofSchema(TEST_METALAKE, TEST_CATALOG, TEST_SCHEMA),
        identifiers.get(Entity.EntityType.SCHEMA));
    assertEquals(
        NameIdentifierUtil.ofTable(TEST_METALAKE, TEST_CATALOG, TEST_SCHEMA, "tbl"),
        identifiers.get(Entity.EntityType.TABLE));
  }

  @ParameterizedTest
  @ValueSource(strings = {"table.with.dots", "table%2Ewith%2Edots", "table%2ewith%2edots"})
  void testLoadDottedTableReturnsBadRequestDuringAuthorization(String table) throws Throwable {
    IcebergCatalogWrapperManager wrapperManager = Mockito.mock(IcebergCatalogWrapperManager.class);
    CatalogWrapperForREST wrapper = Mockito.mock(CatalogWrapperForREST.class);
    Mockito.when(wrapperManager.getCatalogWrapper(TEST_CATALOG)).thenReturn(wrapper);
    resetContext(wrapperManager, false);

    Method method =
        IcebergTableOperations.class.getMethod(
            "loadTable",
            String.class,
            String.class,
            String.class,
            String.class,
            String.class,
            String.class);
    MethodInvocation invocation = Mockito.mock(MethodInvocation.class);
    Mockito.when(invocation.getMethod()).thenReturn(method);
    Mockito.when(invocation.getArguments())
        .thenReturn(new Object[] {TEST_CATALOG + "/", TEST_SCHEMA, table, "all", null, null});

    GravitinoAuthorizer authorizer = Mockito.mock(GravitinoAuthorizer.class);
    GravitinoAuthorizerProvider provider = Mockito.mock(GravitinoAuthorizerProvider.class);
    Mockito.when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);
    try (MockedStatic<AuthorizationUtils> authorization =
            Mockito.mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> providerStatic =
            Mockito.mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<PrincipalUtils> principalUtils = Mockito.mockStatic(PrincipalUtils.class)) {
      providerStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      principalUtils
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtils.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      IcebergMetadataAuthorizationMethodInterceptor interceptor =
          new IcebergMetadataAuthorizationMethodInterceptor();
      try (Response response = (Response) interceptor.invoke(invocation)) {
        assertEquals(400, response.getStatus());
        ErrorResponse error = (ErrorResponse) response.getEntity();
        assertEquals(400, error.code());
        assertEquals("IllegalNameIdentifierException", error.type());
        assertTrue(error.message().contains("table.with.dots"));
        assertTrue(error.message().contains("qualified-name separator"));
      }
      Mockito.verify(invocation, Mockito.never()).proceed();
      Mockito.verifyNoInteractions(authorizer);
    }
  }

  @ParameterizedTest
  @MethodSource("invalidNamespaceRequests")
  void testInvalidNamespaceIsBadRequestBeforeAuthorization(String operation, String namespace)
      throws Throwable {
    resetContext(null, false);
    boolean update = operation.equals("updateNamespace");
    Method method;
    Object[] args;
    if (update) {
      method =
          IcebergNamespaceOperations.class.getMethod(
              operation,
              String.class,
              String.class,
              UpdateNamespacePropertiesRequest.class,
              String.class,
              UriInfo.class);
      args =
          new Object[] {
            TEST_CATALOG + "/",
            namespace,
            Mockito.mock(UpdateNamespacePropertiesRequest.class),
            null,
            null
          };
    } else if (operation.equals("dropNamespace")) {
      method =
          IcebergNamespaceOperations.class.getMethod(
              operation, String.class, String.class, String.class, UriInfo.class);
      args = new Object[] {TEST_CATALOG + "/", namespace, null, null};
    } else {
      method = IcebergNamespaceOperations.class.getMethod(operation, String.class, String.class);
      args = new Object[] {TEST_CATALOG + "/", namespace};
    }
    MethodInvocation invocation = Mockito.mock(MethodInvocation.class);
    Mockito.when(invocation.getMethod()).thenReturn(method);
    Mockito.when(invocation.getArguments()).thenReturn(args);
    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();

    try (MockedStatic<AuthorizationUtils> authorization =
            Mockito.mockStatic(AuthorizationUtils.class);
        Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(400, response.getStatus());
      ErrorResponse error = (ErrorResponse) response.getEntity();
      assertEquals(400, error.code());
      assertEquals("BadRequestException", error.type());
      assertTrue(error.message().contains("contains '.'"));
      authorization.verifyNoInteractions();
    }
    Mockito.verify(invocation, Mockito.never()).proceed();
  }

  @Test
  void testNamespaceLevelsAreDecodedOnlyOnce() throws Exception {
    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();
    Method method =
        IcebergNamespaceOperations.class.getMethod("loadNamespace", String.class, String.class);
    Map<Entity.EntityType, NameIdentifier> identifiers =
        interceptor.extractNameIdentifierFromParameters(
            method.getParameters(), new Object[] {TEST_CATALOG + "/", "a%252Eb"});
    assertEquals("a%2Eb", identifiers.get(Entity.EntityType.SCHEMA).name());
  }

  @Test
  public void testExtractTableNameIdentifierWithSpecialCharacters() throws Exception {
    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();

    Method testMethod =
        TestOperations.class.getMethod(
            "testTableOperation", String.class, String.class, String.class);
    Parameter[] parameters = testMethod.getParameters();

    // Test with table name containing special characters that need URL encoding
    String tableNameWithSpecialChars = "table/with%special&chars";
    String encodedTableName = RESTUtil.encodeString(tableNameWithSpecialChars);
    Object[] args = new Object[] {TEST_CATALOG + "/", TEST_SCHEMA, encodedTableName};

    Map<Entity.EntityType, NameIdentifier> nameIdentifierMap =
        interceptor.extractNameIdentifierFromParameters(parameters, args);

    // Verify that the table name is properly decoded
    NameIdentifier tableId = nameIdentifierMap.get(Entity.EntityType.TABLE);
    assertNotNull(tableId);
    assertEquals(tableNameWithSpecialChars, tableId.name());
  }

  @Test
  public void testExtractTableNameIdentifierWithSimpleTableName() throws Exception {
    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();

    Method testMethod =
        TestOperations.class.getMethod(
            "testTableOperation", String.class, String.class, String.class);
    Parameter[] parameters = testMethod.getParameters();

    // Test with simple table name (no special characters)
    String simpleTableName = "simple_table";
    Object[] args = new Object[] {TEST_CATALOG + "/", TEST_SCHEMA, simpleTableName};

    Map<Entity.EntityType, NameIdentifier> nameIdentifierMap =
        interceptor.extractNameIdentifierFromParameters(parameters, args);

    // Verify that the table name is properly processed
    NameIdentifier tableId = nameIdentifierMap.get(Entity.EntityType.TABLE);
    assertNotNull(tableId);
    assertEquals(simpleTableName, tableId.name());
  }

  @Test
  public void testIsExceptionPropagate() {
    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();

    // Test Iceberg exception propagation
    Exception icebergException = new org.apache.iceberg.exceptions.NoSuchTableException("test");
    assertTrue(interceptor.isExceptionPropagate(icebergException));

    // Test non-Iceberg exception
    Exception otherException = new RuntimeException("test");
    assertFalse(interceptor.isExceptionPropagate(otherException));
  }

  @Test
  public void testExtractNestedSchemaNamespace() throws Exception {
    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();

    Method testMethod =
        TestOperations.class.getMethod(
            "testTableOperation", String.class, String.class, String.class);
    Parameter[] parameters = testMethod.getParameters();

    String encodedNamespace =
        RESTUtil.encodeNamespace(
            Namespace.of("A", "B", "C"), IcebergRESTUtils.NAMESPACE_SEPARATOR_URLENCODED_UTF_8);
    Object[] args = new Object[] {TEST_CATALOG + "/", encodedNamespace, "my_table"};

    Config mockConfig = Mockito.mock(Config.class);
    Mockito.when(mockConfig.get(Configs.SCHEMA_SEPARATOR)).thenReturn(":");
    Config previousConfig =
        (Config) FieldUtils.readField(GravitinoEnv.getInstance(), "config", true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", mockConfig, true);
    try {
      Map<Entity.EntityType, NameIdentifier> nameIdentifierMap =
          interceptor.extractNameIdentifierFromParameters(parameters, args);

      NameIdentifier schemaId = nameIdentifierMap.get(Entity.EntityType.SCHEMA);
      assertNotNull(schemaId);
      assertEquals("A:B:C", schemaId.name());
    } finally {
      FieldUtils.writeField(GravitinoEnv.getInstance(), "config", previousConfig, true);
    }
  }

  @Test
  public void testExtractFlatSchemaNamespace() throws Exception {
    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();

    Method testMethod =
        TestOperations.class.getMethod(
            "testTableOperation", String.class, String.class, String.class);
    Parameter[] parameters = testMethod.getParameters();

    String encodedNamespace =
        RESTUtil.encodeNamespace(
            Namespace.of("my_schema"), IcebergRESTUtils.NAMESPACE_SEPARATOR_URLENCODED_UTF_8);
    Object[] args = new Object[] {TEST_CATALOG + "/", encodedNamespace, "my_table"};

    Config mockConfig = Mockito.mock(Config.class);
    Mockito.when(mockConfig.get(Configs.SCHEMA_SEPARATOR)).thenReturn(":");
    Config previousConfig =
        (Config) FieldUtils.readField(GravitinoEnv.getInstance(), "config", true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", mockConfig, true);
    try {
      Map<Entity.EntityType, NameIdentifier> nameIdentifierMap =
          interceptor.extractNameIdentifierFromParameters(parameters, args);

      NameIdentifier schemaId = nameIdentifierMap.get(Entity.EntityType.SCHEMA);
      assertNotNull(schemaId);
      assertEquals("my_schema", schemaId.name());
    } finally {
      FieldUtils.writeField(GravitinoEnv.getInstance(), "config", previousConfig, true);
    }
  }

  @Test
  public void testInvokeSkipsAuthorizationForRestCatalog() throws Throwable {
    IcebergCatalogWrapperManager wrapperManager = Mockito.mock(IcebergCatalogWrapperManager.class);
    CatalogWrapperForREST wrapper = Mockito.mock(CatalogWrapperForREST.class);
    RESTCatalog restCatalog = Mockito.mock(RESTCatalog.class);
    Mockito.when(wrapperManager.getCatalogWrapper(TEST_CATALOG)).thenReturn(wrapper);
    Mockito.when(wrapper.getCatalog()).thenReturn(restCatalog);
    Mockito.when(wrapper.forwardsUserToken()).thenReturn(true);
    resetContext(wrapperManager, true);

    Method method =
        TestOperations.class.getMethod(
            "testTableOperationWithAuthorizationExpression",
            String.class,
            String.class,
            String.class);
    MethodInvocation invocation = Mockito.mock(MethodInvocation.class);
    Mockito.when(invocation.getMethod()).thenReturn(method);
    Mockito.when(invocation.getArguments())
        .thenReturn(new Object[] {TEST_CATALOG + "/", TEST_SCHEMA, "tbl"});
    Mockito.when(invocation.proceed()).thenReturn("PROCEEDED");

    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor() {
          @Override
          protected Optional<AuthorizationHandler> createAuthorizationHandler(
              Method method,
              Parameter[] parameters,
              Object[] args,
              Map<Entity.EntityType, NameIdentifier> nameIdentifierMap) {
            return Optional.of(
                new AuthorizationHandler() {
                  @Override
                  public void process(Map<Entity.EntityType, NameIdentifier> nameIdentifierMap)
                      throws ForbiddenException {
                    throw new RuntimeException("test");
                  }

                  @Override
                  public boolean authorizationCompleted() {
                    return false;
                  }

                  @Override
                  public Entity.EntityType entityType() {
                    return Entity.EntityType.TABLE;
                  }
                });
          }
        };
    Object result = interceptor.invoke(invocation);

    assertEquals("PROCEEDED", result);
    Mockito.verify(invocation, Mockito.times(1)).proceed();
  }

  @Test
  public void testNonIcebergCatalogDoesNotSkipAuthorization() {
    // A prefix naming a catalog of another kind is authorized normally instead of failing with
    // an internal error inside the authorization step.
    IcebergCatalogWrapperManager wrapperManager = Mockito.mock(IcebergCatalogWrapperManager.class);
    Mockito.when(wrapperManager.getCatalogWrapper("glue_catalog"))
        .thenThrow(new IllegalArgumentException("Catalog glue_catalog is not an Iceberg catalog"));
    resetContext(wrapperManager, true);

    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();
    assertFalse(
        interceptor.shouldSkipAuthorization(
            Map.of(Entity.EntityType.CATALOG, NameIdentifier.of(TEST_METALAKE, "glue_catalog"))));
  }

  @Test
  public void testServiceAccountRestCatalogDoesNotSkipAuthorization() {
    // A REST backend connected as a service account presents one identity to the remote catalog,
    // so the remote cannot authorize individual users and this server must.
    IcebergCatalogWrapperManager wrapperManager = Mockito.mock(IcebergCatalogWrapperManager.class);
    CatalogWrapperForREST wrapper = Mockito.mock(CatalogWrapperForREST.class);
    Mockito.when(wrapperManager.getCatalogWrapper(TEST_CATALOG)).thenReturn(wrapper);
    Mockito.when(wrapper.isRESTCatalog()).thenReturn(true);
    Mockito.when(wrapper.forwardsUserToken()).thenReturn(false);
    resetContext(wrapperManager, true);

    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();
    assertFalse(
        interceptor.shouldSkipAuthorization(
            Map.of(Entity.EntityType.CATALOG, NameIdentifier.of(TEST_METALAKE, TEST_CATALOG))));
  }

  @Test
  public void testConfigEndpointIsAuthorizedOnTheWarehouseCatalog() throws Exception {
    Assertions.assertTrue(
        new IcebergRESTAuthInterceptionService()
            .getDescriptorFilter()
            .matches(descriptorFor(IcebergConfigOperations.class)));

    Method getConfig = IcebergConfigOperations.class.getMethod("getConfig", String.class);
    AuthorizationExpression expression = getConfig.getAnnotation(AuthorizationExpression.class);
    assertNotNull(expression);
    assertEquals(
        AuthorizationExpressionConstants.LOAD_CATALOG_AUTHORIZATION_EXPRESSION,
        expression.expression());

    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();
    // The warehouse names the catalog; an empty warehouse means the default catalog.
    assertEquals(
        NameIdentifierUtil.ofCatalog(TEST_METALAKE, "other_catalog"),
        interceptor
            .extractNameIdentifierFromParameters(
                getConfig.getParameters(), new Object[] {"other_catalog"})
            .get(Entity.EntityType.CATALOG));
    assertEquals(
        NameIdentifierUtil.ofCatalog(TEST_METALAKE, TEST_CATALOG),
        interceptor
            .extractNameIdentifierFromParameters(getConfig.getParameters(), new Object[] {""})
            .get(Entity.EntityType.CATALOG));
  }

  private static ActiveDescriptor<?> descriptorFor(Class<?> clazz) {
    ActiveDescriptor<?> descriptor = Mockito.mock(ActiveDescriptor.class);
    Mockito.when(descriptor.getImplementation()).thenReturn(clazz.getName());
    return descriptor;
  }

  @Test
  public void testMetricsReportDoesNotSkipAuthorizationForRestCatalog() throws Exception {
    IcebergCatalogWrapperManager wrapperManager = Mockito.mock(IcebergCatalogWrapperManager.class);
    CatalogWrapperForREST wrapper = Mockito.mock(CatalogWrapperForREST.class);
    Mockito.when(wrapperManager.getCatalogWrapper(TEST_CATALOG)).thenReturn(wrapper);
    Mockito.when(wrapper.forwardsUserToken()).thenReturn(true);
    resetContext(wrapperManager, true);

    Method method =
        IcebergTableOperations.class.getMethod(
            "reportTableMetrics",
            String.class,
            String.class,
            String.class,
            ReportMetricsRequest.class);
    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();

    assertFalse(
        interceptor.shouldSkipAuthorization(
            method,
            Map.of(Entity.EntityType.CATALOG, NameIdentifier.of(TEST_METALAKE, TEST_CATALOG))));
    Mockito.verifyNoInteractions(wrapperManager);
  }

  @Test
  public void testInvokeDoesNotSkipAuthorizationForNonRestCatalog() throws Throwable {
    IcebergCatalogWrapperManager wrapperManager = Mockito.mock(IcebergCatalogWrapperManager.class);
    CatalogWrapperForREST wrapper = Mockito.mock(CatalogWrapperForREST.class);
    Catalog nonRestCatalog = Mockito.mock(Catalog.class);
    Mockito.when(wrapperManager.getCatalogWrapper(TEST_CATALOG)).thenReturn(wrapper);
    Mockito.when(wrapper.getCatalog()).thenReturn(nonRestCatalog);
    Mockito.when(wrapper.forwardsUserToken()).thenReturn(false);
    resetContext(wrapperManager, true);

    Method method =
        TestOperations.class.getMethod(
            "testTableOperationWithAuthorizationExpression",
            String.class,
            String.class,
            String.class);
    MethodInvocation invocation = Mockito.mock(MethodInvocation.class);
    Mockito.when(invocation.getMethod()).thenReturn(method);
    Mockito.when(invocation.getArguments())
        .thenReturn(new Object[] {TEST_CATALOG + "/", TEST_SCHEMA, "tbl"});
    Mockito.when(invocation.proceed()).thenReturn("PROCEEDED");

    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor() {
          @Override
          protected Optional<AuthorizationHandler> createAuthorizationHandler(
              Method method,
              Parameter[] parameters,
              Object[] args,
              Map<Entity.EntityType, NameIdentifier> nameIdentifierMap) {
            return Optional.of(
                new AuthorizationHandler() {
                  @Override
                  public void process(Map<Entity.EntityType, NameIdentifier> nameIdentifierMap)
                      throws ForbiddenException {
                    throw new RuntimeException("test");
                  }

                  @Override
                  public boolean authorizationCompleted() {
                    return false;
                  }

                  @Override
                  public Entity.EntityType entityType() {
                    return Entity.EntityType.TABLE;
                  }
                });
          }
        };
    Object result = interceptor.invoke(invocation);

    assertNotEquals("PROCEEDED", result);
  }

  @Test
  public void testShouldSkipAuthorizationReturnsFalseWhenCatalogDoesNotExist() {
    IcebergCatalogWrapperManager wrapperManager = Mockito.mock(IcebergCatalogWrapperManager.class);
    Mockito.when(wrapperManager.getCatalogWrapper(TEST_CATALOG))
        .thenThrow(
            new NoSuchCatalogException(
                "Couldn't find Iceberg configuration for catalog %s", TEST_CATALOG));
    resetContext(wrapperManager, true);

    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();

    assertFalse(
        interceptor.shouldSkipAuthorization(
            Map.of(Entity.EntityType.CATALOG, NameIdentifier.of(TEST_METALAKE, TEST_CATALOG))));
    Mockito.verify(wrapperManager).getCatalogWrapper(TEST_CATALOG);
  }

  private void resetContext(IcebergCatalogWrapperManager wrapperManager) {
    resetContext(wrapperManager, true);
  }

  private void resetContext(
      IcebergCatalogWrapperManager wrapperManager, boolean skipAuthorizationForRestBackend) {
    IcebergConfigProvider mockConfigProvider = Mockito.mock(IcebergConfigProvider.class);
    Mockito.when(mockConfigProvider.getMetalakeName()).thenReturn(TEST_METALAKE);
    Mockito.when(mockConfigProvider.getDefaultCatalogName()).thenReturn(TEST_CATALOG);
    IcebergRESTServerContext.create(
        mockConfigProvider, false, false, skipAuthorizationForRestBackend, wrapperManager);
  }

  @Test
  public void testInvokeDoesNotSkipAuthorizationForRestCatalogWhenFlagDisabled() throws Throwable {
    IcebergCatalogWrapperManager wrapperManager = Mockito.mock(IcebergCatalogWrapperManager.class);
    CatalogWrapperForREST wrapper = Mockito.mock(CatalogWrapperForREST.class);
    RESTCatalog restCatalog = Mockito.mock(RESTCatalog.class);
    Mockito.when(wrapperManager.getCatalogWrapper(TEST_CATALOG)).thenReturn(wrapper);
    Mockito.when(wrapper.getCatalog()).thenReturn(restCatalog);
    Mockito.when(wrapper.forwardsUserToken()).thenReturn(true);
    resetContext(wrapperManager, false);

    Method method =
        TestOperations.class.getMethod(
            "testTableOperationWithAuthorizationExpression",
            String.class,
            String.class,
            String.class);
    MethodInvocation invocation = Mockito.mock(MethodInvocation.class);
    Mockito.when(invocation.getMethod()).thenReturn(method);
    Mockito.when(invocation.getArguments())
        .thenReturn(new Object[] {TEST_CATALOG + "/", TEST_SCHEMA, "tbl"});
    Mockito.when(invocation.proceed()).thenReturn("PROCEEDED");

    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor() {
          @Override
          protected Optional<AuthorizationHandler> createAuthorizationHandler(
              Method method,
              Parameter[] parameters,
              Object[] args,
              Map<Entity.EntityType, NameIdentifier> nameIdentifierMap) {
            throw new RuntimeException("test");
          }
        };
    Object result = interceptor.invoke(invocation);

    assertNotEquals("PROCEEDED", result);
  }

  @Test
  public void testInvokeSkipAuthorizationStillUsesCommonProceedExceptionMapping() throws Throwable {
    IcebergCatalogWrapperManager wrapperManager = Mockito.mock(IcebergCatalogWrapperManager.class);
    CatalogWrapperForREST wrapper = Mockito.mock(CatalogWrapperForREST.class);
    RESTCatalog restCatalog = Mockito.mock(RESTCatalog.class);
    Mockito.when(wrapperManager.getCatalogWrapper(TEST_CATALOG)).thenReturn(wrapper);
    Mockito.when(wrapper.getCatalog()).thenReturn(restCatalog);
    Mockito.when(wrapper.forwardsUserToken()).thenReturn(true);
    resetContext(wrapperManager, true);

    Method method =
        TestOperations.class.getMethod(
            "testTableOperationWithAuthorizationExpression",
            String.class,
            String.class,
            String.class);
    MethodInvocation invocation = Mockito.mock(MethodInvocation.class);
    Mockito.when(invocation.getMethod()).thenReturn(method);
    Mockito.when(invocation.getArguments())
        .thenReturn(new Object[] {TEST_CATALOG + "/", TEST_SCHEMA, "tbl"});
    Mockito.when(invocation.proceed()).thenThrow(new RuntimeException("operation failed"));

    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();
    Object result = interceptor.invoke(invocation);

    assertTrue(result instanceof Response);
    Response response = (Response) result;
    assertEquals(500, response.getStatus());
    ErrorResponse errorResponse = (ErrorResponse) response.getEntity();
    assertEquals("operation failed", errorResponse.message());
  }

  @Test
  public void testInvokeShouldSkipAuthorizationWrapperLookupFailureReturnsAuthInternalError()
      throws Throwable {
    IcebergCatalogWrapperManager wrapperManager = Mockito.mock(IcebergCatalogWrapperManager.class);
    // An unexpected lookup failure is a server error. (An IllegalArgumentException, such as a
    // prefix naming a catalog that is not an Iceberg catalog, is authorized normally instead.)
    Mockito.when(wrapperManager.getCatalogWrapper(TEST_CATALOG))
        .thenThrow(new IllegalStateException("wrapper lookup failed"));
    resetContext(wrapperManager, true);

    Method method =
        TestOperations.class.getMethod(
            "testTableOperationWithAuthorizationExpression",
            String.class,
            String.class,
            String.class);
    MethodInvocation invocation = Mockito.mock(MethodInvocation.class);
    Mockito.when(invocation.getMethod()).thenReturn(method);
    Mockito.when(invocation.getArguments())
        .thenReturn(new Object[] {TEST_CATALOG + "/", TEST_SCHEMA, "tbl"});
    Mockito.when(invocation.proceed()).thenReturn("PROCEEDED");

    IcebergMetadataAuthorizationMethodInterceptor interceptor =
        new IcebergMetadataAuthorizationMethodInterceptor();
    Object result = interceptor.invoke(invocation);

    assertTrue(result instanceof Response);
    Response response = (Response) result;
    assertEquals(500, response.getStatus());
    ErrorResponse errorResponse = (ErrorResponse) response.getEntity();
    assertEquals("RuntimeException", errorResponse.type());
    assertTrue(
        errorResponse.message().contains("Authorization failed due to system internal error"));
  }

  @Test
  public void testInvokeRejectsUnheldActiveRolesWith403() throws Throwable {
    // Standard authorization runs (not proxying to a REST backend), so the membership check
    // applies.
    resetContext(null, false);

    Method method =
        TestOperations.class.getMethod(
            "testTableOperationWithAuthorizationExpression",
            String.class,
            String.class,
            String.class);
    MethodInvocation invocation = Mockito.mock(MethodInvocation.class);
    Mockito.when(invocation.getMethod()).thenReturn(method);
    Mockito.when(invocation.getArguments())
        .thenReturn(new Object[] {TEST_CATALOG + "/", TEST_SCHEMA, "tbl"});

    // The caller declares an active role via the header; the authorizer reports it as unheld.
    UserPrincipal principal =
        new UserPrincipal("tester")
            .withActiveRoles(ActiveRoles.of(Collections.singletonList("ghostRole")));
    GravitinoAuthorizer authorizer = Mockito.mock(GravitinoAuthorizer.class);
    Mockito.when(
            authorizer.findUnheldRoles(
                Mockito.any(), Mockito.eq(TEST_METALAKE), Mockito.any(), Mockito.any()))
        .thenReturn(Collections.singleton("ghostRole"));

    try (MockedStatic<PrincipalUtils> principalUtils = Mockito.mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> providerStatic =
            Mockito.mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtils.when(PrincipalUtils::getCurrentPrincipal).thenReturn(principal);
      principalUtils.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      GravitinoAuthorizerProvider provider = Mockito.mock(GravitinoAuthorizerProvider.class);
      providerStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      Mockito.when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);

      IcebergMetadataAuthorizationMethodInterceptor interceptor =
          new IcebergMetadataAuthorizationMethodInterceptor();
      Object result = interceptor.invoke(invocation);

      assertTrue(result instanceof Response);
      Response response = (Response) result;
      assertEquals(403, response.getStatus());
      ErrorResponse errorResponse = (ErrorResponse) response.getEntity();
      assertTrue(errorResponse.message().contains("ghostRole"));
      Mockito.verify(invocation, Mockito.never()).proceed();
    }
  }

  private static Stream<Arguments> invalidNamespaceRequests() {
    return Stream.of("loadNamespace", "namespaceExists", "updateNamespace", "dropNamespace")
        .flatMap(
            operation ->
                Stream.of(
                        "a.b",
                        "a%2Eb",
                        "a%2eb",
                        ".",
                        "..",
                        "%2e%2e",
                        "parent%1Fa.b",
                        "a%2Eb%1Fchild")
                    .map(namespace -> Arguments.of(operation, namespace)));
  }

  /** Test operations class to provide method annotations for testing. */
  @SuppressWarnings("unused")
  public static class TestOperations {
    public void testTableOperation(
        @AuthorizationMetadata(type = Entity.EntityType.CATALOG) String prefix,
        @AuthorizationMetadata(type = Entity.EntityType.SCHEMA) String namespace,
        @AuthorizationMetadata(type = Entity.EntityType.TABLE) String table) {
      // Test method
    }

    @AuthorizationExpression(expression = "true")
    public void testTableOperationWithAuthorizationExpression(
        @AuthorizationMetadata(type = Entity.EntityType.CATALOG) String prefix,
        @AuthorizationMetadata(type = Entity.EntityType.SCHEMA) String namespace,
        @AuthorizationMetadata(type = Entity.EntityType.TABLE) String table) {
      // Test method
    }
  }
}
