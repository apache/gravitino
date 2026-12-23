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
package org.apache.gravitino.server.web.filter;

import static org.apache.gravitino.authorization.Privilege.Name.CREATE_TABLE;
import static org.apache.gravitino.authorization.Privilege.Name.CREATE_VIEW;
import static org.apache.gravitino.authorization.Privilege.Name.USE_CATALOG;
import static org.apache.gravitino.authorization.Privilege.Name.USE_SCHEMA;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.UriInfo;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.iceberg.common.IcebergConfig;
import org.apache.gravitino.iceberg.service.CatalogWrapperForREST;
import org.apache.gravitino.iceberg.service.FederatedCatalogWrapper;
import org.apache.gravitino.iceberg.service.IcebergCatalogWrapperManager;
import org.apache.gravitino.iceberg.service.IcebergObjectMapper;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.iceberg.service.dispatcher.IcebergTableOperationDispatcher;
import org.apache.gravitino.iceberg.service.dispatcher.IcebergViewOperationDispatcher;
import org.apache.gravitino.iceberg.service.idempotency.IcebergIdempotencyManager;
import org.apache.gravitino.iceberg.service.provider.IcebergConfigProvider;
import org.apache.gravitino.iceberg.service.rest.IcebergTableOperations;
import org.apache.gravitino.iceberg.service.rest.IcebergViewOperations;
import org.apache.gravitino.listener.EventBus;
import org.apache.gravitino.listener.api.event.BaseEvent;
import org.apache.gravitino.listener.api.event.EventSource;
import org.apache.gravitino.listener.api.event.server.AuthorizationDenialFailureEvent;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ServiceUnavailableException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.jdbc.JdbcCatalogWithMetadataLocationSupport;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ConfigResponseParser;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

class TestIcebergLoadAndDropAuthorizationAudit {
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

  private GravitinoAuthorizer authorizer;
  private EventBus eventBus;
  private CatalogWrapperForREST wrapper;
  private IcebergCatalogWrapperManager wrapperManager;
  private IcebergMetadataAuthorizationMethodInterceptor interceptor;
  private MockedStatic<PrincipalUtils> principals;
  private MockedStatic<AuthorizationUtils> authorization;
  private MockedStatic<GravitinoAuthorizerProvider> providers;
  private MockedStatic<GravitinoEnv> environments;

  @BeforeEach
  void setUp() {
    IcebergConfigProvider configProvider = mock(IcebergConfigProvider.class);
    when(configProvider.getMetalakeName()).thenReturn("ml");
    when(configProvider.getDefaultCatalogName()).thenReturn("cat");
    wrapperManager = mock(IcebergCatalogWrapperManager.class);
    wrapper = mock(CatalogWrapperForREST.class);
    when(wrapper.supportsTableExistenceCheck()).thenCallRealMethod();
    when(wrapper.supportsTableLoad()).thenCallRealMethod();
    when(wrapper.supportsViewExistenceCheck()).thenCallRealMethod();
    when(wrapperManager.getCatalogWrapper("cat")).thenReturn(wrapper);
    IcebergRESTServerContext.create(configProvider, false, false, true, wrapperManager);

    authorizer = mock(GravitinoAuthorizer.class);
    GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
    when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);
    providers = mockStatic(GravitinoAuthorizerProvider.class);
    providers.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
    principals = mockStatic(PrincipalUtils.class);
    principals.when(PrincipalUtils::getCurrentPrincipal).thenReturn(new UserPrincipal("reader"));
    principals.when(PrincipalUtils::getCurrentUserName).thenReturn("reader");
    authorization = mockStatic(AuthorizationUtils.class);

    eventBus = mock(EventBus.class);
    GravitinoEnv env = mock(GravitinoEnv.class);
    when(env.eventBus()).thenReturn(eventBus);
    environments = mockStatic(GravitinoEnv.class);
    environments.when(GravitinoEnv::getInstance).thenReturn(env);
    interceptor = new IcebergMetadataAuthorizationMethodInterceptor();
  }

  @AfterEach
  void tearDown() {
    environments.close();
    authorization.close();
    principals.close();
    providers.close();
  }

  @ParameterizedTest
  @ValueSource(strings = {"loadTable", "loadView"})
  void testLoadDenialRecordsObjectAndExpression(String operation) throws Throwable {
    MethodInvocation invocation = loadInvocation(operation, "cat/");
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(403, response.getStatus());
      assertEquals("ForbiddenException", ((ErrorResponse) response.getEntity()).type());
    }
    ArgumentCaptor<BaseEvent> event = ArgumentCaptor.forClass(BaseEvent.class);
    verify(eventBus).dispatchEvent(event.capture());
    AuthorizationDenialFailureEvent denial =
        assertInstanceOf(AuthorizationDenialFailureEvent.class, event.getValue());
    assertEquals("reader", denial.user());
    assertEquals(NameIdentifier.of("ml", "cat", "s", "object"), denial.identifier());
    assertEquals(operation, denial.methodName());
    assertEquals(EventSource.GRAVITINO_ICEBERG_REST_SERVER, denial.eventSource());
    assertEquals(
        invocation.getMethod().getAnnotation(AuthorizationExpression.class).expression(),
        denial.expression());
    verify(invocation, never()).proceed();
  }

  @ParameterizedTest
  @ValueSource(strings = {"loadTable", "loadView"})
  void testAllowedLoadDoesNotRecordDenial(String operation) throws Throwable {
    when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(true);
    MethodInvocation invocation = loadInvocation(operation, "cat/");
    when(invocation.proceed()).thenReturn("loaded");
    assertEquals("loaded", interceptor.invoke(invocation));
    verify(eventBus, never()).dispatchEvent(any());
  }

  @ParameterizedTest
  @ValueSource(strings = {"loadTable", "loadView"})
  void testBackendForbiddenDuringAuthorizationDoesNotRecordDenial(String operation)
      throws Throwable {
    when(wrapperManager.getCatalogWrapper("cat"))
        .thenThrow(new ForbiddenException("Backend credentials rejected"));
    MethodInvocation invocation = loadInvocation(operation, "cat/");
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(403, response.getStatus());
      assertEquals(
          "Backend credentials rejected", ((ErrorResponse) response.getEntity()).message());
    }
    verify(eventBus, never()).dispatchEvent(any());
    verify(invocation, never()).proceed();
  }

  @ParameterizedTest
  @ValueSource(strings = {"loadTable", "loadView"})
  void testBackendForbiddenAfterAuthorizationDoesNotRecordDenial(String operation)
      throws Throwable {
    when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(true);
    MethodInvocation invocation = loadInvocation(operation, "cat/");
    when(invocation.proceed()).thenThrow(new ForbiddenException("Backend credentials rejected"));
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(403, response.getStatus());
      assertEquals(
          "Backend credentials rejected", ((ErrorResponse) response.getEntity()).message());
    }
    verify(eventBus, never()).dispatchEvent(any());
    verify(invocation).proceed();
  }

  @ParameterizedTest
  @CsvSource({
    "loadTable,false,403",
    "loadView,false,403",
    "loadTable,true,400",
    "loadView,true,400"
  })
  void testNonIcebergCatalogIsClientErrorOnlyForVisibleCatalog(
      String operation, boolean owner, int status) throws Throwable {
    when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(owner);
    when(wrapperManager.getCatalogWrapper("cat"))
        .thenThrow(new IllegalArgumentException("Catalog cat is not an Iceberg catalog"));
    MethodInvocation invocation = loadInvocation(operation, "cat/");
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(status, response.getStatus());
    }
    verify(invocation, never()).proceed();
  }

  @ParameterizedTest
  @CsvSource({
    "loadTable,false,403",
    "loadView,false,403",
    "loadTable,true,404",
    "loadView,true,404"
  })
  void testMissingCatalogDoesNotBecomeInternalError(String operation, boolean owner, int status)
      throws Throwable {
    when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(owner);
    when(wrapperManager.getCatalogWrapper("cat"))
        .thenThrow(new NoSuchCatalogException("Catalog cat does not exist"));
    MethodInvocation invocation = loadInvocation(operation, "cat/");
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(status, response.getStatus());
      ErrorResponse error = (ErrorResponse) response.getEntity();
      assertEquals(owner ? "NoSuchNamespaceException" : "ForbiddenException", error.type());
      assertEquals(
          owner
              ? "No Iceberg configuration for catalog 'cat'"
              : "Not authorized to access catalog 'cat'",
          error.message());
    }
    verify(invocation, never()).proceed();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testCatalogLookupFailurePreservesCause(boolean missing) {
    when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(true);
    RuntimeException cause =
        missing
            ? new NoSuchCatalogException("Catalog cat does not exist")
            : new IllegalArgumentException("Catalog cat is not an Iceberg catalog");
    when(wrapperManager.getCatalogWrapper("cat")).thenThrow(cause);
    Class<? extends RuntimeException> expectedType =
        missing ? NoSuchNamespaceException.class : BadRequestException.class;

    RuntimeException failure =
        assertThrows(
            expectedType,
            () ->
                IcebergLoadAuthzHandlerHelper.getCatalogWrapper(
                    "cat",
                    Map.of(
                        EntityType.METALAKE, NameIdentifier.of("ml"),
                        EntityType.CATALOG, NameIdentifier.of("ml", "cat"))));

    assertSame(cause, failure.getCause());
    assertEquals(
        missing ? "No Iceberg configuration for catalog 'cat'" : cause.getMessage(),
        failure.getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"loadTable", "loadView"})
  void testMalformedCatalogPrefixIsBadRequest(String operation) throws Throwable {
    MethodInvocation invocation = loadInvocation(operation, "ml.cat/");
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(400, response.getStatus());
      assertEquals("BadRequestException", ((ErrorResponse) response.getEntity()).type());
    }
    verify(wrapperManager, never()).getCatalogWrapper(any());
    verify(eventBus, never()).dispatchEvent(any());
    verify(invocation, never()).proceed();
  }

  @ParameterizedTest
  @CsvSource({
    "dropTable, CREATE_TABLE, false, 404, NoSuchTableException",
    "dropView, CREATE_VIEW, false, 404, NoSuchViewException",
    "dropTable, CREATE_TABLE, true, 403, ForbiddenException",
    "dropView, CREATE_VIEW, true, 403, ForbiddenException"
  })
  void testCreatorCanOnlyCheckExistenceOnDrop(
      String operation, Privilege.Name create, boolean exists, int status, String error)
      throws Throwable {
    grant(USE_CATALOG, USE_SCHEMA, create);
    TableIdentifier target = TableIdentifier.of("s", "my object");
    when(wrapper.tableExists(target)).thenReturn(exists);
    when(wrapper.supportsViewOperations()).thenReturn(true);
    when(wrapper.viewExists(target)).thenReturn(exists);
    MethodInvocation invocation = dropInvocation(operation);
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(status, response.getStatus());
      assertEquals(error, ((ErrorResponse) response.getEntity()).type());
    }
    if (operation.equals("dropTable")) {
      verify(wrapper).tableExists(target);
      verify(wrapper, never()).viewExists(any());
    } else {
      verify(wrapper).viewExists(target);
      verify(wrapper, never()).tableExists(any());
    }
    verify(invocation, never()).proceed();
    if (exists) {
      verify(eventBus).dispatchEvent(any(AuthorizationDenialFailureEvent.class));
    } else {
      verify(eventBus, never()).dispatchEvent(any());
    }
  }

  @ParameterizedTest
  @MethodSource("insufficientDropPrivileges")
  void testDropWithoutRequiredPrivilegesDoesNotProbe(String operation, Privilege.Name[] privileges)
      throws Throwable {
    grant(privileges);
    MethodInvocation invocation = dropInvocation(operation);
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(403, response.getStatus());
    }
    verify(wrapper, never()).tableExists(any());
    verify(wrapper, never()).resolvesToMetadataTable(any());
    verify(wrapper, never()).supportsTableExistenceCheck();
    verify(wrapper, never()).supportsTableLoad();
    verify(wrapper, never()).supportsViewExistenceCheck();
    verify(wrapper, never()).viewExists(any());
    verify(invocation, never()).proceed();
  }

  @ParameterizedTest
  @ValueSource(strings = {"dropTable", "dropView"})
  void testOwnerCanDropWithoutProbe(String operation) throws Throwable {
    grant(USE_CATALOG, USE_SCHEMA);
    grantObjectOwnership(operation);
    MethodInvocation invocation = dropInvocation(operation);
    when(invocation.proceed()).thenReturn("dropped");
    assertEquals("dropped", interceptor.invoke(invocation));
    verify(wrapper, never()).tableExists(any());
    verify(wrapper, never()).resolvesToMetadataTable(any());
    verify(wrapper, never()).supportsTableExistenceCheck();
    verify(wrapper, never()).supportsTableLoad();
    verify(wrapper, never()).supportsViewExistenceCheck();
    verify(wrapper, never()).viewExists(any());
    verify(eventBus, never()).dispatchEvent(any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testDropDistinguishesMetadataTableFromPhysicalTable(boolean physical) throws Throwable {
    grant(USE_CATALOG, USE_SCHEMA, CREATE_TABLE);
    try (InMemoryCatalog catalog = new InMemoryCatalog()) {
      catalog.initialize("memory", Map.of());
      catalog.createNamespace(Namespace.of("db"));
      catalog.createNamespace(Namespace.of("db", "t"));
      catalog.createTable(TableIdentifier.of("db", "t"), SCHEMA);
      TableIdentifier files = TableIdentifier.of("db", "t", "files");
      if (physical) {
        catalog.createTable(files, SCHEMA);
      }
      assertTrue(catalog.tableExists(files));
      when(wrapper.getCatalog()).thenReturn(catalog);
      when(wrapper.tableExists(files)).thenCallRealMethod();
      when(wrapper.resolvesToMetadataTable(files)).thenCallRealMethod();
      MethodInvocation invocation = dropInvocation("dropTable", "db%1Ft", "files", null, null);
      try (Response response = (Response) interceptor.invoke(invocation)) {
        assertEquals(physical ? 403 : 404, response.getStatus());
      }
      verify(invocation, never()).proceed();
    }
  }

  @Test
  void testDropMissingTableWithMetadataName() throws Throwable {
    grant(USE_CATALOG, USE_SCHEMA, CREATE_TABLE);
    when(wrapper.resolvesToMetadataTable(TableIdentifier.of("db", "t", "files")))
        .thenThrow(new NoSuchTableException("Table not found"));
    MethodInvocation invocation = dropInvocation("dropTable", "db%1Ft", "files", null, null);
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(404, response.getStatus());
    }
    verify(invocation, never()).proceed();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testDropViewWithoutViewSupportKeepsDenial(boolean legacyJdbc) throws Throwable {
    grant(USE_CATALOG, USE_SCHEMA, CREATE_VIEW);
    Catalog catalog =
        legacyJdbc ? mock(JdbcCatalogWithMetadataLocationSupport.class) : mock(Catalog.class);
    when(wrapper.getCatalog()).thenReturn(catalog);
    when(wrapper.supportsViewOperations()).thenCallRealMethod();
    MethodInvocation invocation = dropInvocation("dropView");
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(403, response.getStatus());
    }
    verify(wrapper, never()).viewExists(any());
    verify(invocation, never()).proceed();
  }

  @ParameterizedTest
  @MethodSource("federatedDropCases")
  void testFederatedDropRequiresConclusiveLookup(
      String operation,
      String name,
      Endpoint endpoint,
      int lookupStatus,
      int expectedStatus,
      List<String> expectedLookups)
      throws Throwable {
    grant(USE_CATALOG, USE_SCHEMA, operation.equals("dropTable") ? CREATE_TABLE : CREATE_VIEW);
    ConfigResponse config = ConfigResponse.builder().withEndpoints(List.of(endpoint)).build();
    byte[] body = ConfigResponseParser.toJson(config).getBytes(StandardCharsets.UTF_8);
    List<String> lookups = new CopyOnWriteArrayList<>();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/v1/config",
        exchange -> {
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream stream = exchange.getResponseBody()) {
            stream.write(body);
          }
        });
    server.createContext(
        "/",
        exchange -> {
          String path = exchange.getRequestURI().getPath();
          lookups.add(
              exchange.getRequestMethod() + " " + path.substring(path.lastIndexOf('/') + 1));
          exchange.sendResponseHeaders(lookupStatus, -1);
          exchange.close();
        });
    IcebergConfig catalogConfig =
        new IcebergConfig(
            Map.of(
                IcebergConstants.CATALOG_BACKEND,
                "rest",
                IcebergConstants.URI,
                "http://127.0.0.1:" + server.getAddress().getPort(),
                IcebergConstants.REST_BACKEND_AUTH_TYPE,
                IcebergConstants.REST_BACKEND_AUTH_TYPE_SERVICE_ACCOUNT,
                IcebergConstants.REST_BACKEND_TOKEN,
                "test-token"));
    server.start();
    try (FederatedCatalogWrapper remote = new FederatedCatalogWrapper("cat", catalogConfig)) {
      when(wrapperManager.getCatalogWrapper("cat")).thenReturn(remote);
      MethodInvocation invocation = dropInvocation(operation, "db%1Ft", name, null, null);
      try (Response response = (Response) interceptor.invoke(invocation)) {
        assertEquals(expectedStatus, response.getStatus());
      }
      assertEquals(expectedLookups, lookups);
      verify(invocation, never()).proceed();
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testDropViewPropagatesLookupFailure() throws Throwable {
    grant(USE_CATALOG, USE_SCHEMA, CREATE_VIEW);
    when(wrapper.supportsViewOperations()).thenReturn(true);
    when(wrapper.viewExists(any())).thenThrow(new ServiceUnavailableException("Unavailable"));
    MethodInvocation invocation = dropInvocation("dropView");
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(503, response.getStatus());
    }
    verify(invocation, never()).proceed();
  }

  @ParameterizedTest
  @ValueSource(strings = {"dropTable", "dropView"})
  void testRetryAfterCreationReplaysMissingDrop(String operation) throws Throwable {
    boolean table = operation.equals("dropTable");
    grant(USE_CATALOG, USE_SCHEMA, table ? CREATE_TABLE : CREATE_VIEW);
    IcebergIdempotencyManager manager =
        new IcebergIdempotencyManager(
            new IcebergConfig(Map.of(IcebergConstants.ICEBERG_IDEMPOTENCY_ENABLED, "true")));
    interceptor = new IcebergMetadataAuthorizationMethodInterceptor(manager);
    try (InMemoryCatalog catalog = new InMemoryCatalog()) {
      catalog.initialize("memory", Map.of());
      catalog.createNamespace(Namespace.of("s"));
      TableIdentifier target = TableIdentifier.of("s", "my object");
      when(wrapper.getCatalog()).thenReturn(catalog);
      when(wrapper.tableExists(target)).thenCallRealMethod();
      when(wrapper.supportsViewOperations()).thenCallRealMethod();
      when(wrapper.viewExists(target)).thenCallRealMethod();
      String key = "017f22e2-79b0-7cc3-98c4-dc0c0c07398f";
      UriInfo uri = mock(UriInfo.class);
      when(uri.getPath(false))
          .thenReturn("v1/cat/namespaces/s/" + (table ? "tables" : "views") + "/my%20object");
      MethodInvocation invocation = dropInvocation(operation, "s", "my%20object", key, uri);
      String originalBody;
      try (Response first = (Response) interceptor.invoke(invocation)) {
        assertEquals(404, first.getStatus());
        originalBody = IcebergObjectMapper.getInstance().writeValueAsString(first.getEntity());
      }
      verify(invocation, never()).proceed();

      IcebergTableOperationDispatcher tables = mock(IcebergTableOperationDispatcher.class);
      IcebergViewOperationDispatcher views = mock(IcebergViewOperationDispatcher.class);
      if (table) {
        catalog.createTable(target, SCHEMA);
      } else {
        catalog
            .buildView(target)
            .withSchema(SCHEMA)
            .withQuery("spark", "SELECT 1 AS id")
            .withDefaultNamespace(target.namespace())
            .create();
      }
      grantObjectOwnership(operation);
      Object resource =
          table
              ? new IcebergTableOperations(null, tables, manager, null)
              : new IcebergViewOperations(views, manager);
      when(invocation.proceed())
          .thenAnswer(
              ignored -> invocation.getMethod().invoke(resource, invocation.getArguments()));
      try (Response retry = (Response) interceptor.invoke(invocation)) {
        assertEquals(404, retry.getStatus());
        assertEquals(originalBody, retry.getEntity());
      }
      verify(invocation).proceed();
      verifyNoInteractions(tables, views);
      assertTrue(table ? catalog.tableExists(target) : catalog.viewExists(target));
    } finally {
      manager.close();
    }
  }

  private void grantObjectOwnership(String operation) {
    MetadataObject.Type type =
        operation.equals("dropTable") ? MetadataObject.Type.TABLE : MetadataObject.Type.VIEW;
    when(authorizer.isOwner(
            any(),
            eq("ml"),
            argThat(
                object ->
                    object != null
                        && object.type() == type
                        && object.fullName().equals("cat.s.my object")),
            any()))
        .thenReturn(true);
  }

  private static Stream<Arguments> federatedDropCases() {
    return Stream.of(
        Arguments.of(
            "dropTable", "files", Endpoint.V1_TABLE_EXISTS, 200, 403, List.of("HEAD files")),
        Arguments.of(
            "dropTable", "files", Endpoint.V1_TABLE_EXISTS, 404, 404, List.of("HEAD files")),
        // After a 404 on files, Iceberg tries the metadata table of db.t.
        Arguments.of(
            "dropTable", "files", Endpoint.V1_LOAD_TABLE, 404, 404, List.of("GET files", "GET t")),
        Arguments.of(
            "dropTable", "ordinary", Endpoint.V1_LOAD_TABLE, 404, 404, List.of("GET ordinary")),
        Arguments.of("dropTable", "ordinary", Endpoint.V1_LIST_TABLES, 200, 403, List.of()),
        Arguments.of("dropView", "ordinary", Endpoint.V1_LIST_VIEWS, 200, 403, List.of()),
        Arguments.of(
            "dropView", "ordinary", Endpoint.V1_VIEW_EXISTS, 404, 404, List.of("HEAD ordinary")),
        Arguments.of(
            "dropView", "ordinary", Endpoint.V1_LOAD_VIEW, 404, 404, List.of("GET ordinary")));
  }

  private static Stream<Arguments> insufficientDropPrivileges() {
    return Stream.of(
        Arguments.of("dropTable", new Privilege.Name[] {USE_CATALOG, USE_SCHEMA}),
        Arguments.of("dropView", new Privilege.Name[] {USE_CATALOG, USE_SCHEMA}),
        Arguments.of("dropTable", new Privilege.Name[] {USE_CATALOG, USE_SCHEMA, CREATE_VIEW}),
        Arguments.of("dropView", new Privilege.Name[] {USE_CATALOG, USE_SCHEMA, CREATE_TABLE}),
        Arguments.of("dropTable", new Privilege.Name[] {USE_CATALOG, CREATE_TABLE}),
        Arguments.of("dropView", new Privilege.Name[] {USE_SCHEMA, CREATE_VIEW}));
  }

  private void grant(Privilege.Name... privileges) {
    for (Privilege.Name privilege : privileges) {
      MetadataObject.Type scope =
          privilege == USE_CATALOG ? MetadataObject.Type.CATALOG : MetadataObject.Type.SCHEMA;
      when(authorizer.authorize(
              any(),
              eq("ml"),
              argThat(object -> object != null && object.type() == scope),
              eq(privilege),
              any()))
          .thenReturn(true);
    }
  }

  private MethodInvocation dropInvocation(String operation) throws Exception {
    return dropInvocation(operation, "s", "my%20object", null, null);
  }

  private MethodInvocation dropInvocation(
      String operation, String namespace, String name, @Nullable String key, @Nullable UriInfo uri)
      throws Exception {
    boolean table = operation.equals("dropTable");
    Method method =
        table
            ? IcebergTableOperations.class.getMethod(
                operation,
                String.class,
                String.class,
                String.class,
                boolean.class,
                String.class,
                UriInfo.class)
            : IcebergViewOperations.class.getMethod(
                operation, String.class, String.class, String.class, String.class, UriInfo.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getArguments())
        .thenReturn(
            table
                ? new Object[] {"cat/", namespace, name, false, key, uri}
                : new Object[] {"cat/", namespace, name, key, uri});
    return invocation;
  }

  private MethodInvocation loadInvocation(String operation, String prefix) throws Exception {
    boolean table = operation.equals("loadTable");
    Method method =
        table
            ? IcebergTableOperations.class.getMethod(
                operation,
                String.class,
                String.class,
                String.class,
                String.class,
                String.class,
                String.class)
            : IcebergViewOperations.class.getMethod(
                operation, String.class, String.class, String.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getArguments())
        .thenReturn(
            table
                ? new Object[] {prefix, "s", "object", "all", null, null}
                : new Object[] {prefix, "s", "object"});
    return invocation;
  }
}
