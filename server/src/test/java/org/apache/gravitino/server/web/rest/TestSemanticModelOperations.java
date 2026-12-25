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

import static org.apache.gravitino.semantic.OssieVersion.DEFAULT_VERSION;
import static org.apache.gravitino.semantic.SemanticModel.PROPERTY_OSSIE_VERSION;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.client.Entity;
import javax.ws.rs.core.Application;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.EntityCombinedTable;
import org.apache.gravitino.catalog.SemanticModelDispatcher;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.ViewDispatcher;
import org.apache.gravitino.dto.requests.SemanticModelCreateRequest;
import org.apache.gravitino.dto.requests.SemanticModelUpdateRequest;
import org.apache.gravitino.dto.requests.SemanticModelUpdatesRequest;
import org.apache.gravitino.dto.responses.DropResponse;
import org.apache.gravitino.dto.responses.EntityListResponse;
import org.apache.gravitino.dto.responses.ErrorConstants;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.dto.responses.SemanticModelResponse;
import org.apache.gravitino.dto.responses.SemanticModelRevisionListResponse;
import org.apache.gravitino.dto.semantic.DatasetDTO;
import org.apache.gravitino.dto.semantic.SemanticModelDefinitionDTO;
import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.IllegalMetadataObjectException;
import org.apache.gravitino.exceptions.IllegalSemanticModelException;
import org.apache.gravitino.exceptions.MetalakeNotInUseException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelRevisionException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.SemanticModelAlreadyExistsException;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.listener.EventBus;
import org.apache.gravitino.listener.SemanticModelEventDispatcher;
import org.apache.gravitino.listener.api.event.BaseEvent;
import org.apache.gravitino.listener.api.event.semantic.ExportSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.ExportSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ExportSemanticModelPreEvent;
import org.apache.gravitino.listener.api.event.semantic.ImportSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.ImportSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ImportSemanticModelPreEvent;
import org.apache.gravitino.listener.api.event.semantic.LoadSemanticModelEvent;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.SemanticModelEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rest.RESTUtils;
import org.apache.gravitino.semantic.AIContext;
import org.apache.gravitino.semantic.CustomExtension;
import org.apache.gravitino.semantic.DataType;
import org.apache.gravitino.semantic.Dataset;
import org.apache.gravitino.semantic.DialectExpression;
import org.apache.gravitino.semantic.Dialects;
import org.apache.gravitino.semantic.Expression;
import org.apache.gravitino.semantic.Field;
import org.apache.gravitino.semantic.Metric;
import org.apache.gravitino.semantic.OssieDocument;
import org.apache.gravitino.semantic.OssieFormat;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelChange;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelDraftVisibilityPolicy;
import org.apache.gravitino.semantic.SemanticModelRevision;
import org.apache.gravitino.semantic.SemanticModelRevisionSelector;
import org.apache.gravitino.semantic.SemanticModelSource;
import org.apache.gravitino.semantic.SemanticModelSourceBindings;
import org.apache.gravitino.semantic.SemanticModelSourceUpdate;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.apache.gravitino.server.authorization.MetadataIdConverter;
import org.apache.gravitino.server.authorization.PassThroughAuthorizer;
import org.apache.gravitino.server.authorization.SemanticModelDraftAccess;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.web.ObjectMapperProvider;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.glassfish.jersey.internal.inject.AbstractBinder;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.test.TestProperties;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

/** Tests Semantic Model REST lifecycle operations and their error mappings. */
public class TestSemanticModelOperations extends BaseOperationsTest {

  private static final String VND_V1_JSON = "application/vnd.gravitino.v1+json";
  private static final OssieDocument EXPORTED_YAML =
      OssieDocument.yaml(
          """
          version: 0.2.0.dev0
          name: sales
          datasets: []
          """);
  private static final OssieDocument EXPORTED_JSON =
      OssieDocument.json(
          """
          {"version":"0.2.0.dev0","name":"sales","datasets":[]}
          """);

  private static class MockServletRequestFactory extends ServletRequestFactoryBase {
    @Override
    public HttpServletRequest get() {
      return mock(HttpServletRequest.class);
    }
  }

  private final SemanticModelDispatcher dispatcher = mock(SemanticModelDispatcher.class);
  private final EventBus eventBus = mock(EventBus.class);
  private final TableDispatcher tables = mock(TableDispatcher.class);
  private final ViewDispatcher views = mock(ViewDispatcher.class);
  private boolean tablesSupported = true;
  private boolean viewsSupported = true;
  private GravitinoAuthorizer sourceAuthorizer = new PassThroughAuthorizer();
  private final String metalake = "semantic_model_metalake";
  private final String catalog = "semantic_model_catalog";
  private final String schema = "semantic_model_schema";
  private final Namespace namespace = NamespaceUtil.ofSemanticModel(metalake, catalog, schema);

  /** {@inheritDoc} */
  @Override
  protected Application configure() {
    try {
      forceSet(
          TestProperties.CONTAINER_PORT, String.valueOf(RESTUtils.findAvailablePort(2000, 3000)));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    ResourceConfig resourceConfig = new ResourceConfig();
    resourceConfig.register(SemanticModelOperations.class);
    resourceConfig.register(
        new AbstractBinder() {
          @Override
          protected void configure() {
            bind(new SemanticModelEventDispatcher(eventBus, dispatcher))
                .to(SemanticModelDispatcher.class)
                .ranked(2);
            bind(new SemanticModelSourceValidator(
                    tables,
                    views,
                    () -> sourceAuthorizer,
                    ident -> {
                      EnumSet<EntityType> types = EnumSet.noneOf(EntityType.class);
                      if (tablesSupported) types.add(EntityType.TABLE);
                      if (viewsSupported) types.add(EntityType.VIEW);
                      return types;
                    }))
                .to(SemanticModelSourceValidator.class);
            bindFactory(MockServletRequestFactory.class).to(HttpServletRequest.class);
          }
        });
    return resourceConfig;
  }

  @BeforeEach
  void resetDispatcher() {
    reset(dispatcher, tables, views, eventBus);
    tablesSupported = true;
    viewsSupported = true;
    sourceAuthorizer = new PassThroughAuthorizer();
    Table table = registeredTable();
    when(tables.loadTable(any())).thenReturn(table);
    when(dispatcher.loadSemanticModel(any())).thenReturn(semanticModel("sales", null));
    when(dispatcher.loadSemanticModelRevision(
            any(), eq(SemanticModelRevisionSelector.LATEST), any()))
        .thenReturn(semanticModel("sales", null));
    doCallRealMethod().when(dispatcher).importOssieDocument(any(), any(), any());
  }

  @Test
  void testListSemanticModels() {
    NameIdentifier first = semanticModelIdentifier("sales");
    NameIdentifier second = semanticModelIdentifier("finance");
    when(dispatcher.listSemanticModels(namespace)).thenReturn(new NameIdentifier[] {first, second});

    Response response = get(semanticModelPath());

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    EntityListResponse body = response.readEntity(EntityListResponse.class);
    Assertions.assertEquals(0, body.getCode());
    Assertions.assertArrayEquals(new NameIdentifier[] {first, second}, body.identifiers());

    doThrow(new NoSuchSchemaException("schema is missing"))
        .when(dispatcher)
        .listSemanticModels(namespace);
    assertError(
        get(semanticModelPath()),
        Response.Status.NOT_FOUND,
        ErrorConstants.NOT_FOUND_CODE,
        NoSuchSchemaException.class.getSimpleName(),
        "schema is missing");
  }

  @Test
  void testListSemanticModelsFiltersUnauthorizedEntries() throws IllegalAccessException {
    NameIdentifier visible = semanticModelIdentifier("visible");
    NameIdentifier hidden = semanticModelIdentifier("hidden");
    NameIdentifier[] listed = {visible, hidden};
    NameIdentifier[] filtered = {visible};
    when(dispatcher.listSemanticModels(namespace)).thenReturn(listed);
    SemanticModelOperations operations =
        new SemanticModelOperations(
            dispatcher,
            new SemanticModelSourceValidator(
                tables,
                views,
                () -> sourceAuthorizer,
                ident -> EnumSet.of(EntityType.TABLE, EntityType.VIEW)));
    FieldUtils.writeField(operations, "httpRequest", mock(HttpServletRequest.class), true);
    try (MockedStatic<MetadataAuthzHelper> helper = mockStatic(MetadataAuthzHelper.class)) {
      helper
          .when(
              () ->
                  MetadataAuthzHelper.filterByExpression(
                      metalake,
                      AuthorizationExpressionConstants
                          .FILTER_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION,
                      EntityType.SEMANTIC_MODEL,
                      listed))
          .thenReturn(filtered);
      Response response = operations.listSemanticModels(metalake, catalog, schema);
      Assertions.assertEquals(200, response.getStatus());
      Assertions.assertArrayEquals(
          filtered, ((EntityListResponse) response.getEntity()).identifiers());
      helper.verify(
          () ->
              MetadataAuthzHelper.filterByExpression(
                  metalake,
                  AuthorizationExpressionConstants.FILTER_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION,
                  EntityType.SEMANTIC_MODEL,
                  listed));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"missing", "denied", "connection"})
  void testOssieImportValidatesSourcesBeforePersistence(String failure) {
    String yaml =
        "version: 0.2.0.dev0\nname: sales\ndatasets:\n"
            + "  - name: orders\n    source: catalog.schema.orders\n    primary_key: [order_id]\n";
    Response.Status status = Response.Status.BAD_REQUEST;
    int code = ErrorConstants.ILLEGAL_ARGUMENTS_CODE;
    Class<? extends Exception> type = IllegalSemanticModelException.class;
    String message = "does not exist";
    switch (failure) {
      case "missing":
        viewsSupported = false;
        when(tables.loadTable(any())).thenThrow(new NoSuchTableException("missing"));
        break;
      case "denied":
        sourceAuthorizer = mock(GravitinoAuthorizer.class);
        status = Response.Status.FORBIDDEN;
        code = ErrorConstants.FORBIDDEN_CODE;
        type = ForbiddenException.class;
        message = "Not authorized";
        break;
      case "connection":
        when(tables.loadTable(any())).thenThrow(new ConnectionFailedException("offline"));
        status = Response.Status.BAD_GATEWAY;
        code = ErrorConstants.CONNECTION_FAILED_CODE;
        type = ConnectionFailedException.class;
        message = "offline";
        break;
      default:
        throw new AssertionError(failure);
    }
    assertError(
        postDocument(semanticModelPath() + "/ossie", yaml, "application/yaml"),
        status,
        code,
        type.getSimpleName(),
        message);
    verifyNoModelWrites();
    verifyNoInteractions(views);
    if (failure.equals("denied")) {
      verifyNoInteractions(tables);
    }
  }

  @Test
  void testLoadSemanticModelReturnsCompleteDefinitionWithoutWrites() {
    NameIdentifier ident = semanticModelIdentifier("sales");
    SemanticModel semanticModel = semanticModel("sales", "Sales definitions");
    when(dispatcher.loadSemanticModel(ident)).thenReturn(semanticModel);

    Response response = get(semanticModelPath() + "/sales");

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    SemanticModelResponse body = response.readEntity(SemanticModelResponse.class);
    body.validate();
    Assertions.assertEquals("sales", body.getSemanticModel().name());
    Assertions.assertEquals("Sales definitions", body.getSemanticModel().comment());
    verifyNoInteractions(tables, views);
    Assertions.assertEquals(semanticModel.definition(), body.getSemanticModel().definition());
    Assertions.assertEquals("orders", body.getSemanticModel().definition().datasets()[0].name());
    Assertions.assertEquals(
        "order_total", body.getSemanticModel().definition().metrics()[0].name());
    Assertions.assertEquals(
        "acme", body.getSemanticModel().definition().customExtensions()[0].vendorName());
    Assertions.assertEquals(Map.of("domain", "sales"), body.getSemanticModel().properties());
    Assertions.assertEquals("tester", body.getSemanticModel().auditInfo().creator());
    verify(dispatcher).loadSemanticModel(ident);
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testCheckSemanticModelSources() {
    SemanticModel published = semanticModel("sales", null);
    when(dispatcher.loadSemanticModelSourceBindings(semanticModelIdentifier("sales")))
        .thenReturn(new SemanticModelSourceBindings(published, List.of()));

    Response response = get(semanticModelPath() + "/sales/source-check");

    Assertions.assertEquals(200, response.getStatus());
    String json = response.readEntity(String.class);
    Assertions.assertFalse(json.contains("currentSource"));
    Assertions.assertFalse(json.toLowerCase(Locale.ROOT).contains("sourceid"));
    Assertions.assertTrue(json.contains("\"status\":\"UNKNOWN\""));
    // Reading the bindings is audited as a model load.
    verify(eventBus).dispatchEvent(any(LoadSemanticModelEvent.class));

    doThrow(new NoSuchSemanticModelException("Semantic Model is not published"))
        .when(dispatcher)
        .loadSemanticModelSourceBindings(any());
    assertError(
        get(semanticModelPath() + "/sales/source-check"),
        Response.Status.NOT_FOUND,
        ErrorConstants.NOT_FOUND_CODE,
        NoSuchSemanticModelException.class.getSimpleName(),
        "not published");
  }

  @Test
  void testLoadSemanticModelNotFound() {
    NameIdentifier ident = semanticModelIdentifier("sales");
    doThrow(new NoSuchSemanticModelException("sales does not exist"))
        .when(dispatcher)
        .loadSemanticModel(ident);

    assertError(
        get(semanticModelPath() + "/sales"),
        Response.Status.NOT_FOUND,
        ErrorConstants.NOT_FOUND_CODE,
        NoSuchSemanticModelException.class.getSimpleName(),
        "sales does not exist");
  }

  @Test
  void testLoadSemanticModelNotInUse() {
    NameIdentifier ident = semanticModelIdentifier("sales");
    doThrow(new MetalakeNotInUseException("metalake is not in use"))
        .when(dispatcher)
        .loadSemanticModel(ident);

    assertError(
        get(semanticModelPath() + "/sales"),
        Response.Status.CONFLICT,
        ErrorConstants.NOT_IN_USE_CODE,
        MetalakeNotInUseException.class.getSimpleName(),
        "metalake is not in use");
  }

  @Test
  void testCreateSemanticModelConvertsStructuredDefinition() {
    NameIdentifier ident = semanticModelIdentifier("sales");
    SemanticModelDefinition definition = semanticModelDefinition("TRINO");
    SemanticModelCreateRequest request = createRequest("sales", "Sales definitions", definition);
    SemanticModel semanticModel = semanticModel("sales", "Sales definitions");
    when(dispatcher.createSemanticModel(
            eq(ident),
            eq("Sales definitions"),
            any(SemanticModelDefinition.class),
            eq(Map.of("domain", "sales")),
            any()))
        .thenReturn(semanticModel);

    Response response = post(semanticModelPath(), request);

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    SemanticModelResponse body = response.readEntity(SemanticModelResponse.class);
    body.validate();
    Assertions.assertEquals("sales", body.getSemanticModel().name());
    Assertions.assertEquals(semanticModel.definition(), body.getSemanticModel().definition());

    ArgumentCaptor<SemanticModelDefinition> definitionCaptor =
        ArgumentCaptor.forClass(SemanticModelDefinition.class);
    ArgumentCaptor<SemanticModelSourceUpdate> sourceCaptor =
        ArgumentCaptor.forClass(SemanticModelSourceUpdate.class);
    verify(dispatcher)
        .createSemanticModel(
            eq(ident),
            eq("Sales definitions"),
            definitionCaptor.capture(),
            eq(Map.of("domain", "sales")),
            sourceCaptor.capture());
    Assertions.assertEquals(definition, definitionCaptor.getValue());
    Assertions.assertEquals(
        SemanticModelSourceUpdate.replace(
            List.of(new SemanticModelSource("orders", EntityType.TABLE, 101L))),
        sourceCaptor.getValue());
    Assertions.assertEquals(
        "TRINO", definitionCaptor.getValue().metrics()[0].expression().dialects()[0].dialect());
    Assertions.assertEquals(DataType.DECIMAL, definitionCaptor.getValue().metrics()[0].datatype());
    Assertions.assertEquals(
        NameIdentifier.of(catalog, schema, "orders"),
        definitionCaptor.getValue().datasets()[0].source());
  }

  @Test
  void testCreateSemanticModelDefaultsOmittedProperties() {
    NameIdentifier ident = semanticModelIdentifier("sales");
    SemanticModelCreateRequest request =
        new SemanticModelCreateRequest(
            "sales",
            "Sales definitions",
            SemanticModelDefinitionDTO.fromDefinition(semanticModelDefinition()),
            null);
    SemanticModel semanticModel = semanticModel("sales", "Sales definitions");
    when(dispatcher.createSemanticModel(
            eq(ident),
            eq("Sales definitions"),
            any(SemanticModelDefinition.class),
            eq(Map.of()),
            any()))
        .thenReturn(semanticModel);

    Response response = post(semanticModelPath(), request);

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    verify(dispatcher)
        .createSemanticModel(
            eq(ident),
            eq("Sales definitions"),
            any(SemanticModelDefinition.class),
            eq(Map.of()),
            any());
  }

  @Test
  void testCreateSemanticModelErrors() {
    SemanticModelDefinition definition = semanticModelDefinition();
    SemanticModelCreateRequest request = createRequest("sales", "Sales definitions", definition);
    NameIdentifier ident = semanticModelIdentifier("sales");

    SemanticModelCreateRequest invalidRequest =
        new SemanticModelCreateRequest("sales", null, null, Map.of());
    assertError(
        post(semanticModelPath(), invalidRequest),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalArgumentException.class.getSimpleName(),
        "definition");

    SemanticModelCreateRequest nullDatasetRequest =
        new SemanticModelCreateRequest(
            "sales",
            null,
            SemanticModelDefinitionDTO.builder().withDatasets(new DatasetDTO[] {null}).build(),
            Map.of());
    assertError(
        post(semanticModelPath(), nullDatasetRequest),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalArgumentException.class.getSimpleName(),
        "datasets[0] must not be null");

    SemanticModelCreateRequest emptyDatasetsRequest =
        new SemanticModelCreateRequest(
            "sales",
            null,
            SemanticModelDefinitionDTO.builder().withDatasets(new DatasetDTO[0]).build(),
            Map.of());
    assertError(
        post(semanticModelPath(), emptyDatasetsRequest),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalArgumentException.class.getSimpleName(),
        "datasets must not be null or empty");

    doThrow(new NoSuchSchemaException("schema is missing"))
        .when(dispatcher)
        .createSemanticModel(
            eq(ident),
            eq("Sales definitions"),
            any(SemanticModelDefinition.class),
            eq(Map.of("domain", "sales")),
            any());
    assertError(
        post(semanticModelPath(), request),
        Response.Status.NOT_FOUND,
        ErrorConstants.NOT_FOUND_CODE,
        NoSuchSchemaException.class.getSimpleName(),
        "schema is missing");

    doThrow(new IllegalSemanticModelException("source column is missing"))
        .when(dispatcher)
        .createSemanticModel(
            eq(ident),
            eq("Sales definitions"),
            any(SemanticModelDefinition.class),
            eq(Map.of("domain", "sales")),
            any());
    assertError(
        post(semanticModelPath(), request),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalSemanticModelException.class.getSimpleName(),
        "source column is missing");

    doThrow(new SemanticModelAlreadyExistsException("sales already exists"))
        .when(dispatcher)
        .createSemanticModel(
            eq(ident),
            eq("Sales definitions"),
            any(SemanticModelDefinition.class),
            eq(Map.of("domain", "sales")),
            any());
    assertError(
        post(semanticModelPath(), request),
        Response.Status.CONFLICT,
        ErrorConstants.ALREADY_EXISTS_CODE,
        SemanticModelAlreadyExistsException.class.getSimpleName(),
        "sales already exists");

    doThrow(new ForbiddenException("source metadata is not visible"))
        .when(dispatcher)
        .createSemanticModel(
            eq(ident),
            eq("Sales definitions"),
            any(SemanticModelDefinition.class),
            eq(Map.of("domain", "sales")),
            any());
    assertError(
        post(semanticModelPath(), request),
        Response.Status.FORBIDDEN,
        ErrorConstants.FORBIDDEN_CODE,
        ForbiddenException.class.getSimpleName(),
        "source metadata is not visible");

    doThrow(new ConnectionFailedException("source catalog is unavailable"))
        .when(dispatcher)
        .createSemanticModel(
            eq(ident),
            eq("Sales definitions"),
            any(SemanticModelDefinition.class),
            eq(Map.of("domain", "sales")),
            any());
    ErrorResponse unavailable =
        assertError(
            post(semanticModelPath(), request),
            Response.Status.BAD_GATEWAY,
            ErrorConstants.CONNECTION_FAILED_CODE,
            ConnectionFailedException.class.getSimpleName(),
            "source catalog is unavailable");
    Assertions.assertNotNull(unavailable.getStack());
    Assertions.assertFalse(unavailable.getStack().isEmpty());
  }

  @Test
  void testCreateSemanticModelRejectsNullBody() {
    assertError(
        postJson(semanticModelPath(), "null"),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalArgumentException.class.getSimpleName(),
        "Request body must not be null");
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testCreateSemanticModelMapsUnsupportedCatalog() {
    SemanticModelCreateRequest request =
        createRequest("sales", "Sales definitions", semanticModelDefinition());
    doThrow(new UnsupportedOperationException("catalog is not relational"))
        .when(dispatcher)
        .createSemanticModel(
            eq(semanticModelIdentifier("sales")),
            eq("Sales definitions"),
            any(SemanticModelDefinition.class),
            eq(Map.of("domain", "sales")),
            any());

    assertError(
        post(semanticModelPath(), request),
        Response.Status.NOT_IMPLEMENTED,
        ErrorConstants.UNSUPPORTED_OPERATION_CODE,
        UnsupportedOperationException.class.getSimpleName(),
        "catalog is not relational");
  }

  @Test
  void testAlterSemanticModelConvertsAllChangesAtomically() {
    NameIdentifier ident = semanticModelIdentifier("sales");
    SemanticModelDefinition replacement = semanticModelDefinition("TRINO");
    SemanticModelUpdatesRequest request =
        new SemanticModelUpdatesRequest(
            List.of(
                new SemanticModelUpdateRequest.UpdateSemanticModelCommentRequest("Updated"),
                new SemanticModelUpdateRequest.SetSemanticModelPropertyRequest("owner", "finance"),
                new SemanticModelUpdateRequest.RemoveSemanticModelPropertyRequest("legacy"),
                new SemanticModelUpdateRequest.ReplaceSemanticModelDefinitionRequest(
                    SemanticModelDefinitionDTO.fromDefinition(replacement))),
            1);
    when(dispatcher.alterSemanticModel(eq(ident), any(), any(), any(SemanticModelChange[].class)))
        .thenReturn(semanticModel("sales_v2", "Updated"));

    Response response = put(semanticModelPath() + "/sales", request);

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    SemanticModelResponse body = response.readEntity(SemanticModelResponse.class);
    body.validate();
    Assertions.assertEquals("sales_v2", body.getSemanticModel().name());

    ArgumentCaptor<SemanticModelChange[]> changesCaptor =
        ArgumentCaptor.forClass(SemanticModelChange[].class);
    verify(dispatcher).alterSemanticModel(eq(ident), eq(1), any(), changesCaptor.capture());
    SemanticModelChange[] changes = changesCaptor.getValue();
    Assertions.assertEquals(4, changes.length);
    Assertions.assertInstanceOf(SemanticModelChange.UpdateComment.class, changes[0]);
    Assertions.assertInstanceOf(SemanticModelChange.SetProperty.class, changes[1]);
    Assertions.assertInstanceOf(SemanticModelChange.RemoveProperty.class, changes[2]);
    Assertions.assertInstanceOf(SemanticModelChange.ReplaceDefinition.class, changes[3]);
    Assertions.assertEquals(
        replacement, ((SemanticModelChange.ReplaceDefinition) changes[3]).getDefinition());
  }

  @Test
  void testRenameWithTargetSchemaIsForwarded() {
    when(dispatcher.alterSemanticModel(any(), any(), any(), any(SemanticModelChange[].class)))
        .thenReturn(semanticModel("sales_v2", null));
    SemanticModelUpdatesRequest request =
        new SemanticModelUpdatesRequest(
            List.of(
                new SemanticModelUpdateRequest.RenameSemanticModelRequest("sales_v2", "curated")));

    Assertions.assertEquals(
        Response.Status.OK.getStatusCode(),
        put(semanticModelPath() + "/sales", request).getStatus());

    ArgumentCaptor<SemanticModelChange[]> changesCaptor =
        ArgumentCaptor.forClass(SemanticModelChange[].class);
    verify(dispatcher)
        .alterSemanticModel(
            eq(semanticModelIdentifier("sales")),
            eq(null),
            eq(SemanticModelSourceUpdate.preserve()),
            changesCaptor.capture());
    Assertions.assertArrayEquals(
        new SemanticModelChange[] {SemanticModelChange.rename("sales_v2", "curated")},
        changesCaptor.getValue());
  }

  @Test
  void testMoveToMissingSchemaReturnsNotFound() {
    doThrow(new NoSuchSchemaException("Schema curated does not exist"))
        .when(dispatcher)
        .alterSemanticModel(any(), any(), any(), any(SemanticModelChange[].class));
    SemanticModelUpdatesRequest request =
        new SemanticModelUpdatesRequest(
            List.of(new SemanticModelUpdateRequest.RenameSemanticModelRequest("sales", "curated")));

    assertError(
        put(semanticModelPath() + "/sales", request),
        Response.Status.NOT_FOUND,
        ErrorConstants.NOT_FOUND_CODE,
        NoSuchSchemaException.class.getSimpleName(),
        "Schema curated does not exist");
  }

  @Test
  void testAlterSemanticModelRejectsInvalidBatchBeforeDispatch() {
    SemanticModelDefinitionDTO invalidDefinition =
        SemanticModelDefinitionDTO.builder().withDatasets(new DatasetDTO[] {null}).build();
    SemanticModelUpdatesRequest request =
        new SemanticModelUpdatesRequest(
            List.of(
                new SemanticModelUpdateRequest.UpdateSemanticModelCommentRequest("Updated"),
                new SemanticModelUpdateRequest.ReplaceSemanticModelDefinitionRequest(
                    invalidDefinition)),
            1);

    assertError(
        put(semanticModelPath() + "/sales", request),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalArgumentException.class.getSimpleName(),
        "datasets[0] must not be null");
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testMetadataOnlyAlterPreservesSourcesWithoutResolving() {
    sourceAuthorizer = mock(GravitinoAuthorizer.class);
    when(dispatcher.alterSemanticModel(any(), any(), any(), any(SemanticModelChange[].class)))
        .thenReturn(semanticModel("renamed", "Updated"));
    SemanticModelUpdatesRequest request =
        new SemanticModelUpdatesRequest(
            List.of(
                new SemanticModelUpdateRequest.UpdateSemanticModelCommentRequest("Updated"),
                new SemanticModelUpdateRequest.SetSemanticModelPropertyRequest("owner", "sales"),
                new SemanticModelUpdateRequest.RemoveSemanticModelPropertyRequest("legacy")));

    Assertions.assertEquals(
        Response.Status.OK.getStatusCode(),
        put(semanticModelPath() + "/sales", request).getStatus());
    verify(dispatcher)
        .alterSemanticModel(
            eq(semanticModelIdentifier("sales")),
            eq(null),
            eq(SemanticModelSourceUpdate.preserve()),
            any(SemanticModelChange[].class));
    verifyNoInteractions(tables, views, sourceAuthorizer);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testReplacementRebindsUnchangedSources(boolean metricOnlyChange) {
    SemanticModelDefinition original =
        SemanticModelDefinition.builder()
            .withDatasets(semanticModelDefinition().datasets())
            .withMetrics(semanticModelDefinition().metrics())
            .build();
    when(dispatcher.createSemanticModel(any(), any(), any(), any(), any()))
        .thenReturn(semanticModel("sales", null));
    when(dispatcher.alterSemanticModel(any(), any(), any(), any(SemanticModelChange[].class)))
        .thenReturn(semanticModel("sales", null));
    Assertions.assertEquals(
        Response.Status.OK.getStatusCode(), writeDefinition(false, original).getStatus());
    verify(dispatcher)
        .createSemanticModel(
            any(),
            any(),
            eq(original),
            any(),
            eq(
                SemanticModelSourceUpdate.replace(
                    List.of(new SemanticModelSource("orders", EntityType.TABLE, 101L)))));

    // The original table was renamed and another table now uses its previous name.
    Table replacementTable = registeredTable(202L);
    when(tables.loadTable(any())).thenReturn(replacementTable);
    SemanticModelDefinition replacement = original;
    if (metricOnlyChange) {
      Metric metric =
          Metric.builder()
              .withName("order_total")
              .withExpression(expression(Dialects.ANSI_SQL, "COUNT(orders.order_id)"))
              .withDatatype(DataType.DECIMAL)
              .build();
      replacement =
          SemanticModelDefinition.builder()
              .withDatasets(original.datasets())
              .withMetrics(new Metric[] {metric})
              .build();
    }

    Assertions.assertEquals(
        Response.Status.OK.getStatusCode(), writeDefinition(true, replacement).getStatus());
    verify(dispatcher)
        .alterSemanticModel(
            any(),
            eq(1),
            eq(
                SemanticModelSourceUpdate.replace(
                    List.of(new SemanticModelSource("orders", EntityType.TABLE, 202L)))),
            any(SemanticModelChange[].class));
    verify(tables, times(2)).loadTable(NameIdentifier.of(metalake, catalog, schema, "orders"));
  }

  @Test
  void testBatchReplacementUsesFinalDefinitionAssociations() {
    when(dispatcher.alterSemanticModel(any(), any(), any(), any(SemanticModelChange[].class)))
        .thenReturn(semanticModel("sales", null));
    SemanticModelDefinition finalDefinition =
        SemanticModelDefinition.builder()
            .withDatasets(
                new Dataset[] {
                  Dataset.builder()
                      .withName("Final.Alias")
                      .withSource(NameIdentifier.of(catalog, schema, "orders"))
                      .build()
                })
            .build();
    SemanticModelUpdatesRequest request =
        new SemanticModelUpdatesRequest(
            List.of(
                new SemanticModelUpdateRequest.ReplaceSemanticModelDefinitionRequest(
                    SemanticModelDefinitionDTO.fromDefinition(semanticModelDefinition())),
                new SemanticModelUpdateRequest.UpdateSemanticModelCommentRequest("Updated"),
                new SemanticModelUpdateRequest.ReplaceSemanticModelDefinitionRequest(
                    SemanticModelDefinitionDTO.fromDefinition(finalDefinition)),
                new SemanticModelUpdateRequest.SetSemanticModelPropertyRequest("owner", "sales")),
            1);

    Assertions.assertEquals(
        Response.Status.OK.getStatusCode(),
        put(semanticModelPath() + "/sales", request).getStatus());
    verify(dispatcher)
        .alterSemanticModel(
            any(),
            eq(1),
            eq(
                SemanticModelSourceUpdate.replace(
                    List.of(new SemanticModelSource("Final.Alias", EntityType.TABLE, 101L)))),
            any(SemanticModelChange[].class));
  }

  @Test
  void testRevisionEndpointsReturnSnapshotMetadata() {
    NameIdentifier ident = semanticModelIdentifier("sales");
    SemanticModel published = semanticModel("sales", "First save");
    when(dispatcher.listSemanticModelRevisions(ident))
        .thenReturn(new SemanticModelRevision[] {published});
    when(dispatcher.loadSemanticModelRevision(
            eq(ident), eq(SemanticModelRevisionSelector.LATEST), any()))
        .thenReturn(published);
    when(dispatcher.exportSemanticModel(eq(ident), any(), eq(OssieFormat.JSON), any()))
        .thenReturn(new SemanticModelDispatcher.SemanticModelExport(EXPORTED_JSON, 1));

    String path = semanticModelPath() + "/sales/revisions";
    SemanticModelRevisionListResponse history =
        target(path).request(VND_V1_JSON).get(SemanticModelRevisionListResponse.class);
    Assertions.assertEquals(1, history.revisions().length);
    Assertions.assertEquals("tester", history.revisions()[0].publishedBy());
    Assertions.assertEquals(SemanticModel.Status.PUBLISHED, history.revisions()[0].status());
    SemanticModelResponse latest =
        target(path + "/latest").request(VND_V1_JSON).get(SemanticModelResponse.class);
    Assertions.assertEquals(1, latest.getSemanticModel().revision());
    Assertions.assertEquals(
        EXPORTED_JSON.content(),
        target(path + "/1/ossie").queryParam("format", "json").request().get(String.class));
    assertError(
        target(path + "/0").request(VND_V1_JSON).get(),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalArgumentException.class.getSimpleName(),
        "Revision must be positive");
  }

  @Test
  void testDraftsRequireModifyAuthorityOnRevisionEndpoints() throws IllegalAccessException {
    NameIdentifier ident = semanticModelIdentifier("sales");
    SemanticModel published = semanticModel("sales", "First save");
    SemanticModel draft = semanticModel("sales", "Next draft", 2, SemanticModel.Status.DRAFT);
    when(dispatcher.listSemanticModelRevisions(ident))
        .thenReturn(new SemanticModelRevision[] {draft, published});
    when(dispatcher.loadSemanticModelRevision(eq(ident), any(), any()))
        .thenAnswer(
            invocation -> {
              Consumer<SemanticModelRevision> check = invocation.getArgument(2);
              check.accept(draft);
              return draft;
            });
    when(dispatcher.exportSemanticModel(eq(ident), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Consumer<SemanticModelRevision> check = invocation.getArgument(3);
              check.accept(draft);
              return new SemanticModelDispatcher.SemanticModelExport(EXPORTED_YAML, 2);
            });

    SemanticModelOperations operations =
        new SemanticModelOperations(
            dispatcher,
            new SemanticModelSourceValidator(
                tables,
                views,
                () -> sourceAuthorizer,
                ignored -> EnumSet.of(EntityType.TABLE, EntityType.VIEW)));
    FieldUtils.writeField(operations, "httpRequest", mock(HttpServletRequest.class), true);
    try (MockedStatic<MetadataAuthzHelper> helper = mockStatic(MetadataAuthzHelper.class)) {
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      ident,
                      EntityType.SEMANTIC_MODEL,
                      AuthorizationExpressionConstants
                          .MODIFY_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION))
          .thenReturn(false);
      Response history = operations.listSemanticModelRevisions(metalake, catalog, schema, "sales");
      Assertions.assertEquals(
          1, ((SemanticModelRevisionListResponse) history.getEntity()).revisions().length);
      JsonNode wireHistory = ObjectMapperProvider.objectMapper().valueToTree(history.getEntity());
      Assertions.assertEquals(
          "PUBLISHED", wireHistory.path("revisions").path(0).path("status").asText());
      Response hidden =
          operations.loadSemanticModelRevision(metalake, catalog, schema, "sales", "02");
      Assertions.assertEquals(404, hidden.getStatus());
      ErrorResponse hiddenError = (ErrorResponse) hidden.getEntity();
      Assertions.assertNull(hiddenError.getStack());
      Assertions.assertEquals(
          NoSuchSemanticModelRevisionException.class.getSimpleName(), hiddenError.getType());
      Assertions.assertTrue(hiddenError.getMessage().contains("Revision 2"));
      Assertions.assertEquals(
          404,
          operations
              .exportSemanticModelRevision(metalake, catalog, schema, "sales", "2", "yaml")
              .getStatus());
      when(dispatcher.listSemanticModelRevisions(ident))
          .thenReturn(new SemanticModelRevision[] {draft});
      Assertions.assertEquals(
          404,
          operations.listSemanticModelRevisions(metalake, catalog, schema, "sales").getStatus());

      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      ident,
                      EntityType.SEMANTIC_MODEL,
                      AuthorizationExpressionConstants
                          .MODIFY_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION))
          .thenReturn(true);
      Response loaded =
          operations.loadSemanticModelRevision(metalake, catalog, schema, "sales", "latest");
      Assertions.assertEquals(200, loaded.getStatus());
      JsonNode wireSnapshot = ObjectMapperProvider.objectMapper().valueToTree(loaded.getEntity());
      Assertions.assertEquals("DRAFT", wireSnapshot.path("semanticModel").path("status").asText());
      Assertions.assertEquals(
          200,
          operations
              .exportSemanticModelRevision(metalake, catalog, schema, "sales", "2", "yaml")
              .getStatus());
      Response draftHistory =
          operations.listSemanticModelRevisions(metalake, catalog, schema, "sales");
      Assertions.assertEquals(
          2,
          ((SemanticModelRevisionListResponse) draftHistory.getEntity()).revisions()[0].revision());
      JsonNode wireDraftHistory =
          ObjectMapperProvider.objectMapper().valueToTree(draftHistory.getEntity());
      Assertions.assertEquals(
          "DRAFT", wireDraftHistory.path("revisions").path(0).path("status").asText());
    }
  }

  @Test
  void testDraftsVisibleWhenDraftVisibilityPolicyAllowsDraft() throws IllegalAccessException {
    NameIdentifier ident = semanticModelIdentifier("sales");
    SemanticModel published = semanticModel("sales", "First save");
    SemanticModel draft = semanticModel("sales", "Next draft", 2, SemanticModel.Status.DRAFT);
    when(dispatcher.listSemanticModelRevisions(ident))
        .thenReturn(new SemanticModelRevision[] {draft, published});
    when(dispatcher.loadSemanticModelRevision(eq(ident), any(), any()))
        .thenAnswer(
            invocation -> {
              Consumer<SemanticModelRevision> check = invocation.getArgument(2);
              check.accept(draft);
              return draft;
            });

    SemanticModelOperations operations =
        new SemanticModelOperations(
            dispatcher,
            new SemanticModelSourceValidator(
                tables,
                views,
                () -> sourceAuthorizer,
                ignored -> EnumSet.of(EntityType.TABLE, EntityType.VIEW)));
    FieldUtils.writeField(operations, "httpRequest", mock(HttpServletRequest.class), true);
    try (MockedStatic<MetadataAuthzHelper> helper = mockStatic(MetadataAuthzHelper.class);
        MockedStatic<MetadataIdConverter> converter = mockStatic(MetadataIdConverter.class);
        MockedStatic<PrincipalUtils> principalUtils = mockStatic(PrincipalUtils.class)) {
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      ident,
                      EntityType.SEMANTIC_MODEL,
                      AuthorizationExpressionConstants
                          .MODIFY_SEMANTIC_MODEL_AUTHORIZATION_EXPRESSION))
          .thenReturn(false);
      converter
          .when(() -> MetadataIdConverter.normalizeMetadataObject(any(), eq(metalake)))
          .thenAnswer(invocation -> invocation.getArgument(0));
      principalUtils
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("viewer"));
      principalUtils.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();

      // Without a policy allowing the caller, the draft is hidden.
      Response hiddenList =
          operations.listSemanticModelRevisions(metalake, catalog, schema, "sales");
      Assertions.assertEquals(
          1, ((SemanticModelRevisionListResponse) hiddenList.getEntity()).revisions().length);
      Response hiddenLoad =
          operations.loadSemanticModelRevision(metalake, catalog, schema, "sales", "2");
      Assertions.assertEquals(404, hiddenLoad.getStatus());

      // With a policy allowing the caller, the draft appears in the list and can be loaded.
      SemanticModelDraftVisibilityPolicy policy =
          (principal, model) -> "viewer".equals(principal.getName()) && ident.equals(model);
      FieldUtils.writeStaticField(SemanticModelDraftAccess.class, "policyOverride", policy, true);
      try {
        Response visibleList =
            operations.listSemanticModelRevisions(metalake, catalog, schema, "sales");
        SemanticModelRevisionListResponse listBody =
            (SemanticModelRevisionListResponse) visibleList.getEntity();
        Assertions.assertEquals(2, listBody.revisions().length);
        Assertions.assertEquals(2, listBody.revisions()[0].revision());
        Assertions.assertEquals(SemanticModel.Status.DRAFT, listBody.revisions()[0].status());

        Response visibleLoad =
            operations.loadSemanticModelRevision(metalake, catalog, schema, "sales", "2");
        Assertions.assertEquals(200, visibleLoad.getStatus());
        JsonNode wireSnapshot =
            ObjectMapperProvider.objectMapper().valueToTree(visibleLoad.getEntity());
        Assertions.assertEquals(
            "DRAFT", wireSnapshot.path("semanticModel").path("status").asText());
      } finally {
        FieldUtils.writeStaticField(SemanticModelDraftAccess.class, "policyOverride", null, true);
      }
    }
  }

  @Test
  void testReplacementRequiresExpectedRevisionAndRejectsStaleValue() {
    SemanticModelUpdateRequest update =
        new SemanticModelUpdateRequest.ReplaceSemanticModelDefinitionRequest(
            SemanticModelDefinitionDTO.fromDefinition(semanticModelDefinition()));
    assertError(
        put(semanticModelPath() + "/sales", new SemanticModelUpdatesRequest(List.of(update))),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalArgumentException.class.getSimpleName(),
        "expectedRevision is required");
    assertError(
        put(semanticModelPath() + "/sales", new SemanticModelUpdatesRequest(List.of(update), 2)),
        Response.Status.CONFLICT,
        ErrorConstants.OPTIMISTIC_LOCK_CONFLICT_CODE,
        OptimisticLockException.class.getSimpleName(),
        "expected 2");
    verifyNoInteractions(tables, views);
    verifyNoModelWrites();
  }

  @ParameterizedTest
  @ValueSource(strings = {"1.9", "\"1\"", "2147483648", "true"})
  void testExpectedRevisionRejectsInvalidJsonNumbers(String revision) {
    String json =
        """
        {"expectedRevision": %s, "updates": [{"@type": "updateComment", "newComment": "edit"}]}
        """
            .formatted(revision);
    try (Response response =
        target(semanticModelPath() + "/sales").request(VND_V1_JSON).put(Entity.json(json))) {
      Assertions.assertEquals(400, response.getStatus());
    }
    verifyNoInteractions(dispatcher);
  }

  @Test
  void testRenameMustBeTheOnlyChange() {
    SemanticModelUpdatesRequest request =
        new SemanticModelUpdatesRequest(
            List.of(
                new SemanticModelUpdateRequest.RenameSemanticModelRequest("renamed"),
                new SemanticModelUpdateRequest.UpdateSemanticModelCommentRequest("Updated")));
    assertError(
        put(semanticModelPath() + "/sales", request),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalArgumentException.class.getSimpleName(),
        "Rename must be the only");
    verifyNoModelWrites();
  }

  @Test
  void testAlterSemanticModelRejectsNullBody() {
    assertError(
        putJson(semanticModelPath() + "/sales", "null"),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalArgumentException.class.getSimpleName(),
        "Request body must not be null");
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testAlterSemanticModelErrors() {
    NameIdentifier ident = semanticModelIdentifier("sales");
    SemanticModelUpdatesRequest request =
        new SemanticModelUpdatesRequest(
            List.of(new SemanticModelUpdateRequest.UpdateSemanticModelCommentRequest("Updated")));

    doThrow(new NoSuchSemanticModelException("sales does not exist"))
        .when(dispatcher)
        .alterSemanticModel(eq(ident), any(), any(), any(SemanticModelChange[].class));
    assertError(
        put(semanticModelPath() + "/sales", request),
        Response.Status.NOT_FOUND,
        ErrorConstants.NOT_FOUND_CODE,
        NoSuchSemanticModelException.class.getSimpleName(),
        "sales does not exist");

    doThrow(new OptimisticLockException("sales changed in this transaction"))
        .when(dispatcher)
        .alterSemanticModel(eq(ident), any(), any(), any(SemanticModelChange[].class));
    assertError(
        put(semanticModelPath() + "/sales", request),
        Response.Status.CONFLICT,
        ErrorConstants.OPTIMISTIC_LOCK_CONFLICT_CODE,
        OptimisticLockException.class.getSimpleName(),
        "sales changed in this transaction");
  }

  @Test
  void testDropSemanticModel() {
    NameIdentifier ident = semanticModelIdentifier("sales");
    when(dispatcher.dropSemanticModel(ident)).thenReturn(true, false);

    Response dropped = delete(semanticModelPath() + "/sales");
    Assertions.assertTrue(dropped.readEntity(DropResponse.class).dropped());
    Response missing = delete(semanticModelPath() + "/sales");
    Assertions.assertFalse(missing.readEntity(DropResponse.class).dropped());

    doThrow(new OptimisticLockException("sales changed in this transaction"))
        .when(dispatcher)
        .dropSemanticModel(ident);
    assertError(
        delete(semanticModelPath() + "/sales"),
        Response.Status.CONFLICT,
        ErrorConstants.OPTIMISTIC_LOCK_CONFLICT_CODE,
        OptimisticLockException.class.getSimpleName(),
        "sales changed in this transaction");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testSourceValidationRunsWithAuthorizationDisabled(boolean replaceDefinition) {
    when(tables.loadTable(any())).thenThrow(new NoSuchTableException("missing table"));
    when(views.loadView(any())).thenThrow(new NoSuchViewException("missing view"));
    assertError(
        writeDefinition(replaceDefinition, semanticModelDefinition()),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalSemanticModelException.class.getSimpleName(),
        "does not exist");
    verifyNoModelWrites();
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void testMissingSourceWithoutViewSupport(
      boolean replaceDefinition, boolean authorizationEnabled) {
    viewsSupported = false;
    if (authorizationEnabled) {
      sourceAuthorizer = mock(GravitinoAuthorizer.class);
      when(sourceAuthorizer.authorize(any(), any(), any(), any(), any())).thenReturn(true);
    }
    when(tables.loadTable(any())).thenThrow(new NoSuchTableException("missing table"));
    when(views.loadView(any()))
        .thenThrow(new UnsupportedOperationException("Catalog does not support view operations"));
    assertError(
        writeDefinition(replaceDefinition, semanticModelDefinition()),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalSemanticModelException.class.getSimpleName(),
        "does not exist");
    verifyNoModelWrites();
    verifyNoInteractions(views);
  }

  @ParameterizedTest
  @CsvSource({
    "create,false",
    "replace,false",
    "import,false",
    "create,true",
    "replace,true",
    "import,true"
  })
  void testMissingSourceForTableOnlyReader(String operation, boolean catalogSupportsViews) {
    viewsSupported = catalogSupportsViews;
    sourceAuthorizer = mock(GravitinoAuthorizer.class);
    when(sourceAuthorizer.authorize(any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Privilege.Name privilege = invocation.getArgument(3);
              return privilege == Privilege.Name.USE_CATALOG
                  || privilege == Privilege.Name.USE_SCHEMA
                  || (privilege == Privilege.Name.SELECT_TABLE
                      && ((MetadataObject) invocation.getArgument(2)).type()
                          == MetadataObject.Type.SCHEMA);
            });
    when(tables.loadTable(any())).thenThrow(new NoSuchTableException("missing table"));
    Response response;
    if (operation.equals("import")) {
      String yaml =
          "version: 0.2.0.dev0\nname: sales\ndatasets:\n"
              + "  - name: orders\n    source: "
              + catalog
              + "."
              + schema
              + ".orders\n";
      response = postDocument(semanticModelPath() + "/ossie", yaml, "application/yaml");
    } else {
      response = writeDefinition(operation.equals("replace"), semanticModelDefinition());
    }
    if (catalogSupportsViews) {
      assertError(
          response,
          Response.Status.FORBIDDEN,
          ErrorConstants.FORBIDDEN_CODE,
          ForbiddenException.class.getSimpleName(),
          "Not authorized");
    } else {
      assertError(
          response,
          Response.Status.BAD_REQUEST,
          ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
          IllegalSemanticModelException.class.getSimpleName(),
          "does not exist");
    }
    verify(tables).loadTable(NameIdentifier.of(metalake, catalog, schema, "orders"));
    verifyNoModelWrites();
    verifyNoInteractions(views);
  }

  @ParameterizedTest
  @CsvSource({
    "create,false",
    "replace,false",
    "import,false",
    "create,true",
    "replace,true",
    "import,true"
  })
  void testSourceInCatalogWithoutTablesOrViews(String operation, boolean tableOnlyReader) {
    if (tableOnlyReader) {
      sourceAuthorizer = mock(GravitinoAuthorizer.class);
      when(sourceAuthorizer.authorize(any(), any(), any(), any(), any()))
          .thenAnswer(
              invocation -> {
                Privilege.Name privilege = invocation.getArgument(3);
                return privilege == Privilege.Name.USE_CATALOG
                    || privilege == Privilege.Name.USE_SCHEMA
                    || privilege == Privilege.Name.SELECT_TABLE;
              });
    }
    tablesSupported = false;
    viewsSupported = false;
    when(tables.loadTable(any()))
        .thenThrow(new UnsupportedOperationException("Catalog does not support table operations"));
    Response response =
        operation.equals("import")
            ? postDocument(
                semanticModelPath() + "/ossie",
                "version: 0.2.0.dev0\nname: sales\ndatasets:\n  - name: orders\n    source: "
                    + catalog
                    + "."
                    + schema
                    + ".orders\n",
                "application/yaml")
            : writeDefinition(operation.equals("replace"), semanticModelDefinition());
    assertError(
        response,
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalSemanticModelException.class.getSimpleName(),
        "does not exist");
    verifyNoInteractions(tables, views);
    verifyNoModelWrites();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testMissingModelBeforeSourceValidation(boolean unavailableSource) {
    when(dispatcher.loadSemanticModelRevision(
            eq(semanticModelIdentifier("sales")), eq(SemanticModelRevisionSelector.LATEST), any()))
        .thenThrow(new NoSuchSemanticModelException("sales does not exist"));
    when(tables.loadTable(any()))
        .thenThrow(
            unavailableSource
                ? new ConnectionFailedException("offline")
                : new NoSuchTableException("missing"));
    when(views.loadView(any())).thenThrow(new NoSuchViewException("missing"));
    assertError(
        writeDefinition(true, semanticModelDefinition()),
        Response.Status.NOT_FOUND,
        ErrorConstants.NOT_FOUND_CODE,
        NoSuchSemanticModelException.class.getSimpleName(),
        "sales does not exist");
    verifyNoInteractions(tables, views);
    verifyNoModelWrites();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testSourceColumnMetadataIsNotConsulted(boolean replaceDefinition) {
    // Keys and relationship columns resolve to declared dataset fields, so source column
    // metadata is never read during source validation.
    Table table = registeredTable();
    when(table.columns()).thenReturn(new Column[0]);
    when(tables.loadTable(any())).thenReturn(table);
    when(dispatcher.createSemanticModel(any(), any(), any(), any(), any()))
        .thenReturn(semanticModel("sales", null));
    when(dispatcher.alterSemanticModel(any(), any(), any(), any(SemanticModelChange[].class)))
        .thenReturn(semanticModel("sales", null));
    Assertions.assertEquals(
        Response.Status.OK.getStatusCode(),
        writeDefinition(replaceDefinition, semanticModelDefinition()).getStatus());
    verify(table, never()).columns();
    verifyNoInteractions(views);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testDeniedSourceIsNotResolvedOrPersisted(boolean replaceDefinition) {
    sourceAuthorizer = mock(GravitinoAuthorizer.class);
    assertError(
        writeDefinition(replaceDefinition, semanticModelDefinition()),
        Response.Status.FORBIDDEN,
        ErrorConstants.FORBIDDEN_CODE,
        ForbiddenException.class.getSimpleName(),
        "Not authorized");
    verifyNoModelWrites();
    verifyNoInteractions(tables, views);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testSourceConnectionFailureIsBadGateway(boolean replaceDefinition) {
    when(tables.loadTable(any())).thenThrow(new ConnectionFailedException("source unavailable"));
    assertError(
        writeDefinition(replaceDefinition, semanticModelDefinition()),
        Response.Status.BAD_GATEWAY,
        ErrorConstants.CONNECTION_FAILED_CODE,
        ConnectionFailedException.class.getSimpleName(),
        "source unavailable");
    verifyNoModelWrites();
    verifyNoInteractions(views);
  }

  @ParameterizedTest
  @MethodSource("whitespaceSources")
  void testWhitespaceSourceValidation(
      int segment, boolean replaceDefinition, boolean authorizationEnabled, boolean sourceExists) {
    if (authorizationEnabled) {
      sourceAuthorizer = mock(GravitinoAuthorizer.class);
      when(sourceAuthorizer.authorize(any(), any(), any(), any(), any())).thenReturn(true);
    }
    String[] parts = {catalog, schema, "orders"};
    parts[segment] = "   ";
    NameIdentifier source = NameIdentifier.of(parts);
    NameIdentifier fullSource = NameIdentifier.of(metalake, parts[0], parts[1], parts[2]);
    SemanticModelDefinition definition =
        SemanticModelDefinition.builder()
            .withDatasets(
                new Dataset[] {
                  Dataset.builder()
                      .withName("orders")
                      .withSource(source)
                      .withPrimaryKey(new String[] {"order_id"})
                      .build()
                })
            .build();
    if (!sourceExists) {
      when(tables.loadTable(fullSource)).thenThrow(new NoSuchTableException("missing table"));
      when(views.loadView(fullSource)).thenThrow(new NoSuchViewException("missing view"));
    }
    when(dispatcher.createSemanticModel(any(), any(), any(), any(), any()))
        .thenReturn(semanticModel("sales", null));
    when(dispatcher.alterSemanticModel(any(), any(), any(), any(SemanticModelChange[].class)))
        .thenReturn(semanticModel("sales", null));
    Response response = writeDefinition(replaceDefinition, definition);
    if (segment == 0) {
      assertError(
          response,
          Response.Status.BAD_REQUEST,
          ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
          IllegalMetadataObjectException.class.getSimpleName(),
          "Metadata object full name cannot be blank");
      verifyNoModelWrites();
      verifyNoInteractions(tables, views);
      return;
    }
    if (sourceExists) {
      // Characterize existing behavior: resolvable names are not rejected solely for whitespace.
      Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
      if (replaceDefinition) {
        verify(dispatcher)
            .alterSemanticModel(any(), any(), any(), any(SemanticModelChange[].class));
      } else {
        verify(dispatcher).createSemanticModel(any(), any(), eq(definition), any(), any());
      }
      verifyNoInteractions(views);
    } else {
      assertError(
          response,
          Response.Status.BAD_REQUEST,
          ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
          IllegalSemanticModelException.class.getSimpleName(),
          "does not exist");
      verify(views).loadView(fullSource);
      verifyNoModelWrites();
    }
    verify(tables).loadTable(fullSource);
  }

  private static Stream<Arguments> whitespaceSources() {
    return IntStream.range(0, 3)
        .boxed()
        .flatMap(
            segment ->
                Stream.of(false, true)
                    .flatMap(
                        replace ->
                            Stream.of(false, true)
                                .flatMap(
                                    authorized ->
                                        Stream.of(false, true)
                                            .map(
                                                exists ->
                                                    Arguments.of(
                                                        segment, replace, authorized, exists)))));
  }

  private void verifyNoModelWrites() {
    verify(dispatcher, never()).createSemanticModel(any(), any(), any(), any(), any());
    verify(dispatcher, never()).importSemanticModel(any(), any(), any(), any(), any());
    verify(dispatcher, never())
        .alterSemanticModel(any(), any(), any(), any(SemanticModelChange[].class));
  }

  private Response writeDefinition(boolean replaceDefinition, SemanticModelDefinition definition) {
    return replaceDefinition
        ? put(
            semanticModelPath() + "/sales",
            new SemanticModelUpdatesRequest(
                List.of(
                    new SemanticModelUpdateRequest.ReplaceSemanticModelDefinitionRequest(
                        SemanticModelDefinitionDTO.fromDefinition(definition))),
                1))
        : post(semanticModelPath(), createRequest("sales", null, definition));
  }

  @ParameterizedTest
  @ValueSource(strings = {"application/json", "application/json; charset=UTF-8"})
  void testImportOssieYamlAndJsonDocuments(String jsonMediaType) {
    NameIdentifier salesIdent = semanticModelIdentifier("sales");
    NameIdentifier inventoryIdent = semanticModelIdentifier("inventory");
    when(dispatcher.importSemanticModel(
            eq(salesIdent),
            eq("Sales definitions"),
            any(SemanticModelDefinition.class),
            eq(Map.of("domain", "sales", PROPERTY_OSSIE_VERSION, DEFAULT_VERSION)),
            any()))
        .thenReturn(semanticModel("sales", "Sales definitions"));
    when(dispatcher.importSemanticModel(
            eq(inventoryIdent),
            eq(null),
            any(SemanticModelDefinition.class),
            eq(Map.of(PROPERTY_OSSIE_VERSION, "future-version")),
            any()))
        .thenReturn(semanticModel("inventory", null));

    String yaml =
        """
        version: 0.2.0.dev0
        name: sales
        description: Sales definitions
        datasets:
          - name: orders
            source: semantic_model_catalog.semantic_model_schema.orders
            primary_key: [order_id]
            fields:
              - name: order_id
                expression:
                  dialects:
                    - dialect: ANSI_SQL
                      expression: orders.order_id
                datatype: String
        custom_extensions:
          - vendor_name: GRAVITINO_PROPERTIES
            data: '{"domain":"sales"}'
        """;
    Response yamlResponse = postDocument(semanticModelPath() + "/ossie", yaml, "application/yaml");

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), yamlResponse.getStatus());
    SemanticModelResponse yamlBody = yamlResponse.readEntity(SemanticModelResponse.class);
    yamlBody.validate();
    Assertions.assertEquals("sales", yamlBody.getSemanticModel().name());

    String json =
        """
        {
          "version": "future-version",
          "name": "inventory",
          "datasets": [
            {
              "name": "orders",
              "source": "semantic_model_catalog.semantic_model_schema.orders",
              "fields": []
            }
          ]
        }
        """;
    Response jsonResponse = postDocument(semanticModelPath() + "/ossie", json, jsonMediaType);

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), jsonResponse.getStatus());
    SemanticModelResponse jsonBody = jsonResponse.readEntity(SemanticModelResponse.class);
    jsonBody.validate();
    Assertions.assertEquals("inventory", jsonBody.getSemanticModel().name());

    ArgumentCaptor<SemanticModelDefinition> definitionCaptor =
        ArgumentCaptor.forClass(SemanticModelDefinition.class);
    verify(dispatcher)
        .importSemanticModel(
            eq(salesIdent),
            eq("Sales definitions"),
            definitionCaptor.capture(),
            eq(Map.of("domain", "sales", PROPERTY_OSSIE_VERSION, DEFAULT_VERSION)),
            eq(
                SemanticModelSourceUpdate.replace(
                    List.of(new SemanticModelSource("orders", EntityType.TABLE, 101L)))));
    Assertions.assertEquals(
        NameIdentifier.of(catalog, schema, "orders"),
        definitionCaptor.getValue().datasets()[0].source());
    Assertions.assertEquals(
        Dialects.ANSI_SQL,
        definitionCaptor.getValue().datasets()[0].fields()[0].expression().dialects()[0].dialect());
    verify(dispatcher)
        .importSemanticModel(
            eq(inventoryIdent),
            eq(null),
            any(SemanticModelDefinition.class),
            eq(Map.of(PROPERTY_OSSIE_VERSION, "future-version")),
            eq(
                SemanticModelSourceUpdate.replace(
                    List.of(new SemanticModelSource("orders", EntityType.TABLE, 101L)))));
    verify(dispatcher).importOssieDocument(eq(namespace), eq(OssieDocument.yaml(yaml)), any());
    verify(dispatcher).importOssieDocument(eq(namespace), eq(OssieDocument.json(json)), any());
    verifyNoMoreInteractions(dispatcher);
  }

  @ParameterizedTest
  @ValueSource(strings = {"text/yaml", "application/x-yaml"})
  void testImportOssieYamlMediaTypeAliases(String mediaType) {
    NameIdentifier ident = semanticModelIdentifier("marketing");
    when(dispatcher.importSemanticModel(
            eq(ident),
            eq(null),
            any(SemanticModelDefinition.class),
            eq(Map.of(PROPERTY_OSSIE_VERSION, DEFAULT_VERSION)),
            any()))
        .thenReturn(semanticModel("marketing", null));

    String yaml =
        """
        version: 0.2.0.dev0
        name: marketing
        datasets:
          - name: campaigns
            source: semantic_model_catalog.semantic_model_schema.campaigns
            fields: []
        """;
    Response response = postDocument(semanticModelPath() + "/ossie", yaml, mediaType);

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    SemanticModelResponse body = response.readEntity(SemanticModelResponse.class);
    body.validate();
    Assertions.assertEquals("marketing", body.getSemanticModel().name());
    verify(dispatcher)
        .importSemanticModel(
            eq(ident),
            eq(null),
            any(SemanticModelDefinition.class),
            eq(Map.of(PROPERTY_OSSIE_VERSION, DEFAULT_VERSION)),
            any());
    verify(dispatcher).importOssieDocument(eq(namespace), eq(OssieDocument.yaml(yaml)), any());
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testImportOssieDocumentWithoutContentTypeDefaultsToYaml()
      throws IOException, InterruptedException {
    NameIdentifier ident = semanticModelIdentifier("marketing");
    when(dispatcher.importSemanticModel(
            eq(ident),
            eq(null),
            any(SemanticModelDefinition.class),
            eq(Map.of(PROPERTY_OSSIE_VERSION, DEFAULT_VERSION)),
            any()))
        .thenReturn(semanticModel("marketing", null));

    String yaml =
        """
        version: 0.2.0.dev0
        name: marketing
        datasets:
          - name: campaigns
            source: semantic_model_catalog.semantic_model_schema.campaigns
            fields: []
        """;
    // The Jersey client may supply an entity media type, so send a raw HTTP request instead.
    HttpRequest request =
        HttpRequest.newBuilder(target(semanticModelPath() + "/ossie").getUri())
            .timeout(Duration.ofSeconds(10))
            .header(HttpHeaders.ACCEPT, VND_V1_JSON)
            .POST(HttpRequest.BodyPublishers.ofString(yaml))
            .build();
    Assertions.assertTrue(request.headers().firstValue(HttpHeaders.CONTENT_TYPE).isEmpty());

    HttpResponse<String> response =
        HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.statusCode());
    SemanticModelResponse body =
        JsonUtils.objectMapper().readValue(response.body(), SemanticModelResponse.class);
    body.validate();
    Assertions.assertEquals("marketing", body.getSemanticModel().name());
    verify(dispatcher)
        .importSemanticModel(
            eq(ident),
            eq(null),
            any(SemanticModelDefinition.class),
            eq(Map.of(PROPERTY_OSSIE_VERSION, DEFAULT_VERSION)),
            any());
    verify(dispatcher).importOssieDocument(eq(namespace), eq(OssieDocument.yaml(yaml)), any());
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testExportOssieYamlAndJsonDocuments() {
    NameIdentifier ident = semanticModelIdentifier("sales");
    when(dispatcher.exportSemanticModel(
            eq(ident), eq(SemanticModelRevisionSelector.ACTIVE), eq(OssieFormat.YAML), any()))
        .thenReturn(new SemanticModelDispatcher.SemanticModelExport(EXPORTED_YAML, 1));
    when(dispatcher.exportSemanticModel(
            eq(ident), eq(SemanticModelRevisionSelector.ACTIVE), eq(OssieFormat.JSON), any()))
        .thenReturn(new SemanticModelDispatcher.SemanticModelExport(EXPORTED_JSON, 1));

    Response yamlResponse = getOssie(semanticModelPath() + "/sales/ossie");

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), yamlResponse.getStatus());
    Assertions.assertEquals("application/yaml", yamlResponse.getMediaType().toString());
    Assertions.assertEquals(
        "attachment; filename=\"sales.ossie.yaml\"",
        yamlResponse.getHeaderString("Content-Disposition"));
    Assertions.assertEquals(EXPORTED_YAML.content(), yamlResponse.readEntity(String.class));

    Response jsonResponse =
        target(semanticModelPath() + "/sales/ossie")
            .queryParam("format", "json")
            .request("application/yaml")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), jsonResponse.getStatus());
    Assertions.assertEquals(MediaType.APPLICATION_JSON, jsonResponse.getMediaType().toString());
    Assertions.assertEquals(
        "attachment; filename=\"sales.ossie.json\"",
        jsonResponse.getHeaderString("Content-Disposition"));
    Assertions.assertEquals(EXPORTED_JSON.content(), jsonResponse.readEntity(String.class));
    verify(dispatcher)
        .exportSemanticModel(
            eq(ident), eq(SemanticModelRevisionSelector.ACTIVE), eq(OssieFormat.YAML), any());
    verify(dispatcher)
        .exportSemanticModel(
            eq(ident), eq(SemanticModelRevisionSelector.ACTIVE), eq(OssieFormat.JSON), any());
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testOssieConversionErrorsDoNotCallNativeOperations() {
    String querySource =
        """
        version: 0.2.0.dev0
        name: sales
        datasets:
          - name: orders
            source: SELECT * FROM orders
        """;
    assertError(
        postDocument(semanticModelPath() + "/ossie", querySource, "application/x-yaml"),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalSemanticModelException.class.getSimpleName(),
        "query sources are not supported");

    assertError(
        target(semanticModelPath() + "/sales/ossie").queryParam("format", "csv").request().get(),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalArgumentException.class.getSimpleName(),
        "expected yaml or json");
    verify(dispatcher)
        .importOssieDocument(eq(namespace), eq(OssieDocument.yaml(querySource)), any());
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testOssieImportRejectsBlankContentBeforeDispatch() {
    for (String mediaType : new String[] {"application/yaml", MediaType.APPLICATION_JSON}) {
      for (String content : new String[] {"", " \t\r\n"}) {
        try (Response response = postDocument(semanticModelPath() + "/ossie", content, mediaType)) {
          assertError(
              response,
              Response.Status.BAD_REQUEST,
              ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
              IllegalArgumentException.class.getSimpleName(),
              "content must not be blank");
        }
      }
    }
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testOssieImportRejectsYamlDeclaredAsJson() {
    String yaml = "version: 0.2.0.dev0\nname: sales\ndatasets: []\n";
    assertError(
        postDocument(semanticModelPath() + "/ossie", yaml, MediaType.APPLICATION_JSON),
        Response.Status.BAD_REQUEST,
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
        IllegalSemanticModelException.class.getSimpleName(),
        "Cannot parse Apache Ossie JSON");
    verify(dispatcher).importOssieDocument(eq(namespace), eq(OssieDocument.json(yaml)), any());
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testOssieImportRejectsUnsupportedMediaType() {
    try (Response response =
        postDocument(semanticModelPath() + "/ossie", "name: sales", "text/plain")) {
      Assertions.assertEquals(
          Response.Status.UNSUPPORTED_MEDIA_TYPE.getStatusCode(), response.getStatus());
    }
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testOssieImportPropagatesDispatcherErrors() {
    String yaml =
        "version: 0.2.0.dev0\nname: sales\ndatasets:\n"
            + "  - name: orders\n    source: sales.mart.orders\n";
    doThrow(new SemanticModelAlreadyExistsException("sales already exists"))
        .when(dispatcher)
        .importSemanticModel(eq(semanticModelIdentifier("sales")), eq(null), any(), any(), any());
    assertError(
        postDocument(semanticModelPath() + "/ossie", yaml, "application/yaml"),
        Response.Status.CONFLICT,
        ErrorConstants.ALREADY_EXISTS_CODE,
        SemanticModelAlreadyExistsException.class.getSimpleName(),
        "sales already exists");
    verify(dispatcher).importOssieDocument(eq(namespace), eq(OssieDocument.yaml(yaml)), any());
    verify(dispatcher)
        .importSemanticModel(eq(semanticModelIdentifier("sales")), eq(null), any(), any(), any());
    verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testOssieExportPropagatesDispatcherErrors() {
    doThrow(new NoSuchSemanticModelException("sales does not exist"))
        .when(dispatcher)
        .exportSemanticModel(
            eq(semanticModelIdentifier("sales")),
            eq(SemanticModelRevisionSelector.ACTIVE),
            eq(OssieFormat.YAML),
            any());
    assertError(
        getOssie(semanticModelPath() + "/sales/ossie"),
        Response.Status.NOT_FOUND,
        ErrorConstants.NOT_FOUND_CODE,
        NoSuchSemanticModelException.class.getSimpleName(),
        "sales does not exist");
    verify(dispatcher)
        .exportSemanticModel(
            eq(semanticModelIdentifier("sales")),
            eq(SemanticModelRevisionSelector.ACTIVE),
            eq(OssieFormat.YAML),
            any());
    verifyNoMoreInteractions(dispatcher);
  }

  @ParameterizedTest
  @CsvSource({
    "success,200",
    "missing,400",
    "denied,403",
    "connection,502",
    "unsupported,400",
    "invalid,400"
  })
  void testImportEmitsDedicatedEventsAcrossSourceValidation(String scenario, int status) {
    NameIdentifier source = NameIdentifier.of(metalake, catalog, schema, "orders");
    if (scenario.equals("missing")) {
      when(tables.loadTable(source)).thenThrow(new NoSuchTableException("missing table"));
      when(views.loadView(source)).thenThrow(new NoSuchViewException("missing view"));
    } else if (scenario.equals("denied")) {
      sourceAuthorizer = mock(GravitinoAuthorizer.class);
    } else if (scenario.equals("connection")) {
      when(tables.loadTable(source)).thenThrow(new ConnectionFailedException("connection failed"));
    } else if (scenario.equals("unsupported")) {
      tablesSupported = false;
      viewsSupported = false;
    }
    when(dispatcher.importSemanticModel(any(), any(), any(), any(), any()))
        .thenReturn(semanticModel("sales", null));
    String document =
        scenario.equals("invalid")
            ? "invalid: ["
            : "version: 0.2.0.dev0\nname: sales\ndatasets:\n  - name: orders\n    source: "
                + catalog
                + "."
                + schema
                + ".orders\n";
    try (Response response =
        postDocument(semanticModelPath() + "/ossie", document, "application/yaml")) {
      Assertions.assertEquals(status, response.getStatus());
    }
    ArgumentCaptor<BaseEvent> events = ArgumentCaptor.forClass(BaseEvent.class);
    verify(eventBus, times(2)).dispatchEvent(events.capture());
    Assertions.assertInstanceOf(ImportSemanticModelPreEvent.class, events.getAllValues().get(0));
    if (status == 200) {
      Assertions.assertInstanceOf(ImportSemanticModelEvent.class, events.getAllValues().get(1));
      verify(dispatcher).importSemanticModel(any(), any(), any(), any(), any());
    } else {
      Assertions.assertInstanceOf(
          ImportSemanticModelFailureEvent.class, events.getAllValues().get(1));
      verifyNoModelWrites();
    }
    if (List.of("denied", "unsupported", "invalid").contains(scenario)) {
      verifyNoInteractions(tables, views);
    } else {
      verify(tables).loadTable(source);
    }
    verify(dispatcher).importOssieDocument(eq(namespace), eq(OssieDocument.yaml(document)), any());
    verifyNoMoreInteractions(dispatcher);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testExportEmitsDedicatedEventsWithoutSourceLookup(boolean missing) {
    NameIdentifier ident = semanticModelIdentifier("sales");
    if (missing) {
      when(dispatcher.exportSemanticModel(
              eq(ident), eq(SemanticModelRevisionSelector.ACTIVE), eq(OssieFormat.YAML), any()))
          .thenThrow(new NoSuchSemanticModelException("missing model"));
    } else {
      when(dispatcher.exportSemanticModel(
              eq(ident), eq(SemanticModelRevisionSelector.ACTIVE), eq(OssieFormat.YAML), any()))
          .thenReturn(new SemanticModelDispatcher.SemanticModelExport(EXPORTED_YAML, 1));
    }
    try (Response response = getOssie(semanticModelPath() + "/sales/ossie")) {
      Assertions.assertEquals(missing ? 404 : 200, response.getStatus());
    }
    ArgumentCaptor<BaseEvent> events = ArgumentCaptor.forClass(BaseEvent.class);
    verify(eventBus, times(2)).dispatchEvent(events.capture());
    Assertions.assertInstanceOf(ExportSemanticModelPreEvent.class, events.getAllValues().get(0));
    Assertions.assertEquals(
        missing ? ExportSemanticModelFailureEvent.class : ExportSemanticModelEvent.class,
        events.getAllValues().get(1).getClass());
    verifyNoInteractions(tables, views);
    verifyNoModelWrites();
    verify(dispatcher)
        .exportSemanticModel(
            eq(ident), eq(SemanticModelRevisionSelector.ACTIVE), eq(OssieFormat.YAML), any());
    verifyNoMoreInteractions(dispatcher);
  }

  private SemanticModelCreateRequest createRequest(
      String name, String comment, SemanticModelDefinition definition) {
    return new SemanticModelCreateRequest(
        name,
        comment,
        SemanticModelDefinitionDTO.fromDefinition(definition),
        Map.of("domain", "sales"));
  }

  private SemanticModel semanticModel(String name, String comment) {
    return semanticModel(name, comment, 1, SemanticModel.Status.PUBLISHED);
  }

  private SemanticModel semanticModel(
      String name, String comment, int revision, SemanticModel.Status status) {
    return SemanticModelEntity.builder()
        .withId(1L)
        .withRevision(revision, status, null, null)
        .withName(name)
        .withNamespace(namespace)
        .withComment(comment)
        .withDefinition(semanticModelDefinition())
        .withProperties(Map.of("domain", "sales"))
        .withAuditInfo(
            AuditInfo.builder()
                .withCreator("tester")
                .withCreateTime(Instant.parse("2026-08-25T00:00:00Z"))
                .build())
        .build();
  }

  private SemanticModelDefinition semanticModelDefinition() {
    return semanticModelDefinition(Dialects.ANSI_SQL);
  }

  private SemanticModelDefinition semanticModelDefinition(String dialect) {
    Field field =
        Field.builder()
            .withName("order_id")
            .withExpression(expression(dialect, "orders.order_id"))
            .withDatatype(DataType.STRING)
            .build();
    Dataset dataset =
        Dataset.builder()
            .withName("orders")
            .withSource(NameIdentifier.of(catalog, schema, "orders"))
            .withPrimaryKey(new String[] {"order_id"})
            .withFields(new Field[] {field})
            .build();
    Metric metric =
        Metric.builder()
            .withName("order_total")
            .withExpression(expression(dialect, "SUM(orders.amount)"))
            .withDatatype(DataType.DECIMAL)
            .build();
    CustomExtension customExtension =
        CustomExtension.builder().withVendorName("acme").withData("{\"certified\":true}").build();
    return SemanticModelDefinition.builder()
        .withAIContext(AIContext.of("Use certified metrics"))
        .withDatasets(new Dataset[] {dataset})
        .withMetrics(new Metric[] {metric})
        .withCustomExtensions(new CustomExtension[] {customExtension})
        .build();
  }

  private static Expression expression(String dialect, String value) {
    DialectExpression dialectExpression =
        DialectExpression.builder().withDialect(dialect).withExpression(value).build();
    return Expression.builder().withDialects(new DialectExpression[] {dialectExpression}).build();
  }

  private NameIdentifier semanticModelIdentifier(String name) {
    return NameIdentifierUtil.ofSemanticModel(metalake, catalog, schema, name);
  }

  private String semanticModelPath() {
    return "/metalakes/"
        + metalake
        + "/catalogs/"
        + catalog
        + "/schemas/"
        + schema
        + "/semantic-models";
  }

  private Response get(String path) {
    return target(path).request(MediaType.APPLICATION_JSON_TYPE).accept(VND_V1_JSON).get();
  }

  private Response post(String path, SemanticModelCreateRequest request) {
    return target(path)
        .request(MediaType.APPLICATION_JSON_TYPE)
        .accept(VND_V1_JSON)
        .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));
  }

  private Response postJson(String path, String json) {
    return target(path)
        .request(MediaType.APPLICATION_JSON_TYPE)
        .accept(VND_V1_JSON)
        .post(Entity.entity(json, MediaType.APPLICATION_JSON_TYPE));
  }

  private Response put(String path, SemanticModelUpdatesRequest request) {
    return target(path)
        .request(MediaType.APPLICATION_JSON_TYPE)
        .accept(VND_V1_JSON)
        .put(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));
  }

  private Response putJson(String path, String json) {
    return target(path)
        .request(MediaType.APPLICATION_JSON_TYPE)
        .accept(VND_V1_JSON)
        .put(Entity.entity(json, MediaType.APPLICATION_JSON_TYPE));
  }

  private Response delete(String path) {
    return target(path).request(MediaType.APPLICATION_JSON_TYPE).accept(VND_V1_JSON).delete();
  }

  private Response postDocument(String path, String document, String mediaType) {
    return target(path)
        .request(MediaType.APPLICATION_JSON_TYPE)
        .accept(VND_V1_JSON)
        .post(Entity.entity(document, mediaType));
  }

  private Response getOssie(String path) {
    return target(path).request().get();
  }

  private static ErrorResponse assertError(
      Response response,
      Response.Status expectedStatus,
      int expectedCode,
      String expectedType,
      String expectedMessageFragment) {
    Assertions.assertEquals(expectedStatus.getStatusCode(), response.getStatus());
    ErrorResponse error = response.readEntity(ErrorResponse.class);
    Assertions.assertEquals(expectedCode, error.getCode());
    Assertions.assertEquals(expectedType, error.getType());
    Assertions.assertTrue(error.getMessage().contains(expectedMessageFragment));
    return error;
  }

  private static Table registeredTable() {
    return registeredTable(101L);
  }

  private static Table registeredTable(long sourceId) {
    EntityCombinedTable table = mock(EntityCombinedTable.class);
    TableEntity entity = mock(TableEntity.class);
    when(entity.id()).thenReturn(sourceId);
    when(table.tableFromGravitino()).thenReturn(entity);
    return table;
  }
}
