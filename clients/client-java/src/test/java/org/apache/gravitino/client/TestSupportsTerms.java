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
package org.apache.gravitino.client;

import com.google.common.collect.ImmutableMap;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.dto.SchemaDTO;
import org.apache.gravitino.dto.file.FilesetDTO;
import org.apache.gravitino.dto.glossary.TermDTO;
import org.apache.gravitino.dto.glossary.TermLinkDTO;
import org.apache.gravitino.dto.messaging.TopicDTO;
import org.apache.gravitino.dto.model.ModelDTO;
import org.apache.gravitino.dto.rel.ColumnDTO;
import org.apache.gravitino.dto.rel.TableDTO;
import org.apache.gravitino.dto.rel.ViewDTO;
import org.apache.gravitino.dto.requests.TermsAssociateRequest;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.dto.responses.NameListResponse;
import org.apache.gravitino.dto.responses.ObjectTermsResponse;
import org.apache.gravitino.dto.responses.TermListResponse;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.glossary.GlossaryTerm;
import org.apache.gravitino.glossary.SupportsMetricTerms;
import org.apache.gravitino.glossary.SupportsTerms;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.rest.RESTUtils;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.hc.core5.http.Method;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.mockserver.matchers.Times;
import org.mockserver.model.HttpRequest;
import org.mockserver.model.HttpResponse;
import org.mockserver.model.Parameter;

/** Tests {@link SupportsTerms} and {@link SupportsMetricTerms} across all metadata object types. */
public class TestSupportsTerms extends TestBase {
  private static final String METALAKE = "metalake";
  private static final String NAME = "asset/a";
  private static final Namespace NAMESPACE = Namespace.of(METALAKE, "cat", "db");
  private static final AuditDTO AUDIT =
      AuditDTO.builder()
          .withCreator("test")
          .withCreateTime(Instant.parse("2026-01-01T00:00:00Z"))
          .build();

  /** Verifies term operations across all 9 {@code IMPLEMENTED_BY} metadata object types. */
  @Test
  public void testAllImplementedByObjects() throws Exception {
    RelationalCatalog catalog =
        new RelationalCatalog(
            Namespace.of(METALAKE),
            "cat",
            Catalog.Type.RELATIONAL,
            "test",
            "comment",
            Collections.emptyMap(),
            AUDIT,
            client.restClient());
    GenericSchema schema =
        new GenericSchema(
            SchemaDTO.builder()
                .withName("db")
                .withComment("comment")
                .withProperties(Collections.emptyMap())
                .withAudit(AUDIT)
                .build(),
            client.restClient(),
            METALAKE,
            "cat");
    RelationalTable table =
        RelationalTable.from(
            NAMESPACE,
            TableDTO.builder()
                .withName(NAME)
                .withComment("comment")
                .withColumns(
                    new ColumnDTO[] {
                      ColumnDTO.builder()
                          .withName("col1")
                          .withDataType(Types.IntegerType.get())
                          .build()
                    })
                .withProperties(Collections.emptyMap())
                .withAudit(AUDIT)
                .build(),
            client.restClient());
    GenericColumn column = (GenericColumn) table.columns()[0];

    ViewDTO viewDto = Mockito.mock(ViewDTO.class);
    Mockito.when(viewDto.name()).thenReturn(NAME);
    Mockito.when(viewDto.columns())
        .thenReturn(
            new ColumnDTO[] {
              ColumnDTO.builder().withName("vcol1").withDataType(Types.IntegerType.get()).build()
            });
    GenericView view = new GenericView(viewDto, client.restClient(), NAMESPACE);
    Assertions.assertNotNull(view.columns()[0].supportsTerms());
    Assertions.assertThrows(
        UnsupportedOperationException.class, () -> view.columns()[0].supportsTags());

    GenericFileset fileset =
        new GenericFileset(
            FilesetDTO.builder()
                .name(NAME)
                .comment("comment")
                .type(Fileset.Type.EXTERNAL)
                .storageLocations(ImmutableMap.of(Fileset.LOCATION_NAME_UNKNOWN, "s3://bucket/p"))
                .properties(Collections.emptyMap())
                .audit(AUDIT)
                .build(),
            client.restClient(),
            NAMESPACE);
    GenericTopic topic =
        new GenericTopic(
            TopicDTO.builder()
                .withName(NAME)
                .withComment("comment")
                .withProperties(Collections.emptyMap())
                .withAudit(AUDIT)
                .build(),
            client.restClient(),
            NAMESPACE);
    ModelDTO modelDto = Mockito.mock(ModelDTO.class);
    Mockito.when(modelDto.name()).thenReturn(NAME);
    GenericModel model = new GenericModel(modelDto, client.restClient(), NAMESPACE);

    SemanticModel smDto = Mockito.mock(SemanticModel.class);
    Mockito.when(smDto.name()).thenReturn(NAME);
    Mockito.when(smDto.properties()).thenReturn(Collections.emptyMap());
    GenericSemanticModel semanticModel =
        new GenericSemanticModel(smDto, client.restClient(), NAMESPACE);

    SupportsTerms[] operations = {
      catalog.supportsTerms(),
      schema.supportsTerms(),
      table.supportsTerms(),
      column.supportsTerms(),
      view.supportsTerms(),
      fileset.supportsTerms(),
      topic.supportsTerms(),
      model.supportsTerms(),
      semanticModel.supportsTerms()
    };
    MetadataObject[] objects = {
      MetadataObjects.of(null, "cat", MetadataObject.Type.CATALOG),
      MetadataObjects.of(Arrays.asList("cat", "db"), MetadataObject.Type.SCHEMA),
      MetadataObjects.of(Arrays.asList("cat", "db", NAME), MetadataObject.Type.TABLE),
      MetadataObjects.of(Arrays.asList("cat", "db", NAME, "col1"), MetadataObject.Type.COLUMN),
      MetadataObjects.of(Arrays.asList("cat", "db", NAME), MetadataObject.Type.VIEW),
      MetadataObjects.of(Arrays.asList("cat", "db", NAME), MetadataObject.Type.FILESET),
      MetadataObjects.of(Arrays.asList("cat", "db", NAME), MetadataObject.Type.TOPIC),
      MetadataObjects.of(Arrays.asList("cat", "db", NAME), MetadataObject.Type.MODEL),
      MetadataObjects.of(Arrays.asList("cat", "db", NAME), MetadataObject.Type.SEMANTIC_MODEL)
    };

    TermDTO termDto = termDto("Revenue");
    for (int i = 0; i < operations.length; i++) {
      String path =
          "/api/metalakes/"
              + METALAKE
              + "/objects/"
              + objects[i].type().name().toLowerCase(Locale.ROOT)
              + "/"
              + RESTUtils.encodeMetadataObjectName(objects[i])
              + "/terms";

      buildMockResource(
          Method.GET, path, null, new NameListResponse(new String[] {"Revenue"}), 200);
      Assertions.assertArrayEquals(new String[] {"Revenue"}, operations[i].listTerms());

      buildMockResource(
          Method.GET,
          path,
          ImmutableMap.of("details", "true"),
          null,
          new ObjectTermsResponse(new TermDTO[] {termDto}, Collections.emptyList()),
          200);
      GlossaryTerm[] termsInfo = operations[i].listTermsInfo();
      Assertions.assertEquals(1, termsInfo.length);
      Assertions.assertEquals("Revenue", termsInfo[0].name());

      String[] toAdd = new String[] {"Revenue"};
      String[] toRemove = new String[] {"OldTerm"};
      buildMockResource(
          Method.POST,
          path,
          new TermsAssociateRequest(toAdd, toRemove),
          new NameListResponse(new String[] {"Revenue"}),
          200);
      Assertions.assertArrayEquals(
          new String[] {"Revenue"}, operations[i].associateTerms(toAdd, toRemove));

      if (objects[i].type() != MetadataObject.Type.TABLE
          && objects[i].type() != MetadataObject.Type.VIEW) {
        SupportsTerms nonColumnContainer = operations[i];
        Assertions.assertThrows(
            UnsupportedOperationException.class, nonColumnContainer::listColumnTerms);
      }

      buildMockResource(Method.GET, path, null, ErrorResponse.forbidden("denied", null), 403);
      Assertions.assertThrows(ForbiddenException.class, operations[i]::listTerms);
    }
  }

  /** Verifies {@link SupportsTerms#listColumnTerms()} on tables. */
  @Test
  public void testListColumnTermsOnTable() throws Exception {
    RelationalTable table =
        RelationalTable.from(
            NAMESPACE,
            TableDTO.builder()
                .withName("orders")
                .withComment("comment")
                .withColumns(
                    new ColumnDTO[] {
                      ColumnDTO.builder()
                          .withName("col1")
                          .withDataType(Types.IntegerType.get())
                          .build()
                    })
                .withProperties(Collections.emptyMap())
                .withAudit(AUDIT)
                .build(),
            client.restClient());
    TermDTO colTerm = termDto("Customer ID");
    String path = "/api/metalakes/metalake/objects/table/cat.db.orders/terms";
    buildMockResource(
        Method.GET,
        path,
        ImmutableMap.of("children", "true"),
        null,
        new ObjectTermsResponse(
            new TermDTO[0],
            Collections.singletonList(
                new ObjectTermsResponse.Child("col1", Collections.singletonList(colTerm)))),
        200);
    Map<String, GlossaryTerm[]> columnTerms = table.supportsTerms().listColumnTerms();
    Assertions.assertEquals(1, columnTerms.size());
    Assertions.assertEquals("Customer ID", columnTerms.get("col1")[0].name());
  }

  /** Verifies {@link SupportsTerms#listColumnTerms()} on views. */
  @Test
  public void testListColumnTermsOnView() throws Exception {
    ViewDTO viewDto = Mockito.mock(ViewDTO.class);
    Mockito.when(viewDto.name()).thenReturn("orders_view");
    Mockito.when(viewDto.columns())
        .thenReturn(
            new ColumnDTO[] {
              ColumnDTO.builder().withName("net.usd").withDataType(Types.DoubleType.get()).build()
            });
    GenericView view = new GenericView(viewDto, client.restClient(), NAMESPACE);
    TermDTO colTerm = termDto("Net Revenue");
    String path = "/api/metalakes/metalake/objects/view/cat.db.orders_view/terms";
    buildMockResource(
        Method.GET,
        path,
        ImmutableMap.of("children", "true"),
        null,
        new ObjectTermsResponse(
            new TermDTO[0],
            Collections.singletonList(
                new ObjectTermsResponse.Child("net.usd", Collections.singletonList(colTerm)))),
        200);
    Map<String, GlossaryTerm[]> columnTerms = view.supportsTerms().listColumnTerms();
    Assertions.assertEquals(1, columnTerms.size());
    Assertions.assertEquals("Net Revenue", columnTerms.get("net.usd")[0].name());

    buildMockResource(
        Method.GET,
        path,
        ImmutableMap.of("children", "true"),
        null,
        new ObjectTermsResponse(new TermDTO[0], Collections.emptyList()),
        200);
    Assertions.assertTrue(view.supportsTerms().listColumnTerms().isEmpty());

    buildMockResource(
        Method.GET,
        path,
        ImmutableMap.of("children", "true"),
        null,
        ErrorResponse.forbidden("denied", null),
        403);
    Assertions.assertThrows(ForbiddenException.class, () -> view.supportsTerms().listColumnTerms());
  }

  /** Verifies {@link SupportsTerms} on view output columns, including special output names. */
  @Test
  public void testViewOutputColumnTerms() throws Exception {
    ViewDTO emptyColumnsViewDto = Mockito.mock(ViewDTO.class);
    Mockito.when(emptyColumnsViewDto.name()).thenReturn("empty_view");
    Mockito.when(emptyColumnsViewDto.columns()).thenReturn(null);
    GenericView emptyColumnsView =
        new GenericView(emptyColumnsViewDto, client.restClient(), NAMESPACE);
    Assertions.assertEquals(0, emptyColumnsView.columns().length);

    ViewDTO viewDto = Mockito.mock(ViewDTO.class);
    Mockito.when(viewDto.name()).thenReturn("orders_view");
    Mockito.when(viewDto.columns())
        .thenReturn(
            new ColumnDTO[] {
              ColumnDTO.builder().withName("net.usd").withDataType(Types.DoubleType.get()).build(),
              ColumnDTO.builder().withName("..").withDataType(Types.StringType.get()).build(),
              ColumnDTO.builder().withName("net/usd").withDataType(Types.StringType.get()).build(),
              ColumnDTO.builder().withName("net.usd ").withDataType(Types.StringType.get()).build(),
              ColumnDTO.builder().withName("a+b&c=1%").withDataType(Types.StringType.get()).build(),
              ColumnDTO.builder().withName(" ").withDataType(Types.StringType.get()).build()
            });
    GenericView view = new GenericView(viewDto, client.restClient(), NAMESPACE);
    String path = "/api/metalakes/metalake/objects/view/cat.db.orders_view/column-terms";
    SupportsTerms dottedTerms = view.columns()[0].supportsTerms();

    mockServer
        .when(
            HttpRequest.request(path)
                .withMethod("GET")
                .withQueryStringParameters(new Parameter("viewColumn", "net.usd")),
            Times.exactly(1))
        .respond(
            HttpResponse.response()
                .withStatusCode(200)
                .withBody(MAPPER.writeValueAsString(new NameListResponse(new String[] {"Net"}))));
    Assertions.assertArrayEquals(new String[] {"Net"}, dottedTerms.listTerms());

    TermDTO dto = termDto("Net");
    mockServer
        .when(
            HttpRequest.request(path)
                .withMethod("GET")
                .withQueryStringParameters(
                    new Parameter("viewColumn", "net.usd"), new Parameter("details", "true")),
            Times.exactly(1))
        .respond(
            HttpResponse.response()
                .withStatusCode(200)
                .withBody(MAPPER.writeValueAsString(new TermListResponse(new TermDTO[] {dto}))));
    GlossaryTerm[] info = dottedTerms.listTermsInfo();
    Assertions.assertEquals(1, info.length);
    Assertions.assertEquals("Net", info[0].name());

    String[] add = new String[] {"Net"};
    String[] remove = new String[] {"Old"};
    mockServer
        .when(
            HttpRequest.request(path)
                .withMethod("POST")
                .withQueryStringParameters(new Parameter("viewColumn", "net.usd"))
                .withBody(MAPPER.writeValueAsString(new TermsAssociateRequest(add, remove))),
            Times.exactly(1))
        .respond(
            HttpResponse.response()
                .withStatusCode(200)
                .withBody(MAPPER.writeValueAsString(new NameListResponse(new String[] {"Net"}))));
    Assertions.assertArrayEquals(new String[] {"Net"}, dottedTerms.associateTerms(add, remove));
    Assertions.assertThrows(UnsupportedOperationException.class, dottedTerms::listColumnTerms);

    for (int i = 1; i <= 4; i++) {
      String specialName = view.columns()[i].name();
      SupportsTerms specialTerms = view.columns()[i].supportsTerms();
      mockServer
          .when(
              HttpRequest.request(path)
                  .withMethod("GET")
                  .withQueryStringParameters(new Parameter("viewColumn", specialName)),
              Times.exactly(1))
          .respond(
              HttpResponse.response()
                  .withStatusCode(200)
                  .withBody(
                      MAPPER.writeValueAsString(new NameListResponse(new String[] {specialName}))));
      Assertions.assertArrayEquals(new String[] {specialName}, specialTerms.listTerms());

      mockServer
          .when(
              HttpRequest.request(path)
                  .withMethod("GET")
                  .withQueryStringParameters(
                      new Parameter("viewColumn", specialName), new Parameter("details", "true")),
              Times.exactly(1))
          .respond(
              HttpResponse.response()
                  .withStatusCode(200)
                  .withBody(
                      MAPPER.writeValueAsString(
                          new TermListResponse(new TermDTO[] {termDto(specialName)}))));
      Assertions.assertEquals(specialName, specialTerms.listTermsInfo()[0].name());

      mockServer
          .when(
              HttpRequest.request(path)
                  .withMethod("POST")
                  .withQueryStringParameters(new Parameter("viewColumn", specialName))
                  .withBody(MAPPER.writeValueAsString(new TermsAssociateRequest(add, remove))),
              Times.exactly(1))
          .respond(
              HttpResponse.response()
                  .withStatusCode(200)
                  .withBody(MAPPER.writeValueAsString(new NameListResponse(new String[] {"Net"}))));
      Assertions.assertArrayEquals(new String[] {"Net"}, specialTerms.associateTerms(add, remove));
    }

    mockServer
        .when(
            HttpRequest.request(path)
                .withMethod("POST")
                .withQueryStringParameters(new Parameter("viewColumn", "net.usd"))
                .withBody(MAPPER.writeValueAsString(new TermsAssociateRequest(add, remove))),
            Times.exactly(1))
        .respond(
            HttpResponse.response()
                .withStatusCode(404)
                .withBody(
                    MAPPER.writeValueAsString(
                        ErrorResponse.notFound("NoSuchTermException", "missing term"))));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> dottedTerms.associateTerms(add, remove));

    mockServer
        .when(
            HttpRequest.request(path)
                .withMethod("GET")
                .withQueryStringParameters(new Parameter("viewColumn", "net.usd")),
            Times.exactly(1))
        .respond(
            HttpResponse.response()
                .withStatusCode(403)
                .withBody(MAPPER.writeValueAsString(ErrorResponse.forbidden("denied", null))));
    Assertions.assertThrows(ForbiddenException.class, dottedTerms::listTerms);

    Assertions.assertThrows(
        IllegalArgumentException.class, () -> dottedTerms.associateTerms(null, null));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> dottedTerms.associateTerms(new String[] {" "}, new String[0]));

    Assertions.assertThrows(
        IllegalArgumentException.class, () -> view.columns()[5].supportsTerms());
  }

  /** Verifies {@link SupportsMetricTerms} on semantic models, including error cases. */
  @Test
  public void testSemanticModelMetricTerms() throws Exception {
    SemanticModel smDto = Mockito.mock(SemanticModel.class);
    Mockito.when(smDto.name()).thenReturn("sales_sm");
    Mockito.when(smDto.properties()).thenReturn(Collections.emptyMap());
    GenericSemanticModel semanticModel =
        new GenericSemanticModel(smDto, client.restClient(), NAMESPACE);
    SupportsMetricTerms metricTerms = semanticModel.supportsMetricTerms();

    String path =
        "/api/metalakes/metalake/objects/semantic_model/cat.db.sales_sm/metrics/gross%20revenue/terms";
    TermDTO dto = termDto("Gross Revenue");

    buildMockResource(
        Method.GET, path, null, new NameListResponse(new String[] {"Gross Revenue"}), 200);
    Assertions.assertArrayEquals(
        new String[] {"Gross Revenue"}, metricTerms.listMetricTerms("gross revenue"));

    buildMockResource(
        Method.GET,
        path,
        ImmutableMap.of("details", "true"),
        null,
        new TermListResponse(new TermDTO[] {dto}),
        200);
    GlossaryTerm[] info = metricTerms.listMetricTermsInfo("gross revenue");
    Assertions.assertEquals(1, info.length);
    Assertions.assertEquals("Gross Revenue", info[0].name());

    String[] add = new String[] {"Gross Revenue"};
    String[] remove = new String[0];
    buildMockResource(
        Method.POST,
        path,
        new TermsAssociateRequest(add, remove),
        new NameListResponse(new String[] {"Gross Revenue"}),
        200);
    Assertions.assertArrayEquals(
        new String[] {"Gross Revenue"},
        metricTerms.associateMetricTerms("gross revenue", add, remove));

    buildMockResource(
        Method.GET,
        path,
        null,
        ErrorResponse.notFound("NoSuchMetadataObjectException", "missing metric"),
        404);
    Assertions.assertThrows(
        NoSuchMetadataObjectException.class, () -> metricTerms.listMetricTerms("gross revenue"));

    buildMockResource(
        Method.POST,
        path,
        new TermsAssociateRequest(add, remove),
        ErrorResponse.notFound("NoSuchTermException", "missing term"),
        404);
    Assertions.assertThrows(
        NoSuchTermException.class,
        () -> metricTerms.associateMetricTerms("gross revenue", add, remove));

    for (String badMetric : new String[] {null, " ", ".", ".."}) {
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> metricTerms.listMetricTerms(badMetric));
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> metricTerms.listMetricTermsInfo(badMetric));
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> metricTerms.associateMetricTerms(badMetric, add, remove));
    }
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> metricTerms.associateMetricTerms("gross revenue", null, null));
  }

  private static TermDTO termDto(String name) {
    return new TermDTO(
        name,
        "Definition of " + name,
        new String[0],
        GlossaryTerm.Status.APPROVED,
        new String[] {"Finance"},
        new String[0],
        new String[0],
        new String[0],
        new TermLinkDTO[0],
        null,
        null,
        Collections.emptyMap(),
        1L,
        "tok-1",
        AUDIT);
  }
}
