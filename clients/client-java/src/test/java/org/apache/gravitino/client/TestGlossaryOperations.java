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
import java.util.List;
import java.util.Optional;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.dto.MetalakeDTO;
import org.apache.gravitino.dto.glossary.TermBindingDTO;
import org.apache.gravitino.dto.glossary.TermDTO;
import org.apache.gravitino.dto.glossary.TermLinkDTO;
import org.apache.gravitino.dto.glossary.TermMatchDTO;
import org.apache.gravitino.dto.glossary.TermPublicationDTO;
import org.apache.gravitino.dto.requests.TermCreateRequest;
import org.apache.gravitino.dto.requests.TermUpdateRequest;
import org.apache.gravitino.dto.requests.TermUpdatesRequest;
import org.apache.gravitino.dto.responses.DropResponse;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.dto.responses.MetalakeResponse;
import org.apache.gravitino.dto.responses.NameListResponse;
import org.apache.gravitino.dto.responses.TermBindingListResponse;
import org.apache.gravitino.dto.responses.TermListResponse;
import org.apache.gravitino.dto.responses.TermResponse;
import org.apache.gravitino.dto.responses.TermRevisionListResponse;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.LookupTooBroadException;
import org.apache.gravitino.exceptions.NoSuchDomainException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.exceptions.TermAlreadyExistsException;
import org.apache.gravitino.exceptions.TermVersionConflictException;
import org.apache.gravitino.glossary.GlossaryOperations.RelationDirection;
import org.apache.gravitino.glossary.GlossaryTerm;
import org.apache.gravitino.glossary.TermBinding;
import org.apache.gravitino.glossary.TermChange;
import org.apache.gravitino.glossary.TermLink;
import org.apache.gravitino.glossary.TermMatch;
import org.apache.gravitino.glossary.TermPublication;
import org.apache.gravitino.glossary.TermSpec;
import org.apache.gravitino.rest.RESTUtils;
import org.apache.hc.core5.http.Method;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.mockserver.matchers.Times;
import org.mockserver.model.HttpRequest;
import org.mockserver.model.HttpResponse;
import org.mockserver.model.Parameter;

/** Tests glossary operations and {@link GlossaryTerm} client behavior against REST mocks. */
public class TestGlossaryOperations extends TestBase {
  private static final String TERM_NAME = "Net/Revenue. APAC";
  private static final String ROOT = "/api/metalakes/metalake/terms";
  private static final String TERM_PATH = ROOT + "/" + RESTUtils.encodeString(TERM_NAME);
  private static final AuditDTO AUDIT =
      AuditDTO.builder()
          .withCreator("test")
          .withCreateTime(Instant.parse("2026-01-01T00:00:00Z"))
          .build();

  /** Verifies CRUD, conditional updates, relations, lookup, revisions, bindings, and errors. */
  @Test
  public void testTermLifecycleAndRelations() throws Exception {
    GravitinoMetalake metalake = metalake();

    TermSpec spec =
        TermSpec.builder(TERM_NAME)
            .withDefinition("Net revenue definition")
            .withSynonyms("Net Sales", "ARR")
            .withStatus(GlossaryTerm.Status.APPROVED)
            .withDomains("Finance")
            .withBroader("Revenue")
            .withRelated("Profit")
            .withContains("Product Revenue")
            .withLinks(TermLink.of("Spec", "https://example.com/spec"))
            .withSourceRef("datahub:term:net-rev")
            .withProperties(Collections.singletonMap("ownerTeam", "finance"))
            .build();
    TermCreateRequest createReq = new TermCreateRequest(spec);
    TermDTO createdDto =
        fullDto(
            TERM_NAME,
            GlossaryTerm.Status.APPROVED,
            "rev-token-1",
            1L,
            null,
            null,
            null,
            null,
            "Legacy Revenue");
    buildMockResource(Method.POST, ROOT, createReq, new TermResponse(createdDto), 200);
    GlossaryTerm created = metalake.createTerm(spec);
    assertTermMatchesDto(created, createdDto);

    buildMockResource(Method.GET, ROOT, null, new NameListResponse(new String[] {TERM_NAME}), 200);
    Assertions.assertArrayEquals(new String[] {TERM_NAME}, metalake.listTerms());

    buildMockResource(
        Method.GET,
        ROOT,
        ImmutableMap.of("details", "true"),
        null,
        new TermListResponse(new TermDTO[] {createdDto}),
        200);
    GlossaryTerm[] listed = metalake.listTermsInfo();
    Assertions.assertEquals(1, listed.length);
    Assertions.assertEquals(created, listed[0]);

    buildMockResource(Method.GET, TERM_PATH, null, new TermResponse(createdDto), 200);
    GlossaryTerm loaded = metalake.getTerm(TERM_NAME);
    Assertions.assertEquals(created, loaded);

    // Exercise all 19 TermChange types across unconditional and conditional alter calls
    TermChange[] changes1 =
        new TermChange[] {
          TermChange.rename("Gross/Revenue. APAC"),
          TermChange.updateDefinition("Updated definition"),
          TermChange.setStatus(GlossaryTerm.Status.DEPRECATED),
          TermChange.addSynonym("Turnover"),
          TermChange.removeSynonym("ARR"),
          TermChange.addDomain("Sales"),
          TermChange.removeDomain("Finance"),
          TermChange.addContains("Tax"),
          TermChange.removeContains("Product Revenue"),
          TermChange.setReplacement("Gross Revenue"),
          TermChange.clearReplacement("Old Replacement")
        };
    TermUpdatesRequest updatesReq1 =
        new TermUpdatesRequest(
            null,
            Arrays.stream(changes1)
                .map(DTOConverters::toTermUpdateRequest)
                .toArray(TermUpdateRequest[]::new));
    TermPublicationDTO pubDto =
        new TermPublicationDTO(10L, 2L, TermPublication.State.DRAFT, 1L, 2L);
    TermDTO alteredDto1 =
        fullDto(
            "Gross/Revenue. APAC",
            GlossaryTerm.Status.DEPRECATED,
            "rev-token-2",
            2L,
            pubDto,
            null,
            null,
            null,
            "Gross Revenue");
    buildMockResource(Method.PUT, TERM_PATH, updatesReq1, new TermResponse(alteredDto1), 200);
    GlossaryTerm altered1 = metalake.alterTerm(TERM_NAME, changes1);
    Assertions.assertEquals("Gross/Revenue. APAC", altered1.name());
    Assertions.assertEquals(Optional.of("Gross Revenue"), altered1.replacedBy());
    Assertions.assertNotNull(altered1.publication());
    Assertions.assertEquals(2L, altered1.publication().revisionId());

    TermChange[] changes2 =
        new TermChange[] {
          TermChange.addBroader("Finance Root"),
          TermChange.removeBroader("Revenue"),
          TermChange.addRelated("Margin"),
          TermChange.removeRelated("Profit"),
          TermChange.updateLinks(new TermLink[] {TermLink.of("Docs", "https://example.com/docs")}),
          TermChange.setSourceRef("collibra:123"),
          TermChange.setProperty("k", "v"),
          TermChange.removeProperty("ownerTeam")
        };
    TermUpdatesRequest updatesReq2 =
        new TermUpdatesRequest(
            "rev-token-2",
            Arrays.stream(changes2)
                .map(DTOConverters::toTermUpdateRequest)
                .toArray(TermUpdateRequest[]::new));
    String renamedPath = ROOT + "/" + RESTUtils.encodeString("Gross/Revenue. APAC");
    buildMockResource(Method.PUT, renamedPath, updatesReq2, new TermResponse(alteredDto1), 200);
    GlossaryTerm altered2 = metalake.alterTerm("Gross/Revenue. APAC", "rev-token-2", changes2);
    Assertions.assertEquals(altered1, altered2);

    buildMockResource(
        Method.GET,
        TERM_PATH + "/relations",
        ImmutableMap.of("direction", "CONTAINS", "status", "APPROVED"),
        null,
        new TermListResponse(new TermDTO[] {createdDto}),
        200);
    GlossaryTerm[] relations =
        metalake.listTermRelations(
            TERM_NAME, RelationDirection.CONTAINS, GlossaryTerm.Status.APPROVED);
    Assertions.assertEquals(1, relations.length);
    Assertions.assertEquals(created, relations[0]);

    buildMockResource(
        Method.GET,
        TERM_PATH + "/relations",
        ImmutableMap.of("direction", "REPLACED_BY"),
        null,
        new TermListResponse(new TermDTO[0]),
        200);
    Assertions.assertEquals(
        0, metalake.listTermRelations(TERM_NAME, RelationDirection.REPLACED_BY, null).length);

    buildMockResource(
        Method.GET,
        TERM_PATH + "/revisions",
        ImmutableMap.of("limit", "10", "beforeRevisionId", "5"),
        null,
        new TermRevisionListResponse(new long[] {4L, 3L, 2L}),
        200);
    Assertions.assertArrayEquals(
        new long[] {4L, 3L, 2L}, metalake.listTermRevisions(TERM_NAME, 5L, 10));

    buildMockResource(
        Method.GET, TERM_PATH + "/revisions/2", null, new TermResponse(alteredDto1), 200);
    Assertions.assertEquals(altered1, metalake.getTermRevision(TERM_NAME, 2L));

    buildMockResource(Method.DELETE, TERM_PATH, null, new DropResponse(true), 200);
    Assertions.assertTrue(metalake.dropTerm(TERM_NAME));
    buildMockResource(Method.DELETE, TERM_PATH, null, new DropResponse(false), 200);
    Assertions.assertFalse(metalake.dropTerm(TERM_NAME));
  }

  /** Verifies lookup overloads, binding preview flags, listBindings, and defensive copies. */
  @Test
  public void testMatchTermsAndBindings() throws Exception {
    GravitinoMetalake metalake = metalake();

    MetadataObject tableTarget =
        MetadataObjects.of(Arrays.asList("cat", "db", "orders"), MetadataObject.Type.TABLE);
    MetadataObject viewTarget =
        MetadataObjects.of(Arrays.asList("cat", "db", "orders_view"), MetadataObject.Type.VIEW);
    MetadataObject smTarget =
        MetadataObjects.of(
            Arrays.asList("cat", "db", "sales_sm"), MetadataObject.Type.SEMANTIC_MODEL);
    List<TermBindingDTO> bindingDTOs =
        Arrays.asList(
            TermBindingDTO.from(TermBinding.implementedBy(tableTarget)),
            TermBindingDTO.from(TermBinding.usedBy(smTarget, "gross_revenue")),
            TermBindingDTO.from(TermBinding.implementedByViewColumn(viewTarget, "net.usd")));
    List<TermMatchDTO> matches =
        Collections.singletonList(new TermMatchDTO("Net Sales", TermMatch.Field.SYNONYM));
    TermDTO lookupWithBindings =
        fullDto(
            TERM_NAME,
            GlossaryTerm.Status.APPROVED,
            "rev-1",
            1L,
            null,
            matches,
            bindingDTOs,
            Boolean.TRUE,
            null);

    mockServer
        .when(
            HttpRequest.request(ROOT)
                .withMethod("GET")
                .withQueryStringParameters(
                    new Parameter("match", "Net Sales"),
                    new Parameter("match", "Revenue"),
                    new Parameter("details", "true"),
                    new Parameter("bindings", "true"),
                    new Parameter("domain", "Finance")),
            Times.exactly(1))
        .respond(
            HttpResponse.response()
                .withStatusCode(200)
                .withBody(
                    MAPPER.writeValueAsString(
                        new TermListResponse(new TermDTO[] {lookupWithBindings}))));

    GlossaryTerm[] matched = metalake.matchTerms(new String[] {"Net Sales", "Revenue"}, "Finance");
    Assertions.assertEquals(1, matched.length);
    GlossaryTerm term = matched[0];
    Assertions.assertTrue(term.bindingsIncluded());
    Assertions.assertTrue(term.bindingsTruncated());
    Assertions.assertArrayEquals(
        new TermMatch[] {TermMatch.of("Net Sales", TermMatch.Field.SYNONYM)}, term.matchedBy());
    Assertions.assertEquals(3, term.bindings().length);
    Assertions.assertEquals(TermBinding.implementedBy(tableTarget), term.bindings()[0]);
    Assertions.assertEquals(TermBinding.usedBy(smTarget, "gross_revenue"), term.bindings()[1]);
    Assertions.assertEquals(
        TermBinding.implementedByViewColumn(viewTarget, "net.usd"), term.bindings()[2]);

    TermDTO lookupDefinitionOnly =
        fullDto(
            TERM_NAME, GlossaryTerm.Status.APPROVED, "rev-1", 1L, null, matches, null, null, null);
    mockServer
        .when(
            HttpRequest.request(ROOT)
                .withMethod("GET")
                .withQueryStringParameters(
                    new Parameter("match", "Revenue"),
                    new Parameter("details", "true"),
                    new Parameter("bindings", "false")),
            Times.exactly(1))
        .respond(
            HttpResponse.response()
                .withStatusCode(200)
                .withBody(
                    MAPPER.writeValueAsString(
                        new TermListResponse(new TermDTO[] {lookupDefinitionOnly}))));
    GlossaryTerm[] defOnly = metalake.matchTerms(new String[] {"Revenue"}, null, false);
    Assertions.assertEquals(1, defOnly.length);
    Assertions.assertFalse(defOnly[0].bindingsIncluded());
    Assertions.assertFalse(defOnly[0].bindingsTruncated());
    Assertions.assertEquals(0, defOnly[0].bindings().length);

    buildMockResource(
        Method.GET,
        TERM_PATH + "/objects",
        null,
        new TermBindingListResponse(bindingDTOs.toArray(new TermBindingDTO[0])),
        200);
    TermBinding[] allBindings = term.listBindings(null);
    Assertions.assertEquals(3, allBindings.length);
    Assertions.assertEquals(
        TermBinding.implementedByViewColumn(viewTarget, "net.usd"), allBindings[2]);

    buildMockResource(
        Method.GET,
        TERM_PATH + "/objects",
        ImmutableMap.of("kind", "USED_BY"),
        null,
        new TermBindingListResponse(new TermBindingDTO[] {bindingDTOs.get(1)}),
        200);
    TermBinding[] metricBindings = term.listBindings(TermBinding.Kind.USED_BY);
    Assertions.assertEquals(1, metricBindings.length);
    Assertions.assertEquals(TermBinding.usedBy(smTarget, "gross_revenue"), metricBindings[0]);

    // Defensive null-field handling on minimal JSON payloads
    TermDTO sparseDto =
        new TermDTO(
            "Sparse",
            null,
            null,
            GlossaryTerm.Status.DRAFT,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            1L,
            "tok",
            AUDIT,
            null,
            null,
            null,
            null,
            null,
            null);
    GlossaryTerm sparse = new GenericGlossaryTerm(sparseDto, client.restClient(), "metalake");
    Assertions.assertEquals(0, sparse.synonyms().length);
    Assertions.assertEquals(0, sparse.domains().length);
    Assertions.assertEquals(0, sparse.broader().length);
    Assertions.assertEquals(0, sparse.narrower().length);
    Assertions.assertEquals(0, sparse.related().length);
    Assertions.assertEquals(0, sparse.contains().length);
    Assertions.assertEquals(0, sparse.links().length);
    Assertions.assertTrue(sparse.properties().isEmpty());
    Assertions.assertFalse(sparse.replacedBy().isPresent());
    Assertions.assertFalse(sparse.sourceRef().isPresent());
    Assertions.assertFalse(sparse.bindingsIncluded());
    Assertions.assertFalse(sparse.bindingsTruncated());
  }

  /** Verifies {@link GravitinoClient} delegates {@code GlossaryOperations} to the metalake. */
  @Test
  public void testGravitinoClientDelegation() throws Exception {
    MetalakeDTO metalakeDTO =
        MetalakeDTO.builder()
            .withName("metalake")
            .withComment("comment")
            .withProperties(Collections.emptyMap())
            .withAudit(AUDIT)
            .build();
    buildMockResource(
        Method.GET, "/api/metalakes/metalake", null, new MetalakeResponse(metalakeDTO), 200);
    TermDTO dto =
        fullDto(TERM_NAME, GlossaryTerm.Status.DRAFT, "tok-1", 1L, null, null, null, null, null);
    try (GravitinoClient gravitinoClient =
        GravitinoClient.builder("http://127.0.0.1:" + mockServer.getLocalPort())
            .withMetalake("metalake")
            .withVersionCheckDisabled()
            .build()) {
      buildMockResource(
          Method.GET, ROOT, null, new NameListResponse(new String[] {TERM_NAME}), 200);
      Assertions.assertArrayEquals(new String[] {TERM_NAME}, gravitinoClient.listTerms());

      buildMockResource(Method.GET, TERM_PATH, null, new TermResponse(dto), 200);
      GlossaryTerm loaded = gravitinoClient.getTerm(TERM_NAME);
      Assertions.assertEquals(TERM_NAME, loaded.name());
      Assertions.assertTrue(loaded.toString().contains(TERM_NAME));

      buildMockResource(
          Method.GET,
          ROOT,
          ImmutableMap.of("details", "true"),
          null,
          new TermListResponse(new TermDTO[] {dto}),
          200);
      Assertions.assertEquals(1, gravitinoClient.listTermsInfo().length);

      TermSpec spec = TermSpec.builder(TERM_NAME).build();
      buildMockResource(Method.POST, ROOT, new TermCreateRequest(spec), new TermResponse(dto), 200);
      Assertions.assertEquals(TERM_NAME, gravitinoClient.createTerm(spec).name());

      TermChange rename = TermChange.rename("Renamed Term");
      TermUpdatesRequest alterReq =
          new TermUpdatesRequest(null, DTOConverters.toTermUpdateRequest(rename));
      buildMockResource(Method.PUT, TERM_PATH, alterReq, new TermResponse(dto), 200);
      Assertions.assertEquals(TERM_NAME, gravitinoClient.alterTerm(TERM_NAME, rename).name());

      TermUpdatesRequest condAlterReq =
          new TermUpdatesRequest("tok-1", DTOConverters.toTermUpdateRequest(rename));
      buildMockResource(Method.PUT, TERM_PATH, condAlterReq, new TermResponse(dto), 200);
      Assertions.assertEquals(
          TERM_NAME, gravitinoClient.alterTerm(TERM_NAME, "tok-1", rename).name());

      mockServer
          .when(
              HttpRequest.request(ROOT)
                  .withMethod("GET")
                  .withQueryStringParameters(
                      new Parameter("match", "Net"),
                      new Parameter("details", "true"),
                      new Parameter("bindings", "true")),
              Times.exactly(1))
          .respond(
              HttpResponse.response()
                  .withStatusCode(200)
                  .withBody(MAPPER.writeValueAsString(new TermListResponse(new TermDTO[] {dto}))));
      Assertions.assertEquals(1, gravitinoClient.matchTerms(new String[] {"Net"}, null).length);

      mockServer
          .when(
              HttpRequest.request(ROOT)
                  .withMethod("GET")
                  .withQueryStringParameters(
                      new Parameter("match", "Net"),
                      new Parameter("details", "true"),
                      new Parameter("bindings", "false")),
              Times.exactly(1))
          .respond(
              HttpResponse.response()
                  .withStatusCode(200)
                  .withBody(MAPPER.writeValueAsString(new TermListResponse(new TermDTO[] {dto}))));
      Assertions.assertEquals(
          1, gravitinoClient.matchTerms(new String[] {"Net"}, null, false).length);

      buildMockResource(
          Method.GET,
          TERM_PATH + "/relations",
          ImmutableMap.of("direction", "RELATED"),
          null,
          new TermListResponse(new TermDTO[] {dto}),
          200);
      Assertions.assertEquals(
          1, gravitinoClient.listTermRelations(TERM_NAME, RelationDirection.RELATED, null).length);

      buildMockResource(
          Method.GET,
          TERM_PATH + "/revisions",
          ImmutableMap.of("limit", "5"),
          null,
          new TermRevisionListResponse(new long[] {1L}),
          200);
      Assertions.assertArrayEquals(
          new long[] {1L}, gravitinoClient.listTermRevisions(TERM_NAME, null, 5));

      buildMockResource(Method.GET, TERM_PATH + "/revisions/1", null, new TermResponse(dto), 200);
      Assertions.assertEquals(TERM_NAME, gravitinoClient.getTermRevision(TERM_NAME, 1L).name());

      buildMockResource(Method.DELETE, TERM_PATH, null, new DropResponse(true), 200);
      Assertions.assertTrue(gravitinoClient.dropTerm(TERM_NAME));
    }
  }

  /** Verifies client-side validation and server error mapping. */
  @Test
  public void testValidationAndErrors() throws Exception {
    GravitinoMetalake metalake = metalake();

    for (String badSegment : new String[] {null, " ", ".", ".."}) {
      Assertions.assertThrows(IllegalArgumentException.class, () -> metalake.getTerm(badSegment));
      Assertions.assertThrows(IllegalArgumentException.class, () -> metalake.dropTerm(badSegment));
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> metalake.alterTerm(badSegment, TermChange.rename("x")));
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> metalake.alterTerm(badSegment, "tok", TermChange.rename("x")));
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> metalake.listTermRelations(badSegment, RelationDirection.BROADER, null));
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> metalake.listTermRevisions(badSegment, null, 10));
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> metalake.getTermRevision(badSegment, 1L));
    }
    Assertions.assertThrows(IllegalArgumentException.class, () -> metalake.createTerm(null));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.alterTerm(TERM_NAME, (TermChange[]) null));
    Assertions.assertThrows(IllegalArgumentException.class, () -> metalake.alterTerm(TERM_NAME));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> metalake.alterTerm(TERM_NAME, (String) null, TermChange.rename("x")));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> metalake.alterTerm(TERM_NAME, "", TermChange.rename("x")));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> metalake.alterTerm(TERM_NAME, " ", TermChange.rename("x")));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> metalake.alterTerm(TERM_NAME, "tok", (TermChange) null));
    Assertions.assertThrows(IllegalArgumentException.class, () -> metalake.matchTerms(null, null));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.matchTerms(new String[0], null));
    String[] tooMany = new String[21];
    Arrays.fill(tooMany, "word");
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.matchTerms(tooMany, null));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.matchTerms(new String[] {null}, null));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.matchTerms(new String[] {" "}, null));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.matchTerms(new String[] {"w"}, " "));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.listTermRelations(TERM_NAME, null, null));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.listTermRevisions(TERM_NAME, -1L, 10));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.listTermRevisions(TERM_NAME, 0L, 10));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.listTermRevisions(TERM_NAME, null, -1));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.listTermRevisions(TERM_NAME, null, 0));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.listTermRevisions(TERM_NAME, null, 101));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.getTermRevision(TERM_NAME, -1L));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> metalake.getTermRevision(TERM_NAME, 0L));

    // Special query-string characters in matchTerms combined with params map
    mockServer
        .when(
            HttpRequest.request(ROOT)
                .withMethod("GET")
                .withQueryStringParameters(
                    new Parameter("match", "a+b&c=1%"),
                    new Parameter("details", "true"),
                    new Parameter("bindings", "true"),
                    new Parameter("domain", "Fin+1&2")),
            Times.exactly(1))
        .respond(
            HttpResponse.response()
                .withStatusCode(200)
                .withBody(MAPPER.writeValueAsString(new TermListResponse(new TermDTO[0]))));
    Assertions.assertEquals(0, metalake.matchTerms(new String[] {"a+b&c=1%"}, "Fin+1&2").length);

    buildMockResource(
        Method.GET, TERM_PATH, null, ErrorResponse.notFound("NoSuchTermException", "missing"), 404);
    Assertions.assertThrows(NoSuchTermException.class, () -> metalake.getTerm(TERM_NAME));

    buildMockResource(
        Method.GET,
        TERM_PATH,
        null,
        ErrorResponse.notFound("NoSuchDomainException", "hidden domain"),
        404);
    Assertions.assertThrows(NoSuchDomainException.class, () -> metalake.getTerm(TERM_NAME));

    buildMockResource(
        Method.GET, ROOT, null, ErrorResponse.notFound("NoSuchMetalakeException", "missing"), 404);
    Assertions.assertThrows(NoSuchMetalakeException.class, metalake::listTerms);

    TermSpec spec = TermSpec.builder(TERM_NAME).build();
    buildMockResource(
        Method.POST,
        ROOT,
        new TermCreateRequest(spec),
        ErrorResponse.alreadyExists("TermAlreadyExistsException", "dup"),
        409);
    Assertions.assertThrows(TermAlreadyExistsException.class, () -> metalake.createTerm(spec));

    TermUpdatesRequest conflictReq =
        new TermUpdatesRequest("stale", DTOConverters.toTermUpdateRequest(TermChange.rename("b")));
    buildMockResource(
        Method.PUT,
        TERM_PATH,
        conflictReq,
        ErrorResponse.optimisticLockConflict("TermVersionConflictException", "stale rev", null),
        409);
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () -> metalake.alterTerm(TERM_NAME, "stale", TermChange.rename("b")));

    mockServer
        .when(
            HttpRequest.request(ROOT)
                .withMethod("GET")
                .withQueryStringParameters(
                    new Parameter("match", "broad"),
                    new Parameter("details", "true"),
                    new Parameter("bindings", "true")),
            Times.exactly(1))
        .respond(
            HttpResponse.response()
                .withStatusCode(400)
                .withBody(
                    MAPPER.writeValueAsString(
                        ErrorResponse.illegalArguments(
                            "LookupTooBroadException", "budget exceeded", null))));
    Assertions.assertThrows(
        LookupTooBroadException.class, () -> metalake.matchTerms(new String[] {"broad"}, null));

    buildMockResource(
        Method.DELETE, TERM_PATH, null, ErrorResponse.forbidden("cannot drop", null), 403);
    Assertions.assertThrows(ForbiddenException.class, () -> metalake.dropTerm(TERM_NAME));

    GlossaryTerm snapshot =
        new GenericGlossaryTerm(
            fullDto(
                TERM_NAME, GlossaryTerm.Status.APPROVED, "tok", 1L, null, null, null, null, null),
            client.restClient(),
            "metalake");
    buildMockResource(
        Method.GET,
        TERM_PATH + "/objects",
        null,
        ErrorResponse.notFound("NoSuchTermException", "hidden term"),
        404);
    Assertions.assertThrows(NoSuchTermException.class, () -> snapshot.listBindings(null));

    TermDTO malformedBindingTerm =
        fullDto(
            TERM_NAME,
            GlossaryTerm.Status.APPROVED,
            "tok",
            1L,
            null,
            null,
            Collections.singletonList(
                new TermBindingDTO(TermBinding.Kind.IMPLEMENTED_BY, null, null)),
            Boolean.FALSE,
            null);
    GlossaryTerm invalidPreview =
        new GenericGlossaryTerm(malformedBindingTerm, client.restClient(), "metalake");
    Assertions.assertThrows(IllegalArgumentException.class, invalidPreview::bindings);

    TermDTO malformedLinkTerm =
        new TermDTO(
            TERM_NAME,
            "def",
            new String[0],
            GlossaryTerm.Status.APPROVED,
            new String[0],
            new String[0],
            new String[0],
            new String[0],
            new TermLinkDTO[] {null},
            null,
            null,
            Collections.emptyMap(),
            1L,
            "tok",
            AUDIT);
    GlossaryTerm invalidLinks =
        new GenericGlossaryTerm(malformedLinkTerm, client.restClient(), "metalake");
    Assertions.assertThrows(IllegalArgumentException.class, invalidLinks::links);

    TermDTO unrequestedWithTruncated =
        fullDto(
            TERM_NAME,
            GlossaryTerm.Status.APPROVED,
            "tok",
            1L,
            null,
            null,
            null,
            Boolean.TRUE,
            null);
    GlossaryTerm unrequestedTerm =
        new GenericGlossaryTerm(unrequestedWithTruncated, client.restClient(), "metalake");
    Assertions.assertFalse(unrequestedTerm.bindingsIncluded());
    Assertions.assertFalse(unrequestedTerm.bindingsTruncated());

    TermDTO malformedMatchDto = Mockito.mock(TermDTO.class);
    Mockito.when(malformedMatchDto.getMatchedBy()).thenReturn(Collections.singletonList(null));
    GlossaryTerm invalidMatches =
        new GenericGlossaryTerm(malformedMatchDto, client.restClient(), "metalake");
    Assertions.assertThrows(IllegalArgumentException.class, invalidMatches::matchedBy);

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> new GenericGlossaryTerm(unrequestedWithTruncated, client.restClient(), " "));
  }

  private static GravitinoMetalake metalake() {
    return new GravitinoMetalake(
        "metalake", null, Collections.emptyMap(), AUDIT, null, client.restClient());
  }

  private static TermDTO fullDto(
      String name,
      GlossaryTerm.Status status,
      String revisionToken,
      long version,
      TermPublicationDTO publication,
      List<TermMatchDTO> matchedBy,
      List<TermBindingDTO> bindings,
      Boolean bindingsTruncated,
      String replacedBy) {
    return new TermDTO(
        name,
        "Net revenue definition",
        new String[] {"Net Sales", "ARR"},
        status,
        new String[] {"Finance"},
        new String[] {"Revenue"},
        new String[] {"Net Recurring Revenue"},
        new String[] {"Profit"},
        new TermLinkDTO[] {new TermLinkDTO("Spec", "https://example.com/spec")},
        null,
        "datahub:term:net-rev",
        Collections.singletonMap("ownerTeam", "finance"),
        version,
        revisionToken,
        AUDIT,
        matchedBy,
        bindings,
        bindingsTruncated,
        publication,
        new String[] {"Product Revenue"},
        replacedBy);
  }

  private static void assertTermMatchesDto(GlossaryTerm actual, TermDTO expected) {
    Assertions.assertEquals(expected.getName(), actual.name());
    Assertions.assertEquals(expected.getDefinition(), actual.definition());
    Assertions.assertArrayEquals(expected.getSynonyms(), actual.synonyms());
    Assertions.assertEquals(expected.getStatus(), actual.status());
    Assertions.assertArrayEquals(expected.getDomains(), actual.domains());
    Assertions.assertArrayEquals(expected.getBroader(), actual.broader());
    Assertions.assertArrayEquals(expected.getNarrower(), actual.narrower());
    Assertions.assertArrayEquals(expected.getRelated(), actual.related());
    Assertions.assertArrayEquals(expected.getContains(), actual.contains());
    Assertions.assertEquals(expected.getReplacedBy(), actual.replacedBy().orElse(null));
    Assertions.assertArrayEquals(
        Arrays.stream(expected.getLinks()).map(TermLinkDTO::toLink).toArray(TermLink[]::new),
        actual.links());
    Assertions.assertEquals(expected.getSourceRef(), actual.sourceRef().orElse(null));
    Assertions.assertEquals(expected.getProperties(), actual.properties());
    Assertions.assertEquals(expected.getVersion(), actual.version());
    Assertions.assertEquals(expected.getRevisionToken(), actual.revisionToken());
    Assertions.assertEquals(expected.getAudit(), actual.auditInfo());
  }
}
