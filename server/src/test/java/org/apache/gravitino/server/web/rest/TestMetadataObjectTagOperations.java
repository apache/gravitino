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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.Sets;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.client.Entity;
import javax.ws.rs.core.Application;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.dto.requests.TagValuesAssociateRequest;
import org.apache.gravitino.dto.requests.TagsAssociateRequest;
import org.apache.gravitino.dto.responses.ErrorConstants;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.dto.responses.MetadataObjectTagListResponse;
import org.apache.gravitino.dto.responses.NameListResponse;
import org.apache.gravitino.dto.responses.TagListResponse;
import org.apache.gravitino.dto.responses.TagNameListResponse;
import org.apache.gravitino.dto.responses.TagResponse;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.TagAlreadyAssociatedException;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.rest.RESTUtils;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagAssignment;
import org.apache.gravitino.tag.TagDispatcher;
import org.apache.gravitino.tag.TagManager;
import org.apache.gravitino.tag.TagValue;
import org.glassfish.jersey.internal.inject.AbstractBinder;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.test.TestProperties;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

public class TestMetadataObjectTagOperations extends BaseOperationsTest {

  private static class MockServletRequestFactory extends ServletRequestFactoryBase {

    @Override
    public HttpServletRequest get() {
      HttpServletRequest request = mock(HttpServletRequest.class);
      when(request.getRemoteUser()).thenReturn(null);
      return request;
    }
  }

  private TagManager tagManager = mock(TagManager.class);

  private String metalake = "test_metalake";

  private AuditInfo testAuditInfo1 =
      AuditInfo.builder().withCreator("user1").withCreateTime(Instant.now()).build();

  @Override
  protected Application configure() {
    try {
      forceSet(
          TestProperties.CONTAINER_PORT, String.valueOf(RESTUtils.findAvailablePort(2000, 3000)));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    ResourceConfig resourceConfig = new ResourceConfig();
    resourceConfig.register(MetadataObjectTagOperations.class);
    resourceConfig.register(
        new AbstractBinder() {
          @Override
          protected void configure() {
            bind(tagManager).to(TagDispatcher.class).ranked(2);
            bindFactory(MockServletRequestFactory.class).to(HttpServletRequest.class);
          }
        });

    return resourceConfig;
  }

  /** Verifies that both association request versions reject internal tag names. */
  @Test
  public void testInternalTagAssociationsAreHidden() throws Exception {
    MetadataObjectTagOperations operations = new MetadataObjectTagOperations(tagManager);
    operations.setHttpRequest(mock(HttpServletRequest.class));
    String name = "GRAVITINO_HIDDEN_123";
    try (Response response = operations.getTagForObject(metalake, "catalog", "catalog", name)) {
      Assertions.assertEquals(Response.Status.NOT_FOUND.getStatusCode(), response.getStatus());
    }
    for (boolean adding : new boolean[] {true, false}) {
      String[] names = new String[] {name};
      TagValue[] values = new TagValue[] {TagValue.noValue(name)};
      try (Response v1 =
              operations.associateTagsForObject(
                  metalake,
                  "catalog",
                  "catalog",
                  new TagsAssociateRequest(adding ? names : null, adding ? null : names));
          Response v2 =
              operations.associateTagValuesForObject(
                  metalake,
                  "catalog",
                  "catalog",
                  new TagValuesAssociateRequest(adding ? values : null, adding ? null : values))) {
        Assertions.assertEquals(Response.Status.NOT_FOUND.getStatusCode(), v1.getStatus());
        Assertions.assertEquals(Response.Status.NOT_FOUND.getStatusCode(), v2.getStatus());
      }
    }
    Mockito.verifyNoInteractions(tagManager);
  }

  /**
   * Rejects unsupported lookup targets before checking tag visibility in either response format.
   *
   * @param verbose Whether to request detailed tag metadata.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testUnsupportedLookupTargets(boolean verbose) {
    for (String path : new String[] {"tag/GRAVITINO_HIDDEN_123", "tag/missing_tag", "policy/foo"}) {
      try (Response response =
          target(basePath(metalake))
              .path(path)
              .path("tags")
              .queryParam("details", verbose)
              .request(MediaType.APPLICATION_JSON_TYPE)
              .accept("application/vnd.gravitino.v1+json")
              .get()) {
        Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
        ErrorResponse error = response.readEntity(ErrorResponse.class);
        Assertions.assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, error.getCode());
        Assertions.assertEquals(IllegalArgumentException.class.getSimpleName(), error.getType());
      }
    }
    Mockito.verifyNoInteractions(tagManager);
  }

  @Test
  public void testListTagsForObject() {
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);
    MetadataObject schema = MetadataObjects.parse("object1.object2", MetadataObject.Type.SCHEMA);
    MetadataObject table =
        MetadataObjects.parse("object1.object2.object3", MetadataObject.Type.TABLE);
    MetadataObject column =
        MetadataObjects.parse("object1.object2.object3.object4", MetadataObject.Type.COLUMN);
    MetadataObject view = MetadataObjects.parse("object1.object2.view1", MetadataObject.Type.VIEW);
    MetadataObject function =
        MetadataObjects.parse("object1.object2.function1", MetadataObject.Type.FUNCTION);

    Tag hidden =
        TagEntity.builder()
            .withName("GRAVITINO_HIDDEN_123")
            .withId(123L)
            .withAuditInfo(testAuditInfo1)
            .build();
    Tag[] catalogTagInfos =
        new Tag[] {
          TagEntity.builder().withName("tag1").withId(1L).withAuditInfo(testAuditInfo1).build()
        };
    when(tagManager.listTagsInfoForMetadataObject(metalake, catalog))
        .thenReturn(ArrayUtils.add(catalogTagInfos, hidden));

    Tag[] schemaTagInfos =
        new Tag[] {
          TagEntity.builder().withName("tag3").withId(1L).withAuditInfo(testAuditInfo1).build()
        };
    when(tagManager.listTagsInfoForMetadataObject(metalake, schema)).thenReturn(schemaTagInfos);

    Tag[] tableTagInfos =
        new Tag[] {
          TagEntity.builder().withName("tag5").withId(1L).withAuditInfo(testAuditInfo1).build()
        };
    when(tagManager.listTagsInfoForMetadataObject(metalake, table))
        .thenReturn(ArrayUtils.add(tableTagInfos, hidden));

    Tag[] columnTagInfos =
        new Tag[] {
          TagEntity.builder().withName("tag7").withId(1L).withAuditInfo(testAuditInfo1).build()
        };
    when(tagManager.listTagsInfoForMetadataObject(metalake, column)).thenReturn(columnTagInfos);

    Tag[] viewTagInfos =
        new Tag[] {
          TagEntity.builder().withName("tag9").withId(1L).withAuditInfo(testAuditInfo1).build()
        };
    when(tagManager.listTagsInfoForMetadataObject(metalake, view)).thenReturn(viewTagInfos);

    Tag[] functionTagInfos =
        new Tag[] {
          TagEntity.builder().withName("tag11").withId(1L).withAuditInfo(testAuditInfo1).build()
        };
    when(tagManager.listTagsInfoForMetadataObject(metalake, function)).thenReturn(functionTagInfos);

    // Test catalog tags
    Response response =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("/tags")
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());

    MetadataObjectTagListResponse tagListResponse =
        response.readEntity(MetadataObjectTagListResponse.class);
    Assertions.assertEquals(0, tagListResponse.getCode());
    Assertions.assertEquals(catalogTagInfos.length, tagListResponse.getTags().length);
    Assertions.assertFalse(tagListResponse.hasInaccessibleTags());

    Map<String, Tag> resultTags =
        Arrays.stream(tagListResponse.getTags())
            .collect(Collectors.toMap(Tag::name, Function.identity()));

    Assertions.assertTrue(resultTags.containsKey("tag1"));
    Assertions.assertFalse(resultTags.get("tag1").inherited().get());

    Response response1 =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response1.getStatus());

    TagNameListResponse nameListResponse = response1.readEntity(TagNameListResponse.class);
    Assertions.assertEquals(0, nameListResponse.getCode());
    Assertions.assertEquals(catalogTagInfos.length, nameListResponse.getNames().length);
    Assertions.assertFalse(nameListResponse.hasInaccessibleTags());
    Assertions.assertArrayEquals(
        Arrays.stream(catalogTagInfos).map(Tag::name).toArray(String[]::new),
        nameListResponse.getNames());

    // Test schema tags
    Response response2 =
        target(basePath(metalake))
            .path(schema.type().toString())
            .path(schema.fullName())
            .path("tags")
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response2.getStatus());

    TagListResponse tagListResponse1 = response2.readEntity(TagListResponse.class);
    Assertions.assertEquals(0, tagListResponse1.getCode());
    Assertions.assertEquals(
        schemaTagInfos.length + catalogTagInfos.length, tagListResponse1.getTags().length);

    Map<String, Tag> resultTags1 =
        Arrays.stream(tagListResponse1.getTags())
            .collect(Collectors.toMap(Tag::name, Function.identity()));

    Assertions.assertTrue(resultTags1.containsKey("tag1"));
    Assertions.assertTrue(resultTags1.containsKey("tag3"));

    Assertions.assertTrue(resultTags1.get("tag1").inherited().get());
    Assertions.assertFalse(resultTags1.get("tag3").inherited().get());

    Response response3 =
        target(basePath(metalake))
            .path(schema.type().toString())
            .path(schema.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response3.getStatus());

    NameListResponse nameListResponse1 = response3.readEntity(NameListResponse.class);
    Assertions.assertEquals(0, nameListResponse1.getCode());
    Assertions.assertEquals(
        schemaTagInfos.length + catalogTagInfos.length, nameListResponse1.getNames().length);
    Set<String> resultNames = Sets.newHashSet(nameListResponse1.getNames());
    Assertions.assertTrue(resultNames.contains("tag1"));
    Assertions.assertTrue(resultNames.contains("tag3"));

    // Test table tags
    Response response4 =
        target(basePath(metalake))
            .path(table.type().toString())
            .path(table.fullName())
            .path("tags")
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response4.getStatus());

    TagListResponse tagListResponse2 = response4.readEntity(TagListResponse.class);
    Assertions.assertEquals(0, tagListResponse2.getCode());
    Assertions.assertEquals(
        schemaTagInfos.length + catalogTagInfos.length + tableTagInfos.length,
        tagListResponse2.getTags().length);

    Map<String, Tag> resultTags2 =
        Arrays.stream(tagListResponse2.getTags())
            .collect(Collectors.toMap(Tag::name, Function.identity()));

    Assertions.assertTrue(resultTags2.containsKey("tag1"));
    Assertions.assertTrue(resultTags2.containsKey("tag3"));
    Assertions.assertTrue(resultTags2.containsKey("tag5"));

    Assertions.assertTrue(resultTags2.get("tag1").inherited().get());
    Assertions.assertTrue(resultTags2.get("tag3").inherited().get());
    Assertions.assertFalse(resultTags2.get("tag5").inherited().get());

    Response response5 =
        target(basePath(metalake))
            .path(table.type().toString())
            .path(table.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response5.getStatus());

    NameListResponse nameListResponse2 = response5.readEntity(NameListResponse.class);
    Assertions.assertEquals(0, nameListResponse2.getCode());
    Assertions.assertEquals(
        schemaTagInfos.length + catalogTagInfos.length + tableTagInfos.length,
        nameListResponse2.getNames().length);

    Set<String> resultNames1 = Sets.newHashSet(nameListResponse2.getNames());
    Assertions.assertTrue(resultNames1.contains("tag1"));
    Assertions.assertTrue(resultNames1.contains("tag3"));
    Assertions.assertTrue(resultNames1.contains("tag5"));

    // Test view tags
    Response viewResponse =
        target(basePath(metalake))
            .path(view.type().toString())
            .path(view.fullName())
            .path("tags")
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), viewResponse.getStatus());

    TagListResponse viewTagListResponse = viewResponse.readEntity(TagListResponse.class);
    Assertions.assertEquals(0, viewTagListResponse.getCode());
    Assertions.assertEquals(
        schemaTagInfos.length + catalogTagInfos.length + viewTagInfos.length,
        viewTagListResponse.getTags().length);

    Map<String, Tag> viewResultTags =
        Arrays.stream(viewTagListResponse.getTags())
            .collect(Collectors.toMap(Tag::name, Function.identity()));

    Assertions.assertTrue(viewResultTags.containsKey("tag1"));
    Assertions.assertTrue(viewResultTags.containsKey("tag3"));
    Assertions.assertTrue(viewResultTags.containsKey("tag9"));

    Assertions.assertTrue(viewResultTags.get("tag1").inherited().get());
    Assertions.assertTrue(viewResultTags.get("tag3").inherited().get());
    Assertions.assertFalse(viewResultTags.get("tag9").inherited().get());

    Response viewNameResponse =
        target(basePath(metalake))
            .path(view.type().toString())
            .path(view.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), viewNameResponse.getStatus());

    NameListResponse viewNameListResponse = viewNameResponse.readEntity(NameListResponse.class);
    Assertions.assertEquals(0, viewNameListResponse.getCode());
    Assertions.assertEquals(
        schemaTagInfos.length + catalogTagInfos.length + viewTagInfos.length,
        viewNameListResponse.getNames().length);

    Set<String> viewResultNames = Sets.newHashSet(viewNameListResponse.getNames());
    Assertions.assertTrue(viewResultNames.contains("tag1"));
    Assertions.assertTrue(viewResultNames.contains("tag3"));
    Assertions.assertTrue(viewResultNames.contains("tag9"));

    // Test function tags
    Response functionResponse =
        target(basePath(metalake))
            .path(function.type().toString())
            .path(function.fullName())
            .path("tags")
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), functionResponse.getStatus());

    TagListResponse functionTagListResponse = functionResponse.readEntity(TagListResponse.class);
    Assertions.assertEquals(0, functionTagListResponse.getCode());
    Assertions.assertEquals(
        schemaTagInfos.length + catalogTagInfos.length + functionTagInfos.length,
        functionTagListResponse.getTags().length);

    Map<String, Tag> functionResultTags =
        Arrays.stream(functionTagListResponse.getTags())
            .collect(Collectors.toMap(Tag::name, Function.identity()));

    Assertions.assertTrue(functionResultTags.containsKey("tag1"));
    Assertions.assertTrue(functionResultTags.containsKey("tag3"));
    Assertions.assertTrue(functionResultTags.containsKey("tag11"));

    Assertions.assertTrue(functionResultTags.get("tag1").inherited().get());
    Assertions.assertTrue(functionResultTags.get("tag3").inherited().get());
    Assertions.assertFalse(functionResultTags.get("tag11").inherited().get());

    Response functionNameResponse =
        target(basePath(metalake))
            .path(function.type().toString())
            .path(function.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), functionNameResponse.getStatus());

    NameListResponse functionNameListResponse =
        functionNameResponse.readEntity(NameListResponse.class);
    Assertions.assertEquals(0, functionNameListResponse.getCode());
    Assertions.assertEquals(
        schemaTagInfos.length + catalogTagInfos.length + functionTagInfos.length,
        functionNameListResponse.getNames().length);

    Set<String> functionResultNames = Sets.newHashSet(functionNameListResponse.getNames());
    Assertions.assertTrue(functionResultNames.contains("tag1"));
    Assertions.assertTrue(functionResultNames.contains("tag3"));
    Assertions.assertTrue(functionResultNames.contains("tag11"));

    // Test column tags
    Response response6 =
        target(basePath(metalake))
            .path(column.type().toString())
            .path(column.fullName())
            .path("tags")
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response6.getStatus());

    TagListResponse tagListResponse3 = response6.readEntity(TagListResponse.class);
    Assertions.assertEquals(0, tagListResponse3.getCode());
    Assertions.assertEquals(
        schemaTagInfos.length
            + catalogTagInfos.length
            + tableTagInfos.length
            + columnTagInfos.length,
        tagListResponse3.getTags().length);

    Map<String, Tag> resultTags3 =
        Arrays.stream(tagListResponse3.getTags())
            .collect(Collectors.toMap(Tag::name, Function.identity()));

    Assertions.assertTrue(resultTags3.containsKey("tag1"));
    Assertions.assertTrue(resultTags3.containsKey("tag3"));
    Assertions.assertTrue(resultTags3.containsKey("tag5"));
    Assertions.assertTrue(resultTags3.containsKey("tag7"));

    Assertions.assertTrue(resultTags3.get("tag1").inherited().get());
    Assertions.assertTrue(resultTags3.get("tag3").inherited().get());
    Assertions.assertTrue(resultTags3.get("tag5").inherited().get());
    Assertions.assertFalse(resultTags3.get("tag7").inherited().get());

    Response response7 =
        target(basePath(metalake))
            .path(column.type().toString())
            .path(column.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response7.getStatus());

    NameListResponse nameListResponse3 = response7.readEntity(NameListResponse.class);
    Assertions.assertEquals(0, nameListResponse3.getCode());

    Assertions.assertEquals(
        schemaTagInfos.length
            + catalogTagInfos.length
            + tableTagInfos.length
            + columnTagInfos.length,
        nameListResponse3.getNames().length);

    Set<String> resultNames2 = Sets.newHashSet(nameListResponse3.getNames());
    Assertions.assertTrue(resultNames2.contains("tag1"));
    Assertions.assertTrue(resultNames2.contains("tag3"));
    Assertions.assertTrue(resultNames2.contains("tag5"));
    Assertions.assertTrue(resultNames2.contains("tag7"));

    tableTagInfos =
        new Tag[] {
          TagEntity.builder().withName("tag5").withId(1L).withAuditInfo(testAuditInfo1).build(),
          // Tag tag3 already associated with schema
          TagEntity.builder().withName("tag3").withId(2L).withAuditInfo(testAuditInfo1).build(),
          // Tag tag1 already associated with catalog
          TagEntity.builder().withName("tag1").withId(3L).withAuditInfo(testAuditInfo1).build(),
          TagEntity.builder().withName("tag0").withId(3L).withAuditInfo(testAuditInfo1).build()
        };
    when(tagManager.listTagsInfoForMetadataObject(metalake, table)).thenReturn(tableTagInfos);

    Response response8 =
        target(basePath(metalake))
            .path(table.type().toString())
            .path(table.fullName())
            .path("tags")
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response8.getStatus());

    TagListResponse tagListResponse8 = response8.readEntity(TagListResponse.class);
    Assertions.assertEquals(0, tagListResponse8.getCode());
    Assertions.assertEquals(4, tagListResponse8.getTags().length);

    Map<String, Tag> resultTags8 =
        Arrays.stream(tagListResponse8.getTags())
            .collect(Collectors.toMap(Tag::name, Function.identity()));

    Assertions.assertTrue(resultTags8.containsKey("tag0"));
    Assertions.assertTrue(resultTags8.containsKey("tag1"));
    Assertions.assertTrue(resultTags8.containsKey("tag3"));
    Assertions.assertTrue(resultTags8.containsKey("tag5"));

    Assertions.assertFalse(resultTags8.get("tag1").inherited().get());
    Assertions.assertFalse(resultTags8.get("tag3").inherited().get());
    Assertions.assertFalse(resultTags8.get("tag5").inherited().get());
    Assertions.assertFalse(resultTags8.get("tag0").inherited().get());
  }

  @Test
  public void testListTagsDeduplicatesDifferentAssignmentValues() {
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);
    MetadataObject schema = MetadataObjects.parse("object1.object2", MetadataObject.Type.SCHEMA);
    MetadataObject table =
        MetadataObjects.parse("object1.object2.object3", MetadataObject.Type.TABLE);
    Tag directTag =
        TagEntity.builder()
            .withName("tag1")
            .withId(1L)
            .withAuditInfo(testAuditInfo1)
            .withAssignment(TagAssignment.ofValues("finance"))
            .build();
    Tag inheritedTag =
        TagEntity.builder()
            .withName("tag1")
            .withId(1L)
            .withAuditInfo(testAuditInfo1)
            .withAssignment(TagAssignment.ofValues("engineering"))
            .build();
    when(tagManager.listTagsInfoForMetadataObject(metalake, table))
        .thenReturn(new Tag[] {directTag});
    when(tagManager.listTagsInfoForMetadataObject(metalake, schema))
        .thenReturn(new Tag[] {inheritedTag});
    when(tagManager.listTagsInfoForMetadataObject(metalake, catalog)).thenReturn(new Tag[0]);

    Response detailedResponse =
        target(basePath(metalake))
            .path(table.type().toString())
            .path(table.fullName())
            .path("tags")
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();
    TagListResponse detailedResult = detailedResponse.readEntity(TagListResponse.class);
    Assertions.assertEquals(1, detailedResult.getTags().length);
    Assertions.assertFalse(detailedResult.getTags()[0].inherited().get());
    Assertions.assertArrayEquals(
        new String[] {"finance"}, detailedResult.getTags()[0].assignment().get().values());

    Response namesResponse =
        target(basePath(metalake))
            .path(table.type().toString())
            .path(table.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();
    Assertions.assertEquals(1, namesResponse.readEntity(NameListResponse.class).getNames().length);
  }

  @Test
  public void testListTagsForObjectUnderHierarchicalSchema() {
    // Hierarchical (multi-level) schema "a:b:c" using the default separator ":". Its ancestor
    // schemas are "a" and "a:b". A table under it must inherit tags from the schema itself, all
    // ancestor schemas, and the catalog. The REST operation resolves the separator via
    // MetadataObjectUtil.getParentMetadataObjects(MetadataObject), which falls back to the default
    // ":" here because GravitinoEnv config is not booted in this unit test.
    MetadataObject catalog = MetadataObjects.parse("hcat", MetadataObject.Type.CATALOG);
    MetadataObject schemaA = MetadataObjects.parse("hcat.a", MetadataObject.Type.SCHEMA);
    MetadataObject schemaB = MetadataObjects.parse("hcat.a:b", MetadataObject.Type.SCHEMA);
    MetadataObject schemaC = MetadataObjects.parse("hcat.a:b:c", MetadataObject.Type.SCHEMA);
    MetadataObject table = MetadataObjects.parse("hcat.a:b:c.tbl", MetadataObject.Type.TABLE);

    when(tagManager.listTagsInfoForMetadataObject(metalake, catalog))
        .thenReturn(tagInfos("catalogTag"));
    when(tagManager.listTagsInfoForMetadataObject(metalake, schemaA))
        .thenReturn(tagInfos("schemaATag"));
    when(tagManager.listTagsInfoForMetadataObject(metalake, schemaB))
        .thenReturn(tagInfos("schemaBTag"));
    when(tagManager.listTagsInfoForMetadataObject(metalake, schemaC))
        .thenReturn(tagInfos("schemaCTag"));
    when(tagManager.listTagsInfoForMetadataObject(metalake, table))
        .thenReturn(tagInfos("tableTag"));

    Response response =
        target(basePath(metalake))
            .path(table.type().toString())
            .path(table.fullName())
            .path("tags")
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    TagListResponse tagListResponse = response.readEntity(TagListResponse.class);
    Assertions.assertEquals(0, tagListResponse.getCode());
    Assertions.assertEquals(5, tagListResponse.getTags().length);

    Map<String, Tag> resultTags =
        Arrays.stream(tagListResponse.getTags())
            .collect(Collectors.toMap(Tag::name, Function.identity()));

    Assertions.assertFalse(resultTags.get("tableTag").inherited().get());
    Assertions.assertTrue(resultTags.get("schemaCTag").inherited().get());
    Assertions.assertTrue(resultTags.get("schemaBTag").inherited().get());
    Assertions.assertTrue(resultTags.get("schemaATag").inherited().get());
    Assertions.assertTrue(resultTags.get("catalogTag").inherited().get());
  }

  private Tag[] tagInfos(String name) {
    return new Tag[] {
      TagEntity.builder().withName(name).withId(1L).withAuditInfo(testAuditInfo1).build()
    };
  }

  @Test
  public void testGetTagForObjectUnderHierarchicalSchema() {
    // Hierarchical (multi-level) schema "a:b:c" using the default separator ":". The REST operation
    // resolves the separator via MetadataObjectUtil.getParentMetadataObjects(MetadataObject), which
    // falls back to the default ":" here because GravitinoEnv config is not booted in this unit
    // test.
    MetadataObject schemaA = MetadataObjects.parse("hcat.a", MetadataObject.Type.SCHEMA);
    MetadataObject schemaB = MetadataObjects.parse("hcat.a:b", MetadataObject.Type.SCHEMA);
    MetadataObject table = MetadataObjects.parse("hcat.a:b:c.tbl", MetadataObject.Type.TABLE);

    TagEntity schemaATag =
        TagEntity.builder().withName("schemaATag").withId(1L).withAuditInfo(testAuditInfo1).build();
    TagEntity schemaBTag =
        TagEntity.builder().withName("schemaBTag").withId(2L).withAuditInfo(testAuditInfo1).build();
    when(tagManager.getTagForMetadataObject(metalake, schemaA, "schemaATag"))
        .thenReturn(schemaATag);
    when(tagManager.getTagForMetadataObject(metalake, schemaB, "schemaBTag"))
        .thenReturn(schemaBTag);

    // A tag on the intermediate schema "a:b" is inherited by a table under "a:b:c".
    Response responseB =
        target(basePath(metalake))
            .path(table.type().toString())
            .path(table.fullName())
            .path("tags")
            .path("schemaBTag")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), responseB.getStatus());
    Tag respTagB = responseB.readEntity(TagResponse.class).getTag();
    Assertions.assertEquals("schemaBTag", respTagB.name());
    Assertions.assertTrue(respTagB.inherited().get());

    // A tag on the ancestor schema "a" is also inherited by a table under "a:b:c".
    Response responseA =
        target(basePath(metalake))
            .path(table.type().toString())
            .path(table.fullName())
            .path("tags")
            .path("schemaATag")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), responseA.getStatus());
    Tag respTagA = responseA.readEntity(TagResponse.class).getTag();
    Assertions.assertEquals("schemaATag", respTagA.name());
    Assertions.assertTrue(respTagA.inherited().get());
  }

  @Test
  public void testGetTagForObject() {
    TagEntity tag1 =
        TagEntity.builder().withName("tag1").withId(1L).withAuditInfo(testAuditInfo1).build();
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);
    when(tagManager.getTagForMetadataObject(metalake, catalog, "tag1")).thenReturn(tag1);

    TagEntity tag2 =
        TagEntity.builder().withName("tag2").withId(1L).withAuditInfo(testAuditInfo1).build();
    MetadataObject schema = MetadataObjects.parse("object1.object2", MetadataObject.Type.SCHEMA);
    when(tagManager.getTagForMetadataObject(metalake, schema, "tag2")).thenReturn(tag2);

    TagEntity tag3 =
        TagEntity.builder().withName("tag3").withId(1L).withAuditInfo(testAuditInfo1).build();
    MetadataObject table =
        MetadataObjects.parse("object1.object2.object3", MetadataObject.Type.TABLE);
    when(tagManager.getTagForMetadataObject(metalake, table, "tag3")).thenReturn(tag3);

    TagEntity tag4 =
        TagEntity.builder().withName("tag4").withId(1L).withAuditInfo(testAuditInfo1).build();
    MetadataObject column =
        MetadataObjects.parse("object1.object2.object3.object4", MetadataObject.Type.COLUMN);
    when(tagManager.getTagForMetadataObject(metalake, column, "tag4")).thenReturn(tag4);

    TagEntity tag5 =
        TagEntity.builder().withName("tag5").withId(1L).withAuditInfo(testAuditInfo1).build();
    MetadataObject view = MetadataObjects.parse("object1.object2.view1", MetadataObject.Type.VIEW);
    when(tagManager.getTagForMetadataObject(metalake, view, "tag5")).thenReturn(tag5);

    TagEntity tag6 =
        TagEntity.builder().withName("tag6").withId(1L).withAuditInfo(testAuditInfo1).build();
    MetadataObject function =
        MetadataObjects.parse("object1.object2.function1", MetadataObject.Type.FUNCTION);
    when(tagManager.getTagForMetadataObject(metalake, function, "tag6")).thenReturn(tag6);

    // Test catalog tag
    Response response =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .path("tag1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());

    TagResponse tagResponse = response.readEntity(TagResponse.class);
    Assertions.assertEquals(0, tagResponse.getCode());

    Tag respTag = tagResponse.getTag();
    Assertions.assertEquals(tag1.name(), respTag.name());
    Assertions.assertEquals(tag1.comment(), respTag.comment());
    Assertions.assertFalse(respTag.inherited().get());

    // Test schema tag
    Response response1 =
        target(basePath(metalake))
            .path(schema.type().toString())
            .path(schema.fullName())
            .path("tags")
            .path("tag2")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response1.getStatus());

    TagResponse tagResponse1 = response1.readEntity(TagResponse.class);
    Assertions.assertEquals(0, tagResponse1.getCode());

    Tag respTag1 = tagResponse1.getTag();
    Assertions.assertEquals(tag2.name(), respTag1.name());
    Assertions.assertEquals(tag2.comment(), respTag1.comment());
    Assertions.assertFalse(respTag1.inherited().get());

    // Test table tag
    Response response2 =
        target(basePath(metalake))
            .path(table.type().toString())
            .path(table.fullName())
            .path("tags")
            .path("tag3")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response2.getStatus());

    TagResponse tagResponse2 = response2.readEntity(TagResponse.class);
    Assertions.assertEquals(0, tagResponse2.getCode());

    Tag respTag2 = tagResponse2.getTag();
    Assertions.assertEquals(tag3.name(), respTag2.name());
    Assertions.assertEquals(tag3.comment(), respTag2.comment());
    Assertions.assertFalse(respTag2.inherited().get());

    // Test column tag
    Response response3 =
        target(basePath(metalake))
            .path(column.type().toString())
            .path(column.fullName())
            .path("tags")
            .path("tag4")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response3.getStatus());

    TagResponse tagResponse3 = response3.readEntity(TagResponse.class);
    Assertions.assertEquals(0, tagResponse3.getCode());

    Tag respTag3 = tagResponse3.getTag();
    Assertions.assertEquals(tag4.name(), respTag3.name());
    Assertions.assertEquals(tag4.comment(), respTag3.comment());
    Assertions.assertFalse(respTag3.inherited().get());

    // Test get schema inherited tag
    Response response4 =
        target(basePath(metalake))
            .path(schema.type().toString())
            .path(schema.fullName())
            .path("tags")
            .path("tag1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response4.getStatus());

    TagResponse tagResponse4 = response4.readEntity(TagResponse.class);
    Assertions.assertEquals(0, tagResponse4.getCode());

    Tag respTag4 = tagResponse4.getTag();
    Assertions.assertEquals(tag1.name(), respTag4.name());
    Assertions.assertEquals(tag1.comment(), respTag4.comment());
    Assertions.assertTrue(respTag4.inherited().get());

    // Test get table inherited tag
    Response response5 =
        target(basePath(metalake))
            .path(table.type().toString())
            .path(table.fullName())
            .path("tags")
            .path("tag2")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response5.getStatus());

    TagResponse tagResponse5 = response5.readEntity(TagResponse.class);
    Assertions.assertEquals(0, tagResponse5.getCode());

    Tag respTag5 = tagResponse5.getTag();
    Assertions.assertEquals(tag2.name(), respTag5.name());
    Assertions.assertEquals(tag2.comment(), respTag5.comment());
    Assertions.assertTrue(respTag5.inherited().get());

    // Test get column inherited tag
    Response response6 =
        target(basePath(metalake))
            .path(column.type().toString())
            .path(column.fullName())
            .path("tags")
            .path("tag3")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response6.getStatus());

    TagResponse tagResponse6 = response6.readEntity(TagResponse.class);
    Assertions.assertEquals(0, tagResponse6.getCode());

    Tag respTag6 = tagResponse6.getTag();
    Assertions.assertEquals(tag3.name(), respTag6.name());
    Assertions.assertEquals(tag3.comment(), respTag6.comment());
    Assertions.assertTrue(respTag6.inherited().get());

    // Test view tag
    Response viewResponse =
        target(basePath(metalake))
            .path(view.type().toString())
            .path(view.fullName())
            .path("tags")
            .path("tag5")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), viewResponse.getStatus());

    TagResponse viewTagResponse = viewResponse.readEntity(TagResponse.class);
    Assertions.assertEquals(0, viewTagResponse.getCode());

    Tag viewRespTag = viewTagResponse.getTag();
    Assertions.assertEquals(tag5.name(), viewRespTag.name());
    Assertions.assertEquals(tag5.comment(), viewRespTag.comment());
    Assertions.assertFalse(viewRespTag.inherited().get());

    // Test get view inherited tag
    Response viewInheritedResponse =
        target(basePath(metalake))
            .path(view.type().toString())
            .path(view.fullName())
            .path("tags")
            .path("tag2")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), viewInheritedResponse.getStatus());

    TagResponse viewInheritedTagResponse = viewInheritedResponse.readEntity(TagResponse.class);
    Assertions.assertEquals(0, viewInheritedTagResponse.getCode());

    Tag viewInheritedRespTag = viewInheritedTagResponse.getTag();
    Assertions.assertEquals(tag2.name(), viewInheritedRespTag.name());
    Assertions.assertEquals(tag2.comment(), viewInheritedRespTag.comment());
    Assertions.assertTrue(viewInheritedRespTag.inherited().get());

    // Test function tag
    Response functionResponse =
        target(basePath(metalake))
            .path(function.type().toString())
            .path(function.fullName())
            .path("tags")
            .path("tag6")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), functionResponse.getStatus());

    TagResponse functionTagResponse = functionResponse.readEntity(TagResponse.class);
    Assertions.assertEquals(0, functionTagResponse.getCode());

    Tag functionRespTag = functionTagResponse.getTag();
    Assertions.assertEquals(tag6.name(), functionRespTag.name());
    Assertions.assertEquals(tag6.comment(), functionRespTag.comment());
    Assertions.assertFalse(functionRespTag.inherited().get());

    // Test get function inherited tag
    Response functionInheritedResponse =
        target(basePath(metalake))
            .path(function.type().toString())
            .path(function.fullName())
            .path("tags")
            .path("tag2")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(
        Response.Status.OK.getStatusCode(), functionInheritedResponse.getStatus());

    TagResponse functionInheritedTagResponse =
        functionInheritedResponse.readEntity(TagResponse.class);
    Assertions.assertEquals(0, functionInheritedTagResponse.getCode());

    Tag functionInheritedRespTag = functionInheritedTagResponse.getTag();
    Assertions.assertEquals(tag2.name(), functionInheritedRespTag.name());
    Assertions.assertEquals(tag2.comment(), functionInheritedRespTag.comment());
    Assertions.assertTrue(functionInheritedRespTag.inherited().get());

    // Test catalog tag throw NoSuchTagException
    Response response7 =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .path("tag2")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.NOT_FOUND.getStatusCode(), response7.getStatus());

    ErrorResponse errorResponse = response7.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.NOT_FOUND_CODE, errorResponse.getCode());
    Assertions.assertEquals(NoSuchTagException.class.getSimpleName(), errorResponse.getType());

    // Test schema tag throw NoSuchTagException
    Response response8 =
        target(basePath(metalake))
            .path(schema.type().toString())
            .path(schema.fullName())
            .path("tags")
            .path("tag3")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.NOT_FOUND.getStatusCode(), response8.getStatus());

    ErrorResponse errorResponse1 = response8.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.NOT_FOUND_CODE, errorResponse1.getCode());
    Assertions.assertEquals(NoSuchTagException.class.getSimpleName(), errorResponse1.getType());
  }

  @Test
  public void testAssociateTagsForObject() {
    String[] tagsToAdd = new String[] {"tag1", "tag2"};
    String[] tagsToRemove = new String[] {"tag3", "tag4"};
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);
    when(tagManager.associateTagsForMetadataObject(metalake, catalog, tagsToAdd, tagsToRemove))
        .thenReturn(new String[] {"tag1", "gravitino_hidden_123", "tag2"});

    TagsAssociateRequest request = new TagsAssociateRequest(tagsToAdd, tagsToRemove);
    Response response =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    Assertions.assertEquals(MediaType.APPLICATION_JSON_TYPE, response.getMediaType());

    NameListResponse nameListResponse = response.readEntity(NameListResponse.class);
    Assertions.assertEquals(0, nameListResponse.getCode());

    Assertions.assertArrayEquals(tagsToAdd, nameListResponse.getNames());

    // Test throw null tags
    when(tagManager.associateTagsForMetadataObject(metalake, catalog, tagsToAdd, tagsToRemove))
        .thenReturn(null);
    Response response1 =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response1.getStatus());

    NameListResponse nameListResponse1 = response1.readEntity(NameListResponse.class);
    Assertions.assertEquals(0, nameListResponse1.getCode());

    Assertions.assertEquals(0, nameListResponse1.getNames().length);

    // Test throw TagAlreadyAssociatedException
    doThrow(new TagAlreadyAssociatedException("mock error"))
        .when(tagManager)
        .associateTagsForMetadataObject(metalake, catalog, tagsToAdd, tagsToRemove);
    Response response2 =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.CONFLICT.getStatusCode(), response2.getStatus());

    ErrorResponse errorResponse = response2.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.ALREADY_EXISTS_CODE, errorResponse.getCode());
    Assertions.assertEquals(
        TagAlreadyAssociatedException.class.getSimpleName(), errorResponse.getType());

    // Test associate tags for view
    MetadataObject view = MetadataObjects.parse("object1.object2.view1", MetadataObject.Type.VIEW);
    when(tagManager.associateTagsForMetadataObject(metalake, view, tagsToAdd, tagsToRemove))
        .thenReturn(tagsToAdd);

    Response response3 =
        target(basePath(metalake))
            .path(view.type().toString())
            .path(view.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response3.getStatus());
    Assertions.assertArrayEquals(
        tagsToAdd, response3.readEntity(NameListResponse.class).getNames());

    // Test associate tags for function
    MetadataObject function =
        MetadataObjects.parse("object1.object2.function1", MetadataObject.Type.FUNCTION);
    when(tagManager.associateTagsForMetadataObject(metalake, function, tagsToAdd, tagsToRemove))
        .thenReturn(tagsToAdd);

    Response response4 =
        target(basePath(metalake))
            .path(function.type().toString())
            .path(function.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response4.getStatus());
    Assertions.assertArrayEquals(
        tagsToAdd, response4.readEntity(NameListResponse.class).getNames());

    // Test throw RuntimeException
    doThrow(new RuntimeException("mock error"))
        .when(tagManager)
        .associateTagsForMetadataObject(
            any(String.class), any(MetadataObject.class), any(String[].class), any(String[].class));

    Response response5 =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(
        Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(), response5.getStatus());

    ErrorResponse errorResponse1 = response5.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.INTERNAL_ERROR_CODE, errorResponse1.getCode());
    Assertions.assertEquals(RuntimeException.class.getSimpleName(), errorResponse1.getType());
  }

  @Test
  public void testAssociateTagValuesForObjectV2() {
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);
    TagValue[] tagsToAdd = {TagValue.noValue("pii"), TagValue.of("data_domain", "finance")};
    TagValue[] tagsToRemove = {TagValue.of("data_domain", "old")};
    when(tagManager.associateTagValuesForMetadataObject(metalake, catalog, tagsToAdd, tagsToRemove))
        .thenReturn(new String[] {"pii", "GRAVITINO_HIDDEN_123", "data_domain"});

    TagValuesAssociateRequest request = new TagValuesAssociateRequest(tagsToAdd, tagsToRemove);
    Response response =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v2+json")
            .post(Entity.entity(request, "application/vnd.gravitino.v2+json"));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    Assertions.assertEquals(
        MediaType.valueOf("application/vnd.gravitino.v2+json"), response.getMediaType());
    Assertions.assertArrayEquals(
        new String[] {"pii", "data_domain"},
        response.readEntity(NameListResponse.class).getNames());
  }

  /** Verifies both request formats report missing tags to add as not found. */
  @Test
  public void testAssociateMissingTagsForObject() {
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);
    String[] tagsToAdd = {"missing1", "missing2"};
    TagValue[] tagValuesToAdd = {TagValue.noValue("missing1"), TagValue.of("missing2", "v")};
    NoSuchTagException missing =
        new NoSuchTagException("Tags [missing1, missing2] under metalake test do not exist");
    doThrow(missing)
        .when(tagManager)
        .associateTagsForMetadataObject(metalake, catalog, tagsToAdd, new String[0]);
    doThrow(missing)
        .when(tagManager)
        .associateTagValuesForMetadataObject(metalake, catalog, tagValuesToAdd, new TagValue[0]);

    assertMissingTags(
        catalog,
        new TagsAssociateRequest(tagsToAdd, new String[0]),
        MediaType.APPLICATION_JSON,
        "application/vnd.gravitino.v1+json",
        MediaType.APPLICATION_JSON);
    assertMissingTags(
        catalog,
        new TagValuesAssociateRequest(tagValuesToAdd, new TagValue[0]),
        "application/vnd.gravitino.v2+json",
        "application/vnd.gravitino.v2+json",
        "application/vnd.gravitino.v2+json");
  }

  private void assertMissingTags(
      MetadataObject object,
      Object request,
      String contentType,
      String accept,
      String responseType) {
    try (Response response =
        target(basePath(metalake))
            .path(object.type().toString())
            .path(object.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept(accept)
            .post(Entity.entity(request, contentType))) {
      Assertions.assertEquals(Response.Status.NOT_FOUND.getStatusCode(), response.getStatus());
      Assertions.assertEquals(MediaType.valueOf(responseType), response.getMediaType());
      ErrorResponse error = response.readEntity(ErrorResponse.class);
      Assertions.assertEquals(ErrorConstants.NOT_FOUND_CODE, error.getCode());
      Assertions.assertEquals(NoSuchTagException.class.getSimpleName(), error.getType());
      Assertions.assertTrue(error.getMessage().contains("[missing1, missing2]"));
    }
  }

  /** Allows exact removal of a stored legacy value and rejects re-adding it over REST. */
  @Test
  public void testRemoveLegacyTagValuesForObjectV2() {
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);
    TagValue[] legacy = {TagValue.of("data_domain", "risk ")};
    when(tagManager.associateTagValuesForMetadataObject(metalake, catalog, new TagValue[0], legacy))
        .thenReturn(new String[0]);
    try (Response response =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v2+json")
            .post(
                Entity.entity(
                    new TagValuesAssociateRequest(null, legacy),
                    "application/vnd.gravitino.v2+json"))) {
      Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    }
    verify(tagManager)
        .associateTagValuesForMetadataObject(metalake, catalog, new TagValue[0], legacy);
    try (Response response =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v2+json")
            .post(
                Entity.entity(
                    new TagValuesAssociateRequest(legacy, null),
                    "application/vnd.gravitino.v2+json"))) {
      Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
    }
  }

  @Test
  public void testAssociateTagsForObjectWithNullRequest() {
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);

    Response response =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity("null", MediaType.APPLICATION_JSON_TYPE));

    assertNullRequestBodyRejected(response);
  }

  @Test
  public void testAssociateTagValuesForObjectWithNullRequest() {
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);

    Response response =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v2+json")
            .post(Entity.entity("null", "application/vnd.gravitino.v2+json"));

    assertNullRequestBodyRejected(response);
    Assertions.assertEquals(
        MediaType.valueOf("application/vnd.gravitino.v2+json"), response.getMediaType());
  }

  @Test
  public void testV2ErrorMediaType() {
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);
    TagValuesAssociateRequest request = new TagValuesAssociateRequest(null, null);

    Response response =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v2+json")
            .post(Entity.entity(request, "application/vnd.gravitino.v2+json"));

    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
    Assertions.assertEquals(
        MediaType.valueOf("application/vnd.gravitino.v2+json"), response.getMediaType());
  }

  @Test
  public void testAssociateTagsRejectsRequestShapeFromOtherVersion() {
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);
    String v1Json = "{\"tagsToAdd\":[\"data_domain\"]}";
    String v2Json = "{\"tagsToAdd\":[{\"name\":\"data_domain\",\"value\":\"finance\"}]}";

    Response v1WithV2Shape =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(v2Json, MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), v1WithV2Shape.getStatus());

    Response v2WithV1Shape =
        target(basePath(metalake))
            .path(catalog.type().toString())
            .path(catalog.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v2+json")
            .post(Entity.entity(v1Json, "application/vnd.gravitino.v2+json"));
    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), v2WithV1Shape.getStatus());
  }

  @Test
  public void testTagsForSemanticModel() {
    MetadataObject catalog = MetadataObjects.parse("object1", MetadataObject.Type.CATALOG);
    MetadataObject schema = MetadataObjects.parse("object1.object2", MetadataObject.Type.SCHEMA);
    MetadataObject semanticModel =
        MetadataObjects.parse("object1.object2.sales", MetadataObject.Type.SEMANTIC_MODEL);

    when(tagManager.listTagsInfoForMetadataObject(metalake, catalog))
        .thenReturn(tagInfos("catalogTag"));
    when(tagManager.listTagsInfoForMetadataObject(metalake, schema))
        .thenReturn(tagInfos("schemaTag"));
    when(tagManager.listTagsInfoForMetadataObject(metalake, semanticModel))
        .thenReturn(tagInfos("semanticModelTag"));

    // A Semantic Model shows its own tags plus the tags inherited from its schema and catalog.
    Response listResponse =
        target(basePath(metalake))
            .path(semanticModel.type().toString())
            .path(semanticModel.fullName())
            .path("tags")
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), listResponse.getStatus());
    TagListResponse tagListResponse = listResponse.readEntity(TagListResponse.class);
    Assertions.assertEquals(0, tagListResponse.getCode());
    Assertions.assertEquals(3, tagListResponse.getTags().length);

    Map<String, Tag> resultTags =
        Arrays.stream(tagListResponse.getTags())
            .collect(Collectors.toMap(Tag::name, Function.identity()));
    Assertions.assertFalse(resultTags.get("semanticModelTag").inherited().get());
    Assertions.assertTrue(resultTags.get("schemaTag").inherited().get());
    Assertions.assertTrue(resultTags.get("catalogTag").inherited().get());

    // Getting a single tag on a Semantic Model.
    TagEntity semanticModelTag =
        TagEntity.builder()
            .withName("semanticModelTag")
            .withId(1L)
            .withAuditInfo(testAuditInfo1)
            .build();
    when(tagManager.getTagForMetadataObject(metalake, semanticModel, "semanticModelTag"))
        .thenReturn(semanticModelTag);

    Response getResponse =
        target(basePath(metalake))
            .path(semanticModel.type().toString())
            .path(semanticModel.fullName())
            .path("tags")
            .path("semanticModelTag")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), getResponse.getStatus());
    Tag respTag = getResponse.readEntity(TagResponse.class).getTag();
    Assertions.assertEquals("semanticModelTag", respTag.name());
    Assertions.assertFalse(respTag.inherited().get());

    // Associating and disassociating tags on a Semantic Model.
    String[] tagsToAdd = new String[] {"semanticModelTag"};
    String[] tagsToRemove = new String[] {"staleTag"};
    when(tagManager.associateTagsForMetadataObject(
            metalake, semanticModel, tagsToAdd, tagsToRemove))
        .thenReturn(tagsToAdd);

    TagsAssociateRequest request = new TagsAssociateRequest(tagsToAdd, tagsToRemove);
    Response associateResponse =
        target(basePath(metalake))
            .path(semanticModel.type().toString())
            .path(semanticModel.fullName())
            .path("tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), associateResponse.getStatus());
    NameListResponse nameListResponse = associateResponse.readEntity(NameListResponse.class);
    Assertions.assertEquals(0, nameListResponse.getCode());
    Assertions.assertArrayEquals(tagsToAdd, nameListResponse.getNames());
  }

  private String basePath(String metalake) {
    return "/metalakes/" + metalake + "/objects";
  }
}
