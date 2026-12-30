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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.collect.ImmutableMap;
import java.time.Instant;
import java.util.Collections;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.dto.MetalakeDTO;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.dto.responses.MetadataObjectListResponse;
import org.apache.gravitino.dto.responses.MetalakeResponse;
import org.apache.gravitino.dto.tag.MetadataObjectDTO;
import org.apache.gravitino.dto.tag.TagDTO;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagChange;
import org.apache.gravitino.tag.TagValueConstraint;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.Method;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestGenericTag extends TestBase {

  private static String metalakeName = "metalake1";

  private static TagDTO tagDTO =
      TagDTO.builder()
          .withName("tag1")
          .withComment("comment1")
          .withProperties(Collections.emptyMap())
          .withAllowedValues(new String[] {"finance", "risk"})
          .withAssignmentValues(new String[] {"finance"})
          .withAudit(AuditDTO.builder().withCreator("test").withCreateTime(Instant.now()).build())
          .build();

  private static GravitinoClient gravitinoClient;

  @BeforeAll
  public static void setUp() throws Exception {
    TestBase.setUp();

    MetalakeDTO mockMetalake =
        MetalakeDTO.builder()
            .withName(metalakeName)
            .withComment("comment")
            .withAudit(
                AuditDTO.builder().withCreator("creator").withCreateTime(Instant.now()).build())
            .build();
    MetalakeResponse resp = new MetalakeResponse(mockMetalake);
    buildMockResource(Method.GET, "/api/metalakes/" + metalakeName, null, resp, HttpStatus.SC_OK);

    gravitinoClient =
        GravitinoClient.builder("http://127.0.0.1:" + mockServer.getLocalPort())
            .withMetalake(metalakeName)
            .withVersionCheckDisabled()
            .build();
  }

  @AfterAll
  public static void tearDown() {
    TestBase.tearDown();
    gravitinoClient.close();
  }

  /** Checks that the Java client preserves the append-only change in its request DTO. */
  @Test
  public void testAppendAllowedValuesConversion() {
    TagChange change = TagChange.addAllowedValues("Finance", "finance");
    Assertions.assertEquals(change, DTOConverters.toTagUpdateRequest(change).tagChange());
  }

  /** Verifies invalid exact-value filters are rejected before sending a request. */
  @Test
  public void testInvalidValueFilter() {
    Tag tag = new GenericTag(tagDTO, null, metalakeName);
    for (String value :
        new String[] {null, "", " ", "\t\n", "v".repeat(257), "\uD83D\uDE00".repeat(129)}) {
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> tag.associatedObjects().objects(value));
    }
  }

  /**
   * Verifies legacy whitespace is preserved in exact-value query parameters.
   *
   * @param value The legacy assignment value.
   * @throws JsonProcessingException If the mock response cannot be serialized.
   */
  @ParameterizedTest
  @ValueSource(strings = {" finance", "finance ", "\tfinance", "finance\n", " finance "})
  public void testLegacyValueFilter(String value) throws JsonProcessingException {
    Tag tag = new GenericTag(tagDTO, gravitinoClient.restClient(), metalakeName);
    String path = "/api/metalakes/" + metalakeName + "/tags/" + tagDTO.name() + "/objects";
    MetadataObjectDTO object =
        MetadataObjectDTO.builder()
            .withName("catalog1")
            .withType(MetadataObject.Type.CATALOG)
            .build();
    buildMockResource(
        Method.GET,
        path,
        ImmutableMap.of("value", value),
        null,
        new MetadataObjectListResponse(new MetadataObjectDTO[] {object}),
        HttpStatus.SC_OK);

    Assertions.assertArrayEquals(
        new MetadataObject[] {object}, tag.associatedObjects().objects(value));
  }

  @Test
  public void testValueConstraintAndAssignment() {
    Tag tag = new GenericTag(tagDTO, gravitinoClient.restClient(), metalakeName);

    Assertions.assertEquals(
        TagValueConstraint.ofAllowedValues("finance", "risk"), tag.valueConstraint());
    Assertions.assertTrue(tag.assignment().isPresent());
    Assertions.assertArrayEquals(new String[] {"finance"}, tag.assignment().get().values());
  }

  @Test
  public void testAssociatedObjects() throws JsonProcessingException {
    Tag tag = new GenericTag(tagDTO, gravitinoClient.restClient(), metalakeName);
    String path = "/api/metalakes/" + metalakeName + "/tags/" + tagDTO.name() + "/objects";

    MetadataObjectDTO[] objects =
        new MetadataObjectDTO[] {
          MetadataObjectDTO.builder()
              .withParent(null)
              .withName("catalog1")
              .withType(MetadataObject.Type.CATALOG)
              .build(),
          MetadataObjectDTO.builder()
              .withParent("catalog1")
              .withName("schema1")
              .withType(MetadataObject.Type.SCHEMA)
              .build(),
          MetadataObjectDTO.builder()
              .withParent("catalog1.schema1")
              .withName("table1")
              .withType(MetadataObject.Type.TABLE)
              .build(),
          MetadataObjectDTO.builder()
              .withParent("catalog1.schema1.table1")
              .withName("column1")
              .withType(MetadataObject.Type.COLUMN)
              .build()
        };

    MetadataObjectListResponse resp = new MetadataObjectListResponse(objects);
    buildMockResource(Method.GET, path, null, resp, HttpStatus.SC_OK);

    MetadataObject[] actualObjects = tag.associatedObjects().objects();
    Assertions.assertEquals(objects.length, actualObjects.length);
    for (int i = 0; i < objects.length; i++) {
      MetadataObjectDTO object = objects[i];
      MetadataObject actualObject = actualObjects[i];
      Assertions.assertEquals(object.parent(), actualObject.parent());
      Assertions.assertEquals(object.name(), actualObject.name());
      Assertions.assertEquals(object.type(), actualObject.type());
    }

    buildMockResource(
        Method.GET, path, ImmutableMap.of("value", "finance"), null, resp, HttpStatus.SC_OK);
    MetadataObject[] valueObjects = tag.associatedObjects().objects("finance");
    Assertions.assertEquals(objects.length, valueObjects.length);
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> tag.associatedObjects().objects(""));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> tag.associatedObjects().objects(String.join("", Collections.nCopies(257, "a"))));

    // Test return empty array
    buildMockResource(
        Method.GET,
        path,
        null,
        new MetadataObjectListResponse(new MetadataObjectDTO[0]),
        HttpStatus.SC_OK);
    MetadataObject[] actualObjects1 = tag.associatedObjects().objects();
    Assertions.assertEquals(0, actualObjects1.length);

    // Test throw NoSuchMetalakeException
    ErrorResponse errorResponse =
        ErrorResponse.notFound(NoSuchMetalakeException.class.getSimpleName(), "mock error");
    buildMockResource(Method.GET, path, null, errorResponse, HttpStatus.SC_NOT_FOUND);

    Throwable ex =
        Assertions.assertThrows(
            NoSuchMetalakeException.class, () -> tag.associatedObjects().objects());
    Assertions.assertEquals("mock error", ex.getMessage());

    // Test throw internal error
    ErrorResponse errorResponse1 = ErrorResponse.internalError("mock error");
    buildMockResource(Method.GET, path, null, errorResponse1, HttpStatus.SC_INTERNAL_SERVER_ERROR);

    Throwable ex1 =
        Assertions.assertThrows(RuntimeException.class, () -> tag.associatedObjects().objects());
    Assertions.assertEquals("mock error", ex1.getMessage());
  }
}
