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
package org.apache.gravitino.dto.ontology;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.dto.requests.OntologyCreateRequest;
import org.apache.gravitino.dto.requests.OntologyPreviewRequest;
import org.apache.gravitino.dto.requests.OntologyUpdatesRequest;
import org.apache.gravitino.dto.responses.OntologyPreviewResponse;
import org.apache.gravitino.dto.responses.OntologyResponse;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.ontology.OntologyChange;
import org.junit.jupiter.api.Test;

class TestOntologyDTOs {
  private static final ObjectMapper JSON = JsonUtils.objectMapper();
  private static final String DEFINITION =
      "{\"ontology\":[{\"concept\":\"Customer\","
          + "\"type\":\"EntityType\"}],\"annotations\":{\"decimal\":1.234567890123456789}}";

  @Test
  void testNativeDefinitionsRetainJsonNumberPrecision() throws Exception {
    OntologyCreateRequest request =
        JSON.readValue(
            "{\"name\":\"Sales\",\"definition\":" + DEFINITION + "}", OntologyCreateRequest.class);
    request.validate();
    Map<String, Object> definition = request.definition().fields();
    assertEquals(
        Map.of("decimal", new BigDecimal("1.234567890123456789")), definition.get("annotations"));

    OntologyPreviewRequest preview =
        JSON.readValue("{\"definition\":" + DEFINITION + "}", OntologyPreviewRequest.class);
    preview.validate();
    assertEquals(request.definition(), preview.definition());

    OntologyUpdatesRequest updates =
        JSON.readValue(
            "{\"updates\":[{\"@type\":\"replaceDefinition\",\"definition\":"
                + DEFINITION
                + "},"
                + "{\"@type\":\"updateComment\",\"newComment\":null}]}",
            OntologyUpdatesRequest.class);
    updates.validate();
    OntologyChange[] changes = updates.ontologyChanges();
    assertEquals(OntologyChange.replaceDefinition(request.definition()), changes[0]);
    assertEquals(OntologyChange.updateComment(null), changes[1]);

    OntologyResponse response =
        JSON.readValue(
            "{\"code\":0,\"ontology\":{\"name\":\"Sales\",\"definition\":"
                + DEFINITION
                + ",\"properties\":{},\"audit\":{\"creator\":\"steward\"}}}",
            OntologyResponse.class);
    response.validate();
    assertEquals(request.definition(), response.ontology().definition());
    assertEquals("steward", response.ontology().auditInfo().creator());
  }

  @Test
  void testPreviewReadsExactlyOneDefinition() throws Exception {
    String request = "{\"definition\":" + DEFINITION + "}";
    for (String invalid :
        List.of(
            request + " {}",
            request.replace("\"definition\":", "\"definition\":{},\"definition\":"),
            request.replace("\"Customer\"", "\"Other\",\"concept\":\"Customer\""),
            request.replace("\"definition\":", "\"properties\":{},\"definition\":"),
            "{\"definition\":null}")) {
      assertThrows(
          JsonProcessingException.class,
          () -> JSON.readValue(invalid, OntologyPreviewRequest.class),
          invalid);
    }
    String escaped = request.replace("Customer", "Customer } \\\"definition\\\": {");
    OntologyPreviewRequest parsed = JSON.readValue(escaped, OntologyPreviewRequest.class);
    String encoded = JSON.writeValueAsString(parsed);
    assertEquals(JSON.readTree(escaped), JSON.readTree(encoded));
    assertEquals(
        parsed.definition(), JSON.readValue(encoded, OntologyPreviewRequest.class).definition());
  }

  @Test
  void testPreviewResponseRequiresConsistentCountsAndDetails() throws Exception {
    for (String body :
        List.of(
            "{\"code\":0,\"compatible\":true,\"conflicts\":[],\"hiddenConflictCount\":1}",
            "{\"code\":0,\"compatible\":false,\"conflicts\":[],\"hiddenConflictCount\":-1}",
            "{\"code\":0,\"compatible\":false,\"conflicts\":[{}],\"hiddenConflictCount\":0}",
            "{\"code\":0,\"compatible\":false,\"conflicts\":[],\"hiddenConflictCount\":0}")) {
      assertThrows(
          JsonProcessingException.class, () -> JSON.readValue(body, OntologyPreviewResponse.class));
    }
  }

  @Test
  void testPreviewResponseCannotDefaultMissingOrCoercedFields() throws Exception {
    String success = "{\"code\":0,\"compatible\":true,\"conflicts\":[],\"hiddenConflictCount\":0}";
    String id = "{\"namespace\":[\"lake\",\"cat\",\"region:west\",\"model\"],\"name\":\"mapping\"}";
    String detail = "{\"mapping\":" + id + ",\"reason\":\"missing\"}";
    String conflict = success.replace("true", "false").replace("[]", "[" + detail + "]");
    for (String valid : List.of(success, conflict)) {
      OntologyPreviewResponse response = JSON.readValue(valid, OntologyPreviewResponse.class);
      response.validate();
      assertEquals(JSON.readTree(valid), JSON.readTree(JSON.writeValueAsString(response)));
    }
    for (String invalid :
        List.of(
            success + "{}",
            success.replace("\"compatible\":true", "\"compatible\":false,\"compatible\":true"),
            success.replace("\"conflicts\":[]", "\"conflicts\":[null]"),
            success.replace("\"conflicts\":[]", "\"conflicts\":{}"),
            success.replace("\"code\":0,", ""),
            success.replace("\"code\":0", "\"code\":1"),
            success.replace("true", "\"true\""),
            success.replace("true", "null"),
            success.replace(",\"hiddenConflictCount\":0", ""),
            success.replace("Count\":0", "Count\":null"),
            success.replace("Count\":0", "Count\":0.9"),
            success.replace("Count\":0", "Count\":4294967296"),
            conflict.replace("\"compatible\":false,", ""),
            conflict.replace("\"region:west\",", ""),
            conflict.replace("\"missing\"", "false"),
            conflict.replace("missing", ""),
            conflict.replace("\"mapping\":" + id + ",", ""),
            conflict.replace(detail, detail + "," + detail))) {
      assertThrows(
          JsonProcessingException.class,
          () -> JSON.readValue(invalid, OntologyPreviewResponse.class),
          invalid);
    }
  }

  @Test
  void testMappingCannotAlterItsOntology() throws Exception {
    OntologyUpdatesRequest request =
        JSON.readValue(
            "{\"updates\":[{\"@type\":\"replaceOntology\"}]}", OntologyUpdatesRequest.class);
    assertThrows(IllegalArgumentException.class, request::mappingChanges);
  }
}
