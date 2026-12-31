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
package org.apache.gravitino.dto.rel;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestRepresentationDTO {

  @Test
  void testOptionalExpandedSqlRoundTrip() throws JsonProcessingException {
    String legacy = "{\"type\":\"sql\",\"dialect\":\"hive\",\"sql\":\"SELECT id FROM src\"}";
    RepresentationDTO dto = JsonUtils.objectMapper().readValue(legacy, RepresentationDTO.class);
    SQLRepresentation original = (SQLRepresentation) DTOConverters.fromDTO(dto);
    Assertions.assertNull(original.expandedSql());
    Assertions.assertFalse(
        JsonUtils.objectMapper().writeValueAsString(dto).contains("expandedSql"));

    SQLRepresentation expanded =
        SQLRepresentation.builder()
            .withDialect(original.dialect())
            .withSql(original.sql())
            .withExpandedSql("SELECT id FROM db.src")
            .build();
    String json =
        JsonUtils.objectMapper().writeValueAsString(RepresentationDTO.fromRepresentation(expanded));
    Assertions.assertEquals(
        "SELECT id FROM db.src",
        JsonUtils.objectMapper().readTree(json).get("expandedSql").asText());
    RepresentationDTO response = JsonUtils.objectMapper().readValue(json, RepresentationDTO.class);
    Assertions.assertEquals(expanded, DTOConverters.fromDTO(response));
    Assertions.assertNotEquals(dto, response);
  }

  @Test
  public void testRepresentationDTOSerDe() throws JsonProcessingException {
    SQLRepresentationDTO sqlRepresentationDTO =
        (SQLRepresentationDTO)
            RepresentationDTO.fromRepresentation(
                SQLRepresentation.builder().withDialect("spark").withSql("SELECT 1").build());

    String json = JsonUtils.objectMapper().writeValueAsString(sqlRepresentationDTO);
    RepresentationDTO deserialized =
        JsonUtils.objectMapper().readValue(json, RepresentationDTO.class);

    deserialized.validate();
    Assertions.assertInstanceOf(SQLRepresentationDTO.class, deserialized);
    Assertions.assertEquals(Representation.TYPE_SQL, deserialized.type());
    Assertions.assertEquals("spark", ((SQLRepresentationDTO) deserialized).dialect());
    Assertions.assertEquals("SELECT 1", ((SQLRepresentationDTO) deserialized).sql());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        "\"type\":null,",
        "\"type\":\"\",",
        "\"type\":\" \",",
        "\"type\":\"notsql\",",
        "\"type\":\"SQL\","
      })
  public void testRejectInvalidRepresentationType(String typeField) throws JsonProcessingException {
    String json = "{" + typeField + "\"dialect\":\"trino\",\"sql\":\"SELECT 1\"}";
    RepresentationDTO representation =
        JsonUtils.objectMapper().readValue(json, RepresentationDTO.class);

    IllegalArgumentException exception =
        Assertions.assertThrows(IllegalArgumentException.class, representation::validate);
    Assertions.assertEquals("\"type\" must be \"sql\"", exception.getMessage());
  }

  @Test
  public void testRepresentationDTOConversion() {
    Representation representation =
        SQLRepresentation.builder().withDialect("trino").withSql("SELECT c1 FROM t").build();

    RepresentationDTO dto = RepresentationDTO.fromRepresentation(representation);
    Representation converted = DTOConverters.fromDTO(dto);

    Assertions.assertEquals(representation, converted);
  }

  @Test
  public void testSQLRepresentationDTOBuilderRejectsMissingDialect() {
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> SQLRepresentationDTO.builder().withSql("SELECT 1").build());
    Assertions.assertEquals(
        "\"dialect\" field is required and cannot be empty", exception.getMessage());
  }

  @Test
  public void testSQLRepresentationDTOBuilderRejectsBlankSql() {
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> SQLRepresentationDTO.builder().withDialect("spark").withSql(" ").build());
    Assertions.assertEquals(
        "\"sql\" field is required and cannot be empty", exception.getMessage());
  }
}
