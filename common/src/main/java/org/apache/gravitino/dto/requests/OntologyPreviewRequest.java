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
package org.apache.gravitino.dto.requests;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.Map;
import org.apache.gravitino.ontology.OntologyDefinition;
import org.apache.gravitino.rest.RESTRequest;

/** A complete native definition to check against an existing ontology's mappings. */
@JsonDeserialize(using = OntologyPreviewRequest.Deserializer.class)
public final class OntologyPreviewRequest implements RESTRequest {
  @JsonProperty("definition")
  private final Map<String, Object> definition;

  /**
   * Creates a replacement preview request.
   *
   * @param definition The native definition fields.
   */
  public OntologyPreviewRequest(Map<String, Object> definition) {
    this.definition = definition;
  }

  /**
   * @return The proposed definition.
   */
  public OntologyDefinition definition() {
    return OntologyDefinition.of(definition);
  }

  /** {@inheritDoc} */
  @Override
  public void validate() {
    Preconditions.checkArgument(definition != null, "definition is required");
  }

  /** Reads a single, unambiguous replacement without changing the shared REST mapper. */
  static final class Deserializer extends JsonDeserializer<OntologyPreviewRequest> {
    private static final ObjectReader READER =
        new ObjectMapper()
            .readerFor(new TypeReference<Map<String, Map<String, Object>>>() {})
            .with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    /** {@inheritDoc} */
    @Override
    public OntologyPreviewRequest deserialize(JsonParser parser, DeserializationContext context)
        throws IOException {
      Map<String, Map<String, Object>> fields = READER.readValue(parser);
      if (fields.size() != 1 || fields.get("definition") == null) {
        throw JsonMappingException.from(parser, "Expected only a non-null definition");
      }
      return new OntologyPreviewRequest(fields.get("definition"));
    }
  }
}
