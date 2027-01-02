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
package org.apache.gravitino.dto.responses;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.json.JsonUtils.NameIdentifierDeserializer;
import org.apache.gravitino.json.JsonUtils.NameIdentifierSerializer;

/** Advisory compatibility result for a proposed ontology replacement. */
@JsonDeserialize(using = OntologyPreviewResponse.Deserializer.class)
public final class OntologyPreviewResponse extends BaseResponse {
  @JsonProperty("compatible")
  private final boolean compatible;

  @JsonProperty("conflicts")
  private final List<Conflict> conflicts;

  @JsonProperty("hiddenConflictCount")
  private final int hiddenConflictCount;

  /**
   * Creates a successful preview response.
   *
   * @param conflicts Validation reasons by readable mapping.
   * @param hiddenConflictCount The number of additional incompatible mappings.
   */
  public OntologyPreviewResponse(Map<NameIdentifier, String> conflicts, int hiddenConflictCount) {
    super(0);
    Preconditions.checkArgument(hiddenConflictCount >= 0, "Negative hidden conflict count");
    this.compatible = conflicts.isEmpty() && hiddenConflictCount == 0;
    ImmutableList.Builder<Conflict> details = ImmutableList.builder();
    conflicts.forEach((id, reason) -> details.add(new Conflict(id, reason)));
    this.conflicts = details.build();
    this.hiddenConflictCount = hiddenConflictCount;
  }

  /**
   * @return Whether the proposed definition is compatible with all live mappings.
   */
  public boolean compatible() {
    return compatible;
  }

  /**
   * @return The incompatible mappings the caller can read.
   */
  public List<Conflict> conflicts() {
    return conflicts;
  }

  /**
   * @return The number of incompatible mappings without disclosed details.
   */
  public int hiddenConflictCount() {
    return hiddenConflictCount;
  }

  /** Rejects partial or ambiguous results before a client can act on them. */
  static final class Deserializer extends JsonDeserializer<OntologyPreviewResponse> {
    private static final ObjectReader READER =
        new ObjectMapper()
            .readerFor(JsonNode.class)
            .with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    /** {@inheritDoc} */
    @Override
    public OntologyPreviewResponse deserialize(JsonParser parser, DeserializationContext context)
        throws IOException {
      JsonNode root = READER.readValue(parser);
      try {
        Preconditions.checkArgument(JsonUtils.getInt("code", root) == 0, "Invalid preview code");
        Preconditions.checkArgument(
            root.path("compatible").isBoolean(), "Missing compatibility flag");
        Preconditions.checkArgument(root.path("conflicts").isArray(), "Missing conflicts");
        Map<NameIdentifier, String> details = new LinkedHashMap<>();
        for (JsonNode node : root.get("conflicts")) {
          Conflict conflict = parser.getCodec().treeToValue(node, Conflict.class);
          Preconditions.checkArgument(conflict != null, "Missing mapping conflict");
          Preconditions.checkArgument(
              details.put(conflict.mapping, conflict.reason) == null, "Duplicate mapping conflict");
        }
        OntologyPreviewResponse result =
            new OntologyPreviewResponse(details, JsonUtils.getInt("hiddenConflictCount", root));
        Preconditions.checkArgument(
            result.compatible == root.get("compatible").booleanValue(),
            "Inconsistent compatibility result");
        return result;
      } catch (IllegalArgumentException e) {
        throw JsonMappingException.from(parser, e.getMessage(), e);
      }
    }
  }

  /** A readable mapping and the reason it would become invalid. */
  public static final class Conflict {
    @JsonProperty("mapping")
    @JsonSerialize(using = NameIdentifierSerializer.class)
    private final NameIdentifier mapping;

    @JsonProperty("reason")
    private final String reason;

    @JsonCreator
    private static Conflict fromJson(
        @JsonProperty("mapping") @JsonDeserialize(using = NameIdentifierDeserializer.class)
            NameIdentifier mapping,
        @JsonProperty("reason") JsonNode reason) {
      Preconditions.checkArgument(reason != null && reason.isTextual(), "Missing conflict reason");
      return new Conflict(mapping, reason.textValue());
    }

    private Conflict(NameIdentifier mapping, String reason) {
      Preconditions.checkArgument(
          mapping != null && mapping.namespace().length() == 4,
          "Expected a fully qualified mapping identifier");
      Preconditions.checkArgument(reason != null && !reason.isEmpty(), "Empty conflict reason");
      this.mapping = mapping;
      this.reason = reason;
    }

    /**
     * @return The fully qualified mapping identifier.
     */
    public NameIdentifier mapping() {
      return mapping;
    }

    /**
     * @return The validation reason, including the failing path.
     */
    public String reason() {
      return reason;
    }
  }
}
