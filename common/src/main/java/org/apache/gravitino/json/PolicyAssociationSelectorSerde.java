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
package org.apache.gravitino.json;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.module.SimpleModule;
import java.io.IOException;
import org.apache.gravitino.policy.AllValuesSelector;
import org.apache.gravitino.policy.ExpressionSelector;
import org.apache.gravitino.policy.PolicyAssociationSelector;
import org.apache.gravitino.policy.TagValueSelector;
import org.apache.gravitino.policy.TagValuesSelector;

/** JSON serializer and deserializer for policy-to-tag selectors. */
public final class PolicyAssociationSelectorSerde {

  private static final String TYPE = "type";
  private static final String VALUE = "value";
  private static final String VALUES = "values";
  private static final String EXPRESSION = "expression";

  private static final ObjectMapper MAPPER =
      JsonUtils.anyFieldMapper()
          .copy()
          .registerModule(
              new SimpleModule()
                  .addSerializer(PolicyAssociationSelector.class, new Serializer())
                  .addDeserializer(PolicyAssociationSelector.class, new Deserializer()));

  private PolicyAssociationSelectorSerde() {}

  /**
   * Serializes a selector.
   *
   * @param selector The selector to serialize.
   * @return The selector JSON.
   */
  public static String serialize(PolicyAssociationSelector selector) {
    try {
      return MAPPER.writerFor(PolicyAssociationSelector.class).writeValueAsString(selector);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Failed to serialize policy association selector", e);
    }
  }

  /**
   * Deserializes a non-null selector.
   *
   * @param json The selector JSON.
   * @return The selector.
   * @throws IllegalArgumentException If the JSON is invalid, unsupported, or represents null.
   */
  public static PolicyAssociationSelector deserialize(String json) {
    try {
      PolicyAssociationSelector selector = MAPPER.readValue(json, PolicyAssociationSelector.class);
      if (selector == null) {
        throw new IllegalArgumentException("Policy association selector cannot be JSON null");
      }
      return selector;
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Failed to deserialize policy association selector", e);
    }
  }

  /**
   * Deserializes a newly supplied selector, enforcing mutually exclusive value fields.
   *
   * <p>Existing stored selectors retain their legacy read behavior through {@link #deserialize}.
   *
   * @param json The selector JSON to write.
   * @return The selector.
   * @throws IllegalArgumentException If the selector structure is invalid.
   */
  public static PolicyAssociationSelector deserializeForWrite(String json) {
    try {
      JsonNode node = MAPPER.readTree(json);
      PolicyAssociationSelector selector =
          MAPPER.treeToValue(node, PolicyAssociationSelector.class);
      if (selector == null) {
        throw new IllegalArgumentException("Policy association selector cannot be JSON null");
      }
      boolean hasValue = node.hasNonNull(VALUE);
      boolean hasValues = node.hasNonNull(VALUES);
      boolean hasExpression = node.hasNonNull(EXPRESSION);
      if ((selector instanceof AllValuesSelector && (hasValue || hasValues || hasExpression))
          || (selector instanceof TagValueSelector && (hasValues || hasExpression))
          || (selector instanceof TagValuesSelector && (hasValue || hasExpression))
          || (selector instanceof ExpressionSelector && (hasValue || hasValues))) {
        throw new IllegalArgumentException(
            "Selector value, values, and expression fields must match its type");
      }
      return selector;
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Failed to deserialize policy association selector", e);
    }
  }

  /** Serializes a policy association selector. */
  public static final class Serializer extends JsonSerializer<PolicyAssociationSelector> {

    @Override
    public void serialize(
        PolicyAssociationSelector selector,
        JsonGenerator generator,
        SerializerProvider serializerProvider)
        throws IOException {
      if (!(selector instanceof AllValuesSelector)
          && !(selector instanceof TagValueSelector)
          && !(selector instanceof TagValuesSelector)
          && !(selector instanceof ExpressionSelector)) {
        throw JsonMappingException.from(
            generator, "Unsupported policy association selector: " + selector);
      }

      generator.writeStartObject();
      generator.writeStringField(TYPE, selector.type());
      if (selector instanceof TagValueSelector) {
        generator.writeStringField(VALUE, ((TagValueSelector) selector).value());
      } else if (selector instanceof TagValuesSelector) {
        generator.writeArrayFieldStart(VALUES);
        for (String value : ((TagValuesSelector) selector).values()) {
          generator.writeString(value);
        }
        generator.writeEndArray();
      } else if (selector instanceof ExpressionSelector) {
        generator.writeStringField(EXPRESSION, ((ExpressionSelector) selector).expression());
      }
      generator.writeEndObject();
    }
  }

  /** Deserializes a policy association selector. */
  public static final class Deserializer extends JsonDeserializer<PolicyAssociationSelector> {

    @Override
    public PolicyAssociationSelector deserialize(
        JsonParser parser, DeserializationContext deserializationContext) throws IOException {
      JsonNode node = parser.getCodec().readTree(parser);
      String type = requiredTextField(parser, node, TYPE);
      if (AllValuesSelector.TYPE.equals(type)) {
        return AllValuesSelector.get();
      }
      if (TagValueSelector.TYPE.equals(type)) {
        return TagValueSelector.of(requiredTextField(parser, node, VALUE));
      }
      if (TagValuesSelector.TYPE.equals(type)) {
        JsonNode valuesNode = node.get(VALUES);
        if (valuesNode == null || !valuesNode.isArray() || valuesNode.isEmpty()) {
          throw JsonMappingException.from(parser, "Selector values must be a nonempty array");
        }
        String[] values = new String[valuesNode.size()];
        for (int i = 0; i < values.length; i++) {
          if (!valuesNode.get(i).isTextual()) {
            throw JsonMappingException.from(parser, "Selector values must be strings");
          }
          values[i] = valuesNode.get(i).asText();
        }
        return TagValuesSelector.of(values);
      }
      if (ExpressionSelector.TYPE.equals(type)) {
        return ExpressionSelector.of(requiredTextField(parser, node, EXPRESSION));
      }
      throw JsonMappingException.from(
          parser, "Unsupported policy association selector type: " + type);
    }

    private static String requiredTextField(JsonParser parser, JsonNode node, String fieldName)
        throws JsonMappingException {
      JsonNode field = node == null ? null : node.get(fieldName);
      if (field == null || field.isNull() || !field.isTextual()) {
        throw JsonMappingException.from(
            parser, "Missing or invalid required selector field: " + fieldName);
      }
      return field.asText();
    }
  }
}
