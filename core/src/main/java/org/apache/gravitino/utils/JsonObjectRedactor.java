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
package org.apache.gravitino.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;
import java.util.function.BiPredicate;
import org.apache.gravitino.json.JsonUtils;

/** Strict JSON object redaction shared by metadata masking and audit logging. */
public final class JsonObjectRedactor {
  // Reject ambiguous maps so a duplicate or trailing field cannot escape inspection.
  private static final ObjectMapper MAPPER =
      JsonUtils.anyFieldMapper()
          .copy()
          .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

  private JsonObjectRedactor() {}

  /**
   * Redacts matching fields throughout one JSON object, including objects nested in arrays.
   *
   * @param value serialized JSON object
   * @param sensitive predicate receiving each field name and its value
   * @param replacement text to substitute for the entire value of a matching field
   * @return redacted JSON, preserving the original string if nothing changed
   * @throws JsonProcessingException if parsing or serialization fails
   * @throws IllegalArgumentException if the root is not an object
   */
  public static String redact(
      String value, BiPredicate<String, JsonNode> sensitive, String replacement)
      throws JsonProcessingException {
    JsonNode root = MAPPER.readTree(value);
    if (!root.isObject()) {
      throw new IllegalArgumentException("Expected a JSON object");
    }
    return redactFields(root, sensitive, replacement) ? MAPPER.writeValueAsString(root) : value;
  }

  private static boolean redactFields(
      JsonNode node, BiPredicate<String, JsonNode> sensitive, String replacement) {
    boolean changed = false;
    if (node instanceof ObjectNode object) {
      for (Map.Entry<String, JsonNode> field : object.properties()) {
        if (sensitive.test(field.getKey(), field.getValue())) {
          object.put(field.getKey(), replacement);
          changed = true;
        } else {
          changed |= redactFields(field.getValue(), sensitive, replacement);
        }
      }
    } else if (node.isArray()) {
      for (JsonNode element : node) {
        changed |= redactFields(element, sensitive, replacement);
      }
    }
    return changed;
  }
}
