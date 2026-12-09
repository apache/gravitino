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
package org.apache.gravitino.dto.policy;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.gravitino.dto.requests.PolicyTagAddRequest;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.json.PolicyAssociationSelectorSerde;
import org.apache.gravitino.policy.TagValuesSelector;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Tests DTO and persisted selector compatibility for named-values rules. */
public class TestTagValuesSelectorDTO {
  private final ObjectMapper mapper = JsonUtils.anyFieldMapper();

  @Test
  void testStoredFieldCombinationRetainsLegacyReadBehavior() {
    String legacy = "{\"type\":\"TAG_VALUES\",\"value\":\"west\",\"values\":[\"east\"]}";
    Assertions.assertEquals(
        TagValuesSelector.of("east"), PolicyAssociationSelectorSerde.deserialize(legacy));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> PolicyAssociationSelectorSerde.deserializeForWrite(legacy));
  }

  @Test
  void testRoundTrips() throws Exception {
    TagValuesSelector selector = TagValuesSelector.of("finance", "risk", "finance");
    PolicyAssociationSelectorDTO dto = PolicyAssociationSelectorDTO.fromSelector(selector);
    String json = mapper.writeValueAsString(dto);
    Assertions.assertEquals("{\"type\":\"TAG_VALUES\",\"values\":[\"finance\",\"risk\"]}", json);
    PolicyAssociationSelectorDTO restored =
        mapper.readValue(json, PolicyAssociationSelectorDTO.class);
    new PolicyTagAddRequest(restored).validate();
    Assertions.assertEquals(selector, restored.toSelector());
    Assertions.assertEquals(
        selector,
        PolicyAssociationSelectorSerde.deserialize(
            PolicyAssociationSelectorSerde.serialize(selector)));
  }

  @Test
  void testInvalidStructures() {
    for (PolicyAssociationSelectorDTO dto :
        new PolicyAssociationSelectorDTO[] {
          new PolicyAssociationSelectorDTO("TAG_VALUES", null),
          new PolicyAssociationSelectorDTO("TAG_VALUES", null, new String[0]),
          new PolicyAssociationSelectorDTO("TAG_VALUES", null, new String[] {null}),
          new PolicyAssociationSelectorDTO("TAG_VALUES", null, new String[] {" "}),
          new PolicyAssociationSelectorDTO("TAG_VALUES", "finance", new String[] {"risk"}),
          new PolicyAssociationSelectorDTO("TAG_VALUE", "finance", new String[] {"risk"}),
          new PolicyAssociationSelectorDTO("ALL_VALUES", null, new String[] {"risk"})
        }) {
      Assertions.assertThrows(IllegalArgumentException.class, dto::validate);
    }
    for (String values : new String[] {"null", "[]", "[null]", "[1]", "\"finance\""}) {
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () ->
              PolicyAssociationSelectorSerde.deserialize(
                  "{\"type\":\"TAG_VALUES\",\"values\":" + values + "}"));
    }
  }

  @Test
  void testWriteValidationDoesNotBreakReads() throws Exception {
    for (String value : new String[] {" finance", "finance ", "x".repeat(257), "😀".repeat(129)}) {
      TagValuesSelector selector = TagValuesSelector.of("risk", value);
      PolicyAssociationSelectorDTO dto = PolicyAssociationSelectorDTO.fromSelector(selector);
      dto.validate();
      Assertions.assertEquals(
          selector,
          mapper
              .readValue(mapper.writeValueAsString(dto), PolicyAssociationSelectorDTO.class)
              .toSelector());
      Assertions.assertEquals(
          selector,
          PolicyAssociationSelectorSerde.deserialize(
              PolicyAssociationSelectorSerde.serialize(selector)));
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> new PolicyTagAddRequest(dto).validate());
    }
  }
}
