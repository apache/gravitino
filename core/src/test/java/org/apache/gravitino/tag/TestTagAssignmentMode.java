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

package org.apache.gravitino.tag;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Tests reserved tag-property validation and the permanent multi-value opt-in. */
public class TestTagAssignmentMode {
  @Test
  void testModes() {
    Assertions.assertFalse(TagAssignmentMode.isMultiValue(null));
    Assertions.assertFalse(TagAssignmentMode.isMultiValue(Collections.emptyMap()));
    for (String value : new String[] {"true", "TRUE", "false", "FALSE"}) {
      Map<String, String> properties = Map.of(Tag.PROPERTY_MULTI_VALUE, value);
      TagAssignmentMode.validateProperties(properties);
      Assertions.assertEquals(
          Boolean.parseBoolean(value), TagAssignmentMode.isMultiValue(properties));
    }
    for (String value : new String[] {null, "", "yes", " true"}) {
      Map<String, String> properties = new HashMap<>();
      properties.put(Tag.PROPERTY_MULTI_VALUE, value);
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> TagAssignmentMode.validateProperties(properties));
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> TagAssignmentMode.validateChange(Collections.emptyMap(), properties));
    }
  }

  @Test
  void testPermanentOptInAndLegacyProperties() {
    Map<String, String> enabled = Map.of(Tag.PROPERTY_MULTI_VALUE, "true");
    TagAssignmentMode.validateChange(null, enabled);
    TagAssignmentMode.validateChange(Map.of(Tag.PROPERTY_MULTI_VALUE, "false"), enabled);
    TagAssignmentMode.validateChange(enabled, Map.of(Tag.PROPERTY_MULTI_VALUE, "TRUE"));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> TagAssignmentMode.validateChange(enabled, null));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> TagAssignmentMode.validateChange(enabled, Collections.emptyMap()));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> TagAssignmentMode.validateChange(enabled, Map.of(Tag.PROPERTY_MULTI_VALUE, "false")));
    Map<String, String> legacy = Map.of(Tag.PROPERTY_MULTI_VALUE, "legacy");
    TagAssignmentMode.validateChange(
        legacy, Map.of(Tag.PROPERTY_MULTI_VALUE, "legacy", "owner", "team"));
  }
}
