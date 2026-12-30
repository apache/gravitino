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
package org.apache.gravitino.policy;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Tests named-values selector identity, input validation, and defensive copies. */
public class TestTagValuesSelector {
  @Test
  void testDistinctImmutableValues() {
    String[] input = {"finance", "risk", "finance", "Finance"};
    TagValuesSelector selector = TagValuesSelector.of(input);
    input[0] = "changed";
    Assertions.assertEquals("TAG_VALUES", selector.type());
    Assertions.assertArrayEquals(new String[] {"finance", "risk", "Finance"}, selector.values());
    selector.values()[0] = "changed";
    Assertions.assertEquals("finance", selector.values()[0]);
    Assertions.assertEquals(selector, TagValuesSelector.of("Finance", "risk", "finance"));
    Assertions.assertEquals(
        selector.hashCode(), TagValuesSelector.of("risk", "finance", "Finance").hashCode());
    Assertions.assertTrue(selector.contains("finance"));
    Assertions.assertFalse(selector.contains("FINANCE"));
    Assertions.assertFalse(selector.contains("missing"));
    Assertions.assertNotEquals(selector, TagValuesSelector.of("finance"));
    Assertions.assertNotEquals(selector, TagValueSelector.of("finance"));
  }

  @Test
  void testInvalidStructureAndLegacyValues() {
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> TagValuesSelector.of((String[]) null));
    Assertions.assertThrows(IllegalArgumentException.class, TagValuesSelector::of);
    for (String value : new String[] {null, "", " "}) {
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> TagValuesSelector.of("finance", value));
    }
    Assertions.assertArrayEquals(
        new String[] {" finance", "x".repeat(257)},
        TagValuesSelector.of(" finance", "x".repeat(257)).values());
  }
}
