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

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestTagValue {

  @Test
  void testSharedValueValidation() {
    for (String invalid :
        new String[] {" value", "value ", "\tvalue", "value\n", "x".repeat(257)}) {
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> TagValue.validateValue(invalid));
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> TagChange.addAllowedValues(invalid));
    }
    Assertions.assertEquals("x".repeat(256), TagValue.of("tag", "x".repeat(256)).value().get());
    Assertions.assertNotEquals(TagValue.of("tag", "Value"), TagValue.of("tag", "value"));
    Assertions.assertEquals("two words", TagValue.of("tag", "two words").value().get());
  }

  @Test
  void testUnicodeWhitespaceValidation() {
    // The Python test uses the same code points, including nonbreaking space U+00A0.
    for (int codePoint :
        new int[] {
          0x0009, 0x000A, 0x000B, 0x000C, 0x000D, 0x001C, 0x001D, 0x001E, 0x001F, 0x0020,
          0x0085, 0x00A0, 0x1680, 0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006,
          0x2007, 0x2008, 0x2009, 0x200A, 0x2028, 0x2029, 0x202F, 0x205F, 0x3000
        }) {
      String whitespace = new String(Character.toChars(codePoint));
      for (String value :
          new String[] {whitespace, whitespace + "finance", "finance" + whitespace}) {
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> TagValue.validateValue(value));
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> TagChange.addAllowedValues(value));
      }
      String internal = "left" + whitespace + "right";
      Assertions.assertEquals(internal, TagValue.of("tag", internal).value().get());
    }
    Assertions.assertEquals("\u200Bfinance", TagValue.of("tag", "\u200Bfinance").value().get());
  }

  @Test
  void testAppendAllowedValuesDefensiveCopy() {
    String[] values = {"finance"};
    TagChange.AddAllowedValues change =
        (TagChange.AddAllowedValues) TagChange.addAllowedValues(values);
    values[0] = "risk";
    change.getValues()[0] = "changed";
    Assertions.assertArrayEquals(new String[] {"finance"}, change.getValues());
    Assertions.assertEquals(TagChange.addAllowedValues("finance"), change);
    Assertions.assertThrows(IllegalArgumentException.class, () -> TagChange.addAllowedValues());
  }

  @Test
  void testLegacyValuesCanBeRepresentedForReadsAndRemovals() {
    for (String value : new String[] {" finance", "risk ", "\u00A0audit", "x".repeat(257)}) {
      Assertions.assertEquals(value, TagValue.of("tag", value).value().orElseThrow());
      Assertions.assertThrows(IllegalArgumentException.class, () -> TagValue.validateValue(value));
    }
  }

  @Test
  void testValuedTagValue() {
    TagValue tagValue = TagValue.of("data_domain", "finance");

    Assertions.assertEquals("data_domain", tagValue.name());
    Assertions.assertEquals("finance", tagValue.value().get());
  }

  @Test
  void testNoValueTagValue() {
    TagValue tagValue = TagValue.noValue("pii");

    Assertions.assertEquals("pii", tagValue.name());
    Assertions.assertFalse(tagValue.value().isPresent());
  }

  @Test
  void testConstructorIsPrivate() {
    Constructor<?>[] constructors = TagValue.class.getDeclaredConstructors();

    Assertions.assertEquals(1, constructors.length);
    Assertions.assertTrue(Modifier.isPrivate(constructors[0].getModifiers()));
    Assertions.assertEquals(0, TagValue.class.getConstructors().length);
  }

  @Test
  void testNoJavaBeanAccessors() {
    Assertions.assertThrows(NoSuchMethodException.class, () -> TagValue.class.getMethod("getName"));
    Assertions.assertThrows(
        NoSuchMethodException.class, () -> TagValue.class.getMethod("setName", String.class));
    Assertions.assertThrows(
        NoSuchMethodException.class, () -> TagValue.class.getMethod("getValue"));
    Assertions.assertThrows(
        NoSuchMethodException.class, () -> TagValue.class.getMethod("setValue", String.class));
  }

  @Test
  void testRejectInvalidInput() {
    Assertions.assertThrows(IllegalArgumentException.class, () -> TagValue.of(null, "finance"));
    Assertions.assertThrows(IllegalArgumentException.class, () -> TagValue.of(" ", "finance"));
    Assertions.assertThrows(IllegalArgumentException.class, () -> TagValue.of("tag", null));
    Assertions.assertThrows(IllegalArgumentException.class, () -> TagValue.of("tag", " "));
    Assertions.assertThrows(IllegalArgumentException.class, () -> TagValue.noValue(" "));
  }

  @Test
  void testEqualsAndHashCode() {
    TagValue tagValue1 = TagValue.of("data_domain", "finance");
    TagValue tagValue2 = TagValue.of("data_domain", "finance");
    TagValue tagValue3 = TagValue.of("data_domain", "risk");
    TagValue tagValue4 = TagValue.noValue("data_domain");

    Assertions.assertEquals(tagValue1, tagValue2);
    Assertions.assertEquals(tagValue1.hashCode(), tagValue2.hashCode());
    Assertions.assertNotEquals(tagValue1, tagValue3);
    Assertions.assertNotEquals(tagValue1, tagValue4);
  }
}
