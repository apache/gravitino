/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.lance.common.ops.gravitino;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.lance.namespace.errors.InvalidInputException;

class TestObjectIdentifier {
  @Test
  void testRootAndLiteralDelimiters() {
    for (String delimiter : List.of("$", ".", "::")) {
      String regex = Pattern.quote(delimiter);
      assertEquals(0, ObjectIdentifier.of("", regex).levels());
      assertEquals(0, ObjectIdentifier.of(delimiter, regex).levels());
      List<String> levels = List.of("catalog", "schema", "table");
      assertEquals(
          levels, ObjectIdentifier.of(String.join(delimiter, levels), regex).listStyleId());
    }
  }

  @Test
  void testRejectEmptyDelimiterOrLevels() {
    assertThrows(InvalidInputException.class, () -> ObjectIdentifier.of("abc", Pattern.quote("")));
    for (String id : List.of("$cat$s$t", "cat$$s$t", "cat$s$$t", "cat$s$t$", "$$")) {
      assertThrows(
          InvalidInputException.class, () -> ObjectIdentifier.of(id, Pattern.quote("$")), id);
    }
  }
}
