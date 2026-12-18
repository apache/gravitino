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
package org.apache.gravitino.catalog.clickhouse;

import java.util.Arrays;
import java.util.Collections;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestClickHouseExpressionUtils {

  @Test
  void testStripEnclosingParentheses() {
    Assertions.assertNull(ClickHouseExpressionUtils.stripEnclosingParentheses(null));
    Assertions.assertEquals("", ClickHouseExpressionUtils.stripEnclosingParentheses("  "));
    Assertions.assertEquals("id", ClickHouseExpressionUtils.stripEnclosingParentheses("(id)"));
    Assertions.assertEquals("id", ClickHouseExpressionUtils.stripEnclosingParentheses(" ((id)) "));
    Assertions.assertEquals(
        "rand()", ClickHouseExpressionUtils.stripEnclosingParentheses("(rand())"));
    Assertions.assertEquals(
        "toString(a)", ClickHouseExpressionUtils.stripEnclosingParentheses("(toString(a))"));
    // A parenthesised list is unwrapped, for key and index lists.
    Assertions.assertEquals("a, b", ClickHouseExpressionUtils.stripEnclosingParentheses("(a, b)"));
    // Parentheses that do not enclose the whole expression are kept.
    Assertions.assertEquals(
        "(a) + (b)", ClickHouseExpressionUtils.stripEnclosingParentheses("(a) + (b)"));
    Assertions.assertEquals(
        "rand()", ClickHouseExpressionUtils.stripEnclosingParentheses("rand()"));
    // Parentheses inside quotes are not counted.
    Assertions.assertEquals(
        "concat(')', `a(`)",
        ClickHouseExpressionUtils.stripEnclosingParentheses("(concat(')', `a(`))"));
    Assertions.assertEquals("'('", ClickHouseExpressionUtils.stripEnclosingParentheses("('(')"));
    // Unbalanced input is returned trimmed, unchanged.
    Assertions.assertEquals("(a", ClickHouseExpressionUtils.stripEnclosingParentheses(" (a "));
  }

  @Test
  void testStripRedundantParenthesesKeepsTuples() {
    Assertions.assertEquals(
        "rand()", ClickHouseExpressionUtils.stripRedundantParentheses("(rand())"));
    Assertions.assertEquals("-1", ClickHouseExpressionUtils.stripRedundantParentheses("(-1)"));
    Assertions.assertEquals("'x'", ClickHouseExpressionUtils.stripRedundantParentheses("('x')"));
    Assertions.assertEquals(
        "a + 1", ClickHouseExpressionUtils.stripRedundantParentheses("(a + 1)"));
    Assertions.assertEquals(
        "(1, 2)", ClickHouseExpressionUtils.stripRedundantParentheses("(1, 2)"));
    Assertions.assertEquals(
        "(1, 2)", ClickHouseExpressionUtils.stripRedundantParentheses("((1, 2))"));
    Assertions.assertEquals("()", ClickHouseExpressionUtils.stripRedundantParentheses("()"));
    Assertions.assertEquals(
        "'a, b'", ClickHouseExpressionUtils.stripRedundantParentheses("('a, b')"));
  }

  @Test
  void testSplitTopLevel() {
    Assertions.assertEquals(Collections.emptyList(), ClickHouseExpressionUtils.splitTopLevel(null));
    Assertions.assertEquals(Collections.emptyList(), ClickHouseExpressionUtils.splitTopLevel(" "));
    Assertions.assertEquals(
        Arrays.asList("a", "toDate(b, 'UTC')", "[1, 2]", "'x,y'"),
        ClickHouseExpressionUtils.splitTopLevel("a, toDate(b, 'UTC'), [1, 2], 'x,y'"));
    Assertions.assertEquals(
        Arrays.asList("`a,b`", "c"), ClickHouseExpressionUtils.splitTopLevel("`a,b`, c"));
    Assertions.assertEquals(
        Arrays.asList("{'a': 1, 'b': 2}", "c"),
        ClickHouseExpressionUtils.splitTopLevel("{'a': 1, 'b': 2}, c"));
  }

  @Test
  void testUnquoteIdentifier() {
    Assertions.assertEquals("a-b", ClickHouseExpressionUtils.unquoteIdentifier(" `a-b` "));
    Assertions.assertEquals("x,y", ClickHouseExpressionUtils.unquoteIdentifier("`x,y`"));
    // ClickHouse reports the column a`b as `a\`b` and c\d as `c\\d`.
    Assertions.assertEquals("a`b", ClickHouseExpressionUtils.unquoteIdentifier("`a\\`b`"));
    Assertions.assertEquals("a`b", ClickHouseExpressionUtils.unquoteIdentifier("`a``b`"));
    Assertions.assertEquals("c\\d", ClickHouseExpressionUtils.unquoteIdentifier("`c\\\\d`"));
    Assertions.assertEquals(
        "n\nl\tt\0z", ClickHouseExpressionUtils.unquoteIdentifier("`n\\nl\\tt\\0z`"));
    Assertions.assertEquals("e'f", ClickHouseExpressionUtils.unquoteIdentifier("`e'f`"));
    Assertions.assertNull(ClickHouseExpressionUtils.unquoteIdentifier("`a-b` + `x-y`"));
    Assertions.assertNull(ClickHouseExpressionUtils.unquoteIdentifier("a"));
    Assertions.assertNull(ClickHouseExpressionUtils.unquoteIdentifier("`"));
    Assertions.assertNull(ClickHouseExpressionUtils.unquoteIdentifier(null));
  }

  @Test
  void testStripRedundantParenthesesKeepsBraceContent() {
    Assertions.assertEquals(
        "{'a': 1, 'b': 2}",
        ClickHouseExpressionUtils.stripRedundantParentheses("({'a': 1, 'b': 2})"));
  }
}
