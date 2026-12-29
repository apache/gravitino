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
package org.apache.gravitino.policy.selector;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestPolicySelectorExpression {

  @Test
  public void testHasTagAndHasTagValueSemantics() {
    PolicySelectorExpression hasDomain = PolicySelectorExpression.parse("has_tag('domain')");
    PolicySelectorExpression isFinance =
        PolicySelectorExpression.parse("has_tag_value('domain', 'finance')");

    Assertions.assertEquals(Set.of("domain"), hasDomain.referencedTags());
    Assertions.assertTrue(hasDomain.referencedTagValues().isEmpty());
    Assertions.assertEquals(Set.of("domain"), isFinance.referencedTags());
    Assertions.assertEquals(Map.of("domain", Set.of("finance")), isFinance.referencedTagValues());

    // Absent tag
    Map<String, Set<String>> absent = Collections.emptyMap();
    Assertions.assertFalse(hasDomain.evaluate(absent));
    Assertions.assertFalse(isFinance.evaluate(absent));

    // Valueless assignment []
    Map<String, Set<String>> emptyValues = Map.of("domain", Collections.emptySet());
    Assertions.assertTrue(hasDomain.evaluate(emptyValues));
    Assertions.assertFalse(isFinance.evaluate(emptyValues));

    // Multi-valued assignment ["finance", "risk"]
    Map<String, Set<String>> financeAndRisk = Map.of("domain", Set.of("finance", "risk"));
    Assertions.assertTrue(hasDomain.evaluate(financeAndRisk));
    Assertions.assertTrue(isFinance.evaluate(financeAndRisk));

    // Case-sensitive value matching
    Map<String, Set<String>> upperCase = Map.of("domain", Set.of("Finance"));
    Assertions.assertTrue(hasDomain.evaluate(upperCase));
    Assertions.assertFalse(isFinance.evaluate(upperCase));
  }

  @Test
  public void testPrecedenceAndParentheses() {
    // AND binds tighter than OR: A OR (B AND C)
    PolicySelectorExpression expr =
        PolicySelectorExpression.parse("has_tag('a') OR has_tag('b') AND has_tag('c')");
    Assertions.assertTrue(expr.evaluate(Map.of("a", Set.of())));
    Assertions.assertFalse(expr.evaluate(Map.of("b", Set.of())));
    Assertions.assertTrue(expr.evaluate(Map.of("b", Set.of(), "c", Set.of())));

    // Parentheses override precedence: (A OR B) AND C
    PolicySelectorExpression grouped =
        PolicySelectorExpression.parse("(has_tag('a') OR has_tag('b')) AND has_tag('c')");
    Assertions.assertFalse(grouped.evaluate(Map.of("a", Set.of())));
    Assertions.assertTrue(grouped.evaluate(Map.of("a", Set.of(), "c", Set.of())));
    Assertions.assertTrue(grouped.evaluate(Map.of("b", Set.of(), "c", Set.of())));
  }

  @Test
  public void testCaseInsensitiveKeywordsAndEscapedSingleQuotes() {
    PolicySelectorExpression expr =
        PolicySelectorExpression.parse(
            "HAS_TAG_VALUE('owner', 'O''Brien') and (Has_Tag('pii') or has_tag_value('domain', 'finance'))");

    Assertions.assertEquals(List.of("owner", "pii", "domain"), List.copyOf(expr.referencedTags()));
    Assertions.assertEquals(Set.of("O'Brien"), expr.referencedTagValues().get("owner"));
    Assertions.assertEquals(Set.of("finance"), expr.referencedTagValues().get("domain"));

    Assertions.assertTrue(
        expr.evaluate(Map.of("owner", Set.of("O'Brien"), "pii", Collections.emptySet())));
    Assertions.assertTrue(
        expr.evaluate(Map.of("owner", Set.of("O'Brien"), "domain", Set.of("finance"))));
    Assertions.assertFalse(
        expr.evaluate(Map.of("owner", Set.of("OBrien"), "pii", Collections.emptySet())));
  }

  @Test
  public void testWhitespaceRules() {
    PolicySelectorExpression compact =
        PolicySelectorExpression.parse("(has_tag('a'))AND(has_tag_value('b','x'))OR(has_tag('c'))");
    Assertions.assertTrue(compact.evaluate(Map.of("a", Set.of(), "b", Set.of("x"))));
    Assertions.assertTrue(compact.evaluate(Map.of("c", Set.of())));
    Assertions.assertFalse(compact.evaluate(Map.of("a", Set.of())));

    // Adjacent words without whitespace must be rejected
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> PolicySelectorExpression.parse("has_tag('a') ANDhas_tag('b')"));
  }

  @Test
  public void testShortCircuitEvaluation() {
    AtomicInteger lookups = new AtomicInteger();
    Map<String, Set<String>> countingMap =
        new LinkedHashMap<>() {
          @Override
          public boolean containsKey(Object key) {
            lookups.incrementAndGet();
            return super.containsKey(key);
          }
        };
    countingMap.put("a", Set.of());

    PolicySelectorExpression orExpr =
        PolicySelectorExpression.parse("has_tag('a') OR has_tag('b')");
    Assertions.assertTrue(orExpr.evaluate(countingMap));
    Assertions.assertEquals(1, lookups.get());

    lookups.set(0);
    PolicySelectorExpression andExpr =
        PolicySelectorExpression.parse("has_tag('missing') AND has_tag('a')");
    Assertions.assertFalse(andExpr.evaluate(countingMap));
    Assertions.assertEquals(1, lookups.get());
  }

  @Test
  public void testRejectsNotOperatorInV1() {
    for (String expr :
        new String[] {
          "NOT has_tag('exempt')",
          "not has_tag('exempt')",
          "has_tag('pii') AND NOT has_tag('exempt')",
          "NOT (has_tag('a') OR has_tag('b'))"
        }) {
      IllegalArgumentException error =
          Assertions.assertThrows(
              IllegalArgumentException.class, () -> PolicySelectorExpression.parse(expr));
      Assertions.assertTrue(error.getMessage().contains("NOT"), error.getMessage());
    }
  }

  @Test
  public void testValidateForWriteChecksTagValues() {
    PolicySelectorExpression.validateForWrite(
        "has_tag_value('classification', 'pii') AND has_tag('domain')");
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> PolicySelectorExpression.validateForWrite("has_tag_value('domain', 'finance ')"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            PolicySelectorExpression.validateForWrite(
                "has_tag_value('domain', '" + "x".repeat(257) + "')"));
  }

  @Test
  public void testRejectsInvalidSyntax() {
    String[] invalidExpressions = {
      null,
      "",
      "   ",
      "()",
      "has_tag()",
      "has_tag('')",
      "has_tag('   ')",
      "has_tag('a', 'b')",
      "has_tag_value('a')",
      "has_tag_value('a', '')",
      "has_tag_value('a', '  ')",
      "has_tag_value('a', 'b', 'c')",
      "has_tag(\"a\")",
      "has_tag('unterminated)",
      "has_tag('a') AND",
      "AND has_tag('a')",
      "has_tag('a') OR",
      "has_tag('a') has_tag('b')",
      "(has_tag('a')",
      "has_tag('a'))",
      "unknown_fn('a')",
      "has_tag('a') && has_tag('b')",
      "has_tag('a') || has_tag('b')",
      "has_tag('a') = 'b'"
    };
    for (String invalid : invalidExpressions) {
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> PolicySelectorExpression.parse(invalid),
          "Expected rejection for: " + invalid);
    }
  }

  @Test
  public void testRejectsExceedingLimits() {
    String tooLong =
        "has_tag('" + "a".repeat(PolicySelectorExpression.MAX_EXPRESSION_LENGTH) + "')";
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> PolicySelectorExpression.parse(tooLong));

    String tooDeep =
        "(".repeat(PolicySelectorExpression.MAX_DEPTH + 1)
            + "has_tag('a')"
            + ")".repeat(PolicySelectorExpression.MAX_DEPTH + 1);
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> PolicySelectorExpression.parse(tooDeep));

    StringBuilder tooManyPredicates = new StringBuilder("has_tag('t0')");
    for (int i = 1; i <= PolicySelectorExpression.MAX_PREDICATES; i++) {
      tooManyPredicates.append(" OR has_tag('t").append(i).append("')");
    }
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> PolicySelectorExpression.parse(tooManyPredicates.toString()));
  }
}
