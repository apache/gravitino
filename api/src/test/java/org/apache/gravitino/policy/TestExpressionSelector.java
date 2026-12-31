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

public class TestExpressionSelector {

  @Test
  public void testFactoryPreservesExpression() {
    String expr = "has_tag_value('classification', 'pii') AND has_tag_value('domain', 'finance')";
    ExpressionSelector selector = ExpressionSelector.of(expr);
    Assertions.assertEquals(ExpressionSelector.TYPE, selector.type());
    Assertions.assertEquals("EXPRESSION", selector.type());
    Assertions.assertEquals(expr, selector.expression());
    Assertions.assertEquals(ExpressionSelector.of(expr), selector);
    Assertions.assertEquals(ExpressionSelector.of(expr).hashCode(), selector.hashCode());
    Assertions.assertNotEquals(ExpressionSelector.of("has_tag('classification')"), selector);
  }

  @Test
  public void testRejectsBlankExpression() {
    Assertions.assertThrows(IllegalArgumentException.class, () -> ExpressionSelector.of(null));
    Assertions.assertThrows(IllegalArgumentException.class, () -> ExpressionSelector.of(""));
    Assertions.assertThrows(IllegalArgumentException.class, () -> ExpressionSelector.of("   \t\n"));
  }
}
