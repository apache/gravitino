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
package org.apache.gravitino.maintenance.optimizer.recommender.handler;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link TriggerExprEvaluator}. */
public class TestTriggerExprEvaluator {

  @Test
  public void testLegacyCustomPrefixedExprAgainstUnprefixedMetrics() {
    Map<String, Object> rules = new HashMap<>();
    rules.put(TriggerExprEvaluator.TRIGGER_EXPR_KEY, "custom-data-file-mse >= 10");
    Assertions.assertTrue(TriggerExprEvaluator.evaluate(rules, Map.of("data-file-mse", 10L)));
    Assertions.assertFalse(TriggerExprEvaluator.evaluate(rules, Map.of("data-file-mse", 9L)));
  }

  @Test
  public void testUnprefixedExprAgainstLegacyCustomPrefixedMetrics() {
    Map<String, Object> rules = new HashMap<>();
    rules.put(TriggerExprEvaluator.TRIGGER_EXPR_KEY, "data-file-mse >= 10");
    Assertions.assertTrue(
        TriggerExprEvaluator.evaluate(rules, Map.of("custom-data-file-mse", 10L)));
    Assertions.assertFalse(
        TriggerExprEvaluator.evaluate(rules, Map.of("custom-data-file-mse", 9L)));
  }

  @Test
  public void testOriginalEntriesWinOverAliases() {
    Map<String, Object> context = new HashMap<>();
    context.put("data-file-mse", 1L);
    context.put("custom-data-file-mse", 2L);
    TriggerExprEvaluator.addLegacyCustomPrefixAliases(context);
    Assertions.assertEquals(1L, context.get("data-file-mse"));
    Assertions.assertEquals(2L, context.get("custom-data-file-mse"));
  }
}
