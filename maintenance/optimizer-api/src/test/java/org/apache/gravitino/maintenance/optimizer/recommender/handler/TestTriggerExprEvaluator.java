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
import org.apache.gravitino.maintenance.optimizer.common.BuiltInMetricNames;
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
    BuiltInMetricNames.addLegacyAliases(context);
    Assertions.assertEquals(1L, context.get("data-file-mse"));
    Assertions.assertEquals(2L, context.get("custom-data-file-mse"));
  }

  @Test
  public void testUnrelatedUserDefinedNamesAreNotAliased() {
    Map<String, Object> context = new HashMap<>();
    context.put("custom-column-count", 5L);
    context.put("column_count", 3L);
    context.put("storage", 1L);
    context.put("custom-storage", 2L);
    BuiltInMetricNames.addLegacyAliases(context);
    // No column-count alias may appear: it would normalize to the column_count metadata variable.
    Assertions.assertFalse(context.containsKey("column-count"));
    Assertions.assertEquals(4, context.size());
    Assertions.assertEquals(5L, context.get("custom-column-count"));
    Assertions.assertEquals(3L, context.get("column_count"));
    Assertions.assertEquals(1L, context.get("storage"));
    Assertions.assertEquals(2L, context.get("custom-storage"));
  }

  @Test
  public void testAliasSkippedOnNormalizedIdentifierCollision() {
    Map<String, Object> context = new HashMap<>();
    context.put("data_file_mse", 7L);
    context.put("custom-data-file-mse", 10L);
    BuiltInMetricNames.addLegacyAliases(context);
    Assertions.assertFalse(context.containsKey("data-file-mse"));
    Assertions.assertEquals(7L, context.get("data_file_mse"));
    Assertions.assertEquals(10L, context.get("custom-data-file-mse"));
  }
}
