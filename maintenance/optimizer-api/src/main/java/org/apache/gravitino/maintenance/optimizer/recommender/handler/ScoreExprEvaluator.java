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

import com.google.common.base.Preconditions;
import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.maintenance.optimizer.recommender.util.ExpressionEvaluator;
import org.apache.gravitino.maintenance.optimizer.recommender.util.QLExpressionEvaluator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared QL evaluation of policy {@code score-expr} against sampled metrics.
 *
 * <p>Used by rewrite-manifests and other strategies that rank maintenance candidates with a numeric
 * score after the trigger expression passes.
 */
public final class ScoreExprEvaluator {

  private static final Logger LOG = LoggerFactory.getLogger(ScoreExprEvaluator.class);

  /** Rule key for the numeric score expression (same as policy content {@code SCORE_EXPR_KEY}). */
  public static final String SCORE_EXPR_KEY = "score-expr";

  private static final ExpressionEvaluator EVALUATOR = new QLExpressionEvaluator();

  private ScoreExprEvaluator() {}

  /**
   * Evaluates {@code score-expr} from a policy {@code rules()} map against sampled metrics.
   *
   * <p>Numeric rule values become QL bindings first; metric values overlay them. Missing or blank
   * {@code score-expr} evaluates as {@code 0}.
   *
   * @param rules policy rules (thresholds + {@code score-expr})
   * @param metricValues sampled metric name → value
   * @return maintenance priority score, or {@code 0} when evaluation fails
   */
  public static long evaluate(Map<String, Object> rules, Map<String, Object> metricValues) {
    Preconditions.checkNotNull(rules, "rules");
    Preconditions.checkNotNull(metricValues, "metricValues");

    Map<String, Object> context = new HashMap<>();
    rules.forEach(
        (key, value) -> {
          if (value == null) {
            return;
          }
          try {
            context.put(key, Long.parseLong(value.toString()));
          } catch (NumberFormatException ignored) {
            // Non-numeric rule values are not QL bindings.
          }
        });
    context.putAll(metricValues);

    Object scoreExpr = rules.get(SCORE_EXPR_KEY);
    String expression =
        scoreExpr == null || scoreExpr.toString().trim().isEmpty()
            ? "0"
            : scoreExpr.toString().trim();
    try {
      return EVALUATOR.evaluateLong(expression, context);
    } catch (RuntimeException e) {
      LOG.warn("Failed to evaluate score-expr '{}' with context {}: {}", expression, context, e);
      return 0L;
    }
  }
}
