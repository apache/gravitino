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
package org.apache.gravitino.maintenance.optimizer.recommender.handler.manifest;

import com.google.common.base.Preconditions;
import java.util.Map;
import org.apache.gravitino.maintenance.optimizer.recommender.handler.ScoreExprEvaluator;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;

/**
 * Rewrite-manifests-only {@code score-expr} evaluation against sampled metrics.
 *
 * <p>For the boolean gate use {@link ManifestRewriteTriggerEvaluator}. Shared QL evaluation lives
 * in {@link ScoreExprEvaluator}.
 */
public final class ManifestRewriteScoreEvaluator {

  private ManifestRewriteScoreEvaluator() {}

  /**
   * @param content rewrite-manifests policy content (provides numeric rules + score-expr)
   * @param metricValues sampled metric name → value
   * @return maintenance priority score
   */
  public static long score(
      IcebergRewriteManifestsContent content, Map<String, Object> metricValues) {
    Preconditions.checkNotNull(content, "content");
    return score(content.rules(), metricValues);
  }

  /**
   * Evaluates rewrite-manifests {@code score-expr} from a policy {@code rules()} map against
   * sampled metrics.
   *
   * @param rules rewrite-manifests policy rules (thresholds + {@code score-expr})
   * @param metricValues sampled metric name → value
   * @return maintenance priority score
   */
  public static long score(Map<String, Object> rules, Map<String, Object> metricValues) {
    return ScoreExprEvaluator.evaluate(rules, metricValues);
  }
}
