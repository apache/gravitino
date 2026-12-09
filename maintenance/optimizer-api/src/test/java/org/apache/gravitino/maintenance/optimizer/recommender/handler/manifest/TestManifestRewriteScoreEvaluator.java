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

import java.util.Map;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.policy.PolicyContents;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link ManifestRewriteScoreEvaluator}. */
public class TestManifestRewriteScoreEvaluator {

  @Test
  public void testDefaultScoreExprExamples() {
    IcebergRewriteManifestsContent content = PolicyContents.icebergRewriteManifests();
    Assertions.assertEquals(350L, score(content, 400L, 1048576L));
    Assertions.assertEquals(30L, score(content, 120L, 6291456L));
    Assertions.assertEquals(0L, score(content, 100L, 8388608L));
    Assertions.assertEquals(-501L, score(content, 501L, 16777216L));
  }

  private static long score(IcebergRewriteManifestsContent content, long count, long averageBytes) {
    return ManifestRewriteScoreEvaluator.score(
        content,
        Map.of(
            IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC,
            count,
            IcebergRewriteManifestsContent.AVG_MANIFEST_SIZE_METRIC,
            averageBytes));
  }
}
