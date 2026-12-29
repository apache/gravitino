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
package org.apache.gravitino.server.web.rest;

import com.google.common.collect.ImmutableMap;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.dto.policy.PolicyContentDTO;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestPolicyContentMask {

  @Test
  public void testMaskSensitiveJobAndUpdaterOptions() {
    PolicyContentDTO content =
        PolicyContentDTO.IcebergRewriteManifestsContentDTO.builder()
            .withManifestCountThreshold(10L)
            .withJobOptions(
                ImmutableMap.of(
                    "s3.secret-access-key", "super-secret", "spark.executor.memory", "1g"))
            .withUpdaterOptions(ImmutableMap.of("gravitino.token", "abc"))
            .build();

    PolicyContentDTO.IcebergRewriteManifestsContentDTO masked =
        (PolicyContentDTO.IcebergRewriteManifestsContentDTO)
            PolicyContentMask.maskForResponse(content);

    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, masked.jobOptions().get("s3.secret-access-key"));
    Assertions.assertEquals("1g", masked.jobOptions().get("spark.executor.memory"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, masked.updaterOptions().get("gravitino.token"));
    Assertions.assertFalse(masked.jobOptions().containsValue("super-secret"));
  }

  @Test
  public void testRejectMaskedPlaceholder() {
    PolicyContentDTO content =
        PolicyContentDTO.IcebergSnapshotExpirationContentDTO.builder()
            .withJobOptions(
                ImmutableMap.of("rest.auth.password", HiddenPropertyMaskUtils.MASKED_VALUE))
            .build();
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyContentMask.rejectMaskedPlaceholders(content));
    Assertions.assertTrue(exception.getMessage().contains("rest.auth.password"));
  }
}
