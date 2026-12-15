/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package org.apache.gravitino.gcs.credential;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.auth.oauth2.UserCredentials;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.credential.config.GCSCredentialConfig;
import org.apache.gravitino.storage.GCSProperties;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestGCSTokenProvider {

  @Test
  void testSourceCredentials(@TempDir Path dir) throws IOException {
    Path file = dir.resolve("credentials.json");
    Files.write(
        file,
        ("{\"type\":\"authorized_user\",\"client_id\":\"test-client\","
                + "\"client_secret\":\"test-secret\",\"refresh_token\":\"test-refresh\"}")
            .getBytes(StandardCharsets.UTF_8));
    Map<String, String> properties = new HashMap<>();
    properties.put(GCSProperties.GRAVITINO_GCS_SERVICE_ACCOUNT_FILE, file.toString());
    GoogleCredentials base =
        GCSTokenGenerator.getSourceCredentials(new GCSCredentialConfig(properties));
    Assertions.assertInstanceOf(UserCredentials.class, base);

    String target = "data@example.iam.gserviceaccount.com";
    properties.put(GCSProperties.GRAVITINO_GCS_IMPERSONATE_SERVICE_ACCOUNT, target);
    GoogleCredentials impersonated =
        GCSTokenGenerator.getSourceCredentials(new GCSCredentialConfig(properties));
    Assertions.assertEquals(
        ImpersonatedCredentials.create(
            base,
            target,
            Collections.emptyList(),
            Collections.singletonList("https://www.googleapis.com/auth/cloud-platform"),
            3600),
        impersonated);

    properties.put(GCSProperties.GRAVITINO_GCS_IMPERSONATE_SERVICE_ACCOUNT, " ");
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> GCSTokenGenerator.getSourceCredentials(new GCSCredentialConfig(properties)));
  }

  @Test
  void testGetAllResources() {
    Map<String, List<String>> checkResults =
        ImmutableMap.<String, List<String>>builder()
            .put("a/b", Arrays.asList("a", "a/", "a/b"))
            .put("a/b/", Arrays.asList("a", "a/", "a/b"))
            .put("a/b/c", Arrays.asList("a", "a/", "a/b", "a/b/", "a/b/c"))
            .put("a/b/c/", Arrays.asList("a", "a/", "a/b", "a/b/", "a/b/c"))
            .put("a", Arrays.asList("a"))
            .put("a/", Arrays.asList("a"))
            .put("", Arrays.asList(""))
            .put("/", Arrays.asList(""))
            .build();

    checkResults.forEach(
        (key, value) -> {
          List<String> parentResources = GCSTokenGenerator.getAllResources(key);
          Assertions.assertArrayEquals(value.toArray(), parentResources.toArray());
        });
  }

  @Test
  void testNormalizePath() {
    Map<String, String> checkResults =
        ImmutableMap.of(
            "/a/b/", "a/b/",
            "/a/b", "a/b/",
            "a/b", "a/b/",
            "a/b/", "a/b/",
            "/", "",
            "", "");

    checkResults.forEach(
        (k, v) -> {
          String normalizedPath = GCSTokenGenerator.normalizeUriPath(k);
          Assertions.assertEquals(v, normalizedPath);
        });
  }
}
