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

import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.DownscopedCredentials;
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
import org.apache.gravitino.credential.GCSTokenCredential;
import org.apache.gravitino.credential.PathBasedCredentialContext;
import org.apache.gravitino.credential.config.GCSCredentialConfig;
import org.apache.gravitino.storage.GCSProperties;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestGCSTokenProvider {

  private static final String TARGET = "data@example.iam.gserviceaccount.com";

  @ParameterizedTest
  @CsvSource({"false,200,base-token", "true,200,target-token", "true,403,denied"})
  void testProviderTokenExchange(boolean impersonate, int iamStatus, String expectedSubject)
      throws IOException {
    GoogleCredentials base = GoogleCredentials.create(new AccessToken("base-token", null));
    MockHttpTransport iam =
        transport(
            iamStatus,
            iamStatus == 403
                ? "{\"error\":{\"code\":403,\"message\":\"Permission denied\"}}"
                : "{\"accessToken\":\"target-token\",\"expireTime\":\"2099-01-01T00:00:00Z\"}");
    MockHttpTransport sts =
        transport(
            200,
            "{\"access_token\":\"scoped-token\",\"expires_in\":3600,\"token_type\":\"Bearer\","
                + "\"issued_token_type\":\"urn:ietf:params:oauth:token-type:access_token\"}");
    ImpersonatedCredentials.Builder iamBuilder =
        ImpersonatedCredentials.newBuilder().setHttpTransportFactory(() -> iam);
    DownscopedCredentials.Builder stsBuilder =
        DownscopedCredentials.newBuilder().setHttpTransportFactory(() -> sts);

    try (MockedStatic<GoogleCredentials> adc = Mockito.mockStatic(GoogleCredentials.class);
        MockedStatic<ImpersonatedCredentials> impersonation =
            Mockito.mockStatic(ImpersonatedCredentials.class, Mockito.CALLS_REAL_METHODS);
        MockedStatic<DownscopedCredentials> downscoping =
            Mockito.mockStatic(DownscopedCredentials.class);
        GCSTokenProvider provider = new GCSTokenProvider()) {
      adc.when(GoogleCredentials::getApplicationDefault).thenReturn(base);
      // Keep both real Google credential implementations and replace only their HTTP transports.
      impersonation.when(ImpersonatedCredentials::newBuilder).thenReturn(iamBuilder);
      downscoping.when(DownscopedCredentials::newBuilder).thenReturn(stsBuilder);
      provider.initialize(
          impersonate
              ? ImmutableMap.of(GCSProperties.GRAVITINO_GCS_IMPERSONATE_SERVICE_ACCOUNT, TARGET)
              : ImmutableMap.of());
      PathBasedCredentialContext context =
          new PathBasedCredentialContext(
              "user", Collections.emptySet(), Collections.singleton("gs://bucket/table/"));
      if (iamStatus == 403) {
        Assertions.assertThrows(RuntimeException.class, () -> provider.getCredential(context));
        Assertions.assertNull(
            sts.getLowLevelHttpRequest(), "IAM denial must stop before downscoping");
      } else {
        GCSTokenCredential token = (GCSTokenCredential) provider.getCredential(context);
        Assertions.assertEquals("scoped-token", token.token());
        Assertions.assertTrue(
            sts.getLowLevelHttpRequest()
                .getContentAsString()
                .contains("subject_token=" + expectedSubject));
      }
      if (impersonate) {
        Assertions.assertEquals(
            "Bearer base-token", iam.getLowLevelHttpRequest().getFirstHeaderValue("Authorization"));
      } else {
        Assertions.assertNull(iam.getLowLevelHttpRequest());
      }
    }
  }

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

    properties.put(GCSProperties.GRAVITINO_GCS_IMPERSONATE_SERVICE_ACCOUNT, TARGET);
    GoogleCredentials impersonated =
        GCSTokenGenerator.getSourceCredentials(new GCSCredentialConfig(properties));
    Assertions.assertEquals(
        ImpersonatedCredentials.create(
            base,
            TARGET,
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

  private static MockHttpTransport transport(int status, String body) {
    return new MockHttpTransport.Builder()
        .setLowLevelHttpResponse(
            new MockLowLevelHttpResponse()
                .setStatusCode(status)
                .setContentType("application/json")
                .setContent(body))
        .build();
  }
}
