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
import com.google.auth.credentialaccessboundary.ClientSideCredentialAccessBoundaryFactory;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.CredentialAccessBoundary;
import com.google.auth.oauth2.CredentialAccessBoundary.AccessBoundaryRule;
import com.google.auth.oauth2.DownscopedCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.auth.oauth2.UserCredentials;
import com.google.common.collect.ImmutableMap;
import com.google.crypto.tink.InsecureSecretKeyAccess;
import com.google.crypto.tink.KeysetHandle;
import com.google.crypto.tink.TinkProtoKeysetFormat;
import com.google.crypto.tink.aead.AeadConfig;
import com.google.crypto.tink.aead.PredefinedAeadParameters;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.gravitino.credential.GCSTokenCredential;
import org.apache.gravitino.credential.PathBasedCredentialContext;
import org.apache.gravitino.credential.config.GCSCredentialConfig;
import org.apache.gravitino.storage.GCSProperties;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestGCSTokenProvider {

  private static final String TARGET = "data@example.iam.gserviceaccount.com";

  @ParameterizedTest
  @CsvSource({"false,200,base-token", "true,200,target-token", "true,403,denied"})
  void testProviderTokenExchange(boolean impersonate, int iamStatus, String expectedSubject)
      throws Exception {
    GoogleCredentials base = GoogleCredentials.create(new AccessToken("base-token", null));
    MockHttpTransport iam =
        transport(
            iamStatus,
            iamStatus == 403
                ? "{\"error\":{\"code\":403,\"message\":\"Permission denied\"}}"
                : "{\"accessToken\":\"target-token\",\"expireTime\":\"2099-01-01T00:00:00Z\"}");
    MockHttpTransport sts =
        impersonate
            ? intermediateToken("intermediate")
            : transport(
                200,
                "{\"access_token\":\"scoped-token\",\"expires_in\":3600,\"token_type\":\"Bearer\","
                    + "\"issued_token_type\":\"urn:ietf:params:oauth:token-type:access_token\"}");
    ImpersonatedCredentials.Builder iamBuilder =
        ImpersonatedCredentials.newBuilder().setHttpTransportFactory(() -> iam);
    DownscopedCredentials.Builder stsBuilder =
        DownscopedCredentials.newBuilder().setHttpTransportFactory(() -> sts);

    ClientSideCredentialAccessBoundaryFactory.Builder cabBuilder =
        ClientSideCredentialAccessBoundaryFactory.newBuilder().setHttpTransportFactory(() -> sts);
    try (MockedStatic<ClientSideCredentialAccessBoundaryFactory> cab =
            Mockito.mockStatic(
                ClientSideCredentialAccessBoundaryFactory.class, Mockito.CALLS_REAL_METHODS);
        MockedStatic<GoogleCredentials> adc = Mockito.mockStatic(GoogleCredentials.class);
        MockedStatic<ImpersonatedCredentials> impersonation =
            Mockito.mockStatic(ImpersonatedCredentials.class, Mockito.CALLS_REAL_METHODS);
        MockedStatic<DownscopedCredentials> downscoping =
            Mockito.mockStatic(DownscopedCredentials.class);
        GCSTokenProvider provider = new GCSTokenProvider()) {
      cab.when(ClientSideCredentialAccessBoundaryFactory::newBuilder).thenReturn(cabBuilder);
      adc.when(GoogleCredentials::getApplicationDefault).thenReturn(base);
      // Keep the real Google credential implementations and replace only their HTTP transports.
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
        if (impersonate) {
          Assertions.assertTrue(token.token().startsWith("intermediate."));
          downscoping.verifyNoInteractions();
        } else {
          Assertions.assertEquals("scoped-token", token.token());
          cab.verifyNoInteractions();
        }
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

  @ParameterizedTest
  @ValueSource(classes = {ServiceAccountCredentials.class, ComputeEngineCredentials.class})
  void testReuseAndRefreshAcrossUsersAndPaths(Class<? extends GoogleCredentials> type)
      throws Exception {
    GoogleCredentials source = Mockito.mock(type);
    Mockito.when(source.createScoped(Mockito.anyString())).thenReturn(source);
    Mockito.when(source.getUniverseDomain()).thenReturn("googleapis.com");
    Mockito.when(source.getAccessToken()).thenReturn(new AccessToken("source", null));
    AtomicLong clock = new AtomicLong(System.currentTimeMillis());
    AtomicInteger exchanges = new AtomicInteger();
    MockHttpTransport first = intermediateToken("first");
    MockHttpTransport second = intermediateToken("second");
    ClientSideCredentialAccessBoundaryFactory.Builder builder =
        ClientSideCredentialAccessBoundaryFactory.newBuilder()
            .setClock(clock::get)
            .setHttpTransportFactory(() -> exchanges.incrementAndGet() == 1 ? first : second);

    try (MockedStatic<GoogleCredentials> adc = Mockito.mockStatic(GoogleCredentials.class);
        MockedStatic<ClientSideCredentialAccessBoundaryFactory> cab =
            Mockito.mockStatic(
                ClientSideCredentialAccessBoundaryFactory.class, Mockito.CALLS_REAL_METHODS);
        GCSTokenGenerator generator = new GCSTokenGenerator()) {
      adc.when(GoogleCredentials::getApplicationDefault).thenReturn(source);
      cab.when(ClientSideCredentialAccessBoundaryFactory::newBuilder).thenReturn(builder);
      generator.initialize(Collections.emptyMap());

      PathBasedCredentialContext read =
          new PathBasedCredentialContext(
              "alice", Collections.emptySet(), Collections.singleton("gs://bucket/db/a"));
      GCSTokenCredential a = generator.generate(read);
      GCSTokenCredential samePath =
          generator.generate(
              new PathBasedCredentialContext("bob", read.getWritePaths(), read.getReadPaths()));
      Assertions.assertNotEquals(a.token(), samePath.token());
      GCSTokenCredential b =
          generator.generate(
              new PathBasedCredentialContext(
                  "bob", Collections.singleton("gs://bucket/db/b"), Collections.emptySet()));
      Assertions.assertTrue(a.token().startsWith("first."));
      Assertions.assertTrue(b.token().startsWith("first."));
      Assertions.assertNotEquals(a.token(), b.token());
      Assertions.assertEquals(a.expireTimeInMs(), b.expireTimeInMs());
      Assertions.assertEquals(1, exchanges.get());
      Assertions.assertTrue(
          first
              .getLowLevelHttpRequest()
              .getContentAsString()
              .contains("access_boundary_intermediary_token"));

      clock.set(a.expireTimeInMs());
      Assertions.assertTrue(generator.generate(read).token().startsWith("second."));
      Assertions.assertEquals(2, exchanges.get());
      Mockito.verify(source, Mockito.times(2)).refresh();
      cab.verify(ClientSideCredentialAccessBoundaryFactory::newBuilder);
    }
  }

  @Test
  void testClientSideAccessBoundary() throws Exception {
    UserCredentials source = Mockito.mock(UserCredentials.class);
    Mockito.when(source.createScoped(Mockito.anyString())).thenReturn(source);
    Mockito.when(source.getRefreshToken()).thenReturn("refresh");
    ClientSideCredentialAccessBoundaryFactory factory =
        Mockito.mock(ClientSideCredentialAccessBoundaryFactory.class);
    ClientSideCredentialAccessBoundaryFactory.Builder builder =
        Mockito.mock(ClientSideCredentialAccessBoundaryFactory.Builder.class, Mockito.RETURNS_SELF);
    Mockito.when(builder.build()).thenReturn(factory);
    GeneralSecurityException failure = new GeneralSecurityException("Failed to encrypt");
    Mockito.when(factory.generateToken(Mockito.any())).thenThrow(failure);
    try (MockedStatic<GoogleCredentials> adc = Mockito.mockStatic(GoogleCredentials.class);
        MockedStatic<ClientSideCredentialAccessBoundaryFactory> cab =
            Mockito.mockStatic(
                ClientSideCredentialAccessBoundaryFactory.class, Mockito.CALLS_REAL_METHODS);
        GCSTokenGenerator generator = new GCSTokenGenerator()) {
      adc.when(GoogleCredentials::getApplicationDefault).thenReturn(source);
      cab.when(ClientSideCredentialAccessBoundaryFactory::newBuilder).thenReturn(builder);
      generator.initialize(Collections.emptyMap());
      PathBasedCredentialContext context =
          new PathBasedCredentialContext(
              "user",
              Collections.singleton("gs://bucket/db/write"),
              Collections.singleton("gs://bucket/db/read"));
      IOException error =
          Assertions.assertThrows(IOException.class, () -> generator.generate(context));
      Assertions.assertSame(failure, error.getCause());
      ArgumentCaptor<CredentialAccessBoundary> boundary =
          ArgumentCaptor.forClass(CredentialAccessBoundary.class);
      Mockito.verify(factory).generateToken(boundary.capture());
      List<AccessBoundaryRule> rules = boundary.getValue().getAccessBoundaryRules();
      Assertions.assertEquals(3, rules.size());
      Assertions.assertEquals(
          Collections.singletonList("inRole:roles/storage.insightsCollectorService"),
          rules.get(0).getAvailablePermissions());
      Assertions.assertEquals(
          Collections.singletonList("inRole:roles/storage.objectViewer"),
          rules.get(1).getAvailablePermissions());
      String read = rules.get(1).getAvailabilityCondition().getExpression();
      Assertions.assertTrue(
          read.contains("resource.name.startsWith('projects/_/buckets/bucket/objects/db/read/')"));
      Assertions.assertTrue(
          read.contains("resource.name == 'projects/_/buckets/bucket/objects/db/'"));
      Assertions.assertTrue(
          read.contains(
              "api.getAttribute('storage.googleapis.com/objectListPrefix', '').startsWith('db/write/')"));
      Assertions.assertEquals(
          Collections.singletonList("inRole:roles/storage.legacyBucketWriter"),
          rules.get(2).getAvailablePermissions());
      Assertions.assertEquals(
          "resource.name.startsWith('projects/_/buckets/bucket/objects/db/write/')",
          rules.get(2).getAvailabilityCondition().getExpression());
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

  private static MockHttpTransport intermediateToken(String token) throws Exception {
    AeadConfig.register();
    KeysetHandle keyset = KeysetHandle.generateNew(PredefinedAeadParameters.AES128_GCM);
    String sessionKey =
        Base64.getEncoder()
            .encodeToString(
                TinkProtoKeysetFormat.serializeKeyset(keyset, InsecureSecretKeyAccess.get()));
    return transport(
        200,
        "{\"access_token\":\""
            + token
            + "\",\"expires_in\":3600,\"token_type\":\"Bearer\","
            + "\"issued_token_type\":\"urn:ietf:params:oauth:token-type:access_boundary_intermediary_token\","
            + "\"access_boundary_session_key\":\""
            + sessionKey
            + "\"}");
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
