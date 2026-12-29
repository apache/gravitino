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

package org.apache.gravitino.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.dto.CatalogDTO;
import org.apache.gravitino.dto.MetalakeDTO;
import org.apache.gravitino.dto.responses.CatalogListResponse;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.dto.responses.MetalakeResponse;
import org.apache.gravitino.dto.responses.OAuth2ErrorResponse;
import org.apache.gravitino.dto.responses.OAuth2TokenResponse;
import org.apache.gravitino.exceptions.RESTException;
import org.apache.gravitino.exceptions.TokenExpiredException;
import org.apache.gravitino.exceptions.UnauthorizedException;
import org.apache.hc.core5.http.Method;
import org.junit.jupiter.api.Test;
import org.mockserver.model.HttpRequest;

class TestOAuth2TokenRenewal extends TestBase {
  @Test
  void refreshesBeforeEarlierOfJwtAndResponseExpiry() throws Exception {
    Clock clock = mock(Clock.class);
    when(clock.millis()).thenReturn(1_000_000L);
    String first = jwt(4600);
    String second = jwt(1190);
    issueToken(first, 100);
    issueToken(second, 3600);
    issueToken("third", 3600);

    try (DefaultOAuth2TokenProvider tokens = provider().withClock(clock).build()) {
      when(clock.millis()).thenReturn(1_089_999L);
      assertEquals(first, tokens.getAccessToken());
      when(clock.millis()).thenReturn(1_090_000L);
      assertEquals(second, tokens.getAccessToken());
      tokens.invalidateToken("Bearer " + first);
      when(clock.millis()).thenReturn(1_179_999L);
      assertEquals(second, tokens.getAccessToken());
      when(clock.millis()).thenReturn(1_180_000L);
      assertEquals("third", tokens.getAccessToken());
    }
  }

  @Test
  void refreshesBeforeFractionalJwtExpiryWhenExpiresInIsLonger() throws Exception {
    Clock clock = mock(Clock.class);
    when(clock.millis()).thenReturn(1_000_000L);
    String first = jwt(1100.5);
    issueToken(first, 3600);
    issueToken("replacement", 3600);

    try (DefaultOAuth2TokenProvider tokens = provider().withClock(clock).build()) {
      // Refresh 10% before the end of the 100,500 ms JWT lifetime.
      when(clock.millis()).thenReturn(1_090_449L);
      assertEquals(first, tokens.getAccessToken());
      when(clock.millis()).thenReturn(1_090_450L);
      assertEquals("replacement", tokens.getAccessToken());
    }
  }

  @Test
  void retriesAfterFailedRefreshOfOpaqueToken() throws Exception {
    Clock clock = mock(Clock.class);
    when(clock.millis()).thenReturn(0L);
    issueToken("opaque.!.token", 1);
    buildMockResource(
        Method.POST,
        "/token",
        null,
        new OAuth2ErrorResponse(OAuth2ClientUtil.INVALID_CLIENT_ERROR, "invalid"),
        400);
    issueToken("replacement", 3600);

    try (DefaultOAuth2TokenProvider tokens = provider().withClock(clock).build()) {
      when(clock.millis()).thenReturn(899L);
      assertEquals("opaque.!.token", tokens.getAccessToken());
      when(clock.millis()).thenReturn(900L);
      assertThrows(UnauthorizedException.class, tokens::getAccessToken);
      assertEquals("replacement", tokens.getAccessToken());
    }
  }

  @Test
  void rejectsExpiredReplacementAndRetriesOnNextRequest() throws Exception {
    issueToken(jwt(1), 3600);
    issueToken(jwt(2), 3600);
    issueToken("valid", 3600);
    try (DefaultOAuth2TokenProvider tokens = provider().build()) {
      assertThrows(TokenExpiredException.class, tokens::getAccessToken);
      assertEquals("valid", tokens.getAccessToken());
    }
  }

  @Test
  void doesNotCacheTokensWithoutExpiry() throws Exception {
    issueToken("first", null);
    issueToken("second", null);
    issueToken("third", null);
    try (DefaultOAuth2TokenProvider tokens = provider().build()) {
      assertEquals("second", tokens.getAccessToken());
      assertEquals("third", tokens.getAccessToken());
    }
  }

  @Test
  void cachedMetalakeRecoversAfterServerRejectsToken() throws Exception {
    String first = jwt(Instant.now().plusSeconds(3600).getEpochSecond());
    String second = jwt(Instant.now().plusSeconds(7200).getEpochSecond());
    issueToken(first, 3600);
    issueToken(second, 3600);
    MetalakeDTO lake =
        MetalakeDTO.builder()
            .withName("test")
            .withAudit(
                AuditDTO.builder().withCreator("service").withCreateTime(Instant.now()).build())
            .build();
    buildMockResource(Method.GET, "/api/metalakes/test", null, new MetalakeResponse(lake), 200);
    String path = "/api/metalakes/test/catalogs";
    buildMockResource(
        Method.GET,
        path,
        null,
        ErrorResponse.unauthorized(TokenExpiredException.class.getSimpleName(), "expired", null),
        401);
    buildMockResource(Method.GET, path, null, new CatalogListResponse(new CatalogDTO[0]), 200);

    try (GravitinoAdminClient admin =
        GravitinoAdminClient.builder(uri())
            .withVersionCheckDisabled()
            .withOAuth(provider().build())
            .build()) {
      GravitinoMetalake metalake = admin.loadMetalake("test");
      assertThrows(RESTException.class, metalake::listCatalogsInfo);
      assertEquals(0, metalake.listCatalogsInfo().length);
    }
    HttpRequest[] requests = mockServer.retrieveRecordedRequests(HttpRequest.request(path));
    assertEquals(2, requests.length);
    assertEquals("Bearer " + first, requests[0].getFirstHeader("Authorization"));
    assertEquals("Bearer " + second, requests[1].getFirstHeader("Authorization"));
  }

  private static String uri() {
    return "http://127.0.0.1:" + mockServer.getLocalPort();
  }

  private static DefaultOAuth2TokenProvider.Builder provider() {
    return DefaultOAuth2TokenProvider.builder()
        .withUri(uri())
        .withCredential("service:secret")
        .withPath("token")
        .withScope("test");
  }

  private static void issueToken(String token, Integer expiresIn) throws Exception {
    buildMockResource(
        Method.POST,
        "/token",
        null,
        new OAuth2TokenResponse(token, null, "bearer", expiresIn, "test", null),
        200);
  }

  private static String jwt(Number exp) {
    String payload = "{\"exp\":" + exp + "}";
    return "header."
        + Base64.getUrlEncoder()
            .withoutPadding()
            .encodeToString(payload.getBytes(StandardCharsets.UTF_8))
        + ".signature";
  }
}
