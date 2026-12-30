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

import com.google.common.base.Preconditions;
import java.time.Clock;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.auth.AuthConstants;
import org.apache.gravitino.dto.responses.OAuth2TokenResponse;
import org.apache.gravitino.exceptions.TokenExpiredException;

/** This class is the default implement of OAuth2TokenProvider. */
public class DefaultOAuth2TokenProvider extends OAuth2TokenProvider {

  private String credential;
  private String scope;
  private String path;
  private String token;
  private long refreshAtMillis;
  private long expiresAtMillis;
  private Clock clock;
  private OAuth2ClientAuthenticationMethod authenticationMethod;

  private DefaultOAuth2TokenProvider() {}

  @Override
  protected synchronized String getAccessToken() {
    if (clock.millis() >= refreshAtMillis) {
      fetchToken();
      if (clock.millis() >= expiresAtMillis) {
        throw new TokenExpiredException("OAuth2 token endpoint returned an expired access token");
      }
    }
    return token;
  }

  synchronized void invalidateToken(String authorization) {
    // A delayed response for an older token must not invalidate its replacement.
    if ((AuthConstants.AUTHORIZATION_BEARER_HEADER + token).equals(authorization)) {
      refreshAtMillis = 0;
    }
  }

  private void fetchToken() {
    long started = clock.millis();
    OAuth2TokenResponse response =
        OAuth2ClientUtil.fetchToken(
            client, Collections.emptyMap(), credential, scope, path, authenticationMethod);
    Long expiresAt = OAuth2ClientUtil.expiresAtMillis(response.getAccessToken());
    if (response.getExpiresIn() != null) {
      long deadline = started + TimeUnit.SECONDS.toMillis(response.getExpiresIn());
      expiresAt = expiresAt == null ? deadline : Math.min(deadline, expiresAt);
    }

    // Leave room for clock skew and request latency, including for short-lived tokens.
    long lifetime = expiresAt == null ? 0 : Math.max(0, expiresAt - started);
    refreshAtMillis = started + lifetime - Math.min(TimeUnit.MINUTES.toMillis(1), lifetime / 10);
    expiresAtMillis = expiresAt == null ? Long.MAX_VALUE : expiresAt;
    token = response.getAccessToken();
  }

  /**
   * Creates a new instance of the DefaultOAuth2TokenProvider.Builder
   *
   * @return A new instance of DefaultOAuth2TokenProvider.Builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder class for configuring and creating instances of DefaultOAuth2TokenProvider. */
  public static class Builder
      extends OAuth2TokenProviderBuilder<Builder, DefaultOAuth2TokenProvider> {

    private Clock clock = Clock.systemUTC();
    private String credential;
    private String scope;
    private String path;
    private OAuth2ClientAuthenticationMethod authenticationMethod =
        OAuth2ClientAuthenticationMethod.CLIENT_SECRET_POST;

    /**
     * Sets the OAuth2 client authentication method.
     *
     * @param authenticationMethod OAuth2 client authentication method.
     * @return This Builder instance.
     */
    public Builder withClientAuthenticationMethod(
        OAuth2ClientAuthenticationMethod authenticationMethod) {
      this.authenticationMethod =
          Preconditions.checkNotNull(authenticationMethod, "authenticationMethod cannot be null");
      return this;
    }

    /**
     * Sets the scope for the HTTP token requests.
     *
     * @param scope The scope for the HTTP token requests.
     * @return This Builder instance for method chaining.
     */
    public Builder withScope(String scope) {
      this.scope = scope;
      return this;
    }

    /**
     * Sets the path for the HTTP token requests.
     *
     * @param path The path for the HTTP token requests.
     * @return This Builder instance for method chaining.
     */
    public Builder withPath(String path) {
      this.path = path;
      return this;
    }

    /**
     * Sets the credential for the HTTP token requests.
     *
     * @param credential The credential for the HTTP token requests.
     * @return This Builder instance for method chaining.
     */
    public Builder withCredential(String credential) {
      this.credential = credential;
      return this;
    }

    Builder withClock(Clock clock) {
      this.clock = clock;
      return this;
    }

    @Override
    protected DefaultOAuth2TokenProvider internalBuild() {
      Preconditions.checkArgument(
          StringUtils.isNotBlank(credential), "OAuth2TokenProvider must set credential");

      Preconditions.checkArgument(
          StringUtils.isNotBlank(scope), "OAuth2TokenProvider must set scope");

      Preconditions.checkArgument(
          StringUtils.isNotBlank(path), "OAuth2TokenProvider must set path");

      DefaultOAuth2TokenProvider provider = new DefaultOAuth2TokenProvider();
      provider.client = client;
      provider.credential = credential;
      provider.scope = scope;
      provider.path = path;
      provider.authenticationMethod = authenticationMethod;
      provider.clock = clock;
      provider.fetchToken();
      return provider;
    }
  }
}
