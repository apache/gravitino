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
import java.util.Collections;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;

/** This class is the default implement of OAuth2TokenProvider. */
public class DefaultOAuth2TokenProvider extends OAuth2TokenProvider {

  private OAuth2Credential credential;
  private String scope;
  private String path;
  private String token;
  private OAuth2ClientAuthenticationMethod authenticationMethod;

  private DefaultOAuth2TokenProvider() {}

  @Override
  protected String getAccessToken() {
    synchronized (this) {
      Long expires = OAuth2ClientUtil.expiresAtMillis(token);
      if (expires == null || expires <= System.currentTimeMillis()) {
        token =
            OAuth2ClientUtil.fetchToken(
                    client, Collections.emptyMap(), credential, scope, path, authenticationMethod)
                .getAccessToken();
      }
      return token;
    }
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

    private String credential;
    private OAuth2GrantType grantType = OAuth2GrantType.CLIENT_CREDENTIALS;
    private String username;
    private String password;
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
     * Sets the grant type used to request the access token.
     *
     * <p>Defaults to {@link OAuth2GrantType#CLIENT_CREDENTIALS}, so existing configurations keep
     * their meaning. Selecting the grant explicitly instead of encoding it in the credential
     * guarantees that a credential is never reinterpreted because of its content.
     *
     * @param grantType The grant type used to request the access token.
     * @return This Builder instance for method chaining.
     */
    public Builder withGrantType(OAuth2GrantType grantType) {
      this.grantType = Preconditions.checkNotNull(grantType, "OAuth2 grant type cannot be null");
      return this;
    }

    /**
     * Sets the resource owner username, used only by the {@link OAuth2GrantType#PASSWORD} grant.
     *
     * @param username The resource owner username, or null to leave it unset.
     * @return This Builder instance for method chaining.
     */
    public Builder withUsername(@Nullable String username) {
      this.username = username;
      return this;
    }

    /**
     * Sets the resource owner password, used only by the {@link OAuth2GrantType#PASSWORD} grant.
     *
     * <p>The password is passed to the token endpoint verbatim, so leading and trailing whitespace
     * is significant.
     *
     * @param password The resource owner password, or null to leave it unset.
     * @return This Builder instance for method chaining.
     */
    public Builder withPassword(@Nullable String password) {
      this.password = password;
      return this;
    }

    /**
     * Sets the client credential for the HTTP token requests.
     *
     * <p>The credential can be one of the following:
     *
     * <ul>
     *   <li>{@code client_secret};
     *   <li>{@code client_id:client_secret}, where the client secret may contain ':'.
     * </ul>
     *
     * <p>The credential always describes the client itself. The resource owner of the password
     * grant is configured separately with {@link #withUsername(String)} and {@link
     * #withPassword(String)}, so a client ID such as {@code password} is not reserved.
     *
     * @param credential The client credential for the HTTP token requests.
     * @return This Builder instance for method chaining.
     */
    public Builder withCredential(String credential) {
      this.credential = credential;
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

      OAuth2Credential parsedCredential =
          OAuth2ClientUtil.parseCredential(credential, grantType, username, password);

      DefaultOAuth2TokenProvider provider = new DefaultOAuth2TokenProvider();
      provider.client = client;
      provider.credential = parsedCredential;
      provider.scope = scope;
      provider.path = path;
      provider.authenticationMethod = authenticationMethod;
      provider.token =
          OAuth2ClientUtil.fetchToken(
                  client,
                  Collections.emptyMap(),
                  parsedCredential,
                  scope,
                  path,
                  authenticationMethod)
              .getAccessToken();
      return provider;
    }
  }
}
