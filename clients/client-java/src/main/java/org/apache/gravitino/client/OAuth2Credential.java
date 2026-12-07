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

import javax.annotation.Nullable;

/**
 * A parsed OAuth2 credential: the client credentials used to authenticate the client itself, plus,
 * for the password grant, the resource owner the token is requested on behalf of.
 *
 * <p>The grant type is carried along so that the token request can be built without inspecting the
 * shape of the credential string again.
 */
final class OAuth2Credential {

  @Nullable private final String clientId;
  private final String clientSecret;
  @Nullable private final String username;
  @Nullable private final String password;
  private final OAuth2GrantType grantType;

  OAuth2Credential(
      @Nullable String clientId,
      String clientSecret,
      @Nullable String username,
      @Nullable String password,
      OAuth2GrantType grantType) {
    this.clientId = clientId;
    this.clientSecret = clientSecret;
    this.username = username;
    this.password = password;
    this.grantType = grantType;
  }

  @Nullable
  String clientId() {
    return clientId;
  }

  String clientSecret() {
    return clientSecret;
  }

  @Nullable
  String username() {
    return username;
  }

  @Nullable
  String password() {
    return password;
  }

  OAuth2GrantType grantType() {
    return grantType;
  }

  boolean isPasswordGrant() {
    return grantType == OAuth2GrantType.PASSWORD;
  }
}
