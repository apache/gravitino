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

package org.apache.gravitino.auth;

public class AuthProperties {

  /** The configuration key for the Gravitino client auth type. */
  public static final String GRAVITINO_CLIENT_AUTH_TYPE = "authType";

  public static final String SIMPLE_AUTH_TYPE = "simple";
  public static final String BASIC_AUTH_TYPE = "basic";
  public static final String OAUTH2_AUTH_TYPE = "oauth2";
  public static final String KERBEROS_AUTH_TYPE = "kerberos";
  public static final String TOKEN_AUTH_TYPE = "token";

  /** The configuration key for the built-in IdP username used in Basic authentication. */
  public static final String GRAVITINO_BASIC_USERNAME = "basic.username";

  /** The configuration key for the built-in IdP password used in Basic authentication. */
  public static final String GRAVITINO_BASIC_PASSWORD = "basic.password";

  // oauth2
  /** The configuration key for the URI of the default OAuth server. */
  public static final String GRAVITINO_OAUTH2_SERVER_URI = "oauth2.serverUri";

  /** The configuration key for the client credential. */
  public static final String GRAVITINO_OAUTH2_CREDENTIAL = "oauth2.credential";

  /** The configuration key for the grant type used to request the OAuth2 token. */
  public static final String GRAVITINO_OAUTH2_GRANT_TYPE = "oauth2.grantType";

  /** The configuration key for the resource owner username used by the OAuth2 password grant. */
  public static final String GRAVITINO_OAUTH2_USERNAME = "oauth2.username";

  /** The configuration key for the resource owner password used by the OAuth2 password grant. */
  public static final String GRAVITINO_OAUTH2_PASSWORD = "oauth2.password";

  /** The configuration key for the path which to get the token. */
  public static final String GRAVITINO_OAUTH2_TOKEN_PATH = "oauth2.tokenPath";

  /** The configuration key for the scope of the token. */
  public static final String GRAVITINO_OAUTH2_SCOPE = "oauth2.scope";

  // token
  /** The configuration key for the bearer token presented in Token authentication. */
  public static final String GRAVITINO_TOKEN_VALUE = "token.value";

  /**
   * The configuration key for the file holding the bearer token presented in Token authentication.
   */
  public static final String GRAVITINO_TOKEN_FILE = "token.file";

  /**
   * The configuration key for the ordered claim names identifying the caller carried in the bearer
   * token. Mirrors the server's {@code gravitino.authenticator.oauth.principalFields}.
   */
  public static final String GRAVITINO_TOKEN_PRINCIPAL_FIELDS = "token.principalFields";

  public static boolean isKerberos(String authType) {
    return KERBEROS_AUTH_TYPE.equalsIgnoreCase(authType);
  }

  public static boolean isOAuth2(String authType) {
    return OAUTH2_AUTH_TYPE.equalsIgnoreCase(authType);
  }

  public static boolean isSimple(String authType) {
    return authType == null || SIMPLE_AUTH_TYPE.equalsIgnoreCase(authType);
  }

  public static boolean isBasic(String authType) {
    return BASIC_AUTH_TYPE.equalsIgnoreCase(authType);
  }

  public static boolean isToken(String authType) {
    return TOKEN_AUTH_TYPE.equalsIgnoreCase(authType);
  }

  private AuthProperties() {}
}
