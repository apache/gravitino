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
import org.apache.commons.lang3.StringUtils;

/**
 * Grant type used by the OAuth2 token provider to request an access token.
 *
 * <p>Protocol names follow RFC 6749: {@code client_credentials} and {@code password}. Matching via
 * {@link #fromValue(String)} is case-insensitive.
 *
 * <p>The grant type is configured explicitly instead of being inferred from the shape of the
 * credential, so a credential is never reinterpreted just because it contains ':' characters.
 */
public enum OAuth2GrantType {

  /** Requests a token for the client itself, without an end user. */
  CLIENT_CREDENTIALS("client_credentials"),

  /** Requests a token on behalf of a resource owner identified by a username and password. */
  PASSWORD("password");

  private final String value;

  OAuth2GrantType(String value) {
    this.value = value;
  }

  /**
   * Returns the RFC-style protocol name for this grant type.
   *
   * @return {@code client_credentials} or {@code password}
   */
  public String value() {
    return value;
  }

  /**
   * Parses an RFC-style OAuth2 grant type name.
   *
   * <p>Accepted values are {@code client_credentials} and {@code password} (case-insensitive).
   *
   * @param value the protocol name
   * @return the matching grant type
   * @throws IllegalArgumentException if {@code value} is blank or unsupported
   */
  public static OAuth2GrantType fromValue(String value) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(value), "OAuth2 grant type must not be blank");
    String normalized = value.trim();
    for (OAuth2GrantType grantType : values()) {
      if (grantType.value.equalsIgnoreCase(normalized)) {
        return grantType;
      }
    }
    throw new IllegalArgumentException("Unsupported OAuth2 grant type: " + value);
  }
}
