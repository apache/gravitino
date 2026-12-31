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

package org.apache.gravitino;

import com.google.common.base.Preconditions;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.auth.ActiveRoles;

/**
 * A simple implementation of Principal that holds a username, optional group membership, and
 * optionally the raw {@code Authorization} header value for forwarding to downstream Iceberg REST
 * catalogs.
 */
public class UserPrincipal implements Principal {

  private final String username;
  private final List<UserGroup> groups;
  @Nullable private final String accessToken;
  private final ActiveRoles activeRoles;
  private final Map<String, String> userAttributes;
  private final Map<String, String> requestAttributes;

  /**
   * Constructs a UserPrincipal with the given username.
   *
   * @param username the username of the principal
   */
  public UserPrincipal(final String username) {
    this(username, Collections.emptyList(), null);
  }

  /**
   * Constructs a UserPrincipal with the given username and optional raw {@code Authorization}
   * header value.
   *
   * @param accessToken authorization header value (for example, {@code Bearer <jwt>} or {@code
   *     Basic <base64>})
   */
  public UserPrincipal(final String username, @Nullable final String accessToken) {
    this(username, Collections.emptyList(), accessToken);
  }

  /**
   * Constructs a UserPrincipal with the given username and groups.
   *
   * @param username the username of the principal
   * @param groups the groups of the principal
   */
  public UserPrincipal(final String username, final List<UserGroup> groups) {
    this(username, groups, null);
  }

  /**
   * Constructs a UserPrincipal with the given username, groups and optional raw {@code
   * Authorization} header value.
   *
   * @param username the username of the principal
   * @param groups the groups of the principal
   * @param accessToken authorization header value (for example, {@code Bearer <jwt>} or {@code
   *     Basic <base64>})
   */
  public UserPrincipal(
      final String username, final List<UserGroup> groups, @Nullable final String accessToken) {
    this(username, groups, accessToken, ActiveRoles.all(), Map.of(), Map.of());
  }

  private UserPrincipal(
      final String username,
      final List<UserGroup> groups,
      @Nullable final String accessToken,
      final ActiveRoles activeRoles,
      Map<String, String> userAttributes,
      Map<String, String> requestAttributes) {
    Preconditions.checkArgument(username != null, "UserPrincipal must have the username");
    this.username = username;
    this.groups =
        groups != null
            ? Collections.unmodifiableList(new ArrayList<>(groups))
            : Collections.emptyList();
    this.accessToken = accessToken;
    this.userAttributes = Map.copyOf(userAttributes);
    this.requestAttributes = Map.copyOf(requestAttributes);
    this.activeRoles = Objects.requireNonNull(activeRoles, "activeRoles must not be null");
  }

  /**
   * Returns the username of this principal.
   *
   * @return the username
   */
  @Override
  public String getName() {
    return username;
  }

  /** Returns the raw {@code Authorization} header value when the authenticator recorded it. */
  public Optional<String> getAccessToken() {
    return Optional.ofNullable(accessToken);
  }

  /**
   * Returns the groups of this principal.
   *
   * @return the groups
   */
  public List<UserGroup> getGroups() {
    return groups;
  }

  /**
   * Returns the roles the caller declared active for this request (role assumption); {@link
   * ActiveRoles#all()} when none was declared.
   *
   * @return the active-role declaration
   */
  public ActiveRoles getActiveRoles() {
    return activeRoles;
  }

  /**
   * Returns a copy of this principal carrying the given active-role declaration, keeping the same
   * identity.
   *
   * @param activeRoles the active-role declaration to attach
   * @return a new principal with the same identity and the given active roles
   */
  public UserPrincipal withActiveRoles(final ActiveRoles activeRoles) {
    return new UserPrincipal(
        username, groups, accessToken, activeRoles, userAttributes, requestAttributes);
  }

  /** Returns a copy with the original authorization header for downstream forwarding. */
  public UserPrincipal withAccessToken(String token) {
    return new UserPrincipal(
        username, groups, token, activeRoles, userAttributes, requestAttributes);
  }

  /** Returns a copy with an immutable snapshot of verified attributes for this request. */
  public UserPrincipal withAttributes(Map<String, String> user, Map<String, String> request) {
    return new UserPrincipal(username, groups, accessToken, activeRoles, user, request);
  }

  /** Looks up a verified attribute of this user. */
  public Optional<String> userAttribute(String key) {
    return Optional.ofNullable(userAttributes.get(key));
  }

  /** Looks up a verified attribute of this request. */
  public Optional<String> requestAttribute(String key) {
    return Optional.ofNullable(requestAttributes.get(key));
  }

  @Override
  public int hashCode() {
    return Objects.hash(username, groups);
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof UserPrincipal)) {
      return false;
    }
    UserPrincipal that = (UserPrincipal) o;
    return Objects.equals(username, that.username) && Objects.equals(groups, that.groups);
  }

  @Override
  public String toString() {
    return "[principal: "
        + this.username
        + ", groups: "
        + this.groups
        + (accessToken != null ? ", token=***" : "")
        + "]";
  }
}
