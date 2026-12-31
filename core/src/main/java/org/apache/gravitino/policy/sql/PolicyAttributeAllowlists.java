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
package org.apache.gravitino.policy.sql;

import com.google.common.base.Preconditions;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.config.ConfigEntry;

/** Exact top-level OAuth claim names available to read restrictions. */
public final class PolicyAttributeAllowlists {
  /** No user or request attributes are available by default. */
  public static final PolicyAttributeAllowlists EMPTY =
      new PolicyAttributeAllowlists(Set.of(), Set.of());

  private final Set<String> user;
  private final Set<String> request;

  /** Reads and validates both attribute lists at startup. */
  public PolicyAttributeAllowlists(Config config) {
    this(
        readNames(config, Configs.OAUTH_USER_ATTRIBUTES),
        readNames(config, Configs.OAUTH_REQUEST_ATTRIBUTES));
  }

  private PolicyAttributeAllowlists(Set<String> user, Set<String> request) {
    this.user = user;
    this.request = request;
    Preconditions.checkArgument(
        Set.of("client_id", "azp").containsAll(this.request),
        "Only client_id and azp are supported as request attributes");
  }

  /** Returns whether either list requires verified OAuth claims. */
  public boolean enabled() {
    return !user.isEmpty() || !request.isEmpty();
  }

  /** Returns whether a policy can read the named user attribute. */
  public boolean allowsUserAttribute(String key) {
    return user.contains(key);
  }

  /** Returns whether a policy can read the named request attribute. */
  public boolean allowsRequestAttribute(String key) {
    return request.contains(key);
  }

  /** Checks every attribute reference in a type-checked policy, including unselected CASE arms. */
  public void validate(SqlExpression expression) {
    if (expression instanceof FunctionCall) {
      FunctionCall call = (FunctionCall) expression;
      if (call.function() == SqlFunction.USER_ATTRIBUTE
          || call.function() == SqlFunction.REQUEST_ATTRIBUTE) {
        String key = ((Literal) call.arguments().get(0)).value();
        boolean allowed =
            call.function() == SqlFunction.USER_ATTRIBUTE
                ? allowsUserAttribute(key)
                : allowsRequestAttribute(key);
        Preconditions.checkArgument(allowed, "Unconfigured attribute key for %s", call.function());
      }
    }
    expression.children().forEach(this::validate);
  }

  /** Attaches only allowlisted values from an already verified token for this principal. */
  public Principal attach(Principal principal, Map<String, ?> claims) {
    if (!enabled()) {
      return principal;
    }
    UserPrincipal subject =
        principal instanceof UserPrincipal
            ? (UserPrincipal) principal
            : new UserPrincipal(principal.getName());
    return subject.withAttributes(resolve(user, claims), resolve(request, claims));
  }

  /** Returns whether a value is a nonblank string representable as a restricted SQL literal. */
  public static boolean isValidValue(String value) {
    return value.length() <= RestrictedSqlLimits.MAX_STRING_BYTES
        && !value.isBlank()
        && value.indexOf(0) < 0
        && StandardCharsets.UTF_8.newEncoder().canEncode(value)
        && value.getBytes(StandardCharsets.UTF_8).length <= RestrictedSqlLimits.MAX_STRING_BYTES;
  }

  private static Set<String> readNames(Config config, ConfigEntry<List<String>> entry) {
    List<String> names = config.get(entry);
    String raw = config.getRawString(entry.getKey());
    // The standard list converter drops blank entries. Reject them in policy allowlists.
    Preconditions.checkArgument(
        StringUtils.isEmpty(raw) || names.size() == StringUtils.countMatches(raw, ',') + 1,
        "Blank attribute name in %s",
        entry.getKey());
    Set<String> allowed = Set.copyOf(names);
    Preconditions.checkArgument(allowed.size() == names.size(), "Duplicate attribute name");
    Preconditions.checkArgument(
        !allowed.contains("aud"), "The OAuth audience cannot be a policy attribute");
    for (String name : allowed) {
      Preconditions.checkArgument(
          !name.isBlank() && !name.contains("="),
          "Expected a comma-separated list of OAuth claim names without aliases");
    }
    return allowed;
  }

  private static Map<String, String> resolve(Set<String> names, Map<String, ?> claims) {
    Map<String, String> result = new HashMap<>();
    for (String name : names) {
      Object value = claims.get(name);
      if (value instanceof String && isValidValue((String) value)) {
        result.put(name, (String) value);
      }
    }
    return result;
  }
}
