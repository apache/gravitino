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
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.UserPrincipal;

/** Allowlisted attribute keys and their exact top-level OAuth claim names. */
public final class PolicyAttributeMappings {
  /** No user or request attributes are available by default. */
  public static final PolicyAttributeMappings EMPTY = new PolicyAttributeMappings("", "");

  private final Map<String, String> user;
  private final Map<String, String> request;

  /** Reads and validates both attribute lists at startup. */
  public PolicyAttributeMappings(Config config) {
    this(config.get(Configs.OAUTH_USER_ATTRIBUTES), config.get(Configs.OAUTH_REQUEST_ATTRIBUTES));
  }

  private PolicyAttributeMappings(@Nullable String user, @Nullable String request) {
    this.user = parse(user);
    this.request = parse(request);
    Preconditions.checkArgument(
        this.request.keySet().stream().allMatch("client_id"::equals),
        "Only client_id is supported as a request attribute");
  }

  /** Returns whether either list requires verified OAuth claims. */
  public boolean enabled() {
    return !user.isEmpty() || !request.isEmpty();
  }

  /** Checks every attribute reference in a type-checked policy, including unselected CASE arms. */
  public void validate(SqlExpression expression) {
    if (expression instanceof FunctionCall) {
      FunctionCall call = (FunctionCall) expression;
      if (call.function() == SqlFunction.USER_ATTRIBUTE
          || call.function() == SqlFunction.REQUEST_ATTRIBUTE) {
        String key = ((Literal) call.arguments().get(0)).value();
        Map<String, String> allowed =
            call.function() == SqlFunction.USER_ATTRIBUTE ? user : request;
        Preconditions.checkArgument(
            allowed.containsKey(key), "Unconfigured attribute key for %s", call.function());
      }
    }
    expression.children().forEach(this::validate);
  }

  /** Attaches only mapped values from an already verified token for this principal. */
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

  private static Map<String, String> parse(@Nullable String entries) {
    if (entries == null || entries.isEmpty()) {
      return Map.of();
    }
    Map<String, String> mappings = new HashMap<>();
    for (String entry : entries.split(",", -1)) {
      int separator = entry.indexOf('=');
      Preconditions.checkArgument(separator > 0, "Expected an attribute key=claim mapping");
      String key = entry.substring(0, separator).strip();
      String claim = entry.substring(separator + 1).strip();
      Preconditions.checkArgument(
          !key.isEmpty() && !claim.isEmpty(), "Blank attribute key or claim");
      Preconditions.checkArgument(
          !claim.equals("aud"), "The OAuth audience cannot be a policy attribute");
      Preconditions.checkArgument(
          mappings.putIfAbsent(key, claim) == null, "Duplicate attribute key");
    }
    return Map.copyOf(mappings);
  }

  private static Map<String, String> resolve(Map<String, String> mappings, Map<String, ?> claims) {
    Map<String, String> result = new HashMap<>();
    mappings.forEach(
        (key, claim) -> {
          Object value = claims.get(claim);
          if (value instanceof String && isValidValue((String) value)) {
            result.put(key, (String) value);
          }
        });
    return result;
  }
}
