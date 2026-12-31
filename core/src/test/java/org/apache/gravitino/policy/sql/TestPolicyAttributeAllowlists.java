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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.auth.ActiveRoles;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestPolicyAttributeAllowlists {
  @Test
  void testRejectAliasesAndInvalidClaimNames() {
    Config config = new Config(false) {};
    Assertions.assertFalse(new PolicyAttributeAllowlists(config).enabled());
    for (String invalid : List.of("country=country_code", "a, a", "a,", "a, ,b", "aud")) {
      config.loadFromMap(Map.of(Configs.OAUTH_USER_ATTRIBUTES.getKey(), invalid), k -> true);
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> new PolicyAttributeAllowlists(config), invalid);
    }
    config.set(Configs.OAUTH_USER_ATTRIBUTES, List.of());
    for (String invalid : List.of("client_id=azp", "tool", "Client_id", "aud")) {
      config.loadFromMap(Map.of(Configs.OAUTH_REQUEST_ATTRIBUTES.getKey(), invalid), k -> true);
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> new PolicyAttributeAllowlists(config), invalid);
    }
  }

  @Test
  void testSnapshotUsesExactTopLevelClaimsAndSurvivesPrincipalCopies() {
    Config config = new Config(false) {};
    config.set(Configs.OAUTH_USER_ATTRIBUTES, List.of("org.key", "country"));
    config.set(Configs.OAUTH_REQUEST_ATTRIBUTES, List.of("azp"));
    PolicyAttributeAllowlists allowlists = new PolicyAttributeAllowlists(config);
    Map<String, Object> claims =
        new HashMap<>(
            Map.of(
                "org.key",
                "private-value",
                "Country",
                "US",
                "azp",
                "private-client",
                "client_id",
                "other"));
    UserPrincipal principal = (UserPrincipal) allowlists.attach(new UserPrincipal("alice"), claims);
    claims.clear();
    UserPrincipal copy =
        principal.withAccessToken("private-token").withActiveRoles(ActiveRoles.none());
    Assertions.assertTrue(copy.getActiveRoles().isNone());
    Assertions.assertEquals(Optional.of("private-value"), copy.userAttribute("org.key"));
    Assertions.assertEquals(Optional.of("private-client"), copy.requestAttribute("azp"));
    Assertions.assertTrue(copy.requestAttribute("client_id").isEmpty());
    Assertions.assertTrue(copy.userAttribute("country").isEmpty());
    Assertions.assertTrue(copy.userAttribute("Country").isEmpty());
    Assertions.assertTrue(copy.userAttribute("client_id").isEmpty());
    Assertions.assertTrue(copy.requestAttribute("org.key").isEmpty());
    Assertions.assertFalse(copy.toString().contains("private-"));
    Assertions.assertEquals(new UserPrincipal("alice"), copy);
  }

  @Test
  void testInvalidValuesAreUnavailableWithoutRejectingUnrelatedClaims() {
    Config config = new Config(false) {};
    config.set(Configs.OAUTH_USER_ATTRIBUTES, List.of("country", "department"));
    PolicyAttributeAllowlists allowlists = new PolicyAttributeAllowlists(config);
    for (Object invalid :
        List.of(
            "",
            "  ",
            "\0",
            "\uD800",
            "é".repeat(2049),
            1,
            false,
            List.of("CA"),
            Map.of("key", "CA"))) {
      UserPrincipal result =
          (UserPrincipal)
              allowlists.attach(
                  new UserPrincipal("alice"),
                  Map.of("country", invalid, "department", "é".repeat(2048)));
      Assertions.assertTrue(result.userAttribute("country").isEmpty());
      Assertions.assertTrue(result.userAttribute("department").isPresent());
    }
  }
}
