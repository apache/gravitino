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

class TestPolicyAttributeMappings {
  @Test
  void testRejectInvalidMappings() {
    Config config = new Config(false) {};
    Assertions.assertFalse(new PolicyAttributeMappings(config).enabled());
    for (String invalid :
        List.of("country", "=code", "country= ", "a=1, a=2", "a=1,", "region=aud")) {
      config.set(Configs.OAUTH_USER_ATTRIBUTES, invalid);
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> new PolicyAttributeMappings(config), invalid);
    }
    config.set(Configs.OAUTH_USER_ATTRIBUTES, "");
    for (String invalid : List.of("client_id=aud", "tool=client_id", "Client_id=azp")) {
      config.set(Configs.OAUTH_REQUEST_ATTRIBUTES, invalid);
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> new PolicyAttributeMappings(config), invalid);
    }
  }

  @Test
  void testSnapshotUsesExactTopLevelClaimsAndSurvivesPrincipalCopies() {
    Config config = new Config(false) {};
    config.set(Configs.OAUTH_USER_ATTRIBUTES, "key=org.key=1,Country=country");
    config.set(Configs.OAUTH_REQUEST_ATTRIBUTES, "client_id=azp");
    PolicyAttributeMappings mappings = new PolicyAttributeMappings(config);
    Map<String, Object> claims =
        new HashMap<>(
            Map.of(
                "org.key=1",
                "private-value",
                "Country",
                "US",
                "azp",
                "private-client",
                "client_id",
                "other"));
    UserPrincipal principal = (UserPrincipal) mappings.attach(new UserPrincipal("alice"), claims);
    claims.clear();
    UserPrincipal copy =
        principal.withAccessToken("private-token").withActiveRoles(ActiveRoles.none());
    Assertions.assertTrue(copy.getActiveRoles().isNone());
    Assertions.assertEquals(Optional.of("private-value"), copy.userAttribute("key"));
    Assertions.assertEquals(Optional.of("private-client"), copy.requestAttribute("client_id"));
    Assertions.assertTrue(copy.userAttribute("Country").isEmpty());
    Assertions.assertTrue(copy.userAttribute("client_id").isEmpty());
    Assertions.assertTrue(copy.requestAttribute("key").isEmpty());
    Assertions.assertFalse(copy.toString().contains("private-"));
    Assertions.assertEquals(new UserPrincipal("alice"), copy);
  }

  @Test
  void testInvalidValuesAreUnavailableWithoutRejectingUnrelatedClaims() {
    Config config = new Config(false) {};
    config.set(Configs.OAUTH_USER_ATTRIBUTES, "country=code,department=dept");
    PolicyAttributeMappings mappings = new PolicyAttributeMappings(config);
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
              mappings.attach(
                  new UserPrincipal("alice"), Map.of("code", invalid, "dept", "é".repeat(2048)));
      Assertions.assertTrue(result.userAttribute("country").isEmpty());
      Assertions.assertTrue(result.userAttribute("department").isPresent());
    }
  }
}
