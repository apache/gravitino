/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.gravitino.flink.connector.catalog;

import com.google.common.collect.ImmutableMap;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Unit tests for secret redaction in GravitinoCatalogManager diagnostics. */
public class TestGravitinoCatalogManagerRedaction {

  private static final String FIRST_PASSWORD = "first-dummy-password";
  private static final String SECOND_PASSWORD = "second-dummy-password";
  private static final String CLIENT_SECRET = "{{SECRET_4cl1ent}}secret";

  @Test
  void testRedactsBothPasswordGrantPasswords() throws Exception {
    Map<String, String> current = passwordGrantConfig("alice", FIRST_PASSWORD);
    Map<String, String> incoming = passwordGrantConfig("bob", SECOND_PASSWORD);

    String currentRendered = redact(current);
    String incomingRendered = redact(incoming);

    // The mismatch diagnostics include these strings, so neither password may appear in them.
    Assertions.assertFalse(
        currentRendered.contains(FIRST_PASSWORD), "Current password leaked: " + currentRendered);
    Assertions.assertFalse(
        incomingRendered.contains(SECOND_PASSWORD), "New password leaked: " + incomingRendered);
    // The mismatch must stay diagnosable: keys and non-secret values are still present.
    Assertions.assertTrue(
        currentRendered.contains(GravitinoCatalogStoreFactoryOptions.OAUTH2_PASSWORD));
    Assertions.assertTrue(currentRendered.contains("alice"));
    Assertions.assertTrue(incomingRendered.contains("bob"));
    // Distinct configurations must still render differently, so the error remains actionable.
    Assertions.assertNotEquals(currentRendered, incomingRendered);
  }

  @Test
  void testRedactsClientCredentialSecret() throws Exception {
    Map<String, String> config = passwordGrantConfig("alice", FIRST_PASSWORD);
    config.put(GravitinoCatalogStoreFactoryOptions.OAUTH2_CREDENTIAL, "client:" + CLIENT_SECRET);

    String rendered = redact(config);

    Assertions.assertFalse(rendered.contains(CLIENT_SECRET), "Client secret leaked: " + rendered);
    Assertions.assertFalse(rendered.contains(FIRST_PASSWORD));
  }

  @Test
  void testRedactsBasicPasswordAndKeepsNull() throws Exception {
    Map<String, String> config = new HashMap<>();
    config.put(
        GravitinoCatalogStoreFactoryOptions.AUTH_TYPE, GravitinoCatalogStoreFactoryOptions.BASIC);
    config.put(GravitinoCatalogStoreFactoryOptions.BASIC_USERNAME, "alice");
    config.put(GravitinoCatalogStoreFactoryOptions.BASIC_PASSWORD, "basic-secret-value");

    String rendered = redact(config);

    Assertions.assertFalse(rendered.contains("basic-secret-value"));
    Assertions.assertTrue(rendered.contains("alice"));
    Assertions.assertNull(redactSecrets(null));
  }

  private static String redact(Map<String, String> config) throws Exception {
    return String.valueOf(redactSecrets(config));
  }

  private static Object redactSecrets(Map<String, String> config) throws Exception {
    Method method = GravitinoCatalogManager.class.getDeclaredMethod("redactSecrets", Map.class);
    method.setAccessible(true);
    return method.invoke(null, config);
  }

  private static Map<String, String> passwordGrantConfig(String username, String password) {
    return new HashMap<>(
        ImmutableMap.of(
            GravitinoCatalogStoreFactoryOptions.AUTH_TYPE,
            GravitinoCatalogStoreFactoryOptions.OAUTH2,
            GravitinoCatalogStoreFactoryOptions.OAUTH2_SERVER_URI,
            "http://127.0.0.1:8080",
            GravitinoCatalogStoreFactoryOptions.OAUTH2_TOKEN_PATH,
            "realms/gravitino/protocol/openid-connect/token",
            GravitinoCatalogStoreFactoryOptions.OAUTH2_CREDENTIAL,
            "client:client-secret",
            GravitinoCatalogStoreFactoryOptions.OAUTH2_SCOPE,
            "openid",
            GravitinoCatalogStoreFactoryOptions.OAUTH2_GRANT_TYPE,
            "password",
            GravitinoCatalogStoreFactoryOptions.OAUTH2_USERNAME,
            username,
            GravitinoCatalogStoreFactoryOptions.OAUTH2_PASSWORD,
            password));
  }
}
