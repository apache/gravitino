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
package org.apache.gravitino.config;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for {@link JceksResolver}: credential lookup by config key name. */
public class TestJceksResolver {

  private Map<String, String> config;

  @BeforeEach
  public void setUp() {
    config = new HashMap<>();
    // Inject a fake credential reader so the reflective Hadoop path is not needed.
    JceksResolver.setCredentialReaderForTest(
        (alias, providerPath) -> {
          if ("gravitino.entity.store.relational.jdbcPassword".equals(alias)) {
            return "jdbc-secret";
          }
          if ("keyStorePassword".equals(alias)) {
            return "keystore-secret";
          }
          return null;
        });
  }

  @AfterEach
  public void tearDown() {
    JceksResolver.setCredentialReaderForTest(null);
  }

  @Test
  public void testResolveMissingKeyFindsCredential() {
    Assertions.assertEquals(
        "jdbc-secret",
        JceksResolver.resolveMissingKey("gravitino.entity.store.relational.jdbcPassword", config));
  }

  @Test
  public void testResolveMissingKeyReturnsNullForAbsentAlias() {
    Assertions.assertNull(JceksResolver.resolveMissingKey("unknown.key", config));
  }

  @Test
  public void testResolveMissingKeyNullKey() {
    Assertions.assertNull(JceksResolver.resolveMissingKey(null, config));
    Assertions.assertNull(JceksResolver.resolveMissingKey("", config));
  }

  @Test
  public void testProviderPathPrecedence() {
    config.put(JceksResolver.HADOOP_CREDENTIAL_PROVIDER_PATH_KEY, "jceks://file/hadoop/path");
    config.put(JceksResolver.CREDENTIAL_PROVIDER_PATH_KEY, "jceks://file/gravitino/path");
    // The gravitino-prefixed key takes precedence; verify the reader receives it.
    String[] captured = new String[1];
    JceksResolver.setCredentialReaderForTest(
        (alias, providerPath) -> {
          captured[0] = providerPath;
          return "x";
        });
    JceksResolver.readCredential("any", config);
    Assertions.assertEquals("jceks://file/gravitino/path", captured[0]);
  }

  @Test
  public void testDefaultProviderPathFallback() {
    String[] captured = new String[1];
    JceksResolver.setCredentialReaderForTest(
        (alias, providerPath) -> {
          captured[0] = providerPath;
          return null;
        });
    JceksResolver.readCredential("any", new HashMap<>());
    Assertions.assertEquals(JceksResolver.DEFAULT_CREDENTIAL_PROVIDER_PATH, captured[0]);
  }
}
