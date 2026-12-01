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
package org.apache.gravitino.catalog.fileset.integration.test;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.integration.test.util.BaseIT;
import org.apache.gravitino.integration.test.util.GravitinoITUtils;
import org.apache.gravitino.integration.test.util.ITUtils;
import org.apache.gravitino.secret.SecretConstants;
import org.apache.gravitino.secret.SecretProvider;
import org.apache.gravitino.secret.SecretProviderRegistry;
import org.apache.gravitino.secret.SecretReference;
import org.apache.gravitino.secret.SecretUrn;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * IT covering pre-create test connection with {@code secretReferences}, using a test-only external
 * reference provider. The provider class is only on the classpath of an embedded server, so the
 * test is skipped in deploy mode.
 */
public class FilesetReferenceSecretsIT extends BaseIT {

  /** Paths of the references the test provider has been asked to read, in order. */
  private static final List<String> READ_PATHS = new CopyOnWriteArrayList<>();

  /** Test-only external-reference provider: reads resolve to {@code resolved-<path>}. */
  public static class ReferenceSecretsProvider implements SecretProvider {

    private String providerName;

    @Override
    public void initialize(String name, Map<String, String> providerConfig) {
      this.providerName = name;
    }

    @Override
    public String type() {
      return "test-reference";
    }

    @Override
    public SecretUrn writeSecret(String plaintext, Map<String, String> attributes) {
      throw new UnsupportedOperationException("write-through is not supported");
    }

    @Override
    public String readSecret(SecretUrn urn) {
      String path = urn.identifierSegments().get(0);
      READ_PATHS.add(path);
      return "resolved-" + path;
    }

    @Override
    public void deleteSecret(SecretUrn urn) {}

    @Override
    public SecretUrn buildReferenceUrn(String propertyKey, Map<String, String> attributes) {
      return SecretUrn.parse(
          String.format(
              "%s%s:%s:%s",
              SecretConstants.URN_PREFIX, providerName, attributes.get("path"), propertyKey));
    }

    @Override
    public void close() {}
  }

  private final String metalakeName = GravitinoITUtils.genRandomName("fileset_ref_secrets_ml");
  private GravitinoMetalake metalake;
  private String baseLocation;

  @BeforeAll
  @Override
  public void startIntegrationTest() throws Exception {
    String mode = System.getProperty(ITUtils.TEST_MODE);
    Assumptions.assumeTrue(
        mode == null || ITUtils.EMBEDDED_TEST_MODE.equals(mode),
        "The test-only reference provider is only available to an embedded server");

    Map<String, String> configs = Maps.newHashMap();
    configs.put(SecretProviderRegistry.GRAVITINO_SECRET_PROVIDERS, "reference");
    configs.put(
        SecretProviderRegistry.GRAVITINO_SECRET_PROVIDER_PREFIX
            + "reference."
            + SecretProviderRegistry.CLASS_NAME,
        ReferenceSecretsProvider.class.getName());
    registerCustomConfigs(configs);
    super.startIntegrationTest();

    baseLocation =
        Files.createTempDirectory("fileset-ref-secrets-it").toAbsolutePath().toUri().toString();
    client.createMetalake(metalakeName, "comment", Collections.emptyMap());
    metalake = client.loadMetalake(metalakeName);
  }

  @AfterAll
  @Override
  public void stopIntegrationTest() throws IOException, InterruptedException {
    if (metalake != null) {
      client.dropMetalake(metalakeName, true);
    }
    super.stopIntegrationTest();
  }

  @Test
  public void testPreCreateTestConnectionResolvesSecretReferences() {
    String name = GravitinoITUtils.genRandomName("secret_ref_probe_cat");
    READ_PATHS.clear();

    Assertions.assertDoesNotThrow(
        () ->
            metalake.testConnection(
                name,
                Catalog.Type.FILESET,
                "hadoop",
                "comment",
                ImmutableMap.of("location", baseLocation),
                ImmutableMap.of(),
                ImmutableMap.of(
                    "custom-secret",
                    new SecretReference("reference", ImmutableMap.of("path", "external-secret")))));

    // The server resolved the reference through its provider for the probe...
    Assertions.assertTrue(
        READ_PATHS.contains("external-secret"),
        "the reference must be resolved through the provider for the connection test");
    // ...and the test must not create the catalog.
    Assertions.assertFalse(metalake.catalogExists(name));
  }
}
