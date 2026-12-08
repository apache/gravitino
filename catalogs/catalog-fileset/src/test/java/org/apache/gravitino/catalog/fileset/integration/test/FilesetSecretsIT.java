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
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.integration.test.util.BaseIT;
import org.apache.gravitino.integration.test.util.GravitinoITUtils;
import org.apache.gravitino.integration.test.util.ITUtils;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.secret.SecretBinding;
import org.apache.gravitino.secret.SecretConstants;
import org.apache.gravitino.secret.SecretProvider;
import org.apache.gravitino.secret.SecretProviderRegistry;
import org.apache.gravitino.secret.SecretReference;
import org.apache.gravitino.secret.SecretUrn;
import org.apache.gravitino.secret.memory.InMemorySecretsProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * IT covering fileset create-time secretBindings and schema secret alters with the in-memory secret
 * provider and getSecrets.
 */
public class FilesetSecretsIT extends BaseIT {

  /** Paths of the external references the test provider has been asked to read, in order. */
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

  private final String metalakeName = GravitinoITUtils.genRandomName("fileset_secrets_ml");
  private String catalogName = GravitinoITUtils.genRandomName("fileset_secrets_cat");
  private String schemaName = GravitinoITUtils.genRandomName("fileset_secrets_schema");
  private GravitinoMetalake metalake;
  private Catalog catalog;
  private String baseLocation;
  private boolean embeddedMode;

  @BeforeAll
  @Override
  public void startIntegrationTest() throws Exception {
    // The reference provider class lives in this test, so it is only registered when the server
    // runs embedded in this JVM.
    String mode = System.getProperty(ITUtils.TEST_MODE);
    embeddedMode = mode == null || ITUtils.EMBEDDED_TEST_MODE.equals(mode);

    Map<String, String> configs = Maps.newHashMap();
    configs.put(
        SecretProviderRegistry.GRAVITINO_SECRET_PROVIDERS,
        embeddedMode ? "memory,reference" : "memory");
    configs.put(
        SecretProviderRegistry.GRAVITINO_SECRET_PROVIDER_PREFIX
            + "memory."
            + SecretProviderRegistry.CLASS_NAME,
        InMemorySecretsProvider.class.getName());
    if (embeddedMode) {
      configs.put(
          SecretProviderRegistry.GRAVITINO_SECRET_PROVIDER_PREFIX
              + "reference."
              + SecretProviderRegistry.CLASS_NAME,
          ReferenceSecretsProvider.class.getName());
    }
    registerCustomConfigs(configs);
    super.startIntegrationTest();

    baseLocation =
        Files.createTempDirectory("fileset-secrets-it").toAbsolutePath().toUri().toString();
    client.createMetalake(metalakeName, "comment", Collections.emptyMap());
    metalake = client.loadMetalake(metalakeName);
    metalake.createCatalog(
        catalogName, Catalog.Type.FILESET, "hadoop", "comment", ImmutableMap.of());
    catalog = metalake.loadCatalog(catalogName);
    catalog
        .asSchemas()
        .createSchema(schemaName, "comment", ImmutableMap.of("location", baseLocation));
  }

  @AfterAll
  @Override
  public void stopIntegrationTest() throws IOException, InterruptedException {
    if (metalake != null) {
      catalog.asSchemas().dropSchema(schemaName, true);
      metalake.dropCatalog(catalogName, true);
      client.dropMetalake(metalakeName, true);
    }
    super.stopIntegrationTest();
  }

  @Test
  public void testCreateFilesetWithMemorySecretBindingsAndGetSecrets() {
    NameIdentifier filesetIdent = NameIdentifier.of(schemaName, "secret_fileset");
    String location = baseLocation + "/secret_fileset";
    Fileset fileset =
        catalog
            .asFilesetCatalog()
            .createFileset(
                filesetIdent,
                "comment",
                Fileset.Type.MANAGED,
                location,
                ImmutableMap.of("visible-key", "visible-value"),
                ImmutableMap.of("custom-secret", new SecretBinding("memory", "mem-plaintext")),
                ImmutableMap.of());

    Assertions.assertEquals("visible-value", fileset.properties().get("visible-key"));
    // Secret bindings are returned as a masked placeholder in default load properties.
    Assertions.assertEquals(
        org.apache.gravitino.connector.HiddenPropertyMaskUtils.MASKED_VALUE,
        fileset.properties().get("custom-secret"),
        "secret bindings must appear as masked placeholders in default load properties");

    Map<String, String> secrets = fileset.supportsSecrets().getSecrets();
    Assertions.assertEquals("mem-plaintext", secrets.get("custom-secret"));
    Assertions.assertFalse(secrets.containsKey("visible-key"));
  }

  @Test
  public void testPreCreateTestConnectionWithSecretBindings() {
    String name = GravitinoITUtils.genRandomName("secret_probe_cat");

    // Goes through client -> REST -> dispatchers -> CatalogManager with the in-memory provider.
    Assertions.assertDoesNotThrow(
        () ->
            metalake.testConnection(
                name,
                Catalog.Type.FILESET,
                "hadoop",
                "comment",
                ImmutableMap.of(),
                // location is required by the fileset probe. Supplying it only as a binding makes
                // this fail when a dispatcher drops the binding.
                ImmutableMap.of("location", new SecretBinding("memory", baseLocation)),
                ImmutableMap.of()));

    // The test must not create the catalog or leave anything behind.
    Assertions.assertFalse(metalake.catalogExists(name));
  }

  @Test
  public void testPreCreateTestConnectionResolvesSecretReferences() {
    Assumptions.assumeTrue(
        embeddedMode, "The test-only reference provider needs an embedded server");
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

    // The server resolves the reference exactly once for the probe.
    Assertions.assertEquals(List.of("external-secret"), READ_PATHS);
    // ...and the test must not create the catalog.
    Assertions.assertFalse(metalake.catalogExists(name));
  }

  @Test
  public void testAlterSchemaSecretBinding() throws IOException {
    String name = GravitinoITUtils.genRandomName("secret_schema");
    catalog
        .asSchemas()
        .createSchema(
            name,
            "comment",
            ImmutableMap.of("location", baseLocation + "/" + name),
            ImmutableMap.of("schema-secret", new SecretBinding("memory", "old")),
            ImmutableMap.of());
    try {
      catalog
          .asSchemas()
          .alterSchema(
              name,
              SchemaChange.setSecretBinding("schema-secret", new SecretBinding("memory", "new")));
      Assertions.assertEquals(
          "new",
          catalog.asSchemas().loadSchema(name).supportsSecrets().getSecrets().get("schema-secret"));

      // The server shares this JVM only in embedded mode, so only then can the test read the URN.
      SecretUrn urn = null;
      if (ITUtils.EMBEDDED_TEST_MODE.equals(testMode)) {
        urn =
            SecretUrn.parse(
                GravitinoEnv.getInstance()
                    .entityStore()
                    .get(
                        NameIdentifier.of(metalakeName, catalogName, name),
                        Entity.EntityType.SCHEMA,
                        SchemaEntity.class)
                    .properties()
                    .get("schema-secret"));
        Assertions.assertEquals("new", GravitinoEnv.getInstance().secretManager().readSecret(urn));
      }
      catalog.asSchemas().alterSchema(name, SchemaChange.removeProperty("schema-secret"));
      Assertions.assertFalse(
          catalog
              .asSchemas()
              .loadSchema(name)
              .supportsSecrets()
              .getSecrets()
              .containsKey("schema-secret"));
      if (urn != null) {
        SecretUrn removed = urn;
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> GravitinoEnv.getInstance().secretManager().readSecret(removed));
      }
    } finally {
      catalog.asSchemas().dropSchema(name, true);
    }
  }
}
