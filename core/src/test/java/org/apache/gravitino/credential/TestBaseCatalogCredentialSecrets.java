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
package org.apache.gravitino.credential;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.TestCatalog;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.secret.SecretConstants;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.secret.SecretProviderRegistry;
import org.apache.gravitino.secret.SecretUrn;
import org.apache.gravitino.secret.memory.InMemorySecretsProvider;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Verifies that {@code propertiesWithCredentialProviders} resolves entity secret URNs to plaintext
 * via the catalog's {@link SecretManager}.
 */
public class TestBaseCatalogCredentialSecrets {

  @Test
  void testS3SecretKeyAutoDetectedWithoutExplicitProviders() {
    Map<String, String> entityProps =
        Map.of(
            S3SecretKeyCredential.GRAVITINO_S3_STATIC_ACCESS_KEY_ID,
            "AKIATEST",
            S3SecretKeyCredential.GRAVITINO_S3_STATIC_SECRET_ACCESS_KEY,
            "secret-sk");

    CatalogEntity entity =
        CatalogEntity.builder()
            .withId(2L)
            .withName("s3-static-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(Catalog.Type.FILESET)
            .withProvider("test")
            .withProperties(entityProps)
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .build();

    TestCatalog catalog = new TestCatalog().withCatalogEntity(entity).withCatalogConf(entityProps);

    Map<String, String> withProviders = catalog.propertiesWithCredentialProviders();
    Assertions.assertTrue(
        withProviders
            .get(CredentialConstants.CREDENTIAL_PROVIDERS)
            .contains(S3SecretKeyCredential.S3_SECRET_KEY_CREDENTIAL_TYPE));
    Assertions.assertEquals(
        "AKIATEST", withProviders.get(S3SecretKeyCredential.GRAVITINO_S3_STATIC_ACCESS_KEY_ID));
    Assertions.assertEquals(
        "secret-sk",
        withProviders.get(S3SecretKeyCredential.GRAVITINO_S3_STATIC_SECRET_ACCESS_KEY));
  }

  @Test
  void testExplicitProvidersAreNotOverriddenByStaticDetection() {
    Map<String, String> entityProps =
        Map.of(
            CredentialConstants.CREDENTIAL_PROVIDERS,
            "s3-token",
            S3SecretKeyCredential.GRAVITINO_S3_STATIC_ACCESS_KEY_ID,
            "AKIATEST",
            S3SecretKeyCredential.GRAVITINO_S3_STATIC_SECRET_ACCESS_KEY,
            "secret-sk");

    CatalogEntity entity =
        CatalogEntity.builder()
            .withId(3L)
            .withName("s3-token-and-static")
            .withNamespace(Namespace.of("metalake"))
            .withType(Catalog.Type.FILESET)
            .withProvider("test")
            .withProperties(entityProps)
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .build();

    TestCatalog catalog = new TestCatalog().withCatalogEntity(entity).withCatalogConf(entityProps);

    Map<String, String> withProviders = catalog.propertiesWithCredentialProviders();
    String providers = withProviders.get(CredentialConstants.CREDENTIAL_PROVIDERS);
    Assertions.assertEquals("s3-token", providers);
    Assertions.assertFalse(
        providers.contains(S3SecretKeyCredential.S3_SECRET_KEY_CREDENTIAL_TYPE),
        "must not append s3-secret-key beside s3-token (path-based vending rejects mixed providers)");
  }

  @Test
  void testPropertiesWithCredentialProvidersResolvesEntityUrn() throws Exception {
    try (SecretManager secretManager = memorySecretManager()) {
      SecretUrn urn =
          SecretUrn.buildWriteThrough(
              "memory",
              Map.of(
                  SecretConstants.ATTR_ENTITY_TYPE,
                  "catalog",
                  SecretConstants.ATTR_ENTITY_ID,
                  "1",
                  SecretConstants.ATTR_PROPERTY_KEY,
                  "jdbc-password"));
      secretManager
          .getRegistry()
          .getProvider(urn.providerName())
          .writeSecretVersion(urn, "plain-jdbc-pass");

      Map<String, String> entityProps =
          Map.of(
              CredentialConstants.CREDENTIAL_PROVIDERS,
              JdbcCredential.JDBC_CREDENTIAL_TYPE,
              JdbcCredential.GRAVITINO_JDBC_USER,
              "iceberg",
              JdbcCredential.GRAVITINO_JDBC_PASSWORD,
              urn.toString());

      CatalogEntity entity =
          CatalogEntity.builder()
              .withId(1L)
              .withName("jdbc-secret-catalog")
              .withNamespace(Namespace.of("metalake"))
              .withType(Catalog.Type.RELATIONAL)
              .withProvider("test")
              .withProperties(entityProps)
              .withAuditInfo(
                  AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
              .build();

      TestCatalog catalog =
          new TestCatalog()
              .withCatalogEntity(entity)
              .withCatalogConf(entityProps)
              .withSecretManager(secretManager);

      Assertions.assertEquals(
          "plain-jdbc-pass",
          catalog.propertiesWithCredentialProviders().get(JdbcCredential.GRAVITINO_JDBC_PASSWORD));

      Optional<Credential> credential =
          catalog
              .catalogCredentialManager()
              .getCredential(
                  JdbcCredential.JDBC_CREDENTIAL_TYPE, new CatalogCredentialContext("user"));

      Assertions.assertTrue(credential.isPresent());
      JdbcCredential jdbc = (JdbcCredential) credential.get();
      Assertions.assertEquals("iceberg", jdbc.jdbcUser());
      Assertions.assertEquals("plain-jdbc-pass", jdbc.jdbcPassword());
    }
  }

  @Test
  void testPropertiesWithCredentialProvidersWithoutSecretManagerKeepsUrn() {
    String urn = "urn:gravitino-secret:memory:catalog:1:jdbc-password";
    Map<String, String> entityProps =
        Map.of(
            CredentialConstants.CREDENTIAL_PROVIDERS,
            JdbcCredential.JDBC_CREDENTIAL_TYPE,
            JdbcCredential.GRAVITINO_JDBC_USER,
            "iceberg",
            JdbcCredential.GRAVITINO_JDBC_PASSWORD,
            urn);

    CatalogEntity entity =
        CatalogEntity.builder()
            .withId(1L)
            .withName("jdbc-secret-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(Catalog.Type.RELATIONAL)
            .withProvider("test")
            .withProperties(entityProps)
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .build();

    TestCatalog catalog = new TestCatalog().withCatalogEntity(entity).withCatalogConf(entityProps);

    Assertions.assertEquals(
        urn,
        catalog.propertiesWithCredentialProviders().get(JdbcCredential.GRAVITINO_JDBC_PASSWORD));
  }

  @Test
  void testCredentialManagerDoesNotReadSecretTwice() throws Exception {
    try (SecretManager secretManager = Mockito.spy(memorySecretManager())) {
      SecretUrn urn =
          SecretUrn.buildWriteThrough(
              "memory",
              Map.of(
                  SecretConstants.ATTR_ENTITY_TYPE,
                  "catalog",
                  SecretConstants.ATTR_ENTITY_ID,
                  "5",
                  SecretConstants.ATTR_PROPERTY_KEY,
                  "jdbc-password"));
      secretManager
          .getRegistry()
          .getProvider(urn.providerName())
          .writeSecretVersion(urn, "plain-jdbc-pass");

      Map<String, String> entityProps =
          Map.of(
              CredentialConstants.CREDENTIAL_PROVIDERS,
              JdbcCredential.JDBC_CREDENTIAL_TYPE,
              JdbcCredential.GRAVITINO_JDBC_USER,
              "iceberg",
              JdbcCredential.GRAVITINO_JDBC_PASSWORD,
              urn.toString());
      CatalogEntity entity =
          CatalogEntity.builder()
              .withId(5L)
              .withName("flaky-secret")
              .withNamespace(Namespace.of("metalake"))
              .withType(Catalog.Type.RELATIONAL)
              .withProvider("test")
              .withProperties(entityProps)
              .withAuditInfo(
                  AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
              .build();
      TestCatalog catalog =
          new TestCatalog()
              .withCatalogEntity(entity)
              .withCatalogConf(entityProps)
              .withSecretManager(secretManager);
      Mockito.doCallRealMethod()
          .doThrow(new IllegalArgumentException("Secret not found"))
          .when(secretManager)
          .readSecret(Mockito.any());

      JdbcCredential credential =
          (JdbcCredential)
              catalog
                  .catalogCredentialManager()
                  .getCredentialProvider(JdbcCredential.JDBC_CREDENTIAL_TYPE)
                  .get()
                  .getCredential(null);

      Assertions.assertEquals("plain-jdbc-pass", credential.jdbcPassword());
    }
  }

  private static SecretManager memorySecretManager() {
    Config config = new Config(false) {};
    Properties properties = new Properties();
    properties.setProperty(SecretProviderRegistry.GRAVITINO_SECRET_PROVIDERS, "memory");
    properties.setProperty(
        SecretProviderRegistry.GRAVITINO_SECRET_PROVIDER_PREFIX
            + "memory."
            + SecretProviderRegistry.CLASS_NAME,
        InMemorySecretsProvider.class.getName());
    config.loadFromProperties(properties);
    return new SecretManager(config);
  }
}
