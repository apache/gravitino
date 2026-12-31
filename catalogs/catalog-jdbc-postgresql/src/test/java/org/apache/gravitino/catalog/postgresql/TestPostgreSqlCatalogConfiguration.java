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
package org.apache.gravitino.catalog.postgresql;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.secret.SecretPropertyOperationDispatcher;
import org.apache.gravitino.secret.SecretUrn;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests database resolution before catalog operations are initialized. */
class TestPostgreSqlCatalogConfiguration {

  @Test
  void testGetCatalogSecretsWithSecretBackedJdbcUrl() throws Exception {
    NameIdentifier id = NameIdentifier.of("metalake", "postgres_catalog");
    String jdbcUrl = "jdbc:postgresql://localhost/demo";
    String urn = "urn:gravitino-secret:memory:catalog:10:jdbc-url";
    CatalogEntity entity =
        CatalogEntity.builder()
            .withId(10L)
            .withName(id.name())
            .withNamespace(id.namespace())
            .withType(Catalog.Type.RELATIONAL)
            .withProvider("jdbc-postgresql")
            .withProperties(Map.of("jdbc-url", urn))
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    var store = mock(EntityStore.class);
    when(store.get(id, Entity.EntityType.CATALOG, CatalogEntity.class)).thenReturn(entity);
    var secrets = mock(SecretManager.class);
    ClassLoader serverLoader = Thread.currentThread().getContextClassLoader();
    when(secrets.readSecret(SecretUrn.parse(urn)))
        .thenAnswer(
            call -> {
              Assertions.assertSame(serverLoader, Thread.currentThread().getContextClassLoader());
              return jdbcUrl;
            });
    Config config = new Config(false) {};
    config.set(Configs.CATALOG_LOAD_ISOLATED, false);
    var ids = new RandomIdGenerator();
    try (var catalogManager = new CatalogManager(config, store, ids, secrets)) {
      var dispatcher = new SecretPropertyOperationDispatcher(catalogManager, store, ids, secrets);
      Assertions.assertEquals(
          Map.of("jdbc-url", jdbcUrl), dispatcher.getSecrets(id, Entity.EntityType.CATALOG, false));
    }
  }

  @Test
  void testProposedConfigurationRejectsDatabaseMismatchBeforeInitialization() {
    Map<String, String> configuration =
        new HashMap<>(
            Map.of(
                "jdbc-url",
                "jdbc:postgresql://localhost/demo",
                "jdbc-database",
                "other",
                "jdbc-driver",
                "org.postgresql.Driver",
                "jdbc-user",
                "unused",
                "jdbc-password",
                "unused",
                "verify-on-create",
                "false"));
    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> new PostgreSqlCatalog().validateConfiguration(configuration));
    Assertions.assertTrue(error.getMessage().contains("jdbc-database must match"));
    Assertions.assertEquals("other", configuration.get("jdbc-database"));
    configuration.put("jdbc-database", "demo");
    Assertions.assertDoesNotThrow(
        () -> new PostgreSqlCatalog().validateConfiguration(configuration));
  }

  @ParameterizedTest
  @CsvSource(
      value = {
        "jdbc:postgresql://localhost:5432/demo|demo",
        "jdbc:postgresql:demo|demo",
        "jdbc:postgresql://host1:5432,host2:5432/demo?ssl=true|demo",
        "jdbc:postgresql://localhost/my%20db|my db",
        "jdbc:postgresql://localhost/demo?currentSchema=other|demo",
        "jdbc:postgresql://localhost/demo?PGDBNAME=other|other"
      },
      delimiter = '|')
  void testDatabaseFromUrl(String url, String database) {
    Map<String, String> config = Map.of("jdbc-url", url);
    Map<String, String> resolved = captureOperationsConfig(config);
    Assertions.assertEquals(database, resolved.get("jdbc-database"));
    Assertions.assertEquals(url, resolved.get("jdbc-url"));
    Assertions.assertFalse(config.containsKey("jdbc-database"));
  }

  @ParameterizedTest
  @CsvSource(
      value = {
        "jdbc:postgresql://localhost:5432/demo|demo",
        "jdbc:postgresql://localhost/my%20db|my db",
        "jdbc:postgresql://localhost/|explicit"
      },
      delimiter = '|')
  void testExplicitDatabase(String url, String database) {
    Map<String, String> config = Map.of("jdbc-url", url, "jdbc-database", database);
    Assertions.assertEquals(config, captureOperationsConfig(config));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "jdbc:postgresql://localhost/demo",
        "jdbc:postgresql://localhost/demo?PGDBNAME=other"
      })
  void testConflictingDatabaseRejected(String url) {
    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                new PostgreSqlCatalog()
                    .withCatalogConf(Map.of("jdbc-url", url, "jdbc-database", "conflicting")));
    Assertions.assertEquals(
        "jdbc-database must match the database specified in jdbc-url", error.getMessage());
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {" ", "\t"})
  void testBlankExplicitDatabaseRejected(String database) {
    Map<String, String> config = new HashMap<>();
    config.put("jdbc-url", "jdbc:postgresql://localhost:5432/demo");
    config.put("jdbc-database", database);
    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> new PostgreSqlCatalog().withCatalogConf(config));
    Assertions.assertTrue(error.getMessage().contains("jdbc-database"));
  }

  @Test
  void testMissingDatabaseRejectedBeforeFirstOperation() {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            new PostgreSqlCatalog()
                .withCatalogConf(Map.of("jdbc-url", "jdbc:postgresql://localhost/")));
  }

  @ParameterizedTest
  @CsvSource(
      value = {
        "invalid|",
        "invalid|demo",
        "jdbc:mysql://localhost/demo|",
        "jdbc:mysql://localhost/demo|demo",
        "jdbc:postgresql://localhost:invalid/demo|",
        "jdbc:postgresql://localhost:invalid/demo|demo",
        "jdbc:postgresql://localhost:5432|",
        "jdbc:postgresql://localhost:5432|demo"
      },
      delimiter = '|')
  void testInvalidUrlRejected(String url, String database) {
    Map<String, String> config = new HashMap<>();
    config.put("jdbc-url", url);
    if (database != null) {
      config.put("jdbc-database", database);
    }
    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> new PostgreSqlCatalog().withCatalogConf(config));
    Assertions.assertEquals("Invalid PostgreSQL jdbc-url", error.getMessage());
  }

  @Test
  void testMissingUrlRejected() {
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> new PostgreSqlCatalog().withCatalogConf(Map.of()));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> new PostgreSqlCatalog().withCatalogConf(Map.of("jdbc-database", "demo")));
  }

  private static Map<String, String> captureOperationsConfig(Map<String, String> config) {
    CapturingCatalog catalog = new CapturingCatalog();
    catalog.withCatalogConf(config);
    catalog.withCatalogEntity(
        CatalogEntity.builder()
            .withId(1L)
            .withName("test")
            .withNamespace(Namespace.of("metalake"))
            .withType(Catalog.Type.RELATIONAL)
            .withProvider(catalog.shortName())
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.EPOCH).build())
            .build());
    Assertions.assertThrows(UnsupportedOperationException.class, catalog::ops);
    return catalog.config;
  }

  private static class CapturingCatalog extends PostgreSqlCatalog {
    private Map<String, String> config;

    /** {@inheritDoc} */
    @Override
    protected CatalogOperations newOps(Map<String, String> conf) {
      config = conf;
      throw new UnsupportedOperationException("Configuration captured without connecting");
    }
  }
}
