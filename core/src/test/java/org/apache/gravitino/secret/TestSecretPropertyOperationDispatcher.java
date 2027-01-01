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
package org.apache.gravitino.secret;

import static org.apache.gravitino.TestBasePropertiesMetadata.TEST_REQUIRED_KEY;
import static org.apache.gravitino.TestCatalog.PROPERTY_KEY1;
import static org.apache.gravitino.TestCatalog.PROPERTY_KEY2;
import static org.apache.gravitino.TestCatalog.PROPERTY_KEY5_PREFIX;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.ModelOperationDispatcher;
import org.apache.gravitino.catalog.SchemaDispatcher;
import org.apache.gravitino.catalog.SchemaOperationDispatcher;
import org.apache.gravitino.catalog.TableOperationDispatcher;
import org.apache.gravitino.catalog.TestOperationDispatcher;
import org.apache.gravitino.catalog.TopicOperationDispatcher;
import org.apache.gravitino.catalog.ViewOperationDispatcher;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.exceptions.ServiceUnavailableException;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.storage.S3Properties;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Exercises {@link SecretPropertyOperationDispatcher#getSecrets} for each entity-type loader,
 * including the metalake / table / topic / view / model branches that were previously untested.
 */
public class TestSecretPropertyOperationDispatcher extends TestOperationDispatcher {

  private static final String SCHEMA = "secret_schema";
  private static final Map<String, String> SECRET_PROPS =
      ImmutableMap.of("k1", "v1", "custom-token", "s3cr3t", "visible", "ok");

  private static SecretPropertyOperationDispatcher secretDispatcher;
  private static SchemaOperationDispatcher schemaOperationDispatcher;
  private static TableOperationDispatcher tableOperationDispatcher;
  private static TopicOperationDispatcher topicOperationDispatcher;
  private static ViewOperationDispatcher viewOperationDispatcher;
  private static ModelOperationDispatcher modelOperationDispatcher;

  @BeforeAll
  public static void initialize() throws IOException, IllegalAccessException {
    schemaOperationDispatcher =
        new SchemaOperationDispatcher(catalogManager, entityStore, idGenerator, secretManager);
    tableOperationDispatcher =
        new TableOperationDispatcher(catalogManager, entityStore, idGenerator, secretManager);
    topicOperationDispatcher =
        new TopicOperationDispatcher(catalogManager, entityStore, idGenerator, secretManager);
    Supplier<SchemaDispatcher> schemaDispatcherSupplier = () -> schemaOperationDispatcher;
    viewOperationDispatcher =
        new ViewOperationDispatcher(
            catalogManager, entityStore, idGenerator, schemaDispatcherSupplier, secretManager);
    modelOperationDispatcher =
        new ModelOperationDispatcher(catalogManager, entityStore, idGenerator, secretManager);
    secretDispatcher =
        new SecretPropertyOperationDispatcher(
            catalogManager, entityStore, idGenerator, secretManager);

    Config config = mock(Config.class);
    doReturn(100000L).when(config).get(Configs.TREE_LOCK_MAX_NODE_IN_MEMORY);
    doReturn(1000L).when(config).get(Configs.TREE_LOCK_MIN_NODE_IN_MEMORY);
    doReturn(36000L).when(config).get(Configs.TREE_LOCK_CLEAN_INTERVAL);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalSchemaDispatcher", schemaOperationDispatcher, true);

    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(metalake, catalog, SCHEMA), "comment", ImmutableMap.of("k1", "v1"));
  }

  /**
   * Catalog getSecrets with {@code includeStaticCredentials=false} omits S3 keys inferred from the
   * catalog property map while keeping other secrets.
   */
  @Test
  public void testGetCatalogSecretsOmitsStaticCredentialsWithoutInclude() {
    NameIdentifier catalogIdent = NameIdentifier.of(metalake, "secret_omit_catalog");
    Map<String, String> props =
        ImmutableMap.<String, String>builder()
            .put(PROPERTY_KEY1, "value1")
            .put(PROPERTY_KEY2, "value2")
            .put(PROPERTY_KEY5_PREFIX + "1", "value3")
            .put(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID, "AKIA")
            .put(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY, "secret")
            .put("custom-token", "keep-me")
            .build();
    catalogManager.createCatalog(catalogIdent, Catalog.Type.RELATIONAL, "test", "comment", props);
    try {
      // Provider inference resolves all catalog URNs, including omitted credentials.
      // The secrets endpoint should classify keys directly from the stored properties.
      SecretManager providerResolver = mock(SecretManager.class);
      catalogManager.doWithCatalog(
          catalogIdent,
          c -> {
            c.withSecretManager(providerResolver);
            return null;
          });
      Map<String, String> withInclude =
          secretDispatcher.getSecrets(catalogIdent, Entity.EntityType.CATALOG, true);
      Assertions.assertEquals("AKIA", withInclude.get(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID));
      Assertions.assertEquals(
          "secret", withInclude.get(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY));
      Assertions.assertEquals("keep-me", withInclude.get("custom-token"));

      Map<String, String> withoutInclude =
          secretDispatcher.getSecrets(catalogIdent, Entity.EntityType.CATALOG, false);
      Assertions.assertFalse(withoutInclude.containsKey(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID));
      Assertions.assertFalse(
          withoutInclude.containsKey(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY));
      Assertions.assertEquals("keep-me", withoutInclude.get("custom-token"));
      verifyNoInteractions(providerResolver);
    } finally {
      catalogManager.dropCatalog(catalogIdent, true);
    }
  }

  /**
   * Non-catalog objects omit canonical static credential keys present on their own property map
   * when {@code includeStaticCredentials=false}, without relying on catalog-inferred providers.
   */
  @Test
  public void testGetSchemaSecretsOmitStaticKeysWithoutInclude() {
    NameIdentifier schemaIdent = NameIdentifier.of(metalake, catalog, "secret_omit_schema");
    Map<String, String> staticAndCustom =
        ImmutableMap.of(
            TEST_REQUIRED_KEY,
            "v1",
            S3Properties.GRAVITINO_S3_ACCESS_KEY_ID,
            "AKIA",
            S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY,
            "secret",
            "custom-token",
            "keep-me");
    schemaOperationDispatcher.createSchema(schemaIdent, "comment", staticAndCustom);

    Map<String, String> withInclude =
        secretDispatcher.getSecrets(schemaIdent, Entity.EntityType.SCHEMA, true);
    Assertions.assertEquals("AKIA", withInclude.get(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID));
    Assertions.assertEquals("keep-me", withInclude.get("custom-token"));

    Map<String, String> withoutInclude =
        secretDispatcher.getSecrets(schemaIdent, Entity.EntityType.SCHEMA, false);
    Assertions.assertFalse(withoutInclude.containsKey(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID));
    Assertions.assertFalse(withoutInclude.containsKey(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY));
    Assertions.assertEquals("keep-me", withoutInclude.get("custom-token"));
  }

  @Test
  void testOmittedStorageCredentialDoesNotContactProvider() throws Exception {
    NameIdentifier id = NameIdentifier.of(metalake, catalog, SCHEMA);
    EntityStore store = mock(EntityStore.class);
    SchemaEntity schema = mock(SchemaEntity.class);
    String key = "lance.storage.aws_secret_access_key";
    String urn = "urn:gravitino-secret:memory:schema:5:" + key;
    when(schema.properties()).thenReturn(Map.of(key, urn, "custom-token", "keep"));
    when(store.get(id, Entity.EntityType.SCHEMA, SchemaEntity.class)).thenReturn(schema);
    SecretManager sm = mock(SecretManager.class);
    when(sm.readSecret(SecretUrn.parse(urn)))
        .thenThrow(new IllegalArgumentException("unavailable test provider"));
    SecretPropertyOperationDispatcher dispatcher =
        new SecretPropertyOperationDispatcher(catalogManager, store, idGenerator, sm);
    Assertions.assertEquals(
        Map.of("custom-token", "keep"), dispatcher.getSecrets(id, Entity.EntityType.SCHEMA, false));
    verifyNoInteractions(sm);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> dispatcher.getSecrets(id, Entity.EntityType.SCHEMA, true));
  }

  @Test
  void testColdCatalogSecretsSkipOmittedCredentialProvider() throws IOException {
    NameIdentifier id = NameIdentifier.of(metalake, "cold_secret_catalog");
    String key = "lance.storage.aws_secret_access_key";
    catalogManager.createCatalog(
        id,
        Catalog.Type.RELATIONAL,
        "test",
        "comment",
        Map.of(
            PROPERTY_KEY1,
            "value1",
            PROPERTY_KEY2,
            "value2",
            PROPERTY_KEY5_PREFIX + "1",
            "value3",
            "custom-token",
            "keep"));
    CatalogEntity entity = entityStore.get(id, Entity.EntityType.CATALOG, CatalogEntity.class);
    String urn = "urn:gravitino-secret:memory:catalog:" + entity.id() + ":" + key;
    Map<String, String> raw = new HashMap<>(entity.getProperties());
    raw.put(key, urn);
    entityStore.put(entity.toBuilder().withProperties(raw).build(), true);

    Config config = new Config(false) {};
    config.set(Configs.CATALOG_LOAD_ISOLATED, false);
    SecretManager manager = spy(secretManager);
    doThrow(new ServiceUnavailableException("Fixture provider unavailable"))
        .when(manager)
        .readSecret(SecretUrn.parse(urn));
    try (CatalogManager cold = new CatalogManager(config, entityStore, idGenerator, manager)) {
      // Keep the catalog out of the connector cache.
      cold.setMetalakeInUseStatus(id, true);
      var dispatcher =
          new SecretPropertyOperationDispatcher(cold, entityStore, idGenerator, manager);
      Assertions.assertEquals(
          Map.of("custom-token", "keep"),
          dispatcher.getSecrets(id, Entity.EntityType.CATALOG, false));
      verifyNoInteractions(manager);
      Assertions.assertThrows(
          ServiceUnavailableException.class,
          () -> dispatcher.getSecrets(id, Entity.EntityType.CATALOG, true));
    } finally {
      entityStore.put(entity, true);
      catalogManager.dropCatalog(id, true);
    }
  }

  @Test
  public void testGetSecretsForMetalake() throws IOException {
    BaseMetalake stored =
        entityStore.get(
            NameIdentifier.of(metalake), Entity.EntityType.METALAKE, BaseMetalake.class);
    BaseMetalake updated =
        BaseMetalake.builder()
            .withId(stored.id())
            .withName(stored.name())
            .withComment(stored.comment())
            .withProperties(SECRET_PROPS)
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .withVersion(SchemaVersion.V_0_1)
            .build();
    entityStore.put(updated, true);

    Map<String, String> secrets =
        secretDispatcher.getSecrets(NameIdentifier.of(metalake), Entity.EntityType.METALAKE, true);
    Assertions.assertEquals("s3cr3t", secrets.get("custom-token"));
    Assertions.assertFalse(secrets.containsKey("visible"));
  }

  @Test
  public void testGetSecretsForTable() {
    NameIdentifier tableIdent = NameIdentifier.of(metalake, catalog, SCHEMA, "secret_table");
    Column[] columns = {Column.of("id", Types.IntegerType.get())};
    tableOperationDispatcher.createTable(
        tableIdent, columns, "comment", SECRET_PROPS, new Transform[0]);

    Map<String, String> secrets =
        secretDispatcher.getSecrets(tableIdent, Entity.EntityType.TABLE, true);
    Assertions.assertEquals("s3cr3t", secrets.get("custom-token"));
    Assertions.assertFalse(secrets.containsKey("visible"));
  }

  @Test
  void testTableSecretsIgnoreLegacyConnectorReferences() {
    NameIdentifier tableIdent = NameIdentifier.of(metalake, catalog, SCHEMA, "legacy_secret_table");
    String key = "lance.storage.aws_secret_access_key";
    String urn = "urn:gravitino-secret:memory:catalog:5:" + key;
    catalogManager.doWithCatalog(
        NameIdentifier.of(metalake, catalog),
        c ->
            ((TableCatalog) c.ops())
                .createTable(
                    tableIdent,
                    new Column[] {Column.of("id", Types.IntegerType.get())},
                    "comment",
                    Map.of(key, urn, "custom-token", "inline-value"),
                    new Transform[0]));
    SecretManager manager = mock(SecretManager.class);
    when(manager.readSecret(SecretUrn.parse(urn))).thenReturn("different-object-value");
    var dispatcher =
        new SecretPropertyOperationDispatcher(catalogManager, entityStore, idGenerator, manager);
    Assertions.assertEquals(
        Map.of("custom-token", "inline-value"),
        dispatcher.getSecrets(tableIdent, Entity.EntityType.TABLE, true));
    verifyNoInteractions(manager);
  }

  @Test
  public void testGetSecretsForTopic() {
    NameIdentifier topicIdent = NameIdentifier.of(metalake, catalog, SCHEMA, "secret_topic");
    topicOperationDispatcher.createTopic(topicIdent, "comment", null, SECRET_PROPS);

    Map<String, String> secrets =
        secretDispatcher.getSecrets(topicIdent, Entity.EntityType.TOPIC, true);
    Assertions.assertEquals("s3cr3t", secrets.get("custom-token"));
    Assertions.assertFalse(secrets.containsKey("visible"));
  }

  @Test
  public void testGetSecretsForView() {
    NameIdentifier viewIdent = NameIdentifier.of(metalake, catalog, SCHEMA, "secret_view");
    Representation[] representations =
        new Representation[] {
          SQLRepresentation.builder().withDialect("spark").withSql("SELECT 1").build()
        };
    viewOperationDispatcher.createView(
        viewIdent, "comment", new Column[0], representations, null, null, SECRET_PROPS);

    Map<String, String> secrets =
        secretDispatcher.getSecrets(viewIdent, Entity.EntityType.VIEW, true);
    Assertions.assertEquals("s3cr3t", secrets.get("custom-token"));
    Assertions.assertFalse(secrets.containsKey("visible"));
  }

  @Test
  public void testGetSecretsForModel() {
    NameIdentifier modelIdent =
        NameIdentifierUtil.ofModel(metalake, catalog, SCHEMA, "secret_model");
    modelOperationDispatcher.registerModel(modelIdent, "comment", SECRET_PROPS);

    Map<String, String> secrets =
        secretDispatcher.getSecrets(modelIdent, Entity.EntityType.MODEL, true);
    Assertions.assertEquals("s3cr3t", secrets.get("custom-token"));
    Assertions.assertFalse(secrets.containsKey("visible"));
  }

  @Test
  public void testResolvePropertiesMetadataFallsBackOnUnsupportedOperation() {
    CatalogManager.CatalogWrapper wrapper = mock(CatalogManager.CatalogWrapper.class);
    try {
      when(wrapper.doWithPropertiesMeta(org.mockito.ArgumentMatchers.any()))
          .thenThrow(new UnsupportedOperationException("no metadata"));
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    org.apache.gravitino.connector.PropertiesMetadata metadata =
        SecretPropertyOperationDispatcher.resolvePropertiesMetadata(
            wrapper, HasPropertyMetadata::catalogPropertiesMetadata);
    Assertions.assertSame(FallbackPropertiesMetadata.INSTANCE, metadata);
    // Official non-hidden keys stay out of getSecrets.
    Assertions.assertFalse(
        SecretPropertyUtils.shouldRecoverSensitiveNamedSecret("credential-providers", metadata));
    // Declared hidden cloud credentials fuzzy-recover into getSecrets (USE_SECRETS / owner).
    Assertions.assertTrue(
        SecretPropertyUtils.shouldRecoverSensitiveNamedSecret("s3-access-key-id", metadata));
    Assertions.assertTrue(
        SecretPropertyUtils.shouldRecoverSensitiveNamedSecret("s3-secret-access-key", metadata));
    // Undeclared sensitive names still fuzzy-recover.
    Assertions.assertTrue(
        SecretPropertyUtils.shouldRecoverSensitiveNamedSecret("custom-token", metadata));
    // AWS access-key pair is catalog-only (BaseCatalogPropertiesMetadata), not in this entity
    // fallback — same exclusion as fileset/schema STORAGE_PROPERTY_ENTRIES. Undeclared sensitive
    // names still fuzzy-recover.
    Assertions.assertFalse(metadata.containsProperty("aws-access-key-id"));
    Assertions.assertFalse(metadata.containsProperty("aws-secret-access-key"));
    Assertions.assertTrue(
        SecretPropertyUtils.shouldRecoverSensitiveNamedSecret("aws-access-key-id", metadata));
    Assertions.assertTrue(
        SecretPropertyUtils.shouldRecoverSensitiveNamedSecret("aws-secret-access-key", metadata));
  }
}
