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
import static org.apache.gravitino.TestCatalog.PROPERTY_HIDDEN_KEY;
import static org.apache.gravitino.TestCatalog.PROPERTY_KEY1;
import static org.apache.gravitino.TestCatalog.PROPERTY_KEY2;
import static org.apache.gravitino.TestCatalog.PROPERTY_KEY5_PREFIX;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.TestCatalog;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.ModelOperationDispatcher;
import org.apache.gravitino.catalog.SchemaDispatcher;
import org.apache.gravitino.catalog.SchemaOperationDispatcher;
import org.apache.gravitino.catalog.TableOperationDispatcher;
import org.apache.gravitino.catalog.TestOperationDispatcher;
import org.apache.gravitino.catalog.TopicOperationDispatcher;
import org.apache.gravitino.catalog.ViewOperationDispatcher;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.BaseCatalogPropertiesMetadata;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.storage.S3Properties;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.ThrowableFunction;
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
    } finally {
      catalogManager.dropCatalog(catalogIdent, true);
    }
  }

  @Test
  public void testGetCatalogSecretsOmitsCatalogDeclaredStaticCredentials() {
    NameIdentifier catalogIdent = NameIdentifier.of(metalake, "secret_declared_static_catalog");
    Map<String, String> props =
        ImmutableMap.<String, String>builder()
            .put(StaticCredentialTestCatalog.CUSTOM_USER_KEY, "alice")
            .put(StaticCredentialTestCatalog.CUSTOM_PASSWORD_KEY, "db-secret")
            .put(StaticCredentialTestCatalog.CUSTOM_OTHER_SECRET_KEY, "keep-hidden")
            .put("custom-token", "keep-token")
            .put(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID, "AKIA")
            .put(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY, "s3-secret")
            .build();
    catalogManager.createCatalog(
        catalogIdent,
        Catalog.Type.RELATIONAL,
        StaticCredentialTestCatalog.PROVIDER,
        "comment",
        props);
    try {
      Map<String, String> withInclude =
          secretDispatcher.getSecrets(catalogIdent, Entity.EntityType.CATALOG, true);
      Assertions.assertEquals(
          "alice", withInclude.get(StaticCredentialTestCatalog.CUSTOM_USER_KEY));
      Assertions.assertEquals(
          "db-secret", withInclude.get(StaticCredentialTestCatalog.CUSTOM_PASSWORD_KEY));
      Assertions.assertEquals(
          "keep-hidden", withInclude.get(StaticCredentialTestCatalog.CUSTOM_OTHER_SECRET_KEY));
      Assertions.assertEquals("keep-token", withInclude.get("custom-token"));
      Assertions.assertEquals("AKIA", withInclude.get(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID));
      Assertions.assertEquals(
          "s3-secret", withInclude.get(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY));

      Map<String, String> withoutInclude =
          secretDispatcher.getSecrets(catalogIdent, Entity.EntityType.CATALOG, false);
      Assertions.assertFalse(
          withoutInclude.containsKey(StaticCredentialTestCatalog.CUSTOM_USER_KEY));
      Assertions.assertFalse(
          withoutInclude.containsKey(StaticCredentialTestCatalog.CUSTOM_PASSWORD_KEY));
      Assertions.assertFalse(withoutInclude.containsKey(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID));
      Assertions.assertFalse(
          withoutInclude.containsKey(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY));
      Assertions.assertEquals(
          "keep-hidden", withoutInclude.get(StaticCredentialTestCatalog.CUSTOM_OTHER_SECRET_KEY));
      Assertions.assertEquals("keep-token", withoutInclude.get("custom-token"));
    } finally {
      catalogManager.dropCatalog(catalogIdent, true);
    }
  }

  @Test
  public void testGetCatalogSecretsWithCatalogDeclaringNoStaticKeys() {
    Assertions.assertTrue(new TestCatalog().staticCredentialKeys().isEmpty());

    NameIdentifier catalogIdent = NameIdentifier.of(metalake, "secret_no_declared_static_catalog");
    Map<String, String> props =
        ImmutableMap.<String, String>builder()
            .put(PROPERTY_KEY1, "value1")
            .put(PROPERTY_KEY2, "value2")
            .put(PROPERTY_KEY5_PREFIX + "1", "value3")
            .put(PROPERTY_HIDDEN_KEY, "keep-hidden")
            .put("custom-password", "keep-custom-password")
            .put(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID, "AKIA")
            .put(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY, "s3-secret")
            .build();
    catalogManager.createCatalog(catalogIdent, Catalog.Type.RELATIONAL, "test", "comment", props);
    try {
      Map<String, String> withInclude =
          secretDispatcher.getSecrets(catalogIdent, Entity.EntityType.CATALOG, true);
      Assertions.assertEquals("keep-hidden", withInclude.get(PROPERTY_HIDDEN_KEY));
      Assertions.assertEquals("keep-custom-password", withInclude.get("custom-password"));
      Assertions.assertEquals("AKIA", withInclude.get(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID));
      Assertions.assertEquals(
          "s3-secret", withInclude.get(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY));

      Map<String, String> withoutInclude =
          secretDispatcher.getSecrets(catalogIdent, Entity.EntityType.CATALOG, false);
      Assertions.assertFalse(withoutInclude.containsKey(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID));
      Assertions.assertFalse(
          withoutInclude.containsKey(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY));
      Assertions.assertEquals("keep-hidden", withoutInclude.get(PROPERTY_HIDDEN_KEY));
      Assertions.assertEquals("keep-custom-password", withoutInclude.get("custom-password"));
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

  @Test
  public void testResolveCatalogStaticCredentialKeysIgnoresNullAndBlankEntries() throws Exception {
    CatalogManager.CatalogWrapper nullWrapper =
        mockWrapperWithCatalog(
            new TestCatalog() {
              @Override
              public Set<String> staticCredentialKeys() {
                return null;
              }
            });
    Assertions.assertTrue(
        SecretPropertyOperationDispatcher.resolveCatalogStaticCredentialKeys(nullWrapper)
            .isEmpty());

    Set<String> declared = new HashSet<>(Arrays.asList(null, "", "   ", "custom-key"));
    CatalogManager.CatalogWrapper mixedWrapper =
        mockWrapperWithCatalog(
            new TestCatalog() {
              @Override
              public Set<String> staticCredentialKeys() {
                return declared;
              }
            });
    Assertions.assertEquals(
        Set.of("custom-key"),
        SecretPropertyOperationDispatcher.resolveCatalogStaticCredentialKeys(mixedWrapper));
  }

  @SuppressWarnings("unchecked")
  private static CatalogManager.CatalogWrapper mockWrapperWithCatalog(BaseCatalog<?> catalog)
      throws Exception {
    CatalogManager.CatalogWrapper wrapper = mock(CatalogManager.CatalogWrapper.class);
    doAnswer(
            invocation -> {
              ThrowableFunction<BaseCatalog, Object> fn = invocation.getArgument(0);
              return fn.apply(catalog);
            })
        .when(wrapper)
        .doWithCatalog(any());
    return wrapper;
  }

  public static class StaticCredentialTestCatalog extends TestCatalog {

    public static final String PROVIDER = "test-static-credential";
    public static final String CUSTOM_USER_KEY = "custom-user";
    public static final String CUSTOM_PASSWORD_KEY = "custom-password";
    public static final String CUSTOM_OTHER_SECRET_KEY = "custom-other-secret";

    public StaticCredentialTestCatalog() {}

    @Override
    public String shortName() {
      return PROVIDER;
    }

    @Override
    public Set<String> staticCredentialKeys() {
      return Set.of(CUSTOM_USER_KEY, CUSTOM_PASSWORD_KEY);
    }

    @Override
    public PropertiesMetadata catalogPropertiesMetadata() throws UnsupportedOperationException {
      return new BaseCatalogPropertiesMetadata() {
        @Override
        protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
          return ImmutableMap.of(
              CUSTOM_USER_KEY,
              PropertyEntry.stringOptionalPropertyEntry(
                  CUSTOM_USER_KEY, "custom user", false, null, true),
              CUSTOM_PASSWORD_KEY,
              PropertyEntry.stringOptionalPropertyEntry(
                  CUSTOM_PASSWORD_KEY, "custom password", false, null, true),
              CUSTOM_OTHER_SECRET_KEY,
              PropertyEntry.stringOptionalPropertyEntry(
                  CUSTOM_OTHER_SECRET_KEY, "custom non-credential secret", false, null, true));
        }
      };
    }
  }
}
