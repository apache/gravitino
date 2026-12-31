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
package org.apache.gravitino.catalog.lakehouse.paimon;

import static org.apache.gravitino.catalog.lakehouse.paimon.PaimonCatalog.CATALOG_PROPERTIES_META;
import static org.apache.gravitino.catalog.lakehouse.paimon.PaimonCatalog.SCHEMA_PROPERTIES_META;
import static org.apache.gravitino.catalog.lakehouse.paimon.PaimonCatalog.TABLE_PROPERTIES_META;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.apache.commons.io.FileUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.PropertiesMetadataHelpers;
import org.apache.gravitino.catalog.lakehouse.paimon.ops.PaimonCatalogOps;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.credential.AzureAccountKeyCredential;
import org.apache.gravitino.credential.CredentialConstants;
import org.apache.gravitino.credential.DlfSecretKeyCredential;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.credential.OSSSecretKeyCredential;
import org.apache.gravitino.credential.S3SecretKeyCredential;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.ViewCatalog;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrders;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.storage.AzureProperties;
import org.apache.gravitino.storage.OSSProperties;
import org.apache.gravitino.storage.S3Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestPaimonCatalog {

  static final HasPropertyMetadata PAIMON_PROPERTIES_METADATA =
      new HasPropertyMetadata() {

        @Override
        public PropertiesMetadata tablePropertiesMetadata() throws UnsupportedOperationException {
          return TABLE_PROPERTIES_META;
        }

        @Override
        public PropertiesMetadata catalogPropertiesMetadata() throws UnsupportedOperationException {
          return CATALOG_PROPERTIES_META;
        }

        @Override
        public PropertiesMetadata schemaPropertiesMetadata() throws UnsupportedOperationException {
          return SCHEMA_PROPERTIES_META;
        }

        @Override
        public PropertiesMetadata filesetPropertiesMetadata() throws UnsupportedOperationException {
          throw new UnsupportedOperationException("Fileset properties are not supported");
        }

        @Override
        public PropertiesMetadata topicPropertiesMetadata() throws UnsupportedOperationException {
          throw new UnsupportedOperationException("Topic properties are not supported");
        }

        @Override
        public PropertiesMetadata modelPropertiesMetadata() throws UnsupportedOperationException {
          throw new UnsupportedOperationException("Model properties are not supported");
        }

        @Override
        public PropertiesMetadata modelVersionPropertiesMetadata()
            throws UnsupportedOperationException {
          throw new UnsupportedOperationException("Does not support model version properties");
        }
      };

  private static String tempDir =
      String.join(File.separator, System.getProperty("java.io.tmpdir"), "paimon_catalog_warehouse");

  @AfterAll
  public static void clean() {
    try {
      FileUtils.deleteDirectory(new File(tempDir));
    } catch (Exception e) {
      // Ignore
    }
  }

  @Test
  void testDefaultNullabilityRestriction(@TempDir Path warehouse) throws Exception {
    try (PaimonCatalogOperations ops = new PaimonCatalogOperations()) {
      ops.paimonCatalogOps =
          new PaimonCatalogOps(
              new PaimonConfig(
                  ImmutableMap.of(
                      PaimonCatalogPropertiesMetadata.WAREHOUSE, warehouse.toString())));
      ops.paimonCatalogOps.createDatabase("db", ImmutableMap.of());
      ops.paimonCatalogOps.createTable(
          "db.people", Schema.newBuilder().column("age", DataTypes.INT()).build());

      UnsupportedOperationException error =
          Assertions.assertThrows(
              UnsupportedOperationException.class,
              () ->
                  ops.alterTable(
                      NameIdentifier.of("db", "people"),
                      TableChange.updateColumnNullability(new String[] {"age"}, false)));
      Assertions.assertTrue(error.getMessage().contains("age"));
      Assertions.assertTrue(error.getMessage().contains("alter-column-null-to-not-null.disabled"));
      Assertions.assertTrue(
          ops.paimonCatalogOps
              .loadTable("db.people")
              .rowType()
              .getFields()
              .get(0)
              .type()
              .isNullable());
    }
  }

  @Test
  public void testCatalogOperation() {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    CatalogEntity entity =
        CatalogEntity.builder()
            .withId(1L)
            .withName("catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .build();

    Map<String, String> conf = Maps.newHashMap();
    conf.put(PaimonCatalogPropertiesMetadata.GRAVITINO_CATALOG_BACKEND, "filesystem");
    conf.put(PaimonCatalogPropertiesMetadata.WAREHOUSE, tempDir);
    PaimonCatalog paimonCatalog =
        new PaimonCatalog().withCatalogConf(conf).withCatalogEntity(entity);
    Assertions.assertTrue(
        paimonCatalog.newCapability().caseSensitiveOnName(Capability.Scope.SCHEMA).supported());
    CatalogOperations catalogOperations = paimonCatalog.ops();
    Assertions.assertInstanceOf(PaimonCatalogOperations.class, catalogOperations);

    PaimonCatalogOperations paimonCatalogOperations = (PaimonCatalogOperations) catalogOperations;
    PaimonCatalogOps paimonCatalogOps = paimonCatalogOperations.paimonCatalogOps;
    Assertions.assertEquals(
        paimonCatalogOperations.listSchemas(Namespace.empty()).length,
        paimonCatalogOps.listDatabases().size());

    // test testConnection
    Assertions.assertDoesNotThrow(
        () ->
            paimonCatalogOperations.testConnection(
                NameIdentifier.of("metalake", "catalog"),
                Catalog.Type.RELATIONAL,
                "paimon",
                "comment",
                ImmutableMap.of()));
  }

  @Test
  void testNonFilesystemBackendRequiresUriBeforeCreate() {
    PaimonCatalog catalog = new PaimonCatalog();
    for (String backend : new String[] {"hive", "jdbc"}) {
      IllegalArgumentException error =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  catalog.validateConfiguration(
                      ImmutableMap.of(
                          PaimonCatalogPropertiesMetadata.GRAVITINO_CATALOG_BACKEND,
                          backend,
                          PaimonCatalogPropertiesMetadata.WAREHOUSE,
                          "s3://bucket/paimon/")),
              backend);
      Assertions.assertTrue(error.getMessage().contains("URI"), error.getMessage());
    }
  }

  @Test
  void testValidBackendConfigurationsAreAccepted() {
    PaimonCatalog catalog = new PaimonCatalog();
    Assertions.assertDoesNotThrow(
        () ->
            catalog.validateConfiguration(
                ImmutableMap.of(
                    PaimonCatalogPropertiesMetadata.GRAVITINO_CATALOG_BACKEND,
                    "filesystem",
                    PaimonCatalogPropertiesMetadata.WAREHOUSE,
                    "/tmp/paimon")));
    Assertions.assertDoesNotThrow(
        () ->
            catalog.validateConfiguration(
                ImmutableMap.of(
                    PaimonCatalogPropertiesMetadata.GRAVITINO_CATALOG_BACKEND,
                    "hive",
                    PaimonCatalogPropertiesMetadata.WAREHOUSE,
                    "s3://bucket/paimon/",
                    PaimonCatalogPropertiesMetadata.URI,
                    "thrift://127.0.0.1:9083")));
  }

  @Test
  void testS3AFileSystemIsAvailable() throws IOException {
    Class<? extends FileSystem> fileSystemClass =
        FileSystem.getFileSystemClass("s3a", new Configuration());

    Assertions.assertEquals("org.apache.hadoop.fs.s3a.S3AFileSystem", fileSystemClass.getName());
  }

  @Test
  void testAsViewCatalog() {
    PaimonCatalog paimonCatalog = newPaimonCatalog("catalog_view");
    ViewCatalog viewCatalog = paimonCatalog.asViewCatalog();
    Assertions.assertNotNull(viewCatalog);
    Assertions.assertSame(paimonCatalog.ops(), viewCatalog);
  }

  @Test
  void testCreateTableRejectsAutoBucketWithBucketKey() {
    PaimonCatalog paimonCatalog = newPaimonCatalog("catalog_dist_validation");
    PaimonCatalogOperations ops = (PaimonCatalogOperations) paimonCatalog.ops();
    String schemaName = "dist_schema";
    ops.createSchema(
        NameIdentifier.of("metalake", "catalog_dist_validation", schemaName), "", Map.of());

    Column[] columns =
        new Column[] {
          Column.of("id", Types.LongType.get(), "id", false, false, null),
          Column.of("name", Types.StringType.get(), "name", true, false, null)
        };
    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.createTable(
                    NameIdentifier.of("metalake", "catalog_dist_validation", schemaName, "t_auto"),
                    columns,
                    "comment",
                    Map.of(),
                    Transforms.EMPTY_TRANSFORM,
                    Distributions.hash(Distributions.AUTO, NamedReference.field("id")),
                    SortOrders.NONE,
                    new Index[] {Indexes.primary("pk", new String[][] {{"id"}})}));
    Assertions.assertTrue(error.getMessage().contains("bucket-key"), error.getMessage());
  }

  @Test
  void testCatalogProperty() throws IOException {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    CatalogEntity entity =
        CatalogEntity.builder()
            .withId(1L)
            .withName("catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .build();

    Map<String, String> conf = Maps.newHashMap();
    conf.put(PaimonCatalogPropertiesMetadata.GRAVITINO_CATALOG_BACKEND, "filesystem");
    conf.put(PaimonCatalogPropertiesMetadata.WAREHOUSE, tempDir);
    try (PaimonCatalogOperations ops = new PaimonCatalogOperations()) {
      ops.initialize(conf, entity.toCatalogInfo(), PAIMON_PROPERTIES_METADATA);
      Map<String, String> map1 = Maps.newHashMap();
      map1.put(PaimonCatalogPropertiesMetadata.GRAVITINO_CATALOG_BACKEND, "test");
      PropertiesMetadata metadata = PAIMON_PROPERTIES_METADATA.catalogPropertiesMetadata();
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> PropertiesMetadataHelpers.validatePropertyForCreate(metadata, map1));

      Map<String, String> map2 = Maps.newHashMap();
      map2.put(PaimonCatalogPropertiesMetadata.GRAVITINO_CATALOG_BACKEND, "filesystem");
      map2.put(PaimonCatalogPropertiesMetadata.WAREHOUSE, "test");
      map2.put(PaimonCatalogPropertiesMetadata.URI, "127.0.0.1");
      Assertions.assertDoesNotThrow(
          () -> PropertiesMetadataHelpers.validatePropertyForCreate(metadata, map2));

      Map<String, String> map3 = Maps.newHashMap();
      Throwable throwable =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () -> PropertiesMetadataHelpers.validatePropertyForCreate(metadata, map3));

      Assertions.assertTrue(
          throwable
              .getMessage()
              .contains(PaimonCatalogPropertiesMetadata.GRAVITINO_CATALOG_BACKEND));
    }
  }

  @Test
  void testJdbcBackendDefaultCredentialProviders() {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    // Test JDBC backend with jdbc-user and jdbc-password
    Map<String, String> jdbcProps = Maps.newHashMap();
    jdbcProps.put(PaimonConstants.CATALOG_BACKEND, "jdbc");
    jdbcProps.put(PaimonConstants.URI, "jdbc:sqlite::memory:");
    jdbcProps.put(PaimonConstants.WAREHOUSE, tempDir);
    jdbcProps.put(PaimonConstants.GRAVITINO_JDBC_USER, "test-user");
    jdbcProps.put(PaimonConstants.GRAVITINO_JDBC_PASSWORD, "test-password");

    CatalogEntity jdbcEntity =
        CatalogEntity.builder()
            .withId(1L)
            .withName("jdbc-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .withProperties(jdbcProps)
            .build();

    PaimonCatalog jdbcCatalog =
        new PaimonCatalog().withCatalogConf(jdbcProps).withCatalogEntity(jdbcEntity);
    Map<String, String> properties = jdbcCatalog.propertiesWithCredentialProviders();

    // Should have jdbc credential provider
    String credentialProviders = properties.get(CredentialConstants.CREDENTIAL_PROVIDERS);
    Assertions.assertNotNull(credentialProviders);
    Assertions.assertTrue(credentialProviders.contains(JdbcCredential.JDBC_CREDENTIAL_TYPE));
  }

  @Test
  void testJdbcBackendWithS3CredentialProviders() {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    // Test JDBC backend with jdbc-user, jdbc-password, and S3 credentials
    Map<String, String> jdbcS3Props = Maps.newHashMap();
    jdbcS3Props.put(PaimonConstants.CATALOG_BACKEND, "jdbc");
    jdbcS3Props.put(PaimonConstants.URI, "jdbc:sqlite::memory:");
    jdbcS3Props.put(PaimonConstants.WAREHOUSE, tempDir);
    jdbcS3Props.put(PaimonConstants.GRAVITINO_JDBC_USER, "test-user");
    jdbcS3Props.put(PaimonConstants.GRAVITINO_JDBC_PASSWORD, "test-password");
    jdbcS3Props.put(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID, "access-key");
    jdbcS3Props.put(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY, "secret-key");

    CatalogEntity jdbcS3Entity =
        CatalogEntity.builder()
            .withId(2L)
            .withName("jdbc-s3-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .withProperties(jdbcS3Props)
            .build();

    PaimonCatalog jdbcS3Catalog =
        new PaimonCatalog().withCatalogConf(jdbcS3Props).withCatalogEntity(jdbcS3Entity);
    Map<String, String> properties = jdbcS3Catalog.propertiesWithCredentialProviders();

    // Should have both jdbc and s3-secret-key credential providers
    String credentialProviders = properties.get(CredentialConstants.CREDENTIAL_PROVIDERS);
    Assertions.assertNotNull(credentialProviders);
    Assertions.assertTrue(credentialProviders.contains(JdbcCredential.JDBC_CREDENTIAL_TYPE));
    Assertions.assertTrue(
        credentialProviders.contains(S3SecretKeyCredential.S3_SECRET_KEY_CREDENTIAL_TYPE));
  }

  @Test
  void testNonJdbcBackendNoDefaultCredentialProviders() {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    // Test non-JDBC backend (filesystem) - should not add default credential providers
    Map<String, String> fsProps = Maps.newHashMap();
    fsProps.put(PaimonConstants.CATALOG_BACKEND, "filesystem");
    fsProps.put(PaimonConstants.WAREHOUSE, tempDir);

    CatalogEntity fsEntity =
        CatalogEntity.builder()
            .withId(3L)
            .withName("fs-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .withProperties(fsProps)
            .build();

    PaimonCatalog fsCatalog =
        new PaimonCatalog().withCatalogConf(fsProps).withCatalogEntity(fsEntity);
    Map<String, String> properties = fsCatalog.propertiesWithCredentialProviders();

    // Should not have credential providers for non-JDBC backend
    String credentialProviders = properties.get(CredentialConstants.CREDENTIAL_PROVIDERS);
    Assertions.assertNull(credentialProviders);
  }

  @Test
  void testDlfCredentialProviderAutoDetected() {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    Map<String, String> dlfProps = Maps.newHashMap();
    dlfProps.put(PaimonConstants.CATALOG_BACKEND, "rest");
    dlfProps.put(PaimonConstants.WAREHOUSE, tempDir);
    dlfProps.put(PaimonConstants.GRAVITINO_DLF_ACCESS_KEY_ID, "dlf-ak");
    dlfProps.put(PaimonConstants.GRAVITINO_DLF_ACCESS_KEY_SECRET, "dlf-sk");

    CatalogEntity dlfEntity =
        CatalogEntity.builder()
            .withId(4L)
            .withName("dlf-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .withProperties(dlfProps)
            .build();

    PaimonCatalog dlfCatalog =
        new PaimonCatalog().withCatalogConf(dlfProps).withCatalogEntity(dlfEntity);
    Map<String, String> properties = dlfCatalog.propertiesWithCredentialProviders();

    String credentialProviders = properties.get(CredentialConstants.CREDENTIAL_PROVIDERS);
    Assertions.assertNotNull(credentialProviders);
    Assertions.assertTrue(
        credentialProviders.contains(DlfSecretKeyCredential.DLF_SECRET_KEY_CREDENTIAL_TYPE));
  }

  @Test
  void testJdbcBackendWithOSSCredentialProviders() {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    // Test JDBC backend with jdbc-user, jdbc-password, and OSS credentials
    Map<String, String> jdbcOssProps = Maps.newHashMap();
    jdbcOssProps.put(PaimonConstants.CATALOG_BACKEND, "jdbc");
    jdbcOssProps.put(PaimonConstants.URI, "jdbc:sqlite::memory:");
    jdbcOssProps.put(PaimonConstants.WAREHOUSE, tempDir);
    jdbcOssProps.put(PaimonConstants.GRAVITINO_JDBC_USER, "test-user");
    jdbcOssProps.put(PaimonConstants.GRAVITINO_JDBC_PASSWORD, "test-password");
    jdbcOssProps.put(OSSProperties.GRAVITINO_OSS_ACCESS_KEY_ID, "oss-access-key");
    jdbcOssProps.put(OSSProperties.GRAVITINO_OSS_ACCESS_KEY_SECRET, "oss-secret-key");

    CatalogEntity jdbcOssEntity =
        CatalogEntity.builder()
            .withId(5L)
            .withName("jdbc-oss-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .withProperties(jdbcOssProps)
            .build();

    PaimonCatalog jdbcOssCatalog =
        new PaimonCatalog().withCatalogConf(jdbcOssProps).withCatalogEntity(jdbcOssEntity);
    Map<String, String> properties = jdbcOssCatalog.propertiesWithCredentialProviders();

    // Should have both jdbc and oss-secret-key credential providers
    String credentialProviders = properties.get(CredentialConstants.CREDENTIAL_PROVIDERS);
    Assertions.assertNotNull(credentialProviders);
    Assertions.assertTrue(credentialProviders.contains(JdbcCredential.JDBC_CREDENTIAL_TYPE));
    Assertions.assertTrue(
        credentialProviders.contains(OSSSecretKeyCredential.OSS_SECRET_KEY_CREDENTIAL_TYPE));
  }

  @Test
  void testJdbcBackendWithAzureCredentialProviders() {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    // Test JDBC backend with jdbc-user, jdbc-password, and Azure credentials
    Map<String, String> jdbcAzureProps = Maps.newHashMap();
    jdbcAzureProps.put(PaimonConstants.CATALOG_BACKEND, "jdbc");
    jdbcAzureProps.put(PaimonConstants.URI, "jdbc:sqlite::memory:");
    jdbcAzureProps.put(PaimonConstants.WAREHOUSE, tempDir);
    jdbcAzureProps.put(PaimonConstants.GRAVITINO_JDBC_USER, "test-user");
    jdbcAzureProps.put(PaimonConstants.GRAVITINO_JDBC_PASSWORD, "test-password");
    jdbcAzureProps.put(AzureProperties.GRAVITINO_AZURE_STORAGE_ACCOUNT_NAME, "azure-account-name");
    jdbcAzureProps.put(AzureProperties.GRAVITINO_AZURE_STORAGE_ACCOUNT_KEY, "azure-account-key");

    CatalogEntity jdbcAzureEntity =
        CatalogEntity.builder()
            .withId(6L)
            .withName("jdbc-azure-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .withProperties(jdbcAzureProps)
            .build();

    PaimonCatalog jdbcAzureCatalog =
        new PaimonCatalog().withCatalogConf(jdbcAzureProps).withCatalogEntity(jdbcAzureEntity);
    Map<String, String> properties = jdbcAzureCatalog.propertiesWithCredentialProviders();

    // Should have both jdbc and azure-account-key credential providers
    String credentialProviders = properties.get(CredentialConstants.CREDENTIAL_PROVIDERS);
    Assertions.assertNotNull(credentialProviders);
    Assertions.assertTrue(credentialProviders.contains(JdbcCredential.JDBC_CREDENTIAL_TYPE));
    Assertions.assertTrue(
        credentialProviders.contains(AzureAccountKeyCredential.AZURE_ACCOUNT_KEY_CREDENTIAL_TYPE));
  }

  @Test
  void testExplicitCredentialProvidersWithoutJdbcOrDlfUnchanged() {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    Map<String, String> explicitProps = Maps.newHashMap();
    explicitProps.put(PaimonConstants.CATALOG_BACKEND, "filesystem");
    explicitProps.put(PaimonConstants.WAREHOUSE, tempDir);
    explicitProps.put(CredentialConstants.CREDENTIAL_PROVIDERS, "custom-provider");

    CatalogEntity explicitEntity =
        CatalogEntity.builder()
            .withId(4L)
            .withName("explicit-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .withProperties(explicitProps)
            .build();

    PaimonCatalog explicitCatalog =
        new PaimonCatalog().withCatalogConf(explicitProps).withCatalogEntity(explicitEntity);
    Map<String, String> properties = explicitCatalog.propertiesWithCredentialProviders();

    Assertions.assertEquals(
        "custom-provider", properties.get(CredentialConstants.CREDENTIAL_PROVIDERS));
  }

  @Test
  void testExplicitCredentialProvidersStillGetsJdbc() {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    // Explicit credential-providers is kept, and JDBC is still appended when JDBC keys exist.
    Map<String, String> explicitProps = Maps.newHashMap();
    explicitProps.put(PaimonConstants.CATALOG_BACKEND, "jdbc");
    explicitProps.put(PaimonConstants.URI, "jdbc:sqlite::memory:");
    explicitProps.put(PaimonConstants.WAREHOUSE, tempDir);
    explicitProps.put(PaimonConstants.GRAVITINO_JDBC_USER, "test-user");
    explicitProps.put(PaimonConstants.GRAVITINO_JDBC_PASSWORD, "test-password");
    explicitProps.put(CredentialConstants.CREDENTIAL_PROVIDERS, "custom-provider");

    CatalogEntity explicitEntity =
        CatalogEntity.builder()
            .withId(5L)
            .withName("explicit-jdbc-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .withProperties(explicitProps)
            .build();

    PaimonCatalog explicitCatalog =
        new PaimonCatalog().withCatalogConf(explicitProps).withCatalogEntity(explicitEntity);
    Map<String, String> properties = explicitCatalog.propertiesWithCredentialProviders();

    Assertions.assertEquals(
        "custom-provider," + JdbcCredential.JDBC_CREDENTIAL_TYPE,
        properties.get(CredentialConstants.CREDENTIAL_PROVIDERS));
  }

  @Test
  void testExplicitCredentialProvidersStillGetsDlf() {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    Map<String, String> dlfProps = Maps.newHashMap();
    dlfProps.put(PaimonConstants.CATALOG_BACKEND, "rest");
    dlfProps.put(PaimonConstants.WAREHOUSE, tempDir);
    dlfProps.put(PaimonConstants.GRAVITINO_DLF_ACCESS_KEY_ID, "dlf-ak");
    dlfProps.put(PaimonConstants.GRAVITINO_DLF_ACCESS_KEY_SECRET, "dlf-sk");
    dlfProps.put(CredentialConstants.CREDENTIAL_PROVIDERS, "custom-provider");

    CatalogEntity dlfEntity =
        CatalogEntity.builder()
            .withId(8L)
            .withName("dlf-explicit-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .withProperties(dlfProps)
            .build();

    PaimonCatalog dlfCatalog =
        new PaimonCatalog().withCatalogConf(dlfProps).withCatalogEntity(dlfEntity);
    Map<String, String> properties = dlfCatalog.propertiesWithCredentialProviders();

    Assertions.assertEquals(
        "custom-provider," + DlfSecretKeyCredential.DLF_SECRET_KEY_CREDENTIAL_TYPE,
        properties.get(CredentialConstants.CREDENTIAL_PROVIDERS));
  }

  @Test
  void testExplicitCredentialProvidersStillGetsJdbcAndDlf() {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    Map<String, String> props = Maps.newHashMap();
    props.put(PaimonConstants.CATALOG_BACKEND, "jdbc");
    props.put(PaimonConstants.URI, "jdbc:sqlite::memory:");
    props.put(PaimonConstants.WAREHOUSE, tempDir);
    props.put(PaimonConstants.GRAVITINO_JDBC_USER, "test-user");
    props.put(PaimonConstants.GRAVITINO_JDBC_PASSWORD, "test-password");
    props.put(PaimonConstants.GRAVITINO_DLF_ACCESS_KEY_ID, "dlf-ak");
    props.put(PaimonConstants.GRAVITINO_DLF_ACCESS_KEY_SECRET, "dlf-sk");
    props.put(CredentialConstants.CREDENTIAL_PROVIDERS, "custom-provider");

    CatalogEntity entity =
        CatalogEntity.builder()
            .withId(9L)
            .withName("jdbc-dlf-explicit-catalog")
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .withProperties(props)
            .build();

    PaimonCatalog catalog = new PaimonCatalog().withCatalogConf(props).withCatalogEntity(entity);
    Map<String, String> properties = catalog.propertiesWithCredentialProviders();

    Assertions.assertEquals(
        "custom-provider,"
            + JdbcCredential.JDBC_CREDENTIAL_TYPE
            + ","
            + DlfSecretKeyCredential.DLF_SECRET_KEY_CREDENTIAL_TYPE,
        properties.get(CredentialConstants.CREDENTIAL_PROVIDERS));
  }

  @Test
  void testJdbcCatalogKeyUpgradePathsPreserveExistingMetadata() throws Exception {
    String dbName = "paimon_upgrade_" + UUID.randomUUID().toString().replace("-", "");
    String jdbcUri =
        "jdbc:h2:mem:" + dbName + ";DB_CLOSE_DELAY=-1;MODE=MYSQL;DATABASE_TO_LOWER=TRUE";
    String warehouse = tempDir + File.separator + dbName;
    Namespace schemaNs = Namespace.of("metalake", "paimon_jdbc");
    NameIdentifier schemaIdent = NameIdentifier.of(schemaNs, "legacy_db");
    NameIdentifier tableIdent =
        NameIdentifier.of("metalake", "paimon_jdbc", "legacy_db", "legacy_tbl");

    Map<String, String> baseProps = Maps.newHashMap();
    baseProps.put(PaimonConstants.CATALOG_BACKEND, "jdbc");
    baseProps.put(PaimonConstants.URI, jdbcUri);
    baseProps.put(PaimonConstants.WAREHOUSE, warehouse);
    baseProps.put(PaimonConstants.GRAVITINO_JDBC_DRIVER, "org.h2.Driver");
    baseProps.put(PaimonConstants.GRAVITINO_JDBC_USER, "sa");
    baseProps.put(PaimonConstants.GRAVITINO_JDBC_PASSWORD, "");

    // 1. Create metadata under Paimon's previous default catalog_key ("jdbc").
    try (PaimonCatalog legacyCatalog = newPaimonCatalogWithProps("paimon_jdbc", baseProps)) {
      PaimonCatalogOperations ops = (PaimonCatalogOperations) legacyCatalog.ops();
      ops.createSchema(schemaIdent, "legacy schema", Map.of());
      ops.createTable(
          tableIdent,
          new Column[] {Column.of("id", Types.IntegerType.get(), "id", false, false, null)},
          "legacy table",
          Map.of(),
          Transforms.EMPTY_TRANSFORM,
          Distributions.NONE,
          SortOrders.NONE,
          new Index[] {Indexes.primary("pk", new String[][] {{"id"}})});
    }

    // 2. After upgrade, catalog-backend-name=analytics isolates under catalog_key='analytics'.
    Map<String, String> analyticsProps = Maps.newHashMap(baseProps);
    analyticsProps.put(PaimonConstants.CATALOG_BACKEND_NAME, "analytics");
    try (PaimonCatalog isolatedCatalog = newPaimonCatalogWithProps("paimon_jdbc", analyticsProps)) {
      PaimonCatalogOperations ops = (PaimonCatalogOperations) isolatedCatalog.ops();
      Assertions.assertFalse(ops.schemaExists(schemaIdent));
    }

    // 3. Upgrade path A: explicit gravitino.bypass.catalog-key=jdbc keeps legacy metadata readable.
    Map<String, String> bypassProps = Maps.newHashMap(analyticsProps);
    bypassProps.put("gravitino.bypass." + PaimonConstants.PAIMON_CATALOG_KEY, "jdbc");
    try (PaimonCatalog bypassCatalog = newPaimonCatalogWithProps("paimon_jdbc", bypassProps)) {
      PaimonCatalogOperations ops = (PaimonCatalogOperations) bypassCatalog.ops();
      Assertions.assertTrue(ops.schemaExists(schemaIdent));
      Table loaded = ops.loadTable(tableIdent);
      Assertions.assertEquals("legacy_tbl", loaded.name());
      Assertions.assertEquals(1, loaded.columns().length);
    }

    // 4. Upgrade path B: migrating catalog_key in Paimon's JDBC tables makes metadata accessible
    // under catalog-backend-name=analytics without the bypass override.
    try (Connection conn = DriverManager.getConnection(jdbcUri, "sa", "");
        Statement stmt = conn.createStatement()) {
      stmt.executeUpdate(
          "UPDATE paimon_database_properties SET catalog_key = 'analytics' "
              + "WHERE catalog_key = 'jdbc'");
      stmt.executeUpdate(
          "UPDATE paimon_tables SET catalog_key = 'analytics' WHERE catalog_key = 'jdbc'");
    }

    try (PaimonCatalog migratedCatalog = newPaimonCatalogWithProps("paimon_jdbc", analyticsProps)) {
      PaimonCatalogOperations ops = (PaimonCatalogOperations) migratedCatalog.ops();
      Assertions.assertTrue(ops.schemaExists(schemaIdent));
      Table loaded = ops.loadTable(tableIdent);
      Assertions.assertEquals("legacy_tbl", loaded.name());
      Assertions.assertEquals(1, loaded.columns().length);
    }
  }

  private PaimonCatalog newPaimonCatalogWithProps(String catalogName, Map<String, String> conf) {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();
    CatalogEntity entity =
        CatalogEntity.builder()
            .withId(10L)
            .withName(catalogName)
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .withProperties(conf)
            .build();
    return new PaimonCatalog().withCatalogConf(conf).withCatalogEntity(entity);
  }

  private PaimonCatalog newPaimonCatalog(String catalogName) {
    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("creator").withCreateTime(Instant.now()).build();

    CatalogEntity entity =
        CatalogEntity.builder()
            .withId(1L)
            .withName(catalogName)
            .withNamespace(Namespace.of("metalake"))
            .withType(PaimonCatalog.Type.RELATIONAL)
            .withProvider("lakehouse-paimon")
            .withAuditInfo(auditInfo)
            .build();

    Map<String, String> conf = Maps.newHashMap();
    conf.put(PaimonCatalogPropertiesMetadata.GRAVITINO_CATALOG_BACKEND, "filesystem");
    conf.put(PaimonCatalogPropertiesMetadata.WAREHOUSE, tempDir + File.separator + catalogName);
    return new PaimonCatalog().withCatalogConf(conf).withCatalogEntity(entity);
  }
}
