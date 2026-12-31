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

package org.apache.gravitino.iceberg.common.utils;

import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergCatalogBackend;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.iceberg.common.ClosableJdbcCatalog;
import org.apache.gravitino.iceberg.common.IcebergConfig;
import org.apache.gravitino.iceberg.common.authentication.AuthenticationConfig;
import org.apache.gravitino.iceberg.common.rest.auth.UserPrincipalForwardingAuthManager;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.storage.GCSProperties;
import org.apache.gravitino.utils.jdbc.JdbcSqlScriptUtils;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.jdbc.JdbcCatalogWithMetadataLocationSupport;
import org.apache.iceberg.jdbc.UncheckedSQLException;
import org.apache.iceberg.rest.auth.AuthProperties;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestIcebergCatalogUtil {

  @TempDir private Path warehouse;

  @AfterEach
  void tearDown() {
    IcebergCatalogUtil.clearMemoryCatalogs();
  }

  @Test
  void testMemoryCatalogIsInternedByCatalogUuid() {
    Map<String, String> properties =
        Map.of(
            IcebergConstants.CATALOG_BACKEND, "memory", IcebergConstants.CATALOG_UUID, "catalog-1");
    IcebergConfig config = new IcebergConfig(properties);

    InMemoryCatalog first =
        (InMemoryCatalog)
            IcebergCatalogUtil.loadCatalogBackend(IcebergCatalogBackend.MEMORY, config);
    Namespace namespace = Namespace.of("shared");
    first.createNamespace(namespace);
    InMemoryCatalog second =
        (InMemoryCatalog)
            IcebergCatalogUtil.loadCatalogBackend(IcebergCatalogBackend.MEMORY, config);

    Assertions.assertSame(first, second);
    Assertions.assertTrue(second.namespaceExists(namespace));
  }

  @Test
  void testMemoryCatalogsWithDifferentUuidsAreIsolated() {
    IcebergConfig firstConfig =
        new IcebergConfig(
            Map.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.CATALOG_UUID,
                "catalog-1"));
    IcebergConfig secondConfig =
        new IcebergConfig(
            Map.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.CATALOG_UUID,
                "catalog-2"));

    Catalog first =
        IcebergCatalogUtil.loadCatalogBackend(IcebergCatalogBackend.MEMORY, firstConfig);
    Catalog second =
        IcebergCatalogUtil.loadCatalogBackend(IcebergCatalogBackend.MEMORY, secondConfig);

    Assertions.assertNotSame(first, second);
  }

  @Test
  void testMemoryCatalogWithoutUuidIsNotInterned() {
    IcebergConfig config = new IcebergConfig(Map.of(IcebergConstants.CATALOG_BACKEND, "memory"));

    Catalog first = IcebergCatalogUtil.loadCatalogBackend(IcebergCatalogBackend.MEMORY, config);
    Catalog second = IcebergCatalogUtil.loadCatalogBackend(IcebergCatalogBackend.MEMORY, config);

    Assertions.assertNotSame(first, second);
  }

  @Test
  void testDroppedMemoryCatalogIsRemoved() {
    String catalogUuid = "catalog-1";
    IcebergConfig config =
        new IcebergConfig(
            Map.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.CATALOG_UUID,
                catalogUuid));
    InMemoryCatalog original =
        (InMemoryCatalog)
            IcebergCatalogUtil.loadCatalogBackend(IcebergCatalogBackend.MEMORY, config);
    Namespace namespace = Namespace.of("removed");
    original.createNamespace(namespace);

    IcebergCatalogUtil.removeMemoryCatalog(catalogUuid);
    InMemoryCatalog replacement =
        (InMemoryCatalog)
            IcebergCatalogUtil.loadCatalogBackend(IcebergCatalogBackend.MEMORY, config);

    Assertions.assertNotSame(original, replacement);
    Assertions.assertFalse(replacement.namespaceExists(namespace));
  }

  @Test
  void testLoadCatalog() {
    Catalog catalog;

    catalog =
        IcebergCatalogUtil.loadCatalogBackend(
            IcebergConfig.CATALOG_BACKEND.getDefaultValue().toLowerCase());
    Assertions.assertTrue(catalog instanceof InMemoryCatalog);

    catalog =
        IcebergCatalogUtil.loadCatalogBackend(
            IcebergConfig.CATALOG_BACKEND.getDefaultValue().toUpperCase());
    Assertions.assertTrue(catalog instanceof InMemoryCatalog);

    catalog = IcebergCatalogUtil.loadCatalogBackend("hive");
    Assertions.assertTrue(catalog instanceof HiveCatalog);

    catalog = IcebergCatalogUtil.loadCatalogBackend("HIVE");
    Assertions.assertTrue(catalog instanceof HiveCatalog);

    Assertions.assertThrowsExactly(
        IllegalArgumentException.class,
        () -> {
          IcebergCatalogUtil.loadCatalogBackend("jdbc");
        });

    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.URI, "jdbc:sqlite::memory:");
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, "test");
    properties.put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.sqlite.JDBC");
    properties.put(IcebergConstants.ICEBERG_JDBC_USER, "test");
    properties.put(IcebergConstants.ICEBERG_JDBC_PASSWORD, "test");
    properties.put(IcebergConstants.ICEBERG_JDBC_INITIALIZE, "true");
    catalog =
        IcebergCatalogUtil.loadCatalogBackend(
            IcebergCatalogBackend.JDBC, new IcebergConfig(properties));
    Assertions.assertInstanceOf(ClosableJdbcCatalog.class, catalog);

    Assertions.assertThrowsExactly(
        IllegalArgumentException.class,
        () -> {
          IcebergCatalogUtil.loadCatalogBackend("other");
        });
  }

  @Test
  void testJdbcBadAuth() {
    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.URI, "jdbc:sqlite::memory:");
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString());
    properties.put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.sqlite.JDBC");
    properties.put(IcebergConstants.ICEBERG_JDBC_USER, "test");
    properties.put(IcebergConstants.ICEBERG_JDBC_PASSWORD, "test");
    properties.put(IcebergConstants.ICEBERG_JDBC_INITIALIZE, "true");
    properties.put(AuthenticationConfig.AUTH_TYPE_KEY, "oauth");

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                IcebergCatalogUtil.loadCatalogBackend(
                    IcebergCatalogBackend.JDBC, new IcebergConfig(properties)));
    Assertions.assertTrue(
        exception.getMessage().contains("Unsupported authentication method: oauth"));
  }

  @Test
  void testJdbcCatalogDefaultSchemaVersionIsV1() {
    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.URI, "jdbc:sqlite::memory:");
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, "test");
    properties.put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.sqlite.JDBC");
    properties.put(IcebergConstants.ICEBERG_JDBC_USER, "test");
    properties.put(IcebergConstants.ICEBERG_JDBC_PASSWORD, "test");
    // jdbc.schema-version is intentionally not set; default should be V1
    Catalog catalog =
        IcebergCatalogUtil.loadCatalogBackend(
            IcebergCatalogBackend.JDBC, new IcebergConfig(properties));
    Assertions.assertInstanceOf(JdbcCatalogWithMetadataLocationSupport.class, catalog);
    Assertions.assertTrue(
        ((JdbcCatalogWithMetadataLocationSupport) catalog).supportsViewsWithSchemaVersion(),
        "JDBC catalog should default to V1 schema and support view operations");
  }

  @Test
  void testJdbcCatalogExplicitSchemaVersionNotOverridden() {
    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.URI, "jdbc:sqlite::memory:");
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, "test");
    properties.put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.sqlite.JDBC");
    properties.put(IcebergConstants.ICEBERG_JDBC_USER, "test");
    properties.put(IcebergConstants.ICEBERG_JDBC_PASSWORD, "test");
    // Explicitly set V0; loadJdbcCatalog must not override it with V1
    properties.put(IcebergConstants.ICEBERG_JDBC_SCHEMA_VERSION, "V0");
    Catalog catalog =
        IcebergCatalogUtil.loadCatalogBackend(
            IcebergCatalogBackend.JDBC, new IcebergConfig(properties));
    Assertions.assertInstanceOf(JdbcCatalogWithMetadataLocationSupport.class, catalog);
    Assertions.assertFalse(
        ((JdbcCatalogWithMetadataLocationSupport) catalog).supportsViewsWithSchemaVersion(),
        "Explicitly configured V0 schema should not be overridden to V1");
  }

  @Test
  void testJdbcCatalogDefaultStrictModeRejectsImplicitNamespace() {
    Map<String, String> properties = new HashMap<>();
    properties.put(
        CatalogProperties.URI, "jdbc:sqlite:file:strict_default?mode=memory&cache=shared");
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString());
    properties.put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.sqlite.JDBC");
    properties.put(IcebergConstants.ICEBERG_JDBC_USER, "test");
    properties.put(IcebergConstants.ICEBERG_JDBC_PASSWORD, "test");
    // jdbc.strict-mode is intentionally not set; default should be true
    Catalog catalog =
        IcebergCatalogUtil.loadCatalogBackend(
            IcebergCatalogBackend.JDBC, new IcebergConfig(properties));

    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    TableIdentifier identifier = TableIdentifier.of(Namespace.of("absent_ns"), "t");
    // Strict mode must reject creating a table in a namespace that does not exist.
    Assertions.assertThrows(
        NoSuchNamespaceException.class, () -> catalog.createTable(identifier, schema));
  }

  @Test
  void testJdbcCatalogExplicitStrictModeDisabledAllowsImplicitNamespace() {
    Map<String, String> properties = new HashMap<>();
    properties.put(
        CatalogProperties.URI, "jdbc:sqlite:file:strict_disabled?mode=memory&cache=shared");
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString());
    properties.put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.sqlite.JDBC");
    properties.put(IcebergConstants.ICEBERG_JDBC_USER, "test");
    properties.put(IcebergConstants.ICEBERG_JDBC_PASSWORD, "test");
    // Explicitly disable strict mode; loadJdbcCatalog must not override it back to true.
    properties.put(IcebergConstants.ICEBERG_JDBC_STRICT_MODE, "false");
    Catalog catalog =
        IcebergCatalogUtil.loadCatalogBackend(
            IcebergCatalogBackend.JDBC, new IcebergConfig(properties));

    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    TableIdentifier identifier = TableIdentifier.of(Namespace.of("implicit_ns"), "t");
    // With strict mode disabled the namespace is created implicitly, so this must succeed.
    Assertions.assertNotNull(catalog.createTable(identifier, schema));
  }

  @Test
  void testValidLoadCustomCatalog() {
    Catalog catalog;
    Map<String, String> config = new HashMap<>();

    config.put(
        "catalog-backend-impl", "org.apache.gravitino.iceberg.common.utils.CustomCatalogForTest");
    catalog =
        IcebergCatalogUtil.loadCatalogBackend(
            IcebergCatalogBackend.valueOf("CUSTOM"), new IcebergConfig(config));
    Assertions.assertTrue(catalog instanceof CustomCatalogForTest);
  }

  @Test
  void testInvalidLoadCustomCatalog() {
    Assertions.assertThrowsExactly(
        NullPointerException.class,
        () ->
            IcebergCatalogUtil.loadCatalogBackend(
                IcebergCatalogBackend.valueOf("CUSTOM"), new IcebergConfig(new HashMap<>())));

    Assertions.assertThrowsExactly(
        IllegalArgumentException.class,
        () ->
            IcebergCatalogUtil.loadCatalogBackend(
                IcebergCatalogBackend.valueOf("CUSTOM"),
                new IcebergConfig(
                    new HashMap<String, String>() {
                      {
                        put("catalog-backend-impl", "org.apache.");
                      }
                    })));
  }

  @Test
  void testApplyDefaultResolvingFileIOWhenMissing() {
    Map<String, String> properties = new HashMap<>();
    properties.put(IcebergConstants.WAREHOUSE, "s3://bucket/warehouse");

    IcebergCatalogUtil.applyDefaultResolvingFileIO(properties);

    Assertions.assertEquals(
        org.apache.iceberg.io.ResolvingFileIO.class.getName(),
        properties.get(IcebergConstants.IO_IMPL));
  }

  @Test
  void testApplyDefaultResolvingFileIODoesNotOverrideExplicitIOImpl() {
    Map<String, String> properties = new HashMap<>();
    properties.put(IcebergConstants.WAREHOUSE, "s3://bucket/warehouse");
    properties.put(IcebergConstants.IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO");

    IcebergCatalogUtil.applyDefaultResolvingFileIO(properties);

    Assertions.assertEquals(
        "org.apache.iceberg.aws.s3.S3FileIO", properties.get(IcebergConstants.IO_IMPL));
  }

  @Test
  void testApplyGcsServiceAccountCredentialsSkipsWhenTokenAlreadyPresent() {
    Map<String, String> properties = new HashMap<>();
    properties.put(GCSProperties.GRAVITINO_GCS_SERVICE_ACCOUNT_FILE, "/tmp/gcs-key.json");
    properties.put(IcebergConstants.ICEBERG_GCS_OAUTH2_TOKEN, "existing-token");

    IcebergCatalogUtil.applyGcsServiceAccountCredentials(properties);

    Assertions.assertEquals(
        "existing-token", properties.get(IcebergConstants.ICEBERG_GCS_OAUTH2_TOKEN));
    Assertions.assertNull(properties.get(IcebergConstants.ICEBERG_GCS_OAUTH2_TOKEN_EXPIRES_AT));
  }

  @Test
  void testApplyGcsServiceAccountCredentialsNoOpWithoutServiceAccountFile() {
    Map<String, String> properties = new HashMap<>();
    properties.put(IcebergConstants.IO_IMPL, "org.apache.iceberg.gcp.gcs.GCSFileIO");

    IcebergCatalogUtil.applyGcsServiceAccountCredentials(properties);

    Assertions.assertNull(properties.get(IcebergConstants.ICEBERG_GCS_OAUTH2_TOKEN));
  }

  @Test
  void testApplyGcsServiceAccountCredentialsFailsWhenFileMissing() {
    Map<String, String> properties = new HashMap<>();
    properties.put(
        GCSProperties.GRAVITINO_GCS_SERVICE_ACCOUNT_FILE, "/tmp/gravitino-missing-gcs-key.json");

    UncheckedIOException thrown =
        Assertions.assertThrows(
            UncheckedIOException.class,
            () -> IcebergCatalogUtil.applyGcsServiceAccountCredentials(properties));
    Assertions.assertTrue(thrown.getMessage().contains("does not exist"));
  }

  @Test
  void testWithGcsServiceAccountCredentialsReturnsSameConfigWhenNoServiceAccountFile() {
    IcebergConfig config = new IcebergConfig(Map.of(IcebergConstants.CATALOG_BACKEND, "memory"));
    Assertions.assertSame(config, IcebergCatalogUtil.withGcsServiceAccountCredentials(config));
  }

  @Test
  void testWithGcsServiceAccountCredentialsReturnsSameConfigWhenTokenAlreadyPresent() {
    Map<String, String> properties = new HashMap<>();
    properties.put(GCSProperties.GRAVITINO_GCS_SERVICE_ACCOUNT_FILE, "/tmp/gcs-key.json");
    properties.put(IcebergConstants.ICEBERG_GCS_OAUTH2_TOKEN, "existing-token");
    IcebergConfig config = new IcebergConfig(properties);

    Assertions.assertSame(config, IcebergCatalogUtil.withGcsServiceAccountCredentials(config));
  }

  @Test
  void testApplyDefaultResolvingFileIOInjectsGcsToken() {
    Map<String, String> properties = new HashMap<>();
    properties.put(IcebergConstants.WAREHOUSE, "gs://bucket/warehouse");
    properties.put(GCSProperties.GRAVITINO_GCS_SERVICE_ACCOUNT_FILE, "/tmp/gcs-key.json");

    // Pre-set token so applyDefaultResolvingFileIO skips loading a real service account file.
    properties.put(IcebergConstants.ICEBERG_GCS_OAUTH2_TOKEN, "pre-set");
    IcebergCatalogUtil.applyDefaultResolvingFileIO(properties);

    Assertions.assertEquals(
        org.apache.iceberg.io.ResolvingFileIO.class.getName(),
        properties.get(IcebergConstants.IO_IMPL));
    Assertions.assertEquals("pre-set", properties.get(IcebergConstants.ICEBERG_GCS_OAUTH2_TOKEN));
  }

  @Test
  void testApplyRestCatalogHttpTimeoutPropertiesUsesDefaults() {
    Map<String, String> properties = new HashMap<>();

    IcebergCatalogUtil.applyRestCatalogHttpTimeoutProperties(
        new IcebergConfig(new HashMap<>()), properties);

    Assertions.assertEquals(
        "10000", properties.get(IcebergConstants.ICEBERG_REST_CLIENT_CONNECTION_TIMEOUT_MS));
    Assertions.assertEquals(
        "60000", properties.get(IcebergConstants.ICEBERG_REST_CLIENT_SOCKET_TIMEOUT_MS));
  }

  @Test
  void testApplyRestCatalogHttpTimeoutPropertiesUsesConfiguredValues() {
    Map<String, String> config = new HashMap<>();
    config.put(IcebergConfig.REST_CATALOG_BACKEND_CLIENT_CONNECTION_TIMEOUT_MS.getKey(), "1234");
    config.put(IcebergConfig.REST_CATALOG_BACKEND_CLIENT_SOCKET_TIMEOUT_MS.getKey(), "5678");
    Map<String, String> properties = new HashMap<>();

    IcebergCatalogUtil.applyRestCatalogHttpTimeoutProperties(new IcebergConfig(config), properties);

    Assertions.assertEquals(
        "1234", properties.get(IcebergConstants.ICEBERG_REST_CLIENT_CONNECTION_TIMEOUT_MS));
    Assertions.assertEquals(
        "5678", properties.get(IcebergConstants.ICEBERG_REST_CLIENT_SOCKET_TIMEOUT_MS));
  }

  @Test
  void testApplyRestCatalogHttpTimeoutPropertiesUsesIcebergPropertyAliases() {
    Map<String, String> config = new HashMap<>();
    config.put(IcebergConstants.ICEBERG_REST_CLIENT_CONNECTION_TIMEOUT_MS, "2345");
    config.put(IcebergConstants.ICEBERG_REST_CLIENT_SOCKET_TIMEOUT_MS, "6789");
    Map<String, String> properties = new HashMap<>();

    IcebergCatalogUtil.applyRestCatalogHttpTimeoutProperties(new IcebergConfig(config), properties);

    Assertions.assertEquals(
        "2345", properties.get(IcebergConstants.ICEBERG_REST_CLIENT_CONNECTION_TIMEOUT_MS));
    Assertions.assertEquals(
        "6789", properties.get(IcebergConstants.ICEBERG_REST_CLIENT_SOCKET_TIMEOUT_MS));
  }

  @Test
  void testIsConcurrentViewMigrationConflictAcrossDatabases() {
    // The duplicate `iceberg_type` column error wording differs per backend database; each of these
    // means another Iceberg JDBC catalog on the same `uri` already ran the V1 view migration.
    Assertions.assertTrue(
        IcebergCatalogUtil.isConcurrentViewMigrationConflict(
            migrationError("Duplicate column name 'iceberg_type'")),
        "MySQL duplicate-column error should be treated as a concurrent view-migration conflict");
    Assertions.assertTrue(
        IcebergCatalogUtil.isConcurrentViewMigrationConflict(
            migrationError(
                "ERROR: column \"iceberg_type\" of relation \"iceberg_tables\" already exists")),
        "PostgreSQL duplicate-column error should be treated as a conflict");
    Assertions.assertTrue(
        IcebergCatalogUtil.isConcurrentViewMigrationConflict(
            migrationError("duplicate column name: iceberg_type")),
        "SQLite duplicate-column error should be treated as a conflict");
  }

  @Test
  void testIsConcurrentViewMigrationConflictRejectsUnrelatedErrors() {
    // A duplicate-column error on a different column is not the view migration.
    Assertions.assertFalse(
        IcebergCatalogUtil.isConcurrentViewMigrationConflict(
            migrationError("Duplicate column name 'some_other_column'")));
    // An `iceberg_type` mention without a duplicate/already-exists signal is not this conflict.
    Assertions.assertFalse(
        IcebergCatalogUtil.isConcurrentViewMigrationConflict(
            migrationError("Unknown column 'iceberg_type' in 'field list'")));
    // A non-SQL cause is never this conflict.
    Assertions.assertFalse(
        IcebergCatalogUtil.isConcurrentViewMigrationConflict(
            new UncheckedSQLException(
                new RuntimeException("Duplicate column name 'iceberg_type'"), "boom")));
    // A null cause message must not throw.
    Assertions.assertFalse(
        IcebergCatalogUtil.isConcurrentViewMigrationConflict(
            new UncheckedSQLException(new SQLException((String) null), "boom")));
  }

  private static UncheckedSQLException migrationError(String causeMessage) {
    return new UncheckedSQLException(
        new SQLSyntaxErrorException(causeMessage), "Cannot check and eventually update SQL schema");
  }

  @Test
  void testJdbcRetryableStatusCodes() {
    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.URI, "jdbc:sqlite::memory:");
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, "test");
    properties.put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.sqlite.JDBC");
    properties.put(IcebergConstants.ICEBERG_JDBC_USER, "test");
    properties.put(IcebergConstants.ICEBERG_JDBC_PASSWORD, "test");
    properties.put(IcebergConstants.ICEBERG_JDBC_INITIALIZE, "true");

    Catalog catalog =
        IcebergCatalogUtil.loadCatalogBackend(
            IcebergCatalogBackend.JDBC, new IcebergConfig(properties));
    Assertions.assertInstanceOf(ClosableJdbcCatalog.class, catalog);

    // Verify that calling loadCatalogBackend again does not throw
    Catalog catalog2 =
        IcebergCatalogUtil.loadCatalogBackend(
            IcebergCatalogBackend.JDBC, new IcebergConfig(properties));
    Assertions.assertInstanceOf(ClosableJdbcCatalog.class, catalog2);
  }

  @Test
  void testRestBackendForwardsUserTokenByDefault() {
    Map<String, String> properties = new HashMap<>();
    properties.put(IcebergConstants.REST_BACKEND_TOKEN, "ignored");

    IcebergCatalogUtil.applyRestBackendAuthProperties(
        new IcebergConfig(new HashMap<>()), properties);

    Assertions.assertEquals(
        UserPrincipalForwardingAuthManager.class.getName(),
        properties.get(AuthProperties.AUTH_TYPE));
    Assertions.assertFalse(properties.containsKey(IcebergConstants.REST_BACKEND_TOKEN));
    Assertions.assertFalse(properties.containsKey(IcebergConstants.ICEBERG_REST_TOKEN));
  }

  @Test
  void testRestBackendServiceAccountWithToken() {
    Map<String, String> config = serviceAccountConfig();
    Map<String, String> properties = new HashMap<>();
    properties.put(IcebergConstants.REST_BACKEND_TOKEN, "cf-token");
    properties.put(IcebergConstants.REST_BACKEND_AUTH_TYPE, "service-account");

    IcebergCatalogUtil.applyRestBackendAuthProperties(new IcebergConfig(config), properties);

    Assertions.assertEquals(
        AuthProperties.AUTH_TYPE_OAUTH2, properties.get(AuthProperties.AUTH_TYPE));
    Assertions.assertEquals("cf-token", properties.get(IcebergConstants.ICEBERG_REST_TOKEN));
    Assertions.assertFalse(properties.containsKey(IcebergConstants.ICEBERG_REST_CREDENTIAL));
    Assertions.assertFalse(properties.containsKey(IcebergConstants.REST_BACKEND_TOKEN));
    Assertions.assertFalse(properties.containsKey(IcebergConstants.REST_BACKEND_AUTH_TYPE));
  }

  @Test
  void testRestBackendServiceAccountWithClientCredential() {
    Map<String, String> properties = new HashMap<>();
    properties.put(IcebergConstants.REST_BACKEND_CREDENTIAL, "client:secret");
    properties.put(IcebergConstants.REST_BACKEND_OAUTH2_SERVER_URI, "https://idp/token");
    properties.put(IcebergConstants.REST_BACKEND_SCOPE, "catalog");

    IcebergCatalogUtil.applyRestBackendAuthProperties(
        new IcebergConfig(serviceAccountConfig()), properties);

    Assertions.assertEquals(
        AuthProperties.AUTH_TYPE_OAUTH2, properties.get(AuthProperties.AUTH_TYPE));
    Assertions.assertEquals(
        "client:secret", properties.get(IcebergConstants.ICEBERG_REST_CREDENTIAL));
    Assertions.assertEquals(
        "https://idp/token", properties.get(IcebergConstants.ICEBERG_REST_OAUTH2_SERVER_URI));
    Assertions.assertEquals("catalog", properties.get(IcebergConstants.ICEBERG_REST_SCOPE));
    Assertions.assertFalse(properties.containsKey(IcebergConstants.ICEBERG_REST_TOKEN));
  }

  @Test
  void testRestBackendServiceAccountRequiresExactlyOneCredential() {
    IcebergConfig config = new IcebergConfig(serviceAccountConfig());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> IcebergCatalogUtil.applyRestBackendAuthProperties(config, new HashMap<>()));

    Map<String, String> both = new HashMap<>();
    both.put(IcebergConstants.REST_BACKEND_TOKEN, "t");
    both.put(IcebergConstants.REST_BACKEND_CREDENTIAL, "c:s");
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> IcebergCatalogUtil.applyRestBackendAuthProperties(config, both));
  }

  @Test
  void testRestBackendAuthTypeRejectsUnknownValue() {
    Map<String, String> config = new HashMap<>();
    config.put(IcebergConstants.REST_BACKEND_AUTH_TYPE, "basic");
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> new IcebergConfig(config).isRestBackendServiceAccount());
  }

  private static Map<String, String> serviceAccountConfig() {
    Map<String, String> config = new HashMap<>();
    config.put(
        IcebergConstants.REST_BACKEND_AUTH_TYPE,
        IcebergConstants.REST_BACKEND_AUTH_TYPE_SERVICE_ACCOUNT);
    return config;
  }

  @Test
  void testH2ManualInitWithDmlOnlyUser() throws Exception {
    Path dbPath = warehouse.resolve("iceberg_dml_test_" + UUID.randomUUID());
    String jdbcUrl = "jdbc:h2:" + dbPath.toAbsolutePath() + ";DATABASE_TO_LOWER=TRUE";
    String dmlUser = "dml_user";
    String dmlPassword = "dml_password";

    initH2WithDmlUser(jdbcUrl, dmlUser, dmlPassword);

    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.URI, jdbcUrl);
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString());
    properties.put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.h2.Driver");
    properties.put(IcebergConstants.ICEBERG_JDBC_USER, dmlUser);
    properties.put(IcebergConstants.ICEBERG_JDBC_PASSWORD, dmlPassword);
    properties.put(IcebergConstants.ICEBERG_JDBC_INITIALIZE, "false");

    Catalog catalog =
        IcebergCatalogUtil.loadCatalogBackend(
            IcebergCatalogBackend.JDBC, new IcebergConfig(properties));
    try {
      Assertions.assertInstanceOf(SupportsNamespaces.class, catalog);
      Namespace ns = Namespace.of("test_ns");
      Assertions.assertDoesNotThrow(() -> ((SupportsNamespaces) catalog).createNamespace(ns));
      Assertions.assertTrue(((SupportsNamespaces) catalog).namespaceExists(ns));

      // Verify DML operations on iceberg_tables
      Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
      TableIdentifier identifier = TableIdentifier.of(ns, "test_table");
      Assertions.assertNotNull(catalog.createTable(identifier, schema));
      Assertions.assertTrue(catalog.tableExists(identifier));
      Assertions.assertEquals(1, catalog.listTables(ns).size());
    } finally {
      if (catalog instanceof AutoCloseable) {
        ((AutoCloseable) catalog).close();
      }
    }
  }

  @Test
  void testH2ManualInitFailsWithoutDatabaseToLower() throws Exception {
    // Iceberg's JdbcCatalog (as of 1.11.0) looks up existing columns like 'iceberg_type' using
    // lowercase metadata names. With H2's default upper-case identifier settings, the column
    // is stored as uppercase ICEBERG_TYPE and the lookup misses. As a result, Iceberg assumes
    // view support is missing and attempts an ALTER TABLE ... ADD COLUMN migration, which fails
    // for a DML-only account with H2 error 90096 (Not enough rights).
    Path defaultDbPath = warehouse.resolve("iceberg_upper_test_" + UUID.randomUUID());
    String defaultJdbcUrl = "jdbc:h2:" + defaultDbPath.toAbsolutePath();
    String dmlUser = "dml_user";
    String dmlPassword = "dml_password";

    initH2WithDmlUser(defaultJdbcUrl, dmlUser, dmlPassword);

    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.URI, defaultJdbcUrl);
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString());
    properties.put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.h2.Driver");
    properties.put(IcebergConstants.ICEBERG_JDBC_USER, dmlUser);
    properties.put(IcebergConstants.ICEBERG_JDBC_PASSWORD, dmlPassword);
    properties.put(IcebergConstants.ICEBERG_JDBC_INITIALIZE, "false");

    UncheckedSQLException ex =
        Assertions.assertThrows(
            UncheckedSQLException.class,
            () ->
                IcebergCatalogUtil.loadCatalogBackend(
                    IcebergCatalogBackend.JDBC, new IcebergConfig(properties)));
    Assertions.assertTrue(
        hasSqlErrorCode(ex, 90096),
        () -> "Expected H2 error 90096 (not enough rights), but got: " + ex);
  }

  @Test
  void testIsJdbcConnectionFailureClassifiesConnectionAndMissingDatabaseErrors() {
    // PostgreSQL / MySQL connection exceptions (SQLSTATE class 08)
    Assertions.assertTrue(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            new UncheckedSQLException(
                new SQLException("Connection refused", "08001"), "init failed")));
    Assertions.assertTrue(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            new UncheckedSQLException(
                new SQLException("Communications link failure", "08S01"), "init failed")));

    // Authentication failures (SQLSTATE class 28)
    Assertions.assertTrue(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            new UncheckedSQLException(
                new SQLException("password authentication failed", "28P01"), "init failed")));
    Assertions.assertTrue(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            new UncheckedSQLException(
                new SQLException("Access denied for user 'u'", "28000", 1045), "init failed")));

    // Database does not exist / cannot connect now
    Assertions.assertTrue(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            new UncheckedSQLException(
                new SQLException("FATAL: database \"x\" does not exist", "3D000"), "init failed")));
    Assertions.assertTrue(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            new UncheckedSQLException(
                new SQLException("Unknown database 'x'", "42000", 1049), "init failed")));
    Assertions.assertTrue(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            new UncheckedSQLException(
                new SQLException("Access denied for user 'u' to database 'x'", "42000", 1044),
                "init failed")));
    Assertions.assertTrue(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            new UncheckedSQLException(
                new SQLException("the database system is starting up", "57P03"), "init failed")));

    // Connection failure from JdbcClientPool.newClient (e.g. PG ALLOW_CONNECTIONS false -> 55000)
    Assertions.assertTrue(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            new UncheckedSQLException(
                new SQLException("database \"x\" is not currently accepting connections", "55000"),
                "Failed to connect: jdbc:postgresql://db.internal:5432/x")));

    // Post-connect DDL / schema-init errors must NOT be classified as connection failures
    Assertions.assertFalse(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            new UncheckedSQLException(
                new SQLException("Not enough rights for object \"ICEBERG_TABLES\"", "90096", 90096),
                "Cannot check and eventually update SQL schema")));
    Assertions.assertFalse(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            migrationError("Duplicate column name 'iceberg_type'")));
    Assertions.assertFalse(
        IcebergCatalogUtil.isJdbcConnectionFailure(
            new UncheckedSQLException(
                new SQLSyntaxErrorException("You have an error in your SQL syntax", "42000", 1064),
                "Failed to create table")));
  }

  @Test
  void testJdbcConnectionFailureMessageDoesNotForwardRawJdbcUri() {
    UncheckedSQLException wrapped =
        new UncheckedSQLException(
            new SQLException("FATAL: database \"x\" does not exist", "3D000"),
            "Failed to connect: jdbc:postgresql://secret-host:5432/x?user=u");
    String message = IcebergCatalogUtil.jdbcConnectionFailureMessage(wrapped);
    Assertions.assertEquals("FATAL: database \"x\" does not exist", message);
    Assertions.assertFalse(message.contains("jdbc:postgresql://"));

    UncheckedSQLException noSqlMessage =
        new UncheckedSQLException(
            new SQLException((String) null, "08001"),
            "Failed to connect: jdbc:postgresql://secret-host:5432/x");
    String fallback = IcebergCatalogUtil.jdbcConnectionFailureMessage(noSqlMessage);
    Assertions.assertEquals("Failed to connect to Iceberg JDBC catalog", fallback);
    Assertions.assertFalse(fallback.contains("jdbc:postgresql://"));

    UncheckedSQLException sqlMessageWithUri =
        new UncheckedSQLException(
            new SQLException(
                "No suitable driver found for jdbc:postgresql://user:secret@host:5432/x", "08001"),
            "Failed to connect: jdbc:postgresql://user:secret@host:5432/x");
    String redacted = IcebergCatalogUtil.jdbcConnectionFailureMessage(sqlMessageWithUri);
    Assertions.assertEquals("Failed to connect to Iceberg JDBC catalog", redacted);
    Assertions.assertFalse(redacted.contains("secret"));
    Assertions.assertFalse(redacted.contains("jdbc:"));
  }

  @Test
  void testLoadJdbcCatalogMissingDatabaseThrowsSanitizedConnectionFailedException()
      throws Exception {
    Path missingDbPath = warehouse.resolve("missing_h2_db_" + UUID.randomUUID());
    String jdbcUrl = "jdbc:h2:" + missingDbPath.toAbsolutePath() + ";IFEXISTS=TRUE;PASSWORD=s3cr3t";

    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.URI, jdbcUrl);
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString());
    properties.put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.h2.Driver");
    properties.put(IcebergConstants.ICEBERG_JDBC_USER, "sa");
    properties.put(IcebergConstants.ICEBERG_JDBC_PASSWORD, "");
    properties.put(IcebergConstants.ICEBERG_JDBC_INITIALIZE, "true");

    ConnectionFailedException ex =
        Assertions.assertThrows(
            ConnectionFailedException.class,
            () ->
                IcebergCatalogUtil.loadCatalogBackend(
                    IcebergCatalogBackend.JDBC, new IcebergConfig(properties)));
    Assertions.assertNull(ex.getCause());
    ErrorResponse errorResponse = ErrorResponse.connectionFailed(ex.getMessage(), ex);
    String serialized = JsonUtils.anyFieldMapper().writeValueAsString(errorResponse);
    Assertions.assertFalse(serialized.contains("jdbc:h2:"));
    Assertions.assertFalse(serialized.contains("s3cr3t"));
    Assertions.assertFalse(serialized.contains("Failed to connect: jdbc:"));
  }

  @Test
  void testLoadJdbcCatalogUnreachableHostThrowsSanitizedConnectionFailedException()
      throws Exception {
    String jdbcUrl = "jdbc:h2:tcp://127.0.0.1:1/~/missing;PASSWORD=s3cr3t";
    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.URI, jdbcUrl);
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString());
    properties.put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.h2.Driver");
    properties.put(IcebergConstants.ICEBERG_JDBC_USER, "sa");
    properties.put(IcebergConstants.ICEBERG_JDBC_PASSWORD, "");
    properties.put(IcebergConstants.ICEBERG_JDBC_INITIALIZE, "true");

    ConnectionFailedException ex =
        Assertions.assertThrows(
            ConnectionFailedException.class,
            () ->
                IcebergCatalogUtil.loadCatalogBackend(
                    IcebergCatalogBackend.JDBC, new IcebergConfig(properties)));
    Assertions.assertNull(ex.getCause());
    ErrorResponse errorResponse = ErrorResponse.connectionFailed(ex.getMessage(), ex);
    String serialized = JsonUtils.anyFieldMapper().writeValueAsString(errorResponse);
    Assertions.assertFalse(serialized.contains("jdbc:h2:"));
    Assertions.assertFalse(serialized.contains("s3cr3t"));
    Assertions.assertFalse(serialized.contains("Failed to connect: jdbc:"));
  }

  private static void initH2WithDmlUser(String jdbcUrl, String dmlUser, String dmlPassword)
      throws Exception {
    Path scriptPath = findH2ScriptPath();
    String sqlContent = Files.readString(scriptPath);
    try (Connection conn = DriverManager.getConnection(jdbcUrl, "sa", "")) {
      JdbcSqlScriptUtils.executeSqlScript(conn, sqlContent);
      try (Statement stmt = conn.createStatement()) {
        stmt.execute(String.format("CREATE USER %s PASSWORD '%s'", dmlUser, dmlPassword));
        stmt.execute(
            String.format("GRANT SELECT, INSERT, UPDATE, DELETE ON iceberg_tables TO %s", dmlUser));
        stmt.execute(
            String.format(
                "GRANT SELECT, INSERT, UPDATE, DELETE ON iceberg_namespace_properties TO %s",
                dmlUser));
      }
    }
  }

  private static boolean hasSqlErrorCode(Throwable t, int expectedCode) {
    for (Throwable current = t; current != null; current = current.getCause()) {
      if (current instanceof SQLException
          && ((SQLException) current).getErrorCode() == expectedCode) {
        return true;
      }
    }
    return false;
  }

  private static Path findH2ScriptPath() {
    String gravitinoHome = System.getenv("GRAVITINO_HOME");
    if (gravitinoHome != null) {
      Path p = Path.of(gravitinoHome, "scripts", "h2", "iceberg-jdbc-schema-h2.sql");
      if (Files.exists(p)) {
        return p;
      }
    }
    String repoRoot = System.getProperty("gravitino.repositoryRoot");
    if (repoRoot != null) {
      Path p = Path.of(repoRoot, "scripts", "h2", "iceberg-jdbc-schema-h2.sql");
      if (Files.exists(p)) {
        return p;
      }
    }
    Path current = Path.of("").toAbsolutePath();
    while (current != null) {
      Path p = current.resolve("scripts/h2/iceberg-jdbc-schema-h2.sql");
      if (Files.exists(p)) {
        return p;
      }
      current = current.getParent();
    }
    throw new IllegalStateException("Cannot find scripts/h2/iceberg-jdbc-schema-h2.sql");
  }
}
