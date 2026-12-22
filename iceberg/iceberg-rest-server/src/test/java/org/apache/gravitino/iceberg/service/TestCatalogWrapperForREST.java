/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package org.apache.gravitino.iceberg.service;

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.common.io.ByteStreams;
import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.credential.CredentialConstants;
import org.apache.gravitino.credential.CredentialPrivilege;
import org.apache.gravitino.iceberg.common.IcebergConfig;
import org.apache.gravitino.iceberg.common.cache.TableMetadataCache;
import org.apache.gravitino.iceberg.common.ops.IcebergCatalogWrapper;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.iceberg.service.cache.LocalScanPlanCache;
import org.apache.gravitino.iceberg.service.extension.DummyCredentialProvider;
import org.apache.iceberg.BaseFileScanTask;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.exceptions.ServiceFailureException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.PlanStatus;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.auth.AuthProperties;
import org.apache.iceberg.rest.credentials.Credential;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.FetchScanTasksRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ConfigResponseParser;
import org.apache.iceberg.rest.responses.FetchScanTasksResponse;
import org.apache.iceberg.rest.responses.FetchScanTasksResponseParser;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadTableResponseParser;
import org.apache.iceberg.rest.responses.PlanTableScanResponse;
import org.apache.iceberg.rest.responses.PlanTableScanResponseParser;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

public class TestCatalogWrapperForREST {

  private static final AtomicBoolean CONSTRUCTION_IN_PROGRESS = new AtomicBoolean(false);

  @Test
  void testLocalBackendPolicies() throws Exception {
    IcebergConfig config =
        new IcebergConfig(ImmutableMap.of(IcebergConstants.CATALOG_BACKEND, "memory"));
    try (CatalogWrapperForREST wrapper = new CatalogWrapperForREST("local", config)) {
      Assertions.assertFalse(wrapper.forwardsUserToken());
      Assertions.assertTrue(wrapper.supportsAsyncPurge());
      Assertions.assertDoesNotThrow(
          () -> wrapper.validateServerContext(mock(IcebergRESTServerContext.class)));
    }
  }

  @ParameterizedTest
  @CsvSource({
    "user-token, false",
    "user-token, true",
    "service-account, false",
    "service-account, true"
  })
  void testFederatedBackendPolicies(String authType, boolean authorizationEnabled)
      throws Exception {
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "rest",
                IcebergConstants.REST_BACKEND_AUTH_TYPE,
                authType));
    IcebergRESTServerContext context = mock(IcebergRESTServerContext.class);
    when(context.isAuthorizationEnabled()).thenReturn(authorizationEnabled);
    try (CatalogWrapperForREST wrapper = new FederatedCatalogWrapper("remote", config)) {
      Assertions.assertEquals("user-token".equals(authType), wrapper.forwardsUserToken());
      Assertions.assertFalse(wrapper.supportsAsyncPurge());
      if ("service-account".equals(authType) && !authorizationEnabled) {
        IllegalArgumentException failure =
            Assertions.assertThrows(
                IllegalArgumentException.class, () -> wrapper.validateServerContext(context));
        Assertions.assertTrue(
            failure.getMessage().contains("requires authorization to be enabled"));
      } else {
        Assertions.assertDoesNotThrow(() -> wrapper.validateServerContext(context));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testFederatedPurgeForwardsToRemoteCatalog(boolean tableExists) throws Exception {
    TableIdentifier identifier = TableIdentifier.of("db", "table");
    RESTCatalog catalog = mock(RESTCatalog.class);
    when(catalog.dropTable(identifier, true)).thenReturn(tableExists);
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "rest",
                IcebergConstants.TABLE_METADATA_CACHE_IMPL,
                ""));
    TableMetadataCache cache = mock(TableMetadataCache.class);

    try (CatalogWrapperForREST wrapper =
        new StaticCatalogWrapperForREST("remote", config, catalog)) {
      Field cacheField = IcebergCatalogWrapper.class.getDeclaredField("metadataCache");
      cacheField.setAccessible(true);
      cacheField.set(wrapper, cache);

      if (tableExists) {
        wrapper.purgeTable(identifier);
      } else {
        Assertions.assertThrows(NoSuchTableException.class, () -> wrapper.purgeTable(identifier));
      }

      InOrder order = inOrder(cache, catalog);
      order.verify(cache).invalidate(identifier);
      order.verify(catalog).dropTable(identifier, true);
      verifyNoMoreInteractions(catalog);
    }
  }

  @Test
  void testFederatedPurgePropagatesRemoteFailure() throws Exception {
    TableIdentifier identifier = TableIdentifier.of("db", "table");
    RESTCatalog catalog = mock(RESTCatalog.class);
    ForbiddenException failure = new ForbiddenException("Remote purge denied");
    when(catalog.dropTable(identifier, true)).thenThrow(failure);
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "rest",
                IcebergConstants.TABLE_METADATA_CACHE_IMPL,
                ""));

    try (CatalogWrapperForREST wrapper =
        new StaticCatalogWrapperForREST("remote", config, catalog)) {
      Assertions.assertSame(
          failure,
          Assertions.assertThrows(ForbiddenException.class, () -> wrapper.purgeTable(identifier)));
      verify(catalog).dropTable(identifier, true);
      verifyNoMoreInteractions(catalog);
    }
  }

  @Test
  void testCheckPropertiesForCompatibility() {
    ImmutableMap<String, String> deprecatedMap = ImmutableMap.of("deprecated", "new");
    ImmutableMap<String, String> propertiesWithDeprecatedKey = ImmutableMap.of("deprecated", "v");
    Map<String, String> newProperties =
        CatalogWrapperForREST.checkForCompatibility(propertiesWithDeprecatedKey, deprecatedMap);
    Assertions.assertEquals(newProperties, ImmutableMap.of("new", "v"));

    ImmutableMap<String, String> propertiesWithoutDeprecatedKey = ImmutableMap.of("k", "v");
    newProperties =
        CatalogWrapperForREST.checkForCompatibility(propertiesWithoutDeprecatedKey, deprecatedMap);
    Assertions.assertEquals(newProperties, ImmutableMap.of("k", "v"));

    ImmutableMap<String, String> propertiesWithBothKey =
        ImmutableMap.of("deprecated", "v", "new", "v");

    Assertions.assertThrowsExactly(
        IllegalArgumentException.class,
        () -> CatalogWrapperForREST.checkForCompatibility(propertiesWithBothKey, deprecatedMap));
  }

  @Test
  void testIsLocalOrHdfsLocation() {
    Assertions.assertTrue(CatalogWrapperForREST.isLocalOrHdfsLocation("/tmp/warehouse"));
    Assertions.assertTrue(CatalogWrapperForREST.isLocalOrHdfsLocation("file:///tmp/warehouse"));
    Assertions.assertTrue(
        CatalogWrapperForREST.isLocalOrHdfsLocation("hdfs://localhost:9000/warehouse"));

    Assertions.assertFalse(CatalogWrapperForREST.isLocalOrHdfsLocation("s3://bucket/warehouse"));
    Assertions.assertFalse(
        CatalogWrapperForREST.isLocalOrHdfsLocation("abfs://container@account/warehouse"));
    Assertions.assertFalse(CatalogWrapperForREST.isLocalOrHdfsLocation(""));
    Assertions.assertFalse(CatalogWrapperForREST.isLocalOrHdfsLocation("   "));
  }

  @Test
  void testRESTTableCredentials() throws Exception {
    TableIdentifier table = TableIdentifier.of(Namespace.of("db"), "tbl");
    String expectedPath = "/v1/upstream/namespaces/db/tables/tbl/credentials";
    String upstreamJson =
        "{\"storage-credentials\":[{\"prefix\":\"s3://upstream/db/tbl/\",\"config\":{"
            + "\"s3.access-key-id\":\"upstream-key\","
            + "\"s3.secret-access-key\":\"upstream-secret\","
            + "\"s3.session-token\":\"upstream-token\","
            + "\"client.refresh-credentials-endpoint\":"
            + "\"v1/upstream/namespaces/db/tables/tbl/credentials\"}}]}";

    AtomicReference<String> requestPath = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestPath.set(exchange.getRequestURI().getPath());
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      LoadCredentialsResponse response =
          wrapper.getTableCredentials(table, CredentialPrivilege.READ);

      Assertions.assertEquals(expectedPath, requestPath.get());
      Assertions.assertEquals(1, response.credentials().size());
      Credential credential = response.credentials().get(0);
      Assertions.assertEquals("s3://upstream/db/tbl/", credential.prefix());
      Assertions.assertEquals("upstream-key", credential.config().get("s3.access-key-id"));
      Assertions.assertEquals("upstream-secret", credential.config().get("s3.secret-access-key"));
      Assertions.assertEquals("upstream-token", credential.config().get("s3.session-token"));
      // The upstream refresh endpoint is rewritten to this IRC catalog's prefix ("local"), not the
      // remote catalog's ("upstream"), matching the loadTable/createTable federation paths.
      Assertions.assertEquals(
          "v1/local/namespaces/db/tables/tbl/credentials",
          credential.config().get("client.refresh-credentials-endpoint"));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testRESTTableCredentialsOnFailure() throws Exception {
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          exchange.sendResponseHeaders(500, -1);
          exchange.close();
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      Assertions.assertThrows(
          ServiceFailureException.class,
          () ->
              wrapper.getTableCredentials(
                  TableIdentifier.of(Namespace.of("db"), "tbl"), CredentialPrivilege.READ));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testRESTTableCredentialsOnForbidden() throws Exception {
    String errorJson =
        "{\"error\":{\"message\":\"Forbidden\",\"type\":\"ForbiddenException\","
            + "\"code\":403,\"stack\":[]}}";
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          byte[] body = errorJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(403, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      Assertions.assertThrows(
          ForbiddenException.class,
          () ->
              wrapper.getTableCredentials(
                  TableIdentifier.of(Namespace.of("db"), "tbl"), CredentialPrivilege.READ));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testRESTTableCredentialsOnUnauthorized() throws Exception {
    String errorJson =
        "{\"error\":{\"message\":\"Not authorized\",\"type\":\"NotAuthorizedException\","
            + "\"code\":401,\"stack\":[]}}";
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          byte[] body = errorJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(401, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      Assertions.assertThrows(
          NotAuthorizedException.class,
          () ->
              wrapper.getTableCredentials(
                  TableIdentifier.of(Namespace.of("db"), "tbl"), CredentialPrivilege.READ));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testRESTTableCredentialsNoSuchTable() throws Exception {
    String errorJson =
        "{\"error\":{\"message\":\"Table not found\",\"type\":\"NoSuchTableException\","
            + "\"code\":404,\"stack\":[]}}";
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          byte[] body = errorJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(404, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      Assertions.assertThrows(
          NoSuchTableException.class,
          () ->
              wrapper.getTableCredentials(
                  TableIdentifier.of(Namespace.of("db"), "missing"), CredentialPrivilege.READ));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testRegisterOverwriteWithAnotherTablesMetadataIsRefused(@TempDir Path warehouse) {
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.<String, String>builder()
                .put(IcebergConstants.CATALOG_BACKEND, "jdbc")
                .put(IcebergConstants.URI, "jdbc:sqlite:" + warehouse.resolve("catalog.db"))
                .put(IcebergConstants.WAREHOUSE, warehouse.toUri().toString())
                .put(IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.sqlite.JDBC")
                .put(IcebergConstants.ICEBERG_JDBC_USER, "test")
                .put(IcebergConstants.ICEBERG_JDBC_PASSWORD, "test")
                .put(IcebergConstants.ICEBERG_JDBC_INITIALIZE, "true")
                .build());
    CatalogWrapperForREST wrapper = new CatalogWrapperForREST("register-test", config);
    Namespace namespace = Namespace.of("db");
    Catalog catalog = wrapper.getCatalog();
    ((SupportsNamespaces) catalog).createNamespace(namespace);
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    TableIdentifier target = TableIdentifier.of(namespace, "target");
    TableIdentifier other = TableIdentifier.of(namespace, "other");
    catalog.createTable(target, schema);
    catalog.createTable(other, schema);
    String targetMetadata =
        ((BaseTable) catalog.loadTable(target)).operations().current().metadataFileLocation();
    String otherMetadata =
        ((BaseTable) catalog.loadTable(other)).operations().current().metadataFileLocation();

    RegisterTableRequest otherTable =
        ImmutableRegisterTableRequest.builder()
            .name("target")
            .metadataLocation(otherMetadata)
            .overwrite(true)
            .build();
    BadRequestException e =
        Assertions.assertThrows(
            BadRequestException.class, () -> wrapper.registerTable(namespace, otherTable));
    Assertions.assertTrue(e.getMessage().contains("different table"), e.getMessage());
    // The REST executor uses the overload carrying the credential-vending flag.
    for (boolean requestCredential : new boolean[] {false, true}) {
      Assertions.assertThrows(
          BadRequestException.class,
          () -> wrapper.registerTable(namespace, otherTable, requestCredential));
    }
    Assertions.assertEquals(
        targetMetadata,
        ((BaseTable) catalog.loadTable(target)).operations().current().metadataFileLocation());

    // An overwrite with metadata of the same table is still accepted.
    RegisterTableRequest sameTable =
        ImmutableRegisterTableRequest.builder()
            .name("target")
            .metadataLocation(targetMetadata)
            .overwrite(true)
            .build();
    Assertions.assertDoesNotThrow(() -> wrapper.registerTable(namespace, sameTable));
  }

  @Test
  void testVendsOnlyWhereACredentialProviderCoversTheLocation() {
    Namespace namespace = Namespace.of("db");
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    TableIdentifier table = TableIdentifier.of(namespace, "tbl");

    // No credential provider: a request asking for vended credentials is served without them.
    CatalogWrapperForREST noProvider =
        new CatalogWrapperForREST(
            "no-provider",
            new IcebergConfig(
                ImmutableMap.of(
                    IcebergConstants.CATALOG_BACKEND, "memory",
                    IcebergConstants.WAREHOUSE, "/tmp/warehouse")));
    ((SupportsNamespaces) noProvider.getCatalog()).createNamespace(namespace);
    noProvider
        .getCatalog()
        .createTable(
            table,
            schema,
            PartitionSpec.unpartitioned(),
            "s3://bucket/wh/db/tbl",
            Collections.emptyMap());
    LoadTableResponse loaded = noProvider.loadTable(table, true, CredentialPrivilege.READ);
    Assertions.assertFalse(noProvider.shouldGenerateCredential(loaded, true));
    Assertions.assertTrue(loaded.credentials().isEmpty());
    Assertions.assertTrue(
        loaded.config().keySet().stream().noneMatch(key -> key.startsWith("s3.")),
        loaded.config().toString());

    // With a provider covering the scheme, credentials are vended as before.
    CatalogWrapperForREST withProvider =
        new CatalogWrapperForREST(
            "with-provider",
            new IcebergConfig(
                ImmutableMap.of(
                    IcebergConstants.CATALOG_BACKEND, "memory",
                    IcebergConstants.WAREHOUSE, "/tmp/warehouse",
                    CredentialConstants.CREDENTIAL_PROVIDERS,
                        DummyCredentialProvider.DUMMY_CREDENTIAL_TYPE)));
    ((SupportsNamespaces) withProvider.getCatalog()).createNamespace(namespace);
    withProvider
        .getCatalog()
        .createTable(
            table,
            schema,
            PartitionSpec.unpartitioned(),
            "s3://bucket/wh/db/tbl",
            Collections.emptyMap());
    Assertions.assertTrue(
        withProvider.shouldGenerateCredential(
            withProvider.loadTable(table, false, CredentialPrivilege.READ), true));
  }

  @Test
  void testLocalTableCredentials() {
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse",
                CredentialConstants.CREDENTIAL_PROVIDERS,
                DummyCredentialProvider.DUMMY_CREDENTIAL_TYPE));

    CatalogWrapperForREST wrapper = new CatalogWrapperForREST("local-catalog", config);
    Namespace namespace = Namespace.of("db");
    Catalog catalog = wrapper.getCatalog();
    ((SupportsNamespaces) catalog).createNamespace(namespace);
    TableIdentifier table = TableIdentifier.of(namespace, "tbl");
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    catalog.createTable(
        table,
        schema,
        PartitionSpec.unpartitioned(),
        "s3://bucket/wh/db/tbl",
        Collections.emptyMap());

    LoadCredentialsResponse response = wrapper.getTableCredentials(table, CredentialPrivilege.READ);

    Assertions.assertEquals(1, response.credentials().size());
    Assertions.assertEquals("s3://bucket/wh/db/tbl", response.credentials().get(0).prefix());
  }

  @Test
  void testPlanTableScanCacheDoesNotLeakCredentials() {
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse",
                CredentialConstants.CREDENTIAL_PROVIDERS,
                DummyCredentialProvider.DUMMY_CREDENTIAL_TYPE,
                IcebergConstants.SCAN_PLAN_CACHE_IMPL,
                LocalScanPlanCache.class.getName()));

    CatalogWrapperForREST wrapper = new CatalogWrapperForREST("cache-test", config);
    Namespace namespace = Namespace.of("db");
    Catalog catalog = wrapper.getCatalog();
    ((SupportsNamespaces) catalog).createNamespace(namespace);
    TableIdentifier tableId = TableIdentifier.of(namespace, "tbl");
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    catalog.createTable(
        tableId,
        schema,
        PartitionSpec.unpartitioned(),
        "s3://bucket/db/tbl",
        Collections.emptyMap());

    PlanTableScanRequest request = PlanTableScanRequest.builder().build();

    PlanTableScanResponse vended1 =
        wrapper.planTableScan(tableId, request, true, CredentialPrivilege.READ);
    Assertions.assertFalse(
        vended1.credentials().isEmpty(), "Vended request should return credentials");

    PlanTableScanResponse nonVended =
        wrapper.planTableScan(tableId, request, false, CredentialPrivilege.READ);
    Assertions.assertTrue(
        nonVended.credentials().isEmpty(),
        "Non-vended request should not return credentials from cache");

    PlanTableScanResponse vended2 =
        wrapper.planTableScan(tableId, request, true, CredentialPrivilege.READ);
    Assertions.assertFalse(
        vended2.credentials().isEmpty(),
        "Vended request on cache hit should return fresh credentials");
  }

  @SuppressWarnings("deprecation")
  @Test
  void testFederatedPlanTableScanDelegatesToRemote() throws Exception {
    TableIdentifier table = TableIdentifier.of(Namespace.of("db"), "tbl");
    String expectedPath = "/v1/upstream/namespaces/db/tables/tbl/plan";

    org.apache.iceberg.rest.credentials.Credential cred =
        IcebergRESTUtils.toRESTCredential(
            "s3://bucket/db/tbl/",
            ImmutableMap.of(
                "s3.access-key-id", "upstream-key",
                "s3.secret-access-key", "upstream-secret",
                "s3.session-token", "upstream-token",
                "client.refresh-credentials-endpoint",
                    "v1/upstream/namespaces/db/tables/tbl/credentials"));
    PlanTableScanResponse upstreamResponse =
        PlanTableScanResponse.builder(ImmutableMap.of(0, PartitionSpec.unpartitioned()))
            .withPlanStatus(PlanStatus.COMPLETED)
            .withCredentials(Collections.singletonList(cred))
            .build();
    String upstreamJson = PlanTableScanResponseParser.toJson(upstreamResponse);

    AtomicReference<String> requestPath = new AtomicReference<>();
    AtomicReference<String> requestMethod = new AtomicReference<>();
    AtomicReference<String> accessDelegationHeader = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestPath.set(exchange.getRequestURI().getPath());
          requestMethod.set(exchange.getRequestMethod());
          accessDelegationHeader.set(
              exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));
      Table mockTable = mock(Table.class);
      when(mockTable.specs()).thenReturn(ImmutableMap.of(0, PartitionSpec.unpartitioned()));
      when(restCatalog.loadTable(table)).thenReturn(mockTable);

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      PlanTableScanRequest scanRequest = PlanTableScanRequest.builder().build();
      PlanTableScanResponse response =
          wrapper.planTableScan(table, scanRequest, true, CredentialPrivilege.READ);

      Assertions.assertEquals(expectedPath, requestPath.get());
      Assertions.assertEquals("POST", requestMethod.get());
      Assertions.assertEquals("vended-credentials", accessDelegationHeader.get());
      Assertions.assertFalse(response.credentials().isEmpty());
      Credential credential = response.credentials().get(0);
      Assertions.assertEquals("s3://bucket/db/tbl/", credential.prefix());
      Assertions.assertEquals("upstream-key", credential.config().get("s3.access-key-id"));
      Assertions.assertEquals(
          "v1/local/namespaces/db/tables/tbl/credentials",
          credential.config().get("client.refresh-credentials-endpoint"));
    } finally {
      server.stop(0);
    }
  }

  @SuppressWarnings("deprecation")
  @ParameterizedTest
  @ValueSource(strings = {"case-insensitive", "case-sensitive", "no-tasks", "no-residual"})
  void testFederatedFetchScanTasksDelegatesToRemote(String responseKind) throws Exception {
    boolean exactCase = responseKind.equals("case-sensitive");
    TableIdentifier table = TableIdentifier.of(Namespace.of("db"), "tbl");
    String expectedPath = "/v1/upstream/namespaces/db/tables/tbl/tasks";

    List<Types.NestedField> fields = new ArrayList<>();
    fields.add(Types.NestedField.required(1, "partition", Types.IntegerType.get()));
    fields.add(Types.NestedField.required(2, "data", Types.StringType.get()));
    if (exactCase) {
      // Both spellings are legal when the upstream scan is case sensitive. Forcing false would
      // make the residual ambiguous, just as forcing true breaks a case-insensitive DATA filter.
      fields.add(Types.NestedField.required(3, "DATA", Types.StringType.get()));
    }
    Schema schema = new Schema(fields);
    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("partition").build();
    DataFile file =
        DataFiles.builder(spec)
            .withPath("s3://bucket/data.parquet")
            .withPartitionPath("partition=1")
            .withRecordCount(10)
            .withFileSizeInBytes(100)
            .build();
    DeleteFile delete =
        FileMetadata.deleteFileBuilder(spec)
            .ofPositionDeletes()
            .withPath("s3://bucket/delete.parquet")
            .withPartitionPath("partition=1")
            .withRecordCount(1)
            .withFileSizeInBytes(10)
            .build();
    BaseFileScanTask task =
        new BaseFileScanTask(
            file,
            new DeleteFile[] {delete},
            SchemaParser.toJson(schema),
            PartitionSpecParser.toJson(spec),
            ResidualEvaluator.unpartitioned(
                responseKind.equals("no-residual") ? null : Expressions.equal("DATA", "value")));
    FetchScanTasksResponse.Builder upstreamBuilder =
        IcebergRESTUtils.withScanResponseSpecs(
                FetchScanTasksResponse.builder(), ImmutableMap.of(spec.specId(), spec))
            .withPlanTasks(Collections.singletonList("upstream-next-token"));
    if (!responseKind.equals("no-tasks")) {
      upstreamBuilder.withFileScanTasks(Collections.singletonList(task));
    }
    FetchScanTasksResponse upstreamResponse = upstreamBuilder.build();
    String upstreamJson = FetchScanTasksResponseParser.toJson(upstreamResponse);

    AtomicReference<String> requestPath = new AtomicReference<>();
    AtomicReference<String> requestMethod = new AtomicReference<>();
    AtomicReference<String> requestBody = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestPath.set(exchange.getRequestURI().getPath());
          requestMethod.set(exchange.getRequestMethod());
          requestBody.set(
              new String(
                  ByteStreams.toByteArray(exchange.getRequestBody()), StandardCharsets.UTF_8));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));
      Table mockTable = mock(Table.class);
      when(mockTable.specs()).thenReturn(ImmutableMap.of(spec.specId(), spec));
      when(restCatalog.loadTable(table)).thenReturn(mockTable);

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      FetchScanTasksResponse response =
          wrapper.fetchScanTasks(table, new FetchScanTasksRequest("upstream-token"));

      Assertions.assertEquals(expectedPath, requestPath.get());
      Assertions.assertEquals("POST", requestMethod.get());
      Assertions.assertTrue(
          requestBody.get().contains("upstream-token"),
          "The remote catalog's plan task must be forwarded untouched, but sent: "
              + requestBody.get());
      Assertions.assertEquals(
          Collections.singletonList("upstream-next-token"), response.planTasks());
      Assertions.assertEquals(upstreamJson, FetchScanTasksResponseParser.toJson(response));
    } finally {
      server.stop(0);
    }
  }

  @SuppressWarnings("deprecation")
  @Test
  void testFederatedPlanTableScanNoCredentials() throws Exception {
    TableIdentifier table = TableIdentifier.of(Namespace.of("db"), "tbl");
    PlanTableScanResponse upstreamResponse =
        PlanTableScanResponse.builder(ImmutableMap.of(0, PartitionSpec.unpartitioned()))
            .withPlanStatus(PlanStatus.COMPLETED)
            .build();
    String upstreamJson = PlanTableScanResponseParser.toJson(upstreamResponse);

    AtomicReference<String> accessDelegationHeader = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          accessDelegationHeader.set(
              exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));
      Table mockTable = mock(Table.class);
      when(mockTable.specs()).thenReturn(ImmutableMap.of(0, PartitionSpec.unpartitioned()));
      when(restCatalog.loadTable(table)).thenReturn(mockTable);

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      PlanTableScanRequest scanRequest = PlanTableScanRequest.builder().build();
      PlanTableScanResponse response =
          wrapper.planTableScan(table, scanRequest, false, CredentialPrivilege.READ);

      Assertions.assertNull(
          accessDelegationHeader.get(),
          "X-Iceberg-Access-Delegation header should not be sent without credential vending");
      Assertions.assertTrue(
          response.credentials() == null || response.credentials().isEmpty(),
          "Non-vended request should not return credentials");
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testFederatedLoadTableDelegatesToRemote() throws Exception {
    TableIdentifier table = TableIdentifier.of(Namespace.of("db"), "tbl");
    String expectedPath = "/v1/upstream/namespaces/db/tables/tbl";

    TableMetadata metadata =
        TableMetadataParser.fromJson(
            "s3://bucket/db/tbl/metadata/v1.metadata.json",
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    org.apache.iceberg.rest.credentials.Credential cred =
        IcebergRESTUtils.toRESTCredential(
            "s3://bucket/db/tbl/",
            ImmutableMap.of(
                "s3.access-key-id", "upstream-key",
                "s3.secret-access-key", "upstream-secret",
                "s3.session-token", "upstream-token",
                "client.refresh-credentials-endpoint",
                    "v1/upstream/namespaces/db/tables/tbl/credentials"));
    LoadTableResponse upstreamResponse =
        LoadTableResponse.builder()
            .withTableMetadata(metadata)
            .addAllConfig(ImmutableMap.of("io-impl", "org.apache.iceberg.aws.s3.S3FileIO"))
            .addCredential(cred)
            .build();
    String upstreamJson = LoadTableResponseParser.toJson(upstreamResponse);

    AtomicReference<String> requestPath = new AtomicReference<>();
    AtomicReference<String> requestMethod = new AtomicReference<>();
    AtomicReference<String> requestQuery = new AtomicReference<>();
    AtomicReference<String> accessDelegationHeader = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestPath.set(exchange.getRequestURI().getPath());
          requestMethod.set(exchange.getRequestMethod());
          requestQuery.set(exchange.getRequestURI().getQuery());
          accessDelegationHeader.set(
              exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      LoadTableResponse response = wrapper.loadTable(table, true, CredentialPrivilege.READ);

      Assertions.assertEquals(expectedPath, requestPath.get());
      Assertions.assertEquals("GET", requestMethod.get());
      Assertions.assertEquals("snapshots=all", requestQuery.get());
      Assertions.assertEquals("vended-credentials", accessDelegationHeader.get());
      verify(restCatalog, never()).loadTable(table);
      Assertions.assertEquals(1, response.credentials().size());
      Credential credential = response.credentials().get(0);
      Assertions.assertEquals("s3://bucket/db/tbl/", credential.prefix());
      Assertions.assertEquals("upstream-key", credential.config().get("s3.access-key-id"));
      Assertions.assertEquals("upstream-token", credential.config().get("s3.session-token"));
      Assertions.assertEquals(
          "v1/local/namespaces/db/tables/tbl/credentials",
          credential.config().get("client.refresh-credentials-endpoint"));
      Assertions.assertEquals(
          "org.apache.iceberg.aws.s3.S3FileIO", response.config().get("io-impl"));
    } finally {
      server.stop(0);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "user-token, local",
    "service-account, local",
    "service-account, remote",
    "service-account, "
  })
  void testFederatedLoadTableWithLocalStorageCredentials(
      String authType, @Nullable String credentialSource) throws Exception {
    TableIdentifier table = TableIdentifier.of(Namespace.of("db"), "tbl");
    TableMetadata metadata =
        TableMetadataParser.fromJson(
            "s3://bucket/db/tbl/metadata/v1.metadata.json",
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    // The remote returns broad credentials even when none are requested. With Gravitino
    // credential vending they must not reach the client.
    Credential upstreamCredential =
        IcebergRESTUtils.toRESTCredential(
            "s3://bucket/",
            ImmutableMap.of(
                "s3.access-key-id", "upstream-key", "s3.secret-access-key", "upstream-secret"));
    String upstreamJson =
        LoadTableResponseParser.toJson(
            LoadTableResponse.builder()
                .withTableMetadata(metadata)
                .addAllConfig(ImmutableMap.of("io-impl", "org.apache.iceberg.aws.s3.S3FileIO"))
                .addCredential(upstreamCredential)
                .build());

    AtomicReference<String> accessDelegationHeader = new AtomicReference<>("unset");
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          accessDelegationHeader.set(
              exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      ImmutableMap.Builder<String, String> properties =
          ImmutableMap.<String, String>builder()
              .put(IcebergConstants.CATALOG_BACKEND, "memory")
              .put(IcebergConstants.WAREHOUSE, "/tmp/warehouse")
              .put(
                  CredentialConstants.CREDENTIAL_PROVIDERS,
                  DummyCredentialProvider.DUMMY_CREDENTIAL_TYPE)
              .put(IcebergConstants.REST_BACKEND_AUTH_TYPE, authType);
      if (credentialSource != null) {
        properties.put(IcebergConstants.REST_BACKEND_STORAGE_CREDENTIAL_SOURCE, credentialSource);
      }
      IcebergConfig config = new IcebergConfig(properties.build());
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      LoadTableResponse response = wrapper.loadTable(table, true, CredentialPrivilege.READ);

      Assertions.assertNull(accessDelegationHeader.get(), "remote must not be asked to vend");
      Assertions.assertEquals(1, response.credentials().size());
      Credential credential = response.credentials().get(0);
      Assertions.assertEquals("s3://bucket/db/tbl", credential.prefix());
      Assertions.assertNotEquals("upstream-key", credential.config().get("s3.access-key-id"));
      Assertions.assertNotEquals("upstream-key", response.config().get("s3.access-key-id"));
      Assertions.assertEquals(
          "org.apache.iceberg.aws.s3.S3FileIO", response.config().get("io-impl"));

      LoadTableResponse withoutRequest = wrapper.loadTable(table, false, CredentialPrivilege.READ);
      Assertions.assertNull(accessDelegationHeader.get());
      Assertions.assertTrue(
          withoutRequest.credentials().stream()
              .noneMatch(c -> "upstream-key".equals(c.config().get("s3.access-key-id"))),
          "remote credentials returned without a request are passed through only in remote mode");
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testFederatedLoadTableNoCredentials() throws Exception {
    TableIdentifier table = TableIdentifier.of(Namespace.of("db"), "tbl");
    TableMetadata metadata =
        TableMetadataParser.fromJson(
            "s3://bucket/db/tbl/metadata/v1.metadata.json",
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    LoadTableResponse upstreamResponse =
        LoadTableResponse.builder()
            .withTableMetadata(metadata)
            .addAllConfig(ImmutableMap.of("io-impl", "org.apache.iceberg.aws.s3.S3FileIO"))
            .build();
    String upstreamJson = LoadTableResponseParser.toJson(upstreamResponse);

    AtomicReference<String> accessDelegationHeader = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          accessDelegationHeader.set(
              exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      LoadTableResponse response = wrapper.loadTable(table, false, CredentialPrivilege.READ);

      Assertions.assertNull(
          accessDelegationHeader.get(),
          "X-Iceberg-Access-Delegation header should not be sent without credential vending");
      verify(restCatalog, never()).loadTable(table);
      Assertions.assertTrue(
          response.credentials() == null || response.credentials().isEmpty(),
          "Non-vended request should not return remote storage-credentials");
      Assertions.assertEquals(
          "org.apache.iceberg.aws.s3.S3FileIO", response.config().get("io-impl"));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testFederatedCreateTableWithCredentials() throws Exception {
    Namespace namespace = Namespace.of("db");
    TableMetadata metadata =
        TableMetadataParser.fromJson(
            "s3://bucket/db/tbl/metadata/v1.metadata.json",
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    Credential cred =
        IcebergRESTUtils.toRESTCredential(
            "s3://bucket/db/tbl/",
            ImmutableMap.of(
                "s3.session-token",
                "upstream-token",
                "client.refresh-credentials-endpoint",
                "v1/upstream/namespaces/db/tables/tbl/credentials"));
    LoadTableResponse upstreamResponse =
        LoadTableResponse.builder().withTableMetadata(metadata).addCredential(cred).build();
    String upstreamJson = LoadTableResponseParser.toJson(upstreamResponse);

    AtomicReference<String> requestPath = new AtomicReference<>();
    AtomicReference<String> requestMethod = new AtomicReference<>();
    AtomicReference<String> accessDelegationHeader = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestPath.set(exchange.getRequestURI().getPath());
          requestMethod.set(exchange.getRequestMethod());
          accessDelegationHeader.set(
              exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);
      CreateTableRequest request =
          CreateTableRequest.builder()
              .withName("tbl")
              .withSchema(new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())))
              .build();

      LoadTableResponse response = wrapper.createTable(namespace, request, true);

      Assertions.assertEquals("/v1/upstream/namespaces/db/tables", requestPath.get());
      Assertions.assertEquals("POST", requestMethod.get());
      Assertions.assertEquals("vended-credentials", accessDelegationHeader.get());
      Assertions.assertEquals(1, response.credentials().size());
      Assertions.assertEquals(
          "v1/local/namespaces/db/tables/tbl/credentials",
          response.credentials().get(0).config().get("client.refresh-credentials-endpoint"));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testFederatedCreateTableNoCredentials() throws Exception {
    Namespace namespace = Namespace.of("db");
    TableMetadata metadata =
        TableMetadataParser.fromJson(
            "s3://bucket/db/tbl/metadata/v1.metadata.json",
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    LoadTableResponse upstreamResponse =
        LoadTableResponse.builder()
            .withTableMetadata(metadata)
            .addAllConfig(ImmutableMap.of("io-impl", "org.apache.iceberg.aws.s3.S3FileIO"))
            .build();
    String upstreamJson = LoadTableResponseParser.toJson(upstreamResponse);

    AtomicReference<String> requestPath = new AtomicReference<>();
    AtomicReference<String> requestMethod = new AtomicReference<>();
    AtomicReference<String> accessDelegationHeader = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestPath.set(exchange.getRequestURI().getPath());
          requestMethod.set(exchange.getRequestMethod());
          accessDelegationHeader.set(
              exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);
      CreateTableRequest request =
          CreateTableRequest.builder()
              .withName("tbl")
              .withSchema(new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())))
              .build();

      LoadTableResponse response = wrapper.createTable(namespace, request, false);

      Assertions.assertEquals("/v1/upstream/namespaces/db/tables", requestPath.get());
      Assertions.assertEquals("POST", requestMethod.get());
      Assertions.assertNull(
          accessDelegationHeader.get(),
          "X-Iceberg-Access-Delegation header should not be sent without credential vending");
      Assertions.assertTrue(
          response.credentials() == null || response.credentials().isEmpty(),
          "Non-vended request should not return remote storage-credentials");
      Assertions.assertEquals(
          "org.apache.iceberg.aws.s3.S3FileIO", response.config().get("io-impl"));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testFederatedCreateTableForwardsStageCreate() throws Exception {
    Namespace namespace = Namespace.of("db");
    TableMetadata metadata =
        TableMetadataParser.fromJson(
            "s3://bucket/db/tbl/metadata/v1.metadata.json",
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    LoadTableResponse upstreamResponse =
        LoadTableResponse.builder().withTableMetadata(metadata).build();
    String upstreamJson = LoadTableResponseParser.toJson(upstreamResponse);

    AtomicReference<String> requestBody = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestBody.set(
              new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);
      Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
      CreateTableRequest request =
          CreateTableRequest.builder()
              .withName("tbl")
              .withSchema(schema)
              .withLocation("s3://bucket/warehouse/table")
              .stageCreate()
              .build();

      wrapper.createTable(namespace, request, false);

      CreateTableRequest forwarded =
          IcebergObjectMapper.getInstance().readValue(requestBody.get(), CreateTableRequest.class);
      Assertions.assertTrue(forwarded.stageCreate());
      Assertions.assertEquals("s3://bucket/warehouse/table", forwarded.location());
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testFederatedRegisterTableWithCredentials() throws Exception {
    Namespace namespace = Namespace.of("db");
    TableMetadata metadata =
        TableMetadataParser.fromJson(
            "s3://bucket/db/tbl/metadata/v1.metadata.json",
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    Credential cred =
        IcebergRESTUtils.toRESTCredential(
            "s3://bucket/db/tbl/",
            ImmutableMap.of(
                "s3.session-token",
                "upstream-token",
                "client.refresh-credentials-endpoint",
                "v1/upstream/namespaces/db/tables/tbl/credentials"));
    LoadTableResponse upstreamResponse =
        LoadTableResponse.builder().withTableMetadata(metadata).addCredential(cred).build();
    String upstreamJson = LoadTableResponseParser.toJson(upstreamResponse);

    AtomicReference<String> requestPath = new AtomicReference<>();
    AtomicReference<String> requestMethod = new AtomicReference<>();
    AtomicReference<String> accessDelegationHeader = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestPath.set(exchange.getRequestURI().getPath());
          requestMethod.set(exchange.getRequestMethod());
          accessDelegationHeader.set(
              exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);
      RegisterTableRequest request =
          ImmutableRegisterTableRequest.builder()
              .name("tbl")
              .metadataLocation("s3://bucket/db/tbl/metadata/v1.metadata.json")
              .build();

      LoadTableResponse response = wrapper.registerTable(namespace, request, true);

      Assertions.assertEquals("/v1/upstream/namespaces/db/register", requestPath.get());
      Assertions.assertEquals("POST", requestMethod.get());
      Assertions.assertEquals("vended-credentials", accessDelegationHeader.get());
      Assertions.assertEquals(1, response.credentials().size());
      Assertions.assertEquals(
          "v1/local/namespaces/db/tables/tbl/credentials",
          response.credentials().get(0).config().get("client.refresh-credentials-endpoint"));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testFederatedPlanTableScanOnFailure() throws Exception {
    TableIdentifier tableId = TableIdentifier.of(Namespace.of("db"), "tbl");
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          exchange.sendResponseHeaders(500, -1);
          exchange.close();
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));
      Table mockTable = mock(Table.class);
      when(mockTable.specs()).thenReturn(ImmutableMap.of(0, PartitionSpec.unpartitioned()));
      when(restCatalog.loadTable(tableId)).thenReturn(mockTable);

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      PlanTableScanRequest scanRequest = PlanTableScanRequest.builder().build();
      Assertions.assertThrows(
          ServiceFailureException.class,
          () -> wrapper.planTableScan(tableId, scanRequest, true, CredentialPrivilege.READ));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testFederatedPlanTableScanNoSuchTable() throws Exception {
    TableIdentifier tableId = TableIdentifier.of(Namespace.of("db"), "missing");
    String errorJson =
        "{\"error\":{\"message\":\"Table not found\",\"type\":\"NoSuchTableException\","
            + "\"code\":404,\"stack\":[]}}";
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          byte[] body = errorJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(404, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog restCatalog = mock(RESTCatalog.class);
      when(restCatalog.name()).thenReturn("upstream");
      when(restCatalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));
      Table mockTable = mock(Table.class);
      when(mockTable.specs()).thenReturn(ImmutableMap.of(0, PartitionSpec.unpartitioned()));
      when(restCatalog.loadTable(tableId)).thenReturn(mockTable);

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("local", config, restCatalog);

      PlanTableScanRequest scanRequest = PlanTableScanRequest.builder().build();
      Assertions.assertThrows(
          NoSuchTableException.class,
          () -> wrapper.planTableScan(tableId, scanRequest, true, CredentialPrivilege.READ));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testValidateCredentialLocation() {
    Assertions.assertDoesNotThrow(
        () -> CatalogWrapperForREST.validateCredentialLocation("/tmp/warehouse"));
    Assertions.assertDoesNotThrow(
        () -> CatalogWrapperForREST.validateCredentialLocation("file:///tmp/warehouse"));

    Assertions.assertThrowsExactly(
        IllegalArgumentException.class, () -> CatalogWrapperForREST.validateCredentialLocation(""));
    Assertions.assertThrowsExactly(
        IllegalArgumentException.class,
        () -> CatalogWrapperForREST.validateCredentialLocation("   "));
  }

  @Test
  void testLoadTableRefreshEndpoint() throws Exception {
    TableIdentifier ident = TableIdentifier.of(Namespace.of("db"), "tbl");
    TableMetadata metadata =
        TableMetadataParser.fromJson(
            "s3://bucket/db/tbl/metadata/v1.metadata.json",
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    LoadTableResponse upstreamResponse =
        LoadTableResponse.builder()
            .withTableMetadata(metadata)
            .addAllConfig(
                ImmutableMap.of(
                    "s3.session-token",
                    "token",
                    "s3.session-token-expires-at-ms",
                    "123",
                    "client.refresh-credentials-endpoint",
                    "v1/upstream/namespaces/db/tables/tbl/credentials"))
            .build();
    String upstreamJson = LoadTableResponseParser.toJson(upstreamResponse);

    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog catalog = mock(RESTCatalog.class);
      when(catalog.name()).thenReturn("upstream");
      when(catalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("irc1", config, catalog);

      LoadTableResponse response = wrapper.loadTable(ident, true, CredentialPrivilege.READ);

      Assertions.assertEquals(
          "v1/irc1/namespaces/db/tables/tbl/credentials",
          response.config().get("client.refresh-credentials-endpoint"));
      Assertions.assertEquals("token", response.config().get("s3.session-token"));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testLoadTableStorageCreds() throws Exception {
    TableIdentifier ident = TableIdentifier.of(Namespace.of("db"), "tbl");
    TableMetadata metadata =
        TableMetadataParser.fromJson(
            "s3://bucket/db/tbl/metadata/v1.metadata.json",
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    Credential upstreamCredential =
        IcebergRESTUtils.toRESTCredential(
            "s3://bucket/db/tbl/",
            ImmutableMap.of(
                "s3.access-key-id",
                "upstream-key",
                "s3.secret-access-key",
                "upstream-secret",
                "s3.session-token",
                "upstream-token",
                "s3.session-token-expires-at-ms",
                "123",
                "client.refresh-credentials-endpoint",
                "v1/upstream/namespaces/db/tables/tbl/credentials"));
    LoadTableResponse upstreamResponse =
        LoadTableResponse.builder()
            .withTableMetadata(metadata)
            .addCredential(upstreamCredential)
            .build();
    String upstreamJson = LoadTableResponseParser.toJson(upstreamResponse);

    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog catalog = mock(RESTCatalog.class);
      when(catalog.name()).thenReturn("upstream");
      when(catalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("irc1", config, catalog);

      LoadTableResponse response = wrapper.loadTable(ident, true, CredentialPrivilege.READ);

      Assertions.assertEquals(1, response.credentials().size());
      Credential credential = response.credentials().get(0);
      Assertions.assertEquals("s3://bucket/db/tbl/", credential.prefix());
      Assertions.assertEquals("upstream-token", credential.config().get("s3.session-token"));
      Assertions.assertEquals(
          "v1/irc1/namespaces/db/tables/tbl/credentials",
          credential.config().get("client.refresh-credentials-endpoint"));
      Assertions.assertFalse(response.config().containsKey("client.refresh-credentials-endpoint"));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testRESTCatalogClientConfigMergesRemote() {
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "rest",
                IcebergConstants.URI,
                "http://client-config-only:8181"));

    RESTCatalog restCatalog = mock(RESTCatalog.class);
    when(restCatalog.properties())
        .thenReturn(
            ImmutableMap.<String, String>builder()
                .put(IcebergConstants.URI, "http://merged-from-remote-config:9999")
                .put(IcebergConstants.IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO")
                .put(IcebergConstants.ICEBERG_S3_ENDPOINT, "http://localhost:9000")
                .put(IcebergConstants.ICEBERG_ACCESS_DELEGATION, "vended-credentials")
                .put(IcebergConstants.WAREHOUSE, "s3://remote/warehouse")
                .put(IcebergConstants.ICEBERG_REST_CLIENT_CONNECTION_TIMEOUT_MS, "10000")
                .put(IcebergConstants.ICEBERG_REST_CLIENT_SOCKET_TIMEOUT_MS, "60000")
                .build());

    // FederatedCatalogWrapper sources the client config from the remote RESTCatalog's properties().
    CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("test", config, restCatalog);
    Map<String, String> configToClients = wrapper.buildCatalogConfigToClients();

    Assertions.assertEquals(
        "org.apache.iceberg.aws.s3.S3FileIO", configToClients.get(IcebergConstants.IO_IMPL));
    Assertions.assertEquals(
        "http://localhost:9000", configToClients.get(IcebergConstants.ICEBERG_S3_ENDPOINT));
    Assertions.assertEquals(
        "vended-credentials", configToClients.get(IcebergConstants.ICEBERG_ACCESS_DELEGATION));
    Assertions.assertFalse(
        configToClients.containsKey(IcebergConstants.ICEBERG_REST_CLIENT_CONNECTION_TIMEOUT_MS));
    Assertions.assertFalse(
        configToClients.containsKey(IcebergConstants.ICEBERG_REST_CLIENT_SOCKET_TIMEOUT_MS));
  }

  @Test
  void testCatalogConfigToClientsIncludesResolvingFileIO() {
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "hive",
                IcebergConstants.URI,
                "thrift://hive-metastore:9083",
                IcebergConstants.IO_IMPL,
                ResolvingFileIO.class.getName(),
                IcebergConstants.WAREHOUSE,
                "s3://bucket/warehouse"));

    // Base CatalogWrapperForREST sources the client config from static catalog configuration.
    CatalogWrapperForREST wrapper = new CatalogWrapperForREST("test", config);
    Map<String, String> configToClients = wrapper.buildCatalogConfigToClients();

    Assertions.assertEquals(
        ResolvingFileIO.class.getName(), configToClients.get(IcebergConstants.IO_IMPL));
  }

  @Test
  void testNonRestCatalogClientConfig() {
    Map<String, String> configToClients =
        CatalogWrapperForREST.filterCatalogConfigForClients(
            ImmutableMap.of(
                IcebergConstants.URI,
                "thrift://hive-metastore:9083",
                IcebergConstants.IO_IMPL,
                "org.apache.iceberg.aws.s3.S3FileIO"));
    Assertions.assertFalse(configToClients.containsKey(IcebergConstants.URI));
    Assertions.assertEquals(
        "org.apache.iceberg.aws.s3.S3FileIO", configToClients.get(IcebergConstants.IO_IMPL));
    Assertions.assertFalse(configToClients.containsKey(IcebergConstants.DATA_ACCESS));
  }

  @Test
  void testCatalogClientConfigRejectsBadDataAccess() {
    Map<String, String> source =
        ImmutableMap.of(IcebergConstants.ICEBERG_ACCESS_DELEGATION, "invalid-mode");
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> CatalogWrapperForREST.filterCatalogConfigForClients(source));
  }

  @Test
  void testFederatedRegisterTableIncludesRemoteConfig() throws Exception {
    Namespace namespace = Namespace.of("db");
    TableMetadata metadata =
        TableMetadataParser.fromJson(
            "s3://bucket/db/tbl/metadata/v1.metadata.json",
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    LoadTableResponse upstreamResponse =
        LoadTableResponse.builder()
            .withTableMetadata(metadata)
            .addAllConfig(
                ImmutableMap.of(
                    IcebergConstants.IO_IMPL,
                    "org.apache.iceberg.aws.s3.S3FileIO",
                    IcebergConstants.ICEBERG_S3_ENDPOINT,
                    "http://localhost:9000"))
            .build();
    String upstreamJson = LoadTableResponseParser.toJson(upstreamResponse);

    AtomicReference<String> requestPath = new AtomicReference<>();
    AtomicReference<String> requestMethod = new AtomicReference<>();
    AtomicReference<String> accessDelegationHeader = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestPath.set(exchange.getRequestURI().getPath());
          requestMethod.set(exchange.getRequestMethod());
          accessDelegationHeader.set(
              exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog catalog = mock(RESTCatalog.class);
      when(catalog.name()).thenReturn("upstream");
      when(catalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("test", config, catalog);

      RegisterTableRequest request =
          ImmutableRegisterTableRequest.builder()
              .name("tbl")
              .metadataLocation("s3://bucket/warehouse/tbl/metadata/v1.metadata.json")
              .build();

      LoadTableResponse response = wrapper.registerTable(namespace, request, false);

      Assertions.assertEquals("/v1/upstream/namespaces/db/register", requestPath.get());
      Assertions.assertEquals("POST", requestMethod.get());
      Assertions.assertNull(accessDelegationHeader.get());
      Assertions.assertEquals(
          "org.apache.iceberg.aws.s3.S3FileIO", response.config().get(IcebergConstants.IO_IMPL));
      Assertions.assertEquals(
          "http://localhost:9000", response.config().get(IcebergConstants.ICEBERG_S3_ENDPOINT));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testFederatedRegisterTableOverwrite() throws Exception {
    Namespace namespace = Namespace.of("db");
    TableMetadata metadata =
        TableMetadataParser.fromJson(
            "s3://bucket/db/tbl/metadata/v1.metadata.json",
            TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    "s3://bucket/db/tbl",
                    Collections.emptyMap())));
    LoadTableResponse upstreamResponse =
        LoadTableResponse.builder().withTableMetadata(metadata).build();
    String upstreamJson = LoadTableResponseParser.toJson(upstreamResponse);

    AtomicReference<String> requestBody = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestBody.set(
              new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          byte[] body = upstreamJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      RESTCatalog catalog = mock(RESTCatalog.class);
      when(catalog.name()).thenReturn("upstream");
      when(catalog.properties())
          .thenReturn(
              ImmutableMap.of(
                  CatalogProperties.URI,
                  uri,
                  AuthProperties.AUTH_TYPE,
                  AuthProperties.AUTH_TYPE_NONE,
                  "prefix",
                  "upstream"));

      IcebergConfig config =
          new IcebergConfig(
              ImmutableMap.of(
                  IcebergConstants.CATALOG_BACKEND,
                  "memory",
                  IcebergConstants.WAREHOUSE,
                  "/tmp/warehouse"));
      CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("test", config, catalog);

      RegisterTableRequest request =
          ImmutableRegisterTableRequest.builder()
              .name("tbl")
              .metadataLocation("s3://bucket/warehouse/tbl/metadata/v2.metadata.json")
              .overwrite(true)
              .build();

      wrapper.registerTable(namespace, request, false);

      RegisterTableRequest forwarded =
          IcebergObjectMapper.getInstance()
              .readValue(requestBody.get(), RegisterTableRequest.class);
      Assertions.assertTrue(forwarded.overwrite());
      Assertions.assertEquals(
          "s3://bucket/warehouse/tbl/metadata/v2.metadata.json", forwarded.metadataLocation());
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testWrapperLazyLoadsCatalog() {
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse"));

    CONSTRUCTION_IN_PROGRESS.set(true);
    try {
      Assertions.assertDoesNotThrow(() -> new LazyCheckCatalogWrapperForREST("test", config));
    } finally {
      CONSTRUCTION_IN_PROGRESS.set(false);
    }
  }

  @Test
  void testStagedCreateRejectsExtraRequirements() {
    RESTCatalog catalog = mock(RESTCatalog.class);
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse"));
    CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("test", config, catalog);

    UpdateRequirement extraRequirement = mock(UpdateRequirement.class);
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableDoesNotExist(), extraRequirement),
            Collections.emptyList());

    Assertions.assertThrowsExactly(
        IllegalArgumentException.class,
        () -> wrapper.updateTable(TableIdentifier.of("db", "tbl"), request));
  }

  @Test
  void testPostBuilderMetadataSkipsHandledKinds() {
    Schema schema = new Schema(Types.NestedField.required(1, "c", Types.LongType.get()));
    Assertions.assertFalse(
        FederatedCatalogWrapper.shouldApplyMetadataUpdateAfterBuilder(
            new MetadataUpdate.AddSchema(schema)));
    Assertions.assertFalse(
        FederatedCatalogWrapper.shouldApplyMetadataUpdateAfterBuilder(
            new MetadataUpdate.UpgradeFormatVersion(2)));
    Assertions.assertFalse(
        FederatedCatalogWrapper.shouldApplyMetadataUpdateAfterBuilder(
            new MetadataUpdate.SetCurrentSchema(-1)));
    Assertions.assertFalse(
        FederatedCatalogWrapper.shouldApplyMetadataUpdateAfterBuilder(
            new MetadataUpdate.SetLocation("file:///tmp/loc")));
    Assertions.assertFalse(
        FederatedCatalogWrapper.shouldApplyMetadataUpdateAfterBuilder(
            new MetadataUpdate.SetProperties(ImmutableMap.of("k", "v"))));
    Assertions.assertFalse(
        FederatedCatalogWrapper.shouldApplyMetadataUpdateAfterBuilder(
            new MetadataUpdate.RemoveProperties(Collections.singleton("k"))));
    Assertions.assertFalse(
        FederatedCatalogWrapper.shouldApplyMetadataUpdateAfterBuilder(
            new MetadataUpdate.AddPartitionSpec(PartitionSpec.unpartitioned())));
    Assertions.assertFalse(
        FederatedCatalogWrapper.shouldApplyMetadataUpdateAfterBuilder(
            new MetadataUpdate.SetDefaultPartitionSpec(PartitionSpec.unpartitioned().specId())));
    Assertions.assertFalse(
        FederatedCatalogWrapper.shouldApplyMetadataUpdateAfterBuilder(
            new MetadataUpdate.AddSortOrder(SortOrder.unsorted())));
    Assertions.assertFalse(
        FederatedCatalogWrapper.shouldApplyMetadataUpdateAfterBuilder(
            new MetadataUpdate.SetDefaultSortOrder(SortOrder.unsorted().orderId())));
  }

  @Test
  void testPostBuilderMetadataAllowsAssignUuid() {
    Assertions.assertTrue(
        FederatedCatalogWrapper.shouldApplyMetadataUpdateAfterBuilder(
            new MetadataUpdate.AssignUUID(UUID.randomUUID().toString())));
  }

  @Test
  void testScanPlanSupportedForNonRESTBackend() {
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse"));

    // Gravitino plans the scan locally for non-REST backends, so it always supports the endpoint.
    CatalogWrapperForREST wrapper = new CatalogWrapperForREST("local-catalog", config);
    Assertions.assertTrue(wrapper.supportsScanPlanOperations());
    Assertions.assertTrue(wrapper.supportsFetchScanTasks());
  }

  @Test
  void testScanPlanSupportedWhenRemoteAdvertisesEndpoint() throws Exception {
    ConfigResponse remoteConfig =
        ConfigResponse.builder()
            .withEndpoints(
                Arrays.asList(Endpoint.V1_LOAD_TABLE, Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN))
            .build();

    withRemoteConfigServer(
        remoteConfig,
        (wrapper, requests) -> Assertions.assertTrue(wrapper.supportsScanPlanOperations()));
  }

  @Test
  void testFetchScanTasksSupportMatchesRemoteEndpoints() throws Exception {
    for (boolean supportsTasks : new boolean[] {false, true}) {
      List<Endpoint> endpoints = new ArrayList<>();
      endpoints.add(Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN);
      if (supportsTasks) {
        endpoints.add(Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS);
      }
      withRemoteConfigServer(
          ConfigResponse.builder().withEndpoints(endpoints).build(),
          (wrapper, requests) -> {
            Assertions.assertTrue(wrapper.supportsScanPlanOperations());
            Assertions.assertEquals(supportsTasks, wrapper.supportsFetchScanTasks());
            Assertions.assertEquals(supportsTasks, wrapper.supportsFetchScanTasks());
            Assertions.assertEquals(1, requests.size());
          });
    }
  }

  @Test
  void testScanPlanUnsupportedWhenRemoteOmitsEndpoint() throws Exception {
    ConfigResponse remoteConfig =
        ConfigResponse.builder()
            .withEndpoints(Arrays.asList(Endpoint.V1_LOAD_TABLE, Endpoint.V1_LIST_TABLES))
            .build();

    withRemoteConfigServer(
        remoteConfig,
        (wrapper, requests) -> Assertions.assertFalse(wrapper.supportsScanPlanOperations()));
  }

  @Test
  void testScanPlanUnsupportedWhenRemoteAdvertisesNoEndpoints() throws Exception {
    // A remote that omits "endpoints" is treated the same way the Iceberg client treats it: as a
    // catalog whose endpoint set predates scan planning.
    withRemoteConfigServer(
        ConfigResponse.builder().build(),
        (wrapper, requests) -> Assertions.assertFalse(wrapper.supportsScanPlanOperations()));
  }

  @Test
  void testScanPlanSupportQueriesRemoteOnlyOnce() throws Exception {
    ConfigResponse remoteConfig =
        ConfigResponse.builder()
            .withEndpoints(Collections.singletonList(Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN))
            .build();

    withRemoteConfigServer(
        remoteConfig,
        (wrapper, requests) -> {
          Assertions.assertTrue(wrapper.supportsScanPlanOperations());
          Assertions.assertTrue(wrapper.supportsScanPlanOperations());
          Assertions.assertTrue(wrapper.supportsScanPlanOperations());
          Assertions.assertEquals(
              1, requests.size(), "The remote config should be fetched once and then cached");
        });
  }

  @Test
  void testScanPlanSupportForwardsWarehouseToRemote() throws Exception {
    ConfigResponse remoteConfig =
        ConfigResponse.builder()
            .withEndpoints(Collections.singletonList(Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN))
            .build();

    withRemoteConfigServer(
        remoteConfig,
        ImmutableMap.of(CatalogProperties.WAREHOUSE_LOCATION, "s3://remote/warehouse"),
        (wrapper, requests) -> {
          Assertions.assertTrue(wrapper.supportsScanPlanOperations());
          Assertions.assertEquals(1, requests.size());
          Assertions.assertEquals("/v1/config", requests.get(0).path);
          Assertions.assertEquals(
              "warehouse=s3%3A%2F%2Fremote%2Fwarehouse", requests.get(0).rawQuery);
        });
  }

  @Test
  void testScanPlanSupportLookupFailureIsNotCached() throws Exception {
    List<RecordedRequest> requests = Collections.synchronizedList(new ArrayList<>());
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requests.add(
              new RecordedRequest(
                  exchange.getRequestURI().getPath(), exchange.getRequestURI().getRawQuery()));
          // 400 rather than a retryable status, so each lookup is exactly one request and the
          // assertion below counts lookups rather than the REST client's retry attempts.
          exchange.sendResponseHeaders(400, -1);
          exchange.close();
        });
    server.start();
    try {
      CatalogWrapperForREST wrapper = federatedWrapperFor(server, Collections.emptyMap());

      // A failed lookup must not be cached, so a later call can resolve it once the remote is back.
      Assertions.assertFalse(wrapper.supportsScanPlanOperations());
      Assertions.assertFalse(wrapper.supportsScanPlanOperations());
      Assertions.assertEquals(2, requests.size());
    } finally {
      server.stop(0);
    }
  }

  private void withRemoteConfigServer(ConfigResponse remoteConfig, RemoteConfigAssertion assertion)
      throws Exception {
    withRemoteConfigServer(remoteConfig, Collections.emptyMap(), assertion);
  }

  /**
   * Serves {@code remoteConfig} from an embedded {@code /v1/config} endpoint and hands the test a
   * federated wrapper pointed at it, along with the requests the wrapper made.
   */
  private void withRemoteConfigServer(
      ConfigResponse remoteConfig,
      Map<String, String> extraCatalogProperties,
      RemoteConfigAssertion assertion)
      throws Exception {
    String responseJson = ConfigResponseParser.toJson(remoteConfig);
    List<RecordedRequest> requests = Collections.synchronizedList(new ArrayList<>());

    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          requests.add(
              new RecordedRequest(
                  exchange.getRequestURI().getPath(), exchange.getRequestURI().getRawQuery()));
          byte[] body = responseJson.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      assertion.accept(federatedWrapperFor(server, extraCatalogProperties), requests);
    } finally {
      server.stop(0);
    }
  }

  private CatalogWrapperForREST federatedWrapperFor(
      HttpServer server, Map<String, String> extraCatalogProperties) {
    String uri = "http://127.0.0.1:" + server.getAddress().getPort();
    RESTCatalog restCatalog = mock(RESTCatalog.class);
    when(restCatalog.name()).thenReturn("upstream");
    when(restCatalog.properties())
        .thenReturn(
            ImmutableMap.<String, String>builder()
                .put(CatalogProperties.URI, uri)
                .put(AuthProperties.AUTH_TYPE, AuthProperties.AUTH_TYPE_NONE)
                .putAll(extraCatalogProperties)
                .build());

    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse"));
    return new StaticCatalogWrapperForREST("local", config, restCatalog);
  }

  @FunctionalInterface
  private interface RemoteConfigAssertion {
    void accept(CatalogWrapperForREST wrapper, List<RecordedRequest> requests);
  }

  private static class RecordedRequest {
    private final String path;
    private final String rawQuery;

    RecordedRequest(String path, String rawQuery) {
      this.path = path;
      this.rawQuery = rawQuery;
    }
  }

  @Test
  void testStagedCreateBuilderUsesDerivedMetadataV3() {
    RESTCatalog catalog = mock(RESTCatalog.class);
    Catalog.TableBuilder tableBuilder = mock(Catalog.TableBuilder.class);
    BaseTransaction baseTransaction = mock(BaseTransaction.class);
    TableOperations ops = mock(TableOperations.class);
    when(catalog.buildTable(any(TableIdentifier.class), any(Schema.class)))
        .thenReturn(tableBuilder);
    when(tableBuilder.withPartitionSpec(any())).thenReturn(tableBuilder);
    when(tableBuilder.withSortOrder(any())).thenReturn(tableBuilder);
    when(tableBuilder.withLocation(any())).thenReturn(tableBuilder);
    when(tableBuilder.withProperty(anyString(), anyString())).thenReturn(tableBuilder);
    when(tableBuilder.withProperties(any())).thenReturn(tableBuilder);
    when(tableBuilder.createOrReplaceTransaction()).thenReturn(baseTransaction);
    when(baseTransaction.underlyingOps()).thenReturn(ops);
    when(baseTransaction.currentMetadata()).thenReturn(minimalTableMetadataForStagedCreateTest());

    AtomicReference<TableMetadata> opsCurrent = new AtomicReference<>();
    when(ops.current()).thenAnswer(invocation -> opsCurrent.get());
    doAnswer(
            invocation -> {
              opsCurrent.set(invocation.getArgument(1));
              return null;
            })
        .when(ops)
        .commit(any(), any());

    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse"));
    CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("test", config, catalog);

    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    Optional<Integer> upgradeFormat = Optional.of(3);
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableDoesNotExist()),
            stagedCreateMetadataUpdates(schema, upgradeFormat));

    Assertions.assertDoesNotThrow(
        () -> wrapper.updateTable(TableIdentifier.of("db", "tbl"), request));

    verify(tableBuilder).withPartitionSpec(any());
    verify(tableBuilder).withSortOrder(any());
    verify(tableBuilder)
        .withProperty(
            "format-version", expectedFormatVersionStringAfterStagedUpdates(schema, upgradeFormat));
    verify(tableBuilder).withProperties(any());
    verify(tableBuilder).createOrReplaceTransaction();
  }

  @Test
  void testStagedCreateSetsFormatVersionWhenNoUpgradeFormatUpdate() {
    RESTCatalog catalog = mock(RESTCatalog.class);
    Catalog.TableBuilder tableBuilder = mock(Catalog.TableBuilder.class);
    BaseTransaction baseTransaction = mock(BaseTransaction.class);
    TableOperations ops = mock(TableOperations.class);
    when(catalog.buildTable(any(TableIdentifier.class), any(Schema.class)))
        .thenReturn(tableBuilder);
    when(tableBuilder.withPartitionSpec(any())).thenReturn(tableBuilder);
    when(tableBuilder.withSortOrder(any())).thenReturn(tableBuilder);
    when(tableBuilder.withLocation(any())).thenReturn(tableBuilder);
    when(tableBuilder.withProperty(anyString(), anyString())).thenReturn(tableBuilder);
    when(tableBuilder.withProperties(any())).thenReturn(tableBuilder);
    when(tableBuilder.createOrReplaceTransaction()).thenReturn(baseTransaction);
    when(baseTransaction.underlyingOps()).thenReturn(ops);
    when(baseTransaction.currentMetadata()).thenReturn(minimalTableMetadataForStagedCreateTest());

    AtomicReference<TableMetadata> opsCurrent = new AtomicReference<>();
    when(ops.current()).thenAnswer(invocation -> opsCurrent.get());
    doAnswer(
            invocation -> {
              opsCurrent.set(invocation.getArgument(1));
              return null;
            })
        .when(ops)
        .commit(any(), any());

    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse"));
    CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("test", config, catalog);

    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    Optional<Integer> noExplicitUpgrade = Optional.empty();
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableDoesNotExist()),
            stagedCreateMetadataUpdates(schema, noExplicitUpgrade));

    Assertions.assertDoesNotThrow(
        () -> wrapper.updateTable(TableIdentifier.of("db", "tbl"), request));

    verify(tableBuilder)
        .withProperty(
            "format-version",
            expectedFormatVersionStringAfterStagedUpdates(schema, noExplicitUpgrade));
  }

  @Test
  void testFederatedStagedCreateRejectsV3TypeWithoutFormatVersion3() {
    RESTCatalog catalog = mock(RESTCatalog.class);
    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse"));
    CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("test", config, catalog);

    Schema variantSchema =
        new Schema(Types.NestedField.optional(1, "payload", Types.VariantType.get()));
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableDoesNotExist()),
            stagedCreateMetadataUpdates(variantSchema, Optional.empty()));

    BadRequestException failure =
        Assertions.assertThrows(
            BadRequestException.class,
            () -> wrapper.updateTable(TableIdentifier.of("db", "tbl"), request));
    Assertions.assertTrue(
        failure.getMessage().contains("variant is not supported until v3"), failure.getMessage());
    verify(catalog, never()).buildTable(any(TableIdentifier.class), any(Schema.class));
  }

  @Test
  void testFederatedStagedCreateAllowsAddSchemaBeforeUpgradeFormatVersion() {
    RESTCatalog catalog = mock(RESTCatalog.class);
    Catalog.TableBuilder tableBuilder = mock(Catalog.TableBuilder.class);
    BaseTransaction baseTransaction = mock(BaseTransaction.class);
    TableOperations ops = mock(TableOperations.class);
    when(catalog.buildTable(any(TableIdentifier.class), any(Schema.class)))
        .thenReturn(tableBuilder);
    when(tableBuilder.withPartitionSpec(any())).thenReturn(tableBuilder);
    when(tableBuilder.withSortOrder(any())).thenReturn(tableBuilder);
    when(tableBuilder.withLocation(any())).thenReturn(tableBuilder);
    when(tableBuilder.withProperty(anyString(), anyString())).thenReturn(tableBuilder);
    when(tableBuilder.withProperties(any())).thenReturn(tableBuilder);
    when(tableBuilder.createOrReplaceTransaction()).thenReturn(baseTransaction);
    when(baseTransaction.underlyingOps()).thenReturn(ops);
    when(baseTransaction.currentMetadata()).thenReturn(minimalTableMetadataForStagedCreateTest());

    AtomicReference<TableMetadata> opsCurrent = new AtomicReference<>();
    when(ops.current()).thenAnswer(invocation -> opsCurrent.get());
    doAnswer(
            invocation -> {
              opsCurrent.set(invocation.getArgument(1));
              return null;
            })
        .when(ops)
        .commit(any(), any());

    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse"));
    CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("test", config, catalog);

    Schema variantSchema =
        new Schema(Types.NestedField.optional(1, "payload", Types.VariantType.get()));
    List<MetadataUpdate> updates = stagedCreateMetadataUpdates(variantSchema, Optional.of(3));
    // Put AddSchema before UpgradeFormatVersion to assert format resolution is order-independent.
    int upgradeIndex = -1;
    int addSchemaIndex = -1;
    for (int i = 0; i < updates.size(); i++) {
      if (updates.get(i) instanceof MetadataUpdate.UpgradeFormatVersion) {
        upgradeIndex = i;
      } else if (updates.get(i) instanceof MetadataUpdate.AddSchema) {
        addSchemaIndex = i;
      }
    }
    Assertions.assertTrue(upgradeIndex >= 0 && addSchemaIndex >= 0);
    Collections.swap(updates, upgradeIndex, addSchemaIndex);

    UpdateTableRequest request =
        new UpdateTableRequest(List.of(new UpdateRequirement.AssertTableDoesNotExist()), updates);

    Assertions.assertDoesNotThrow(
        () -> wrapper.updateTable(TableIdentifier.of("db", "tbl"), request));
    verify(catalog).buildTable(any(TableIdentifier.class), any(Schema.class));
  }

  @Test
  void testFederatedStagedCreateAllowsV3TypeWithFormatVersion3() {
    RESTCatalog catalog = mock(RESTCatalog.class);
    Catalog.TableBuilder tableBuilder = mock(Catalog.TableBuilder.class);
    BaseTransaction baseTransaction = mock(BaseTransaction.class);
    TableOperations ops = mock(TableOperations.class);
    when(catalog.buildTable(any(TableIdentifier.class), any(Schema.class)))
        .thenReturn(tableBuilder);
    when(tableBuilder.withPartitionSpec(any())).thenReturn(tableBuilder);
    when(tableBuilder.withSortOrder(any())).thenReturn(tableBuilder);
    when(tableBuilder.withLocation(any())).thenReturn(tableBuilder);
    when(tableBuilder.withProperty(anyString(), anyString())).thenReturn(tableBuilder);
    when(tableBuilder.withProperties(any())).thenReturn(tableBuilder);
    when(tableBuilder.createOrReplaceTransaction()).thenReturn(baseTransaction);
    when(baseTransaction.underlyingOps()).thenReturn(ops);
    when(baseTransaction.currentMetadata()).thenReturn(minimalTableMetadataForStagedCreateTest());

    AtomicReference<TableMetadata> opsCurrent = new AtomicReference<>();
    when(ops.current()).thenAnswer(invocation -> opsCurrent.get());
    doAnswer(
            invocation -> {
              opsCurrent.set(invocation.getArgument(1));
              return null;
            })
        .when(ops)
        .commit(any(), any());

    IcebergConfig config =
        new IcebergConfig(
            ImmutableMap.of(
                IcebergConstants.CATALOG_BACKEND,
                "memory",
                IcebergConstants.WAREHOUSE,
                "/tmp/warehouse"));
    CatalogWrapperForREST wrapper = new StaticCatalogWrapperForREST("test", config, catalog);

    Schema variantSchema =
        new Schema(Types.NestedField.optional(1, "payload", Types.VariantType.get()));
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableDoesNotExist()),
            stagedCreateMetadataUpdates(variantSchema, Optional.of(3)));

    Assertions.assertDoesNotThrow(
        () -> wrapper.updateTable(TableIdentifier.of("db", "tbl"), request));
    verify(catalog).buildTable(any(TableIdentifier.class), any(Schema.class));
  }

  /**
   * Same derivation as {@link FederatedCatalogWrapper#tableUpdateInternal} for staged create:
   * replay metadata updates and read {@link TableMetadata#formatVersion()}.
   */
  private static String expectedFormatVersionStringAfterStagedUpdates(
      Schema schema, Optional<Integer> formatVersionForUpgrade) {
    List<MetadataUpdate> updates = stagedCreateMetadataUpdates(schema, formatVersionForUpgrade);
    Optional<Integer> formatVersion =
        updates.stream()
            .filter(update -> update instanceof MetadataUpdate.UpgradeFormatVersion)
            .map(update -> ((MetadataUpdate.UpgradeFormatVersion) update).formatVersion())
            .findFirst();
    TableMetadata.Builder changedMetadata =
        formatVersion.map(TableMetadata::buildFromEmpty).orElse(TableMetadata.buildFromEmpty());
    updates.forEach(update -> update.applyTo(changedMetadata));
    return String.valueOf(changedMetadata.build().formatVersion());
  }

  /**
   * Minimal valid Iceberg staged-create update sequence so {@link TableMetadata.Builder#build()}
   * succeeds in {@link FederatedCatalogWrapper#tableUpdateInternal}.
   */
  private static List<MetadataUpdate> stagedCreateMetadataUpdates(
      Schema schema, Optional<Integer> formatVersion) {
    List<MetadataUpdate> updates = new ArrayList<>();
    updates.add(new MetadataUpdate.AssignUUID(UUID.randomUUID().toString()));
    formatVersion.ifPresent(v -> updates.add(new MetadataUpdate.UpgradeFormatVersion(v)));
    updates.add(new MetadataUpdate.AddSchema(schema));
    updates.add(new MetadataUpdate.SetCurrentSchema(-1));
    PartitionSpec spec = PartitionSpec.unpartitioned();
    updates.add(new MetadataUpdate.AddPartitionSpec(spec));
    updates.add(new MetadataUpdate.SetDefaultPartitionSpec(spec.specId()));
    SortOrder sortOrder = SortOrder.unsorted();
    updates.add(new MetadataUpdate.AddSortOrder(sortOrder));
    updates.add(new MetadataUpdate.SetDefaultSortOrder(sortOrder.orderId()));
    updates.add(new MetadataUpdate.SetLocation("file:///tmp/t"));
    return updates;
  }

  private static TableMetadata minimalTableMetadataForStagedCreateTest() {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    return TableMetadata.newTableMetadata(
        schema,
        PartitionSpec.unpartitioned(),
        SortOrder.unsorted(),
        "file:///tmp/t",
        Collections.emptyMap());
  }

  private static class LazyCheckCatalogWrapperForREST extends CatalogWrapperForREST {

    LazyCheckCatalogWrapperForREST(String catalogName, IcebergConfig config) {
      super(catalogName, config);
    }

    @Override
    public Catalog getCatalog() {
      if (CONSTRUCTION_IN_PROGRESS.get()) {
        throw new AssertionError("Catalog should not be loaded during wrapper construction");
      }
      return super.getCatalog();
    }
  }

  // Extends FederatedCatalogWrapper so table operations use the federation REST path against
  // the injected catalog's URI and properties.
  private static class StaticCatalogWrapperForREST extends FederatedCatalogWrapper {
    private final Catalog catalog;

    StaticCatalogWrapperForREST(String catalogName, IcebergConfig config, Catalog catalog) {
      super(catalogName, config);
      this.catalog = catalog;
    }

    @Override
    public Catalog getCatalog() {
      return catalog;
    }
  }
}
