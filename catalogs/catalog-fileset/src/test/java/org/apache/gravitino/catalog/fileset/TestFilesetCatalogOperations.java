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
package org.apache.gravitino.catalog.fileset;

import static org.apache.gravitino.Configs.DEFAULT_ENTITY_CHANGE_LOG_POLL_BATCH_SIZE;
import static org.apache.gravitino.Configs.DEFAULT_ENTITY_CHANGE_LOG_REPLAY_MAX_ENTRIES;
import static org.apache.gravitino.Configs.DEFAULT_ENTITY_CHANGE_LOG_REPLAY_WINDOW_SECS;
import static org.apache.gravitino.Configs.DEFAULT_ENTITY_RELATIONAL_STORE;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_CLEANUP_INTERVAL_SECS;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_POLL_BATCH_SIZE;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_POLL_INTERVAL_SECS;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_REPLAY_MAX_ENTRIES;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_REPLAY_WINDOW_SECS;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_RETENTION_SECS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PATH;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_USER;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_WAIT_MILLISECONDS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_STORE;
import static org.apache.gravitino.Configs.ENTITY_STORE;
import static org.apache.gravitino.Configs.RELATIONAL_ENTITY_STORE;
import static org.apache.gravitino.Configs.SEMANTIC_MODEL_VERSION_RETENTION_COUNT;
import static org.apache.gravitino.Configs.STORE_DELETE_AFTER_TIME;
import static org.apache.gravitino.Configs.STORE_TRANSACTION_MAX_SKEW_TIME;
import static org.apache.gravitino.Configs.VERSION_RETENTION_COUNT;
import static org.apache.gravitino.catalog.fileset.FilesetCatalogImpl.CATALOG_PROPERTIES_META;
import static org.apache.gravitino.catalog.fileset.FilesetCatalogImpl.FILESET_PROPERTIES_META;
import static org.apache.gravitino.catalog.fileset.FilesetCatalogImpl.SCHEMA_PROPERTIES_META;
import static org.apache.gravitino.catalog.fileset.FilesetCatalogPropertiesMetadata.DEFAULT_FS_PROVIDER;
import static org.apache.gravitino.catalog.fileset.FilesetCatalogPropertiesMetadata.DISABLE_FILESYSTEM_OPS;
import static org.apache.gravitino.catalog.fileset.FilesetCatalogPropertiesMetadata.FILESYSTEM_CONNECTION_TIMEOUT_SECONDS;
import static org.apache.gravitino.catalog.fileset.FilesetCatalogPropertiesMetadata.LOCATION;
import static org.apache.gravitino.catalog.hadoop.fs.Constants.BUILTIN_HDFS_FS_PROVIDER;
import static org.apache.gravitino.catalog.hadoop.fs.Constants.BUILTIN_LOCAL_FS_PROVIDER;
import static org.apache.gravitino.catalog.hadoop.fs.Constants.CONFIG_RESOURCES;
import static org.apache.gravitino.catalog.hadoop.fs.Constants.HADOOP_KRB5_CONF;
import static org.apache.gravitino.catalog.hadoop.fs.Constants.HADOOP_SECURITY_KEYTAB;
import static org.apache.gravitino.catalog.hadoop.fs.Constants.HADOOP_SECURITY_PRINCIPAL;
import static org.apache.gravitino.catalog.hadoop.fs.FileSystemProvider.GRAVITINO_BYPASS;
import static org.apache.gravitino.file.Fileset.LOCATION_NAME_UNKNOWN;
import static org.apache.gravitino.file.Fileset.PROPERTY_ALLOW_EXISTING_LOCATION_AS_MANAGED;
import static org.apache.gravitino.file.Fileset.PROPERTY_DEFAULT_LOCATION_NAME;
import static org.apache.gravitino.file.Fileset.PROPERTY_MULTIPLE_LOCATIONS_PREFIX;
import static org.apache.gravitino.storage.GCSProperties.GRAVITINO_GCS_SERVICE_ACCOUNT_FILE;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTHENTICATION;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Policy.Eviction;
import com.github.benmanes.caffeine.cache.Policy.Expiration;
import com.github.benmanes.caffeine.cache.Scheduler;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.ConnectException;
import java.nio.channels.spi.AbstractInterruptibleChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.xml.stream.XMLStreamException;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityFieldLimits;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.EntityStoreFactory;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.audit.CallerContext;
import org.apache.gravitino.audit.FilesetAuditConstants;
import org.apache.gravitino.audit.FilesetDataOperation;
import org.apache.gravitino.cache.NoOpsCache;
import org.apache.gravitino.catalog.ManagedFunctionOperations;
import org.apache.gravitino.catalog.hadoop.fs.FileSystemProvider;
import org.apache.gravitino.catalog.hadoop.fs.FileSystemUtils;
import org.apache.gravitino.catalog.hadoop.fs.HDFSFileSystemProxy;
import org.apache.gravitino.catalog.hadoop.fs.LocalFileSystemProvider;
import org.apache.gravitino.catalog.hadoop.fs.SupportsCredentialVending;
import org.apache.gravitino.catalog.hadoop.fs.kerberos.AuthenticationConfig;
import org.apache.gravitino.catalog.hadoop.fs.kerberos.KerberosConfig;
import org.apache.gravitino.connector.CatalogInfo;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;
import org.apache.gravitino.credential.CatalogCredentialManager;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.CredentialConstants;
import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.exceptions.FilesetAlreadyExistsException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchFilesetException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.file.FileInfo;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.file.FilesetChange;
import org.apache.gravitino.function.FunctionDefinitions;
import org.apache.gravitino.function.FunctionImpl;
import org.apache.gravitino.function.FunctionImpls;
import org.apache.gravitino.function.FunctionParam;
import org.apache.gravitino.function.FunctionType;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.secret.SecretBinding;
import org.apache.gravitino.secret.SecretConstants;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.secret.SecretProviderRegistry;
import org.apache.gravitino.secret.SecretUrn;
import org.apache.gravitino.secret.memory.InMemorySecretsProvider;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.RelationalEntityStore;
import org.apache.gravitino.storage.relational.helper.CatalogIds;
import org.apache.gravitino.storage.relational.helper.SchemaIds;
import org.apache.gravitino.storage.relational.service.CatalogMetaService;
import org.apache.gravitino.storage.relational.service.MetalakeMetaService;
import org.apache.gravitino.storage.relational.service.SchemaMetaService;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestFilesetCatalogOperations {

  private static final String STORE_PATH =
      "/tmp/gravitino_test_entityStore_" + UUID.randomUUID().toString().replace("-", "");

  private static final String H2_file = STORE_PATH + ".mv.db";
  private static final String UNFORMALIZED_TEST_ROOT_PATH =
      "/tmp/gravitino_test_catalog_" + UUID.randomUUID().toString().replace("-", "");

  private static final String TEST_ROOT_PATH = "file:" + UNFORMALIZED_TEST_ROOT_PATH;

  private static final NameIdentifier PATH_VALIDATION_FILESET =
      NameIdentifier.of("metalake", "catalog", "schema", "fileset");

  private static final HasPropertyMetadata FILESET_PROPERTIES_METADATA =
      new HasPropertyMetadata() {
        @Override
        public PropertiesMetadata tablePropertiesMetadata() throws UnsupportedOperationException {
          throw new UnsupportedOperationException("Does not support table properties");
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
          return FILESET_PROPERTIES_META;
        }

        @Override
        public PropertiesMetadata topicPropertiesMetadata() throws UnsupportedOperationException {
          throw new UnsupportedOperationException("Does not support topic properties");
        }

        @Override
        public PropertiesMetadata modelPropertiesMetadata() throws UnsupportedOperationException {
          throw new UnsupportedOperationException("Does not support model properties");
        }

        @Override
        public PropertiesMetadata modelVersionPropertiesMetadata()
            throws UnsupportedOperationException {
          throw new UnsupportedOperationException("Does not support model version properties");
        }
      };

  private static EntityStore store;

  private static SecretManager secretManager;

  private static IdGenerator idGenerator;
  private static SchemaMetaService spySchemaMetaService;

  private static CatalogInfo randomCatalogInfo() {
    return new CatalogInfo(
        idGenerator.nextId(),
        "catalog1",
        CatalogInfo.Type.FILESET,
        "provider1",
        "comment1",
        Maps.newHashMap(),
        null,
        Namespace.of("m1", "c1"));
  }

  private static CatalogInfo randomCatalogInfo(String metalakeName, String catalogName) {
    return new CatalogInfo(
        idGenerator.nextId(),
        catalogName,
        CatalogInfo.Type.FILESET,
        "fileset",
        "comment1",
        Maps.newHashMap(),
        null,
        Namespace.of(metalakeName));
  }

  private static CatalogInfo randomCatalogInfo(
      String metalakeName, String catalogName, Map<String, String> props) {
    return new CatalogInfo(
        idGenerator.nextId(),
        catalogName,
        CatalogInfo.Type.FILESET,
        "fileset",
        "comment1",
        props,
        null,
        Namespace.of(metalakeName));
  }

  @BeforeAll
  public static void setUp() throws IOException, IllegalAccessException {
    Config config = Mockito.mock(Config.class);
    when(config.get(ENTITY_STORE)).thenReturn(RELATIONAL_ENTITY_STORE);
    when(config.get(ENTITY_RELATIONAL_STORE)).thenReturn(DEFAULT_ENTITY_RELATIONAL_STORE);
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_PATH)).thenReturn(STORE_PATH);

    // The following properties are used to create the JDBC connection; they are just for test, in
    // the real world,
    // they will be set automatically by the configuration file if you set ENTITY_RELATIONAL_STORE
    // as EMBEDDED_ENTITY_RELATIONAL_STORE.
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_URL))
        .thenReturn(String.format("jdbc:h2:%s;DB_CLOSE_DELAY=-1;MODE=MYSQL", STORE_PATH));
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_USER)).thenReturn("gravitino");
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD)).thenReturn("gravitino");
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER)).thenReturn("org.h2.Driver");
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS)).thenReturn(100);
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS)).thenReturn(10);
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_WAIT_MILLISECONDS)).thenReturn(1000L);

    File f = FileUtils.getFile(STORE_PATH);
    f.deleteOnExit();

    when(config.get(VERSION_RETENTION_COUNT)).thenReturn(1L);
    when(config.get(SEMANTIC_MODEL_VERSION_RETENTION_COUNT)).thenReturn(100L);
    when(config.get(STORE_TRANSACTION_MAX_SKEW_TIME)).thenReturn(1000L);
    when(config.get(STORE_DELETE_AFTER_TIME)).thenReturn(20 * 60 * 1000L);
    when(config.get(ENTITY_CHANGE_LOG_POLL_INTERVAL_SECS)).thenReturn(3L);
    when(config.get(ENTITY_CHANGE_LOG_POLL_BATCH_SIZE))
        .thenReturn(DEFAULT_ENTITY_CHANGE_LOG_POLL_BATCH_SIZE);
    when(config.get(ENTITY_CHANGE_LOG_REPLAY_WINDOW_SECS))
        .thenReturn(DEFAULT_ENTITY_CHANGE_LOG_REPLAY_WINDOW_SECS);
    when(config.get(ENTITY_CHANGE_LOG_REPLAY_MAX_ENTRIES))
        .thenReturn(DEFAULT_ENTITY_CHANGE_LOG_REPLAY_MAX_ENTRIES);
    when(config.get(ENTITY_CHANGE_LOG_RETENTION_SECS)).thenReturn(24 * 60 * 60L);
    when(config.get(ENTITY_CHANGE_LOG_CLEANUP_INTERVAL_SECS)).thenReturn(60 * 60L);
    // Fix cache config for test
    Mockito.when(config.get(Configs.CACHE_ENABLED)).thenReturn(true);
    Mockito.when(config.get(Configs.CACHE_MAX_ENTRIES)).thenReturn(10_000);
    Mockito.when(config.get(Configs.CACHE_EXPIRATION_TIME)).thenReturn(3_600_000L);
    Mockito.when(config.get(Configs.CACHE_WEIGHER_ENABLED)).thenReturn(true);
    Mockito.when(config.get(Configs.CACHE_STATS_ENABLED)).thenReturn(false);
    Mockito.when(config.get(Configs.CACHE_IMPLEMENTATION)).thenReturn("caffeine");
    Mockito.when(config.get(Configs.CACHE_LOCK_SEGMENTS)).thenReturn(16);

    store = EntityStoreFactory.createEntityStore(config);
    store.initialize(config);
    idGenerator = new RandomIdGenerator();

    AuditInfo auditInfo =
        AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build();
    BaseMetalake metalake =
        BaseMetalake.builder()
            .withId(1L)
            .withName("m1")
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(auditInfo)
            .build();
    store.put(metalake, false);

    CatalogEntity catalog =
        CatalogEntity.builder()
            .withId(1L)
            .withName("c1")
            .withNamespace(Namespace.of("m1"))
            .withProvider("fileset")
            .withType(Catalog.Type.FILESET)
            .withAuditInfo(auditInfo)
            .build();
    store.put(catalog, false);

    // Mock
    MetalakeMetaService metalakeMetaService = MetalakeMetaService.getInstance();
    MetalakeMetaService spyMetaService = Mockito.spy(metalakeMetaService);
    doReturn(1L).when(spyMetaService).getMetalakeIdByName(Mockito.anyString());

    CatalogMetaService catalogMetaService = CatalogMetaService.getInstance();
    CatalogMetaService spyCatalogMetaService = Mockito.spy(catalogMetaService);
    doReturn(1L)
        .when(spyCatalogMetaService)
        .getCatalogIdByMetalakeIdAndName(Mockito.anyLong(), Mockito.anyString());

    SchemaMetaService serviceMetaService = SchemaMetaService.getInstance();
    spySchemaMetaService = Mockito.spy(serviceMetaService);

    doReturn(new CatalogIds(1L, 1L))
        .when(spyCatalogMetaService)
        .getCatalogIdByMetalakeAndCatalogName(Mockito.anyString(), Mockito.anyString());

    Stream<Arguments> argumentsStream = testRenameArguments();
    argumentsStream.forEach(
        arguments -> {
          String oldName = (String) arguments.get()[0];
          String newName = (String) arguments.get()[1];
          long schemaId = idGenerator.nextId();
          doReturn(new SchemaIds(1L, 1L, schemaId))
              .when(spySchemaMetaService)
              .getSchemaIdByMetalakeNameAndCatalogNameAndSchemaName(
                  Mockito.anyString(), Mockito.anyString(), Mockito.eq("s24_" + oldName));
          doReturn(new SchemaIds(1L, 1L, schemaId))
              .when(spySchemaMetaService)
              .getSchemaIdByMetalakeNameAndCatalogNameAndSchemaName(
                  Mockito.anyString(), Mockito.anyString(), Mockito.eq("s24_" + newName));
        });

    locationArguments()
        .forEach(
            arguments -> {
              String name = (String) arguments.get()[0];
              long schemaId = idGenerator.nextId();
              doReturn(new SchemaIds(1L, 1L, schemaId))
                  .when(spySchemaMetaService)
                  .getSchemaIdByMetalakeNameAndCatalogNameAndSchemaName(
                      Mockito.anyString(), Mockito.anyString(), Mockito.eq("s1_" + name));
            });

    locationWithPlaceholdersArguments()
        .forEach(
            arguments -> {
              String name = (String) arguments.get()[0];
              long schemaId = idGenerator.nextId();
              doReturn(new SchemaIds(1L, 1L, schemaId))
                  .when(spySchemaMetaService)
                  .getSchemaIdByMetalakeNameAndCatalogNameAndSchemaName(
                      Mockito.anyString(), Mockito.anyString(), Mockito.eq("s1_" + name));
            });

    MockedStatic<MetalakeMetaService> metalakeMetaServiceMockedStatic =
        Mockito.mockStatic(MetalakeMetaService.class);
    MockedStatic<CatalogMetaService> catalogMetaServiceMockedStatic =
        Mockito.mockStatic(CatalogMetaService.class);
    MockedStatic<SchemaMetaService> schemaMetaServiceMockedStatic =
        Mockito.mockStatic(SchemaMetaService.class, Mockito.CALLS_REAL_METHODS);

    metalakeMetaServiceMockedStatic
        .when(MetalakeMetaService::getInstance)
        .thenReturn(spyMetaService);
    catalogMetaServiceMockedStatic
        .when(CatalogMetaService::getInstance)
        .thenReturn(spyCatalogMetaService);
    schemaMetaServiceMockedStatic
        .when(SchemaMetaService::getInstance)
        .thenReturn(spySchemaMetaService);

    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", config, true);

    Config secretConfig = new Config(false) {};
    Properties secretProps = new Properties();
    secretProps.setProperty(SecretProviderRegistry.GRAVITINO_SECRET_PROVIDERS, "memory");
    secretProps.setProperty(
        SecretProviderRegistry.GRAVITINO_SECRET_PROVIDER_PREFIX
            + "memory."
            + SecretProviderRegistry.CLASS_NAME,
        InMemorySecretsProvider.class.getName());
    secretConfig.loadFromProperties(secretProps);
    secretManager = new SecretManager(secretConfig);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "secretManager", secretManager, true);
  }

  @AfterAll
  public static void tearDown() throws IOException, IllegalAccessException {
    store.close();
    if (secretManager != null) {
      secretManager.close();
      FieldUtils.writeField(GravitinoEnv.getInstance(), "secretManager", null, true);
    }
    new Path(TEST_ROOT_PATH)
        .getFileSystem(new Configuration())
        .delete(new Path(TEST_ROOT_PATH), true);

    File f = FileUtils.getFile(H2_file);
    f.delete();
  }

  @Test
  public void testFilesetCatalogConfiguration() {
    Map<String, String> emptyProps = Maps.newHashMap();
    FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager);

    CatalogInfo catalogInfo = randomCatalogInfo();
    ops.initialize(emptyProps, catalogInfo, FILESET_PROPERTIES_METADATA);
    Configuration conf =
        FileSystemUtils.createCompatibleConfiguration(GRAVITINO_BYPASS, ops.getConf());
    String value = conf.get("fs.defaultFS");
    Assertions.assertEquals("file:///", value);

    emptyProps.put(LOCATION, "file:///tmp/catalog");
    ops.initialize(emptyProps, catalogInfo, FILESET_PROPERTIES_METADATA);
    Assertions.assertEquals(1, ops.catalogStorageLocations.size());
    Path expectedPath = new Path("file:///tmp/catalog");
    Assertions.assertEquals(expectedPath, ops.catalogStorageLocations.get(LOCATION_NAME_UNKNOWN));

    // test placeholder in location
    emptyProps.put(LOCATION, "file:///tmp/{{catalog}}");
    ops.initialize(emptyProps, catalogInfo, FILESET_PROPERTIES_METADATA);
    Assertions.assertEquals(1, ops.catalogStorageLocations.size());
    expectedPath = new Path("file:///tmp/{{catalog}}");
    Assertions.assertEquals(expectedPath, ops.catalogStorageLocations.get(LOCATION_NAME_UNKNOWN));

    // test illegal placeholder in location
    emptyProps.put(LOCATION, "file:///tmp/{{}}");
    Throwable exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> ops.initialize(emptyProps, catalogInfo, FILESET_PROPERTIES_METADATA));
    Assertions.assertTrue(
        exception.getMessage().contains("Placeholder in location should not be empty"),
        exception.getMessage());
  }

  @Test
  public void testCreateSchemaWithNoLocation() throws IOException {
    final long testId = generateTestId();
    final String name = "schema" + testId;
    final String comment = "comment" + testId;
    Schema schema = createSchema(name, comment, null, null);
    Assertions.assertEquals(name, schema.name());
    Assertions.assertEquals(comment, schema.comment());

    Throwable exception =
        Assertions.assertThrows(
            SchemaAlreadyExistsException.class, () -> createSchema(name, comment, null, null));
    Assertions.assertEquals(
        "Schema m1.c1.schema" + testId + " already exists", exception.getMessage());
  }

  @Test
  public void testCreateSchemaWithEmptyCatalogLocation() throws IOException {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String comment = "comment" + testId;
    final String catalogPath = "";

    Throwable exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> createSchema(schemaName, comment, catalogPath, null));
    Assertions.assertEquals(
        "The value of the catalog property "
            + FilesetCatalogPropertiesMetadata.LOCATION
            + " must not be blank",
        exception.getMessage());
  }

  @Test
  public void testCreateSchemaWithTooLongComment() throws IOException {
    final long testId = generateTestId();
    String name = "schema" + testId;
    String schemaPath = TEST_ROOT_PATH + "/" + name;
    String tooLongComment = StringUtils.repeat("a", EntityFieldLimits.MAX_COMMENT_LENGTH + 1);

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> createSchema(name, tooLongComment, null, schemaPath));
    Assertions.assertEquals(
        "The comment of the schema must not exceed 256 characters", exception.getMessage());

    // The schema directory must not be created for a rejected schema.
    Path path = new Path(schemaPath);
    FileSystem fs = path.getFileSystem(new Configuration());
    Assertions.assertFalse(fs.exists(path));
  }

  @Test
  public void testCreateSchemaWithCatalogLocation() throws IOException {
    final long testId = generateTestId();
    String name = "schema" + testId;
    final String comment = "comment" + testId;
    String catalogPath = TEST_ROOT_PATH + "/" + "catalog12";
    Schema schema = createSchema(name, comment, catalogPath, null);
    Assertions.assertEquals(name, schema.name());

    Path schemaPath = new Path(catalogPath, name);
    FileSystem fs = schemaPath.getFileSystem(new Configuration());
    Assertions.assertTrue(fs.exists(schemaPath));
    Assertions.assertTrue(fs.getFileStatus(schemaPath).isDirectory());
    Assertions.assertTrue(fs.listStatus(schemaPath).length == 0);

    // test placeholder in catalog location
    name = "schema" + testId + "_1";
    catalogPath = TEST_ROOT_PATH + "/" + "{{catalog}}-{{schema}}";
    schema = createSchema(name, comment, catalogPath, null);
    Assertions.assertEquals(name, schema.name());

    schemaPath = new Path(catalogPath, name);
    fs = schemaPath.getFileSystem(new Configuration());
    Assertions.assertFalse(fs.exists(schemaPath));

    // Test disable server-side FS operations.
    name = "schema" + testId + "_2";
    catalogPath = TEST_ROOT_PATH + "/" + "catalog12_2";
    schema = createSchema(name, comment, catalogPath, null, true);
    Assertions.assertEquals(name, schema.name());

    // Schema path should not be existed if the server-side FS operations are disabled.
    schemaPath = new Path(catalogPath, name);
    Assertions.assertFalse(fs.exists(schemaPath));
  }

  @Test
  public void testCreateSchemaWithSchemaLocation() throws IOException {
    final long testId = generateTestId();
    String name = "schema" + testId;
    final String comment = "comment" + testId;
    String catalogPath = TEST_ROOT_PATH + "/" + "catalog" + testId;
    String schemaPath = catalogPath + "/" + name;
    Schema schema = createSchema(name, comment, null, schemaPath);
    Assertions.assertEquals(name, schema.name());

    Path schemaPath1 = new Path(schemaPath);
    FileSystem fs = schemaPath1.getFileSystem(new Configuration());
    Assertions.assertTrue(fs.exists(schemaPath1));
    Assertions.assertTrue(fs.getFileStatus(schemaPath1).isDirectory());
    Assertions.assertTrue(fs.listStatus(schemaPath1).length == 0);

    // test placeholder in schema location
    name = "schema" + testId + "_1";
    schemaPath = catalogPath + "/" + "{{schema}}";
    schema = createSchema(name, comment, null, schemaPath);
    Assertions.assertEquals(name, schema.name());

    schemaPath1 = new Path(schemaPath);
    fs = schemaPath1.getFileSystem(new Configuration());
    Assertions.assertFalse(fs.exists(schemaPath1));

    // test illegal placeholder in schema location
    String schemaName1 = "schema" + testId + "_2";
    String schemaPath2 = catalogPath + "/" + "{{}}";
    Throwable exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> createSchema(schemaName1, comment, null, schemaPath2));
    Assertions.assertTrue(
        exception.getMessage().contains("Placeholder in location should not be empty"),
        exception.getMessage());

    // Test disable server-side FS operations.
    name = "schema" + testId + "_3";
    schemaPath = catalogPath + "/" + name;
    schema = createSchema(name, comment, null, schemaPath, true);
    Assertions.assertEquals(name, schema.name());

    // Schema path should not be existed if the server-side FS operations are disabled.
    Assertions.assertFalse(fs.exists(new Path(schemaPath)));
  }

  @Test
  public void testCreateSchemaWithCatalogAndSchemaLocation() throws IOException {
    final long testId = generateTestId();
    String name = "schema" + testId;
    String comment = "comment" + testId;
    String catalogPath = TEST_ROOT_PATH + "/" + "catalog" + testId;
    String schemaPath = TEST_ROOT_PATH + "/" + "schema" + testId;
    Schema schema = createSchema(name, comment, catalogPath, schemaPath);
    Assertions.assertEquals(name, schema.name());

    Path schemaPath1 = new Path(schemaPath);
    FileSystem fs = schemaPath1.getFileSystem(new Configuration());
    Assertions.assertTrue(fs.exists(schemaPath1));
    Assertions.assertTrue(fs.getFileStatus(schemaPath1).isDirectory());
    Assertions.assertTrue(fs.listStatus(schemaPath1).length == 0);

    Assertions.assertFalse(fs.exists(new Path(catalogPath)));
    Assertions.assertFalse(fs.exists(new Path(catalogPath, name)));

    // test placeholder in location
    name = "schema" + testId + "_1";
    catalogPath = TEST_ROOT_PATH + "/" + "{{catalog}}";
    schemaPath = TEST_ROOT_PATH + "/" + "{{schema}}";
    schema = createSchema(name, comment, catalogPath, schemaPath);
    Assertions.assertEquals(name, schema.name());

    schemaPath1 = new Path(schemaPath);
    fs = schemaPath1.getFileSystem(new Configuration());
    Assertions.assertFalse(fs.exists(schemaPath1));
    Assertions.assertFalse(fs.exists(new Path(catalogPath)));
    Assertions.assertFalse(fs.exists(new Path(catalogPath, name)));

    // Test disable server-side FS operations.
    name = "schema" + testId + "_2";
    catalogPath = TEST_ROOT_PATH + "/" + "catalog14_2";
    schemaPath = TEST_ROOT_PATH + "/" + "schema14_2";
    schema = createSchema(name, comment, catalogPath, schemaPath, true);
    Assertions.assertEquals(name, schema.name());

    // Schema path should not be existed if the server-side FS operations are disabled.
    Assertions.assertFalse(fs.exists(new Path(catalogPath)));
    Assertions.assertFalse(fs.exists(new Path(schemaPath)));
  }

  @Test
  public void testLoadSchema() throws IOException {
    final long testId = generateTestId();
    String name = "schema" + testId;
    String comment = "comment" + testId;
    String catalogPath = TEST_ROOT_PATH + "/" + "catalog" + testId;
    Schema schema = createSchema(name, comment, catalogPath, null);
    NameIdentifier otherSchema = NameIdentifierUtil.ofSchema("m1", "c1", "otherSchema");

    Assertions.assertEquals(name, schema.name());

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      Schema schema1 = ops.loadSchema(NameIdentifierUtil.ofSchema("m1", "c1", name));
      Assertions.assertEquals(name, schema1.name());
      Assertions.assertEquals(comment, schema1.comment());

      Map<String, String> props = schema1.properties();
      Assertions.assertTrue(props.containsKey(StringIdentifier.ID_KEY));

      Throwable exception =
          Assertions.assertThrows(NoSuchSchemaException.class, () -> ops.loadSchema(otherSchema));
      Assertions.assertEquals("Schema m1.c1.otherSchema does not exist", exception.getMessage());
    }
  }

  @Test
  public void testListSchema() throws IOException {
    final long testId1 = generateTestId();
    final long testId2 = generateTestId();
    String name1 = "schema" + testId1;
    String comment1 = "comment" + testId1;
    String name2 = "schema" + testId2;
    String comment2 = "comment" + testId2;
    createSchema(name1, comment1, null, null);
    createSchema(name2, comment2, null, null);

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      Set<NameIdentifier> idents =
          Arrays.stream(ops.listSchemas(Namespace.of("m1", "c1"))).collect(Collectors.toSet());
      Assertions.assertTrue(idents.size() >= 2);
      Assertions.assertTrue(idents.contains(NameIdentifierUtil.ofSchema("m1", "c1", name1)));
      Assertions.assertTrue(idents.contains(NameIdentifierUtil.ofSchema("m1", "c1", name2)));
    }
  }

  @Test
  public void testAlterSchema() throws IOException {
    final long testId = generateTestId();
    String name = "schema" + testId;
    String comment = "comment" + testId;
    String catalogPath = TEST_ROOT_PATH + "/" + "catalog" + testId;
    Schema schema = createSchema(name, comment, catalogPath, null);
    Assertions.assertEquals(name, schema.name());

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      Schema schema1 = ops.loadSchema(NameIdentifierUtil.ofSchema("m1", "c1", name));
      Assertions.assertEquals(name, schema1.name());
      Assertions.assertEquals(comment, schema1.comment());

      Map<String, String> props = schema1.properties();
      Assertions.assertTrue(props.containsKey(StringIdentifier.ID_KEY));

      String newKey = "k1";
      String newValue = "v1";
      SchemaChange setProperty = SchemaChange.setProperty(newKey, newValue);
      Schema schema2 = ops.alterSchema(NameIdentifierUtil.ofSchema("m1", "c1", name), setProperty);
      Assertions.assertEquals(name, schema2.name());
      Assertions.assertEquals(comment, schema2.comment());
      Map<String, String> props2 = schema2.properties();
      Assertions.assertTrue(props2.containsKey(newKey));
      Assertions.assertEquals(newValue, props2.get(newKey));

      Schema schema3 = ops.loadSchema(NameIdentifierUtil.ofSchema("m1", "c1", name));
      Map<String, String> props3 = schema3.properties();
      Assertions.assertTrue(props3.containsKey(newKey));
      Assertions.assertEquals(newValue, props3.get(newKey));

      SchemaChange removeProperty = SchemaChange.removeProperty(newKey);
      Schema schema4 =
          ops.alterSchema(NameIdentifierUtil.ofSchema("m1", "c1", name), removeProperty);
      Assertions.assertEquals(name, schema4.name());
      Assertions.assertEquals(comment, schema4.comment());
      Map<String, String> props4 = schema4.properties();
      Assertions.assertFalse(props4.containsKey(newKey));

      Schema schema5 = ops.loadSchema(NameIdentifierUtil.ofSchema("m1", "c1", name));
      Map<String, String> props5 = schema5.properties();
      Assertions.assertFalse(props5.containsKey(newKey));
    }
  }

  @Test
  public void testDropSchema() throws IOException {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String comment = "comment" + testId;
    final String catalogPath = TEST_ROOT_PATH + "/" + "catalog" + testId;

    Schema schema = createSchema(schemaName, comment, catalogPath, null);
    Assertions.assertEquals(schemaName, schema.name());
    NameIdentifier id = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      Schema schema1 = ops.loadSchema(id);
      Assertions.assertEquals(schemaName, schema1.name());
      Assertions.assertEquals(comment, schema1.comment());

      Map<String, String> props = schema1.properties();
      Assertions.assertTrue(props.containsKey(StringIdentifier.ID_KEY));

      ops.dropSchema(id, false);

      Path schemaPath = new Path(new Path(catalogPath), schemaName);
      FileSystem fs = schemaPath.getFileSystem(new Configuration());
      Assertions.assertFalse(fs.exists(schemaPath));

      // Test drop non-empty schema with cascade = false
      createSchema(schemaName, comment, catalogPath, null);
      Fileset fs1 =
          createFileset("fs1", schemaName, "comment", Fileset.Type.MANAGED, catalogPath, null);
      Path fs1Path = new Path(fs1.storageLocation());

      Throwable exception1 =
          Assertions.assertThrows(NonEmptySchemaException.class, () -> ops.dropSchema(id, false));
      Assertions.assertEquals(
          "Schema m1.c1.schema" + testId + " is not empty", exception1.getMessage());

      // Test drop non-empty schema with cascade = true
      ops.dropSchema(id, true);
      Assertions.assertFalse(fs.exists(schemaPath));
      Assertions.assertFalse(fs.exists(fs1Path));

      // Test drop both managed and external filesets
      createSchema(schemaName, comment, catalogPath, null);
      Fileset fs2 =
          createFileset("fs2", schemaName, "comment", Fileset.Type.MANAGED, catalogPath, null);
      Path fs2Path = new Path(fs2.storageLocation());

      Path fs3Path = new Path(schemaPath, "fs3");
      createFileset(
          "fs3", schemaName, "comment", Fileset.Type.EXTERNAL, catalogPath, fs3Path.toString());

      ops.dropSchema(id, true);
      Assertions.assertTrue(fs.exists(schemaPath));
      Assertions.assertFalse(fs.exists(fs2Path));
      // The path of external fileset should not be deleted
      Assertions.assertTrue(fs.exists(fs3Path));

      // Test drop schema with different storage location
      createSchema(schemaName, comment, catalogPath, null);
      Path fs4Path = new Path(TEST_ROOT_PATH + "/fs4");
      createFileset(
          "fs4", schemaName, "comment", Fileset.Type.MANAGED, catalogPath, fs4Path.toString());
      ops.dropSchema(id, true);
      Assertions.assertFalse(fs.exists(fs4Path));
    }
  }

  @Test
  public void testDropSchemaWithFSOpsDisabled() throws IOException {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String comment = "comment" + testId;
    final String filesetName = "fileset" + testId;
    final String catalogPath = TEST_ROOT_PATH + "/" + "catalog" + testId;

    Schema schema = createSchema(schemaName, comment, catalogPath, null);
    Assertions.assertEquals(schemaName, schema.name());
    NameIdentifier id = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath, DISABLE_FILESYSTEM_OPS, "true"),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);

      ops.dropSchema(id, false);

      Path schemaPath = new Path(new Path(catalogPath), schemaName);
      FileSystem fs = schemaPath.getFileSystem(new Configuration());
      Assertions.assertTrue(fs.exists(schemaPath));

      createSchema(schemaName, comment, catalogPath, null);
      Fileset fs1 =
          createFileset(filesetName, schemaName, comment, Fileset.Type.MANAGED, catalogPath, null);
      Path fs1Path = new Path(fs1.storageLocation());

      // Test drop non-empty schema with cascade = true
      ops.dropSchema(id, true);
      Assertions.assertTrue(fs.exists(schemaPath));
      Assertions.assertTrue(fs.exists(fs1Path));
    }
  }

  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void testDropSchemaPreservesMetadataOnDirectoryCleanupFailure(
      boolean cascade, boolean throwException) throws IOException {
    String schemaName = "schema_directory_failure_" + generateTestId();
    String catalogPath = TEST_ROOT_PATH + "/" + schemaName;
    NameIdentifier schemaIdent = NameIdentifier.of("m1", "c1", schemaName);
    NameIdentifier functionIdent = NameIdentifier.of("m1", "c1", schemaName, "function");
    Path schemaPath = new Path(catalogPath, schemaName);
    long schemaId = generateTestId();
    SecretUrn urn = writeThroughUrn("schema", schemaId, "schema-sk");
    seedSecret(urn, "schema-secret");

    FileSystem realFileSystem = schemaPath.getFileSystem(new Configuration());
    FileSystem failingFileSystem = Mockito.mock(FileSystem.class);
    when(failingFileSystem.exists(schemaPath)).thenReturn(true);
    when(failingFileSystem.listStatus(schemaPath)).thenReturn(new FileStatus[0]);
    if (throwException) {
      when(failingFileSystem.delete(schemaPath, true))
          .thenThrow(new IOException("permission denied"));
    } else {
      when(failingFileSystem.delete(schemaPath, true)).thenReturn(false);
    }

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      Schema schema =
          ops.createSchema(
              schemaIdent,
              "comment",
              StringIdentifier.newPropertiesWithId(
                  StringIdentifier.fromId(schemaId), Map.of("schema-sk", urn.toString())));
      if (cascade) {
        createFunction(functionIdent);
      }
      doReturn(failingFileSystem)
          .when(ops)
          .getFileSystemWithCache(Mockito.eq(schemaPath), any(Map.class));
      Mockito.clearInvocations(ops);

      Assertions.assertThrows(RuntimeException.class, () -> ops.dropSchema(schemaIdent, cascade));
      Assertions.assertTrue(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      Assertions.assertEquals(cascade, store.exists(functionIdent, Entity.EntityType.FUNCTION));
      Assertions.assertEquals(schema.properties(), ops.loadSchema(schemaIdent).properties());
      Assertions.assertTrue(realFileSystem.exists(schemaPath));
      Assertions.assertEquals("schema-secret", secretManager.readSecret(urn));
      Mockito.verify(ops)
          .getFileSystemWithCache(
              Mockito.eq(schemaPath),
              Mockito.argThat(fsConf -> "schema-secret".equals(fsConf.get("schema-sk"))));

      Mockito.doCallRealMethod()
          .when(ops)
          .getFileSystemWithCache(Mockito.eq(schemaPath), any(Map.class));
      Assertions.assertTrue(ops.dropSchema(schemaIdent, cascade));
      Assertions.assertFalse(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      Assertions.assertFalse(store.exists(functionIdent, Entity.EntityType.FUNCTION));
      Assertions.assertFalse(realFileSystem.exists(schemaPath));
      // Schema secrets remain available until the caller handles the successful return.
      Assertions.assertEquals("schema-secret", secretManager.readSecret(urn));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testDropSchemaWhenDirectoryDisappearsDuringDelete(boolean throwException)
      throws IOException {
    String schemaName = "schema_directory_disappeared_" + generateTestId();
    String catalogPath = TEST_ROOT_PATH + "/" + schemaName;
    createSchema(schemaName, "comment", catalogPath, null);
    NameIdentifier schemaIdent = NameIdentifier.of("m1", "c1", schemaName);
    NameIdentifier functionIdent = NameIdentifier.of("m1", "c1", schemaName, "function");
    createFunction(functionIdent);
    Path schemaPath = new Path(catalogPath, schemaName);
    FileSystem realFileSystem = schemaPath.getFileSystem(new Configuration());
    FileSystem failingFileSystem = Mockito.mock(FileSystem.class);
    when(failingFileSystem.exists(schemaPath))
        .thenAnswer(invocation -> realFileSystem.exists(schemaPath));
    when(failingFileSystem.listStatus(schemaPath)).thenReturn(new FileStatus[0]);
    when(failingFileSystem.delete(schemaPath, true))
        .thenAnswer(
            invocation -> {
              Assertions.assertTrue(realFileSystem.delete(schemaPath, true));
              if (throwException) {
                throw new IOException("delete response lost");
              }
              return false;
            });

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      doReturn(failingFileSystem)
          .when(ops)
          .getFileSystemWithCache(Mockito.eq(schemaPath), any(Map.class));

      if (throwException) {
        Assertions.assertThrows(RuntimeException.class, () -> ops.dropSchema(schemaIdent, true));
        Assertions.assertTrue(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
        Assertions.assertTrue(store.exists(functionIdent, Entity.EntityType.FUNCTION));
        Assertions.assertFalse(realFileSystem.exists(schemaPath));
        Mockito.doCallRealMethod()
            .when(ops)
            .getFileSystemWithCache(Mockito.eq(schemaPath), any(Map.class));
      }
      Assertions.assertTrue(ops.dropSchema(schemaIdent, true));
      Assertions.assertFalse(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      Assertions.assertFalse(store.exists(functionIdent, Entity.EntityType.FUNCTION));
      Assertions.assertFalse(realFileSystem.exists(schemaPath));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testDropSchemaWithFunctions(boolean withFileset) throws IOException {
    String schemaName = "schema_cascade_functions_" + generateTestId();
    String catalogPath = TEST_ROOT_PATH + "/" + schemaName;
    createSchema(schemaName, "comment", catalogPath, null);
    NameIdentifier schemaIdent = NameIdentifier.of("m1", "c1", schemaName);
    NameIdentifier functionIdent = NameIdentifier.of("m1", "c1", schemaName, "function");
    createFunction(functionIdent);
    if (withFileset) {
      createFileset("fileset", schemaName, "comment", Fileset.Type.MANAGED, catalogPath, null);
    }
    NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, "fileset");
    Path schemaPath = new Path(catalogPath, schemaName);
    FileSystem fs = schemaPath.getFileSystem(new Configuration());

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      Assertions.assertThrows(
          NonEmptySchemaException.class, () -> ops.dropSchema(schemaIdent, false));
      Assertions.assertTrue(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      Assertions.assertTrue(store.exists(functionIdent, Entity.EntityType.FUNCTION));
      Assertions.assertEquals(withFileset, store.exists(filesetIdent, Entity.EntityType.FILESET));
      Assertions.assertTrue(fs.exists(schemaPath));

      Assertions.assertTrue(ops.dropSchema(schemaIdent, true));
      Assertions.assertFalse(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      Assertions.assertFalse(store.exists(functionIdent, Entity.EntityType.FUNCTION));
      Assertions.assertFalse(store.exists(filesetIdent, Entity.EntityType.FILESET));
      Assertions.assertFalse(fs.exists(schemaPath));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testDropSchemaStopsOnStorageFailureAndCanRetry(boolean throwException) throws IOException {
    String schemaName = "schema_cascade_failure_" + generateTestId();
    String catalogPath = TEST_ROOT_PATH + "/" + schemaName;
    createSchema(schemaName, "comment", catalogPath, null);
    NameIdentifier schemaIdent = NameIdentifier.of("m1", "c1", schemaName);
    NameIdentifier functionIdent = NameIdentifier.of("m1", "c1", schemaName, "function");
    createFunction(functionIdent);
    Namespace filesetNs = Namespace.of("m1", "c1", schemaName);
    List<FilesetEntity> filesets = new ArrayList<>();
    List<SecretUrn> secrets = new ArrayList<>();
    for (String name : List.of("first", "failed", "last")) {
      SecretUrn urn =
          SecretUrn.buildWriteThrough(
              "memory",
              Map.of(
                  SecretConstants.ATTR_ENTITY_TYPE, "fileset",
                  SecretConstants.ATTR_ENTITY_ID, String.valueOf(generateTestId()),
                  SecretConstants.ATTR_PROPERTY_KEY, "test-secret"));
      seedSecret(urn, "test-value");
      secrets.add(urn);
      createFileset(
          name,
          schemaName,
          "comment",
          Fileset.Type.MANAGED,
          catalogPath,
          null,
          Map.of("test-secret", urn.toString()));
      filesets.add(
          store.get(
              NameIdentifier.of(filesetNs, name), Entity.EntityType.FILESET, FilesetEntity.class));
    }

    EntityStore orderedStore = Mockito.spy(store);
    doReturn(filesets)
        .when(orderedStore)
        .list(filesetNs, FilesetEntity.class, Entity.EntityType.FILESET);
    Path failedPath = new Path(filesets.get(1).storageLocation());
    FileSystem realFileSystem = failedPath.getFileSystem(new Configuration());
    FileSystem failingFileSystem = Mockito.mock(FileSystem.class);
    when(failingFileSystem.exists(failedPath)).thenReturn(true);
    if (throwException) {
      when(failingFileSystem.delete(failedPath, true))
          .thenThrow(new IOException("permission denied"));
    } else {
      when(failingFileSystem.delete(failedPath, true)).thenReturn(false);
    }

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(orderedStore, secretManager))) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      doReturn(failingFileSystem)
          .when(ops)
          .getFileSystemWithCache(Mockito.eq(failedPath), any(Map.class));

      Assertions.assertThrows(RuntimeException.class, () -> ops.dropSchema(schemaIdent, true));
      Assertions.assertTrue(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      Assertions.assertTrue(store.exists(functionIdent, Entity.EntityType.FUNCTION));
      for (int i = 0; i < filesets.size(); i++) {
        FilesetEntity fileset = filesets.get(i);
        Path path = new Path(fileset.storageLocation());
        Assertions.assertEquals(
            i != 0, store.exists(fileset.nameIdentifier(), Entity.EntityType.FILESET));
        Assertions.assertEquals(i != 0, realFileSystem.exists(path));
      }
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> secretManager.readSecret(secrets.get(0)));
      Assertions.assertEquals("test-value", secretManager.readSecret(secrets.get(1)));
      Assertions.assertEquals("test-value", secretManager.readSecret(secrets.get(2)));

      // Retry with the real filesystem after repairing access to the failed location.
      Mockito.doCallRealMethod()
          .when(ops)
          .getFileSystemWithCache(Mockito.eq(failedPath), any(Map.class));
      Assertions.assertTrue(ops.dropSchema(schemaIdent, true));
      Assertions.assertFalse(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      Assertions.assertFalse(store.exists(functionIdent, Entity.EntityType.FUNCTION));
      for (FilesetEntity fileset : filesets) {
        Assertions.assertFalse(store.exists(fileset.nameIdentifier(), Entity.EntityType.FILESET));
        Path path = new Path(fileset.storageLocation());
        Assertions.assertFalse(realFileSystem.exists(path));
      }
      for (SecretUrn urn : secrets) {
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> secretManager.readSecret(urn));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testDropSchemaRetriesPartiallyDeletedFilesetLocations(boolean throwException)
      throws IOException {
    String schemaName = "schema_cascade_partial_locations_" + generateTestId();
    String catalogPath = TEST_ROOT_PATH + "/" + schemaName;
    createSchema(schemaName, "comment", catalogPath, null);
    NameIdentifier schemaIdent = NameIdentifier.of("m1", "c1", schemaName);
    NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, "fileset");
    SecretUrn urn = writeThroughUrn("fileset", generateTestId(), "test-secret");
    seedSecret(urn, "test-value");
    Map<String, String> catalogProperties = ImmutableMap.of(LOCATION, catalogPath);
    Fileset fileset =
        createMultiLocationFileset(
            filesetIdent.name(),
            schemaName,
            "comment",
            Fileset.Type.MANAGED,
            catalogProperties,
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                catalogPath + "/" + schemaName + "/primary",
                "secondary",
                catalogPath + "/" + schemaName + "/secondary"),
            ImmutableMap.of(
                PROPERTY_DEFAULT_LOCATION_NAME,
                LOCATION_NAME_UNKNOWN,
                "test-secret",
                urn.toString()));
    List<Path> locations =
        fileset.storageLocations().values().stream().map(Path::new).collect(Collectors.toList());
    Assertions.assertEquals(2, locations.size());
    Assertions.assertEquals(2, Set.copyOf(locations).size());

    try (FileSystem realFileSystem = FileSystem.newInstance(new Configuration());
        FilesetCatalogOperations ops =
            Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      for (Path location : locations) {
        Assertions.assertTrue(realFileSystem.exists(location));
      }
      List<Path> deleteAttempts = new ArrayList<>();
      FileSystem failingFileSystem = Mockito.mock(FileSystem.class);
      when(failingFileSystem.exists(any(Path.class)))
          .thenAnswer(invocation -> realFileSystem.exists(invocation.getArgument(0)));
      when(failingFileSystem.delete(any(Path.class), Mockito.eq(true)))
          .thenAnswer(
              invocation -> {
                Path location = invocation.getArgument(0);
                deleteAttempts.add(location);
                // Fail the second actual delete without relying on the location map's order.
                if (deleteAttempts.size() == 2) {
                  if (throwException) {
                    throw new IOException("permission denied");
                  }
                  return false;
                }
                return realFileSystem.delete(location, true);
              });
      ops.initialize(catalogProperties, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      doReturn(failingFileSystem).when(ops).getFileSystemWithCache(any(Path.class), any(Map.class));

      Assertions.assertThrows(RuntimeException.class, () -> ops.dropSchema(schemaIdent, true));
      Assertions.assertEquals(2, deleteAttempts.size());
      Assertions.assertEquals(Set.copyOf(locations), Set.copyOf(deleteAttempts));
      Assertions.assertFalse(realFileSystem.exists(deleteAttempts.get(0)));
      Assertions.assertTrue(realFileSystem.exists(deleteAttempts.get(1)));
      Assertions.assertTrue(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      FilesetEntity survivingFileset =
          store.get(filesetIdent, Entity.EntityType.FILESET, FilesetEntity.class);
      Assertions.assertEquals(fileset.storageLocations(), survivingFileset.storageLocations());
      Assertions.assertEquals(fileset.properties(), survivingFileset.properties());
      Assertions.assertEquals("test-value", secretManager.readSecret(urn));

      // Retry without recreating the first location, which was already removed before the failure.
      Mockito.doCallRealMethod().when(ops).getFileSystemWithCache(any(Path.class), any(Map.class));
      Assertions.assertTrue(ops.dropSchema(schemaIdent, true));
      Assertions.assertFalse(store.exists(filesetIdent, Entity.EntityType.FILESET));
      Assertions.assertFalse(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      for (Path location : locations) {
        Assertions.assertFalse(realFileSystem.exists(location));
      }
      Assertions.assertThrows(IllegalArgumentException.class, () -> secretManager.readSecret(urn));
    }
  }

  @Test
  void testDropSchemaRejectsFilesetCreatedAfterListing() throws IOException {
    String schemaName = "schema_cascade_new_fileset_" + generateTestId();
    String catalogPath = TEST_ROOT_PATH + "/" + schemaName;
    createSchema(schemaName, "comment", catalogPath, null);
    NameIdentifier schemaIdent = NameIdentifier.of("m1", "c1", schemaName);
    NameIdentifier functionIdent = NameIdentifier.of("m1", "c1", schemaName, "function");
    createFunction(functionIdent);
    Namespace filesetNs = Namespace.of("m1", "c1", schemaName);
    Fileset first =
        createFileset("first", schemaName, "comment", Fileset.Type.MANAGED, catalogPath, null);
    NameIdentifier remainingIdent = NameIdentifier.of(filesetNs, "remaining");
    Path remainingPath = new Path(new Path(catalogPath, schemaName), remainingIdent.name());
    FileSystem fs = remainingPath.getFileSystem(new Configuration());
    long remainingId = generateTestId();
    SecretUrn urn =
        SecretUrn.buildWriteThrough(
            "memory",
            Map.of(
                SecretConstants.ATTR_ENTITY_TYPE, "fileset",
                SecretConstants.ATTR_ENTITY_ID, String.valueOf(remainingId),
                SecretConstants.ATTR_PROPERTY_KEY, "test-secret"));
    seedSecret(urn, "test-value");
    Map<String, String> remainingProperties =
        StringIdentifier.newPropertiesWithId(
            StringIdentifier.fromId(remainingId), Map.of("test-secret", urn.toString()));

    EntityStore interleavedStore = Mockito.spy(store);
    try (FilesetCatalogOperations ops =
        new FilesetCatalogOperations(interleavedStore, secretManager)) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      Mockito.doAnswer(
              invocation -> {
                List<FilesetEntity> listed =
                    store.list(filesetNs, FilesetEntity.class, Entity.EntityType.FILESET);
                // Simulate another writer creating a fileset after the deletion snapshot is read.
                ops.createFileset(
                    remainingIdent,
                    "comment",
                    Fileset.Type.MANAGED,
                    remainingPath.toString(),
                    remainingProperties);
                return listed;
              })
          .when(interleavedStore)
          .list(filesetNs, FilesetEntity.class, Entity.EntityType.FILESET);

      Assertions.assertThrows(
          NonEmptySchemaException.class, () -> ops.dropSchema(schemaIdent, true));
      Assertions.assertTrue(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      Assertions.assertTrue(store.exists(remainingIdent, Entity.EntityType.FILESET));
      Assertions.assertTrue(store.exists(functionIdent, Entity.EntityType.FUNCTION));
      Assertions.assertTrue(fs.exists(remainingPath));
      Assertions.assertEquals("test-value", secretManager.readSecret(urn));
      Assertions.assertFalse(
          store.exists(NameIdentifier.of(filesetNs, first.name()), Entity.EntityType.FILESET));
      Assertions.assertFalse(fs.exists(new Path(first.storageLocation())));

      Mockito.doCallRealMethod()
          .when(interleavedStore)
          .list(filesetNs, FilesetEntity.class, Entity.EntityType.FILESET);
      Assertions.assertTrue(ops.dropSchema(schemaIdent, true));
      Assertions.assertFalse(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      Assertions.assertFalse(store.exists(remainingIdent, Entity.EntityType.FILESET));
      Assertions.assertFalse(store.exists(functionIdent, Entity.EntityType.FUNCTION));
      Assertions.assertFalse(fs.exists(remainingPath));
      Assertions.assertThrows(IllegalArgumentException.class, () -> secretManager.readSecret(urn));
    }
  }

  @ParameterizedTest
  @CsvSource({"EXTERNAL, false", "MANAGED, true"})
  void testDropSchemaCleansSecretsWithoutDeletingStorage(Fileset.Type type, boolean disableFSOps)
      throws IOException {
    String schemaName = "schema_cascade_metadata_only_" + generateTestId();
    String catalogPath = TEST_ROOT_PATH + "/" + schemaName;
    createSchema(schemaName, "comment", catalogPath, null);
    NameIdentifier schemaIdent = NameIdentifier.of("m1", "c1", schemaName);
    NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, "fileset");
    SecretUrn urn =
        SecretUrn.buildWriteThrough(
            "memory",
            Map.of(
                SecretConstants.ATTR_ENTITY_TYPE, "fileset",
                SecretConstants.ATTR_ENTITY_ID, String.valueOf(generateTestId()),
                SecretConstants.ATTR_PROPERTY_KEY, "test-secret"));
    seedSecret(urn, "test-value");
    Fileset fileset =
        createFileset(
            filesetIdent.name(),
            schemaName,
            "comment",
            type,
            catalogPath,
            catalogPath + "/fileset",
            Map.of("test-secret", urn.toString()));
    Path path = new Path(fileset.storageLocation());
    FileSystem fs = path.getFileSystem(new Configuration());
    Assertions.assertTrue(fs.exists(path));

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          ImmutableMap.of(
              LOCATION, catalogPath, DISABLE_FILESYSTEM_OPS, String.valueOf(disableFSOps)),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      Assertions.assertTrue(ops.dropSchema(schemaIdent, true));
      Assertions.assertFalse(store.exists(schemaIdent, Entity.EntityType.SCHEMA));
      Assertions.assertFalse(store.exists(filesetIdent, Entity.EntityType.FILESET));
      Assertions.assertTrue(fs.exists(path));
      Assertions.assertThrows(IllegalArgumentException.class, () -> secretManager.readSecret(urn));
    }
  }

  @ParameterizedTest
  @MethodSource("locationArguments")
  public void testCreateLoadAndDeleteFilesetWithLocations(
      String name,
      Fileset.Type type,
      String catalogPath,
      String schemaPath,
      String storageLocation,
      String expect)
      throws IOException {
    String schemaName = "s1_" + name;
    String comment = "comment_s1";
    Map<String, String> catalogProps = Maps.newHashMap();
    if (catalogPath != null) {
      catalogProps.put(LOCATION, catalogPath);
    }

    NameIdentifier schemaIdent = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(catalogProps, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      if (!ops.schemaExists(schemaIdent)) {
        createSchema(schemaName, comment, catalogPath, schemaPath);
      }
      Fileset fileset =
          createFileset(name, schemaName, "comment", type, catalogPath, storageLocation);

      Assertions.assertEquals(name, fileset.name());
      Assertions.assertEquals(type, fileset.type());
      Assertions.assertEquals("comment", fileset.comment());
      Assertions.assertEquals(expect, fileset.storageLocation());

      // Test load
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, name);
      Fileset loadedFileset = ops.loadFileset(filesetIdent);
      Assertions.assertEquals(name, loadedFileset.name());
      Assertions.assertEquals(type, loadedFileset.type());
      Assertions.assertEquals("comment", loadedFileset.comment());
      Assertions.assertEquals(expect, loadedFileset.storageLocation());

      // Test drop
      ops.dropFileset(filesetIdent);
      Path expectedPath = new Path(expect);
      FileSystem fs = expectedPath.getFileSystem(new Configuration());
      if (type == Fileset.Type.MANAGED) {
        Assertions.assertFalse(fs.exists(expectedPath));
      } else {
        Assertions.assertTrue(fs.exists(expectedPath));
      }
      // clean expected path if exist
      fs.delete(expectedPath, true);

      // Test drop non-existent fileset
      Assertions.assertFalse(ops.dropFileset(filesetIdent), "fileset should be non-existent");
    }
  }

  @ParameterizedTest
  @MethodSource("locationArguments")
  public void testCreateLoadAndDeleteFilesetWithLocationsWhenFSOpsDisabled(
      String name,
      Fileset.Type type,
      String catalogPath,
      String schemaPath,
      String storageLocation,
      String expect)
      throws IOException {
    String schemaName = "s1_" + name;
    String comment = "comment_s1";
    Map<String, String> catalogProps = Maps.newHashMap();
    catalogProps.put(DISABLE_FILESYSTEM_OPS, "true");
    if (catalogPath != null) {
      catalogProps.put(LOCATION, catalogPath);
    }

    NameIdentifier schemaIdent = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(catalogProps, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      if (!ops.schemaExists(schemaIdent)) {
        createSchema(schemaName, comment, catalogPath, schemaPath, true);
      }

      Fileset fileset;
      try {
        fileset =
            createFileset(name, schemaName, "comment", type, catalogPath, storageLocation, true);
      } catch (Exception e) {
        String locationPath =
            storageLocation != null
                ? storageLocation
                : schemaPath != null ? schemaPath : catalogPath;
        if (new Path(locationPath).toUri().getScheme() == null) {
          Assertions.assertInstanceOf(IllegalArgumentException.class, e);
          return;
        } else {
          throw e;
        }
      }

      Assertions.assertEquals(name, fileset.name());
      Assertions.assertEquals(type, fileset.type());
      Assertions.assertEquals("comment", fileset.comment());
      Assertions.assertEquals(expect, fileset.storageLocation());

      // Fileset storage location should not be existed.
      Path storagePath = new Path(fileset.storageLocation());
      FileSystem fs = storagePath.getFileSystem(new Configuration());
      Assertions.assertFalse(fs.exists(storagePath));

      // Test load
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, name);
      Fileset loadedFileset = ops.loadFileset(filesetIdent);
      Assertions.assertEquals(name, loadedFileset.name());
      Assertions.assertEquals(type, loadedFileset.type());
      Assertions.assertEquals("comment", loadedFileset.comment());
      Assertions.assertEquals(expect, loadedFileset.storageLocation());

      // Test drop
      ops.dropFileset(filesetIdent);
      Path expectedPath = new Path(expect);
      Assertions.assertFalse(fs.exists(expectedPath));

      // clean expected path if exist
      fs.delete(expectedPath, true);

      // Test drop non-existent fileset
      Assertions.assertFalse(ops.dropFileset(filesetIdent), "fileset should be non-existent");
    }
  }

  @Test
  public void testCreateFilesetWithExceptions() throws IOException {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String comment = "comment" + testId;
    final String filesetName = "fileset" + testId;

    createSchema(schemaName, comment, null, null);
    NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);

    // If neither catalog location, nor schema location and storageLocation is specified.
    Throwable exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                createFileset(filesetName, schemaName, comment, Fileset.Type.MANAGED, null, null));
    Assertions.assertEquals(
        "Storage location must be set for fileset "
            + filesetIdent
            + " when it's catalog and schema "
            + "location are not set",
        exception.getMessage());
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      Throwable e =
          Assertions.assertThrows(
              NoSuchFilesetException.class, () -> ops.loadFileset(filesetIdent));
      Assertions.assertEquals(
          "Fileset m1.c1.schema" + testId + ".fileset" + testId + " does not exist",
          e.getMessage());
    }

    // For external fileset, if storageLocation is not specified.
    Throwable exception1 =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                createFileset(filesetName, schemaName, comment, Fileset.Type.EXTERNAL, null, null));
    Assertions.assertEquals(
        "Storage location must be set for external fileset " + filesetIdent,
        exception1.getMessage());
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      Throwable e =
          Assertions.assertThrows(
              NoSuchFilesetException.class, () -> ops.loadFileset(filesetIdent));
      Assertions.assertEquals("Fileset " + filesetIdent + " does not exist", e.getMessage());
    }
  }

  /**
   * Checks that managed filesets reject existing data without registering metadata.
   *
   * @param root temporary directory for this test
   */
  @Test
  public void testCreateManagedFilesetRejectsNonEmptyExistingLocation(@TempDir File root)
      throws IOException {
    String schemaName = "schema_managed_non_empty";
    String filesetName = "fileset_managed_non_empty";
    String catalogPath = TEST_ROOT_PATH + "/catalog_managed_non_empty";
    createSchema(schemaName, "comment", catalogPath, null);

    File existingLocation = new File(root, "existing_reports");
    FileUtils.forceMkdir(existingLocation);
    FileUtils.touch(new File(existingLocation, "report.csv"));
    NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                createFileset(
                    filesetName,
                    schemaName,
                    "comment",
                    Fileset.Type.MANAGED,
                    catalogPath,
                    existingLocation.toURI().toString()));
    Assertions.assertTrue(exception.getMessage().contains("already exists and is not empty"));
    Assertions.assertTrue(exception.getMessage().contains(Fileset.Type.EXTERNAL.name()));

    // Nothing was registered, and the data that would have been at risk is untouched.
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      Assertions.assertThrows(NoSuchFilesetException.class, () -> ops.loadFileset(filesetIdent));
    }
    Assertions.assertTrue(new File(existingLocation, "report.csv").exists());
  }

  /**
   * Checks that an empty existing directory can still be adopted by a managed fileset.
   *
   * @param root temporary directory for this test
   */
  @Test
  public void testCreateManagedFilesetAdoptsEmptyExistingLocation(@TempDir File root)
      throws IOException {
    String schemaName = "schema_managed_empty";
    String filesetName = "fileset_managed_empty";
    String catalogPath = TEST_ROOT_PATH + "/catalog_managed_empty";
    createSchema(schemaName, "comment", catalogPath, null);

    File existingLocation = new File(root, "existing_empty");
    FileUtils.forceMkdir(existingLocation);

    Fileset fileset =
        createFileset(
            filesetName,
            schemaName,
            "comment",
            Fileset.Type.MANAGED,
            catalogPath,
            existingLocation.toURI().toString());
    Assertions.assertEquals(Fileset.Type.MANAGED, fileset.type());
  }

  /**
   * Checks that explicitly adopted data is deleted when the managed fileset is dropped.
   *
   * @param value the managed-location adoption property value
   * @param root temporary directory for this test invocation
   */
  @ParameterizedTest
  @ValueSource(strings = {"true", "TRUE", "TrUe"})
  public void testCreateManagedFilesetOnNonEmptyLocationWithOverride(
      String value, @TempDir File root) throws IOException {
    String schemaName = "schema_managed_override_" + value;
    String filesetName = "fileset_managed_override";
    String catalogPath = TEST_ROOT_PATH + "/catalog_managed_override";
    createSchema(schemaName, "comment", catalogPath, null);

    File existingLocation = new File(root, "existing_override");
    File existingData = new File(existingLocation, "report.csv");
    FileUtils.forceMkdir(existingLocation);
    FileUtils.touch(existingData);

    Fileset fileset =
        createFileset(
            filesetName,
            schemaName,
            "comment",
            Fileset.Type.MANAGED,
            catalogPath,
            existingLocation.toURI().toString(),
            ImmutableMap.of(PROPERTY_ALLOW_EXISTING_LOCATION_AS_MANAGED, value));
    Assertions.assertEquals(Fileset.Type.MANAGED, fileset.type());
    Assertions.assertTrue(existingData.isFile());

    NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      Assertions.assertTrue(ops.dropFileset(filesetIdent));
    }
    Assertions.assertFalse(existingData.exists());
  }

  /** Checks that values other than true do not allow adoption of existing data. */
  @ParameterizedTest
  @ValueSource(strings = {"false", "FALSE", "yes", "1", "", " true "})
  public void testCreateManagedFilesetRejectsNonTrueOverride(String value) throws IOException {
    String schemaName = "schema_managed_invalid_override_" + UUID.randomUUID();
    createSchema(schemaName, "comment", null, null);
    File location = new File(UNFORMALIZED_TEST_ROOT_PATH, schemaName);
    File existingData = new File(location, "report.csv");
    FileUtils.touch(existingData);
    NameIdentifier ident = NameIdentifier.of("m1", "c1", schemaName, "reports");

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                createFileset(
                    ident.name(),
                    schemaName,
                    "comment",
                    Fileset.Type.MANAGED,
                    null,
                    location.toURI().toString(),
                    ImmutableMap.of(PROPERTY_ALLOW_EXISTING_LOCATION_AS_MANAGED, value)));
    Assertions.assertTrue(exception.getMessage().contains("already exists and is not empty"));
    Assertions.assertFalse(store.exists(ident, Entity.EntityType.FILESET));
    Assertions.assertTrue(existingData.isFile());
  }

  /** Checks the guard after resolving inherited locations and schema/fileset placeholders. */
  @ParameterizedTest
  @ValueSource(strings = {"catalog", "schema", "placeholder"})
  public void testCreateManagedFilesetRejectsNonEmptyDerivedLocation(String source)
      throws IOException {
    String schemaName = "schema_managed_derived_" + source;
    String filesetName = "reports";
    File root = new File(UNFORMALIZED_TEST_ROOT_PATH, "derived_" + source);
    String catalogLocation = "catalog".equals(source) ? root.toURI().toString() : null;
    String schemaLocation = null;
    if ("schema".equals(source)) {
      schemaLocation = new File(root, schemaName).toURI().toString();
    } else if ("placeholder".equals(source)) {
      schemaLocation = new Path(root.toURI()).toString() + "/{{schema}}/{{fileset}}";
    }
    createSchema(schemaName, "comment", catalogLocation, schemaLocation);
    File location = new File(new File(root, schemaName), filesetName);
    File existingData = new File(location, "report.csv");
    FileUtils.touch(existingData);
    NameIdentifier ident = NameIdentifier.of("m1", "c1", schemaName, filesetName);

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                createFileset(
                    filesetName,
                    schemaName,
                    "comment",
                    Fileset.Type.MANAGED,
                    catalogLocation,
                    null));
    Assertions.assertTrue(exception.getMessage().contains("already exists and is not empty"));
    Assertions.assertFalse(store.exists(ident, Entity.EntityType.FILESET));
    Assertions.assertTrue(existingData.isFile());

    Fileset adopted =
        createFileset(
            filesetName,
            schemaName,
            "comment",
            Fileset.Type.MANAGED,
            catalogLocation,
            null,
            ImmutableMap.of(PROPERTY_ALLOW_EXISTING_LOCATION_AS_MANAGED, "true"));
    Assertions.assertEquals(
        location.toPath(), Paths.get(new Path(adopted.storageLocation()).toUri()));
    Assertions.assertTrue(existingData.isFile());
  }

  /** Checks that the guard only asks the listing iterator whether a child exists. */
  @SuppressWarnings("unchecked")
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testCreateManagedFilesetUsesLocationIterator(boolean nonEmpty) throws IOException {
    String schemaName = "schema_managed_iterator_" + nonEmpty;
    createSchema(schemaName, "comment", null, null);
    NameIdentifier ident = NameIdentifier.of("m1", "c1", schemaName, "reports");
    Path location = new Path(TEST_ROOT_PATH + "/iterator_" + nonEmpty);
    FileSystem fs = Mockito.mock(FileSystem.class);
    RemoteIterator<FileStatus> iterator = Mockito.mock(RemoteIterator.class);
    when(fs.getUri()).thenReturn(new Path("file:/").toUri());
    when(fs.getWorkingDirectory()).thenReturn(new Path("/"));
    when(fs.exists(location)).thenReturn(true);
    when(fs.getFileStatus(location)).thenReturn(new FileStatus(0, true, 1, 0, 0, location));
    when(fs.listStatusIterator(location)).thenReturn(iterator);
    when(iterator.hasNext()).thenReturn(nonEmpty);

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      ops.initialize(ImmutableMap.of(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      doReturn(fs).when(ops).getFileSystemWithCache(any(Path.class), any(Map.class));
      Map<String, String> properties =
          StringIdentifier.newPropertiesWithId(
              StringIdentifier.fromId(idGenerator.nextId()), ImmutableMap.of());
      if (nonEmpty) {
        IllegalArgumentException exception =
            Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                    ops.createFileset(
                        ident, "comment", Fileset.Type.MANAGED, location.toString(), properties));
        Assertions.assertTrue(exception.getMessage().contains("already exists and is not empty"));
        Assertions.assertFalse(store.exists(ident, Entity.EntityType.FILESET));
      } else {
        Fileset fileset =
            ops.createFileset(
                ident, "comment", Fileset.Type.MANAGED, location.toString(), properties);
        Assertions.assertEquals(location, new Path(fileset.storageLocation()));
      }
      Mockito.verify(fs, Mockito.never()).listStatus(any(Path.class));
      Mockito.verify(iterator).hasNext();
      Mockito.verify(iterator, Mockito.never()).next();
      Mockito.verify(fs, Mockito.never()).mkdirs(any(Path.class));
    }
  }

  /** Checks that creating one location does not invalidate another location in the same request. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testCreateManagedFilesetWithNestedNewLocations(boolean childFirst)
      throws IOException {
    String schemaName = "schema_nested_locations_" + childFirst;
    createSchema(schemaName, "comment", null, null);
    File parent = new File(UNFORMALIZED_TEST_ROOT_PATH, "nested_locations_" + childFirst);
    File child = new File(parent, "child");
    Map<String, String> locations =
        ImmutableMap.of(
            "a", (childFirst ? child : parent).toURI().toString(),
            "b", (childFirst ? parent : child).toURI().toString());

    Fileset fileset =
        createMultiLocationFileset(
            "nested",
            schemaName,
            "comment",
            Fileset.Type.MANAGED,
            ImmutableMap.of(),
            locations,
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "a"));

    Assertions.assertTrue(parent.isDirectory());
    Assertions.assertTrue(child.isDirectory());
    locations.forEach(
        (name, location) ->
            Assertions.assertEquals(
                new Path(location).toString(), fileset.storageLocations().get(name)));
    Assertions.assertTrue(
        store.exists(
            NameIdentifier.of("m1", "c1", schemaName, "nested"), Entity.EntityType.FILESET));
  }

  /** Checks that a rejected later location leaves both the filesystem and metadata unchanged. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testCreateManagedFilesetPreflightsAllLocations(boolean existingFile)
      throws IOException {
    String schemaName = "schema_preflight_locations_" + existingFile;
    createSchema(schemaName, "comment", null, null);
    File newLocation = new File(UNFORMALIZED_TEST_ROOT_PATH, "new_location_" + existingFile);
    File existingLocation =
        new File(UNFORMALIZED_TEST_ROOT_PATH, "existing_location_" + existingFile);
    File existingData = existingFile ? existingLocation : new File(existingLocation, "report.csv");
    FileUtils.touch(existingData);
    NameIdentifier ident = NameIdentifier.of("m1", "c1", schemaName, "preflight");

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                createMultiLocationFileset(
                    ident.name(),
                    schemaName,
                    "comment",
                    Fileset.Type.MANAGED,
                    ImmutableMap.of(),
                    ImmutableMap.of(
                        "a", newLocation.toURI().toString(),
                        "b", existingLocation.toURI().toString()),
                    ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "a")));

    Assertions.assertTrue(
        exception
            .getMessage()
            .contains(existingFile ? "cannot be a file" : "already exists and is not empty"));
    Assertions.assertFalse(newLocation.exists(), "Preflight must not create earlier locations");
    Assertions.assertTrue(existingData.isFile());
    Assertions.assertFalse(store.exists(ident, Entity.EntityType.FILESET));
  }

  /** Checks that external filesets can still register existing data and retain it on drop. */
  @Test
  public void testCreateExternalFilesetOnNonEmptyLocation() throws IOException {
    String schemaName = "schema_external_non_empty";
    createSchema(schemaName, "comment", null, null);
    File location = new File(UNFORMALIZED_TEST_ROOT_PATH, "external_reports");
    File existingData = new File(location, "report.csv");
    FileUtils.touch(existingData);
    NameIdentifier ident = NameIdentifier.of("m1", "c1", schemaName, "external");

    Fileset fileset =
        createFileset(
            ident.name(),
            schemaName,
            "comment",
            Fileset.Type.EXTERNAL,
            null,
            location.toURI().toString());

    Assertions.assertEquals(Fileset.Type.EXTERNAL, fileset.type());
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(ImmutableMap.of(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      Assertions.assertTrue(ops.dropFileset(ident));
    }
    Assertions.assertTrue(existingData.isFile());
  }

  /** Checks that metadata-only catalogs do not inspect or change existing storage. */
  @Test
  public void testCreateManagedFilesetOnNonEmptyLocationWhenFSOpsDisabled() throws IOException {
    String schemaName = "schema_managed_non_empty_disabled";
    createSchema(schemaName, "comment", null, null, true);
    File location = new File(UNFORMALIZED_TEST_ROOT_PATH, "managed_reports_disabled");
    File existingData = new File(location, "report.csv");
    FileUtils.touch(existingData);

    Fileset fileset =
        createFileset(
            "managed",
            schemaName,
            "comment",
            Fileset.Type.MANAGED,
            null,
            location.toURI().toString(),
            true);

    Assertions.assertEquals(Fileset.Type.MANAGED, fileset.type());
    Assertions.assertTrue(existingData.isFile());
  }

  /** Checks independent catalog instances cannot both create the same fileset. */
  @Test
  public void testConcurrentCreateAcrossIndependentNodesPreservesWinner() throws Exception {
    long testId = generateTestId();
    String schemaName = "schema" + testId;
    String catalogPath = TEST_ROOT_PATH + "/catalog" + testId;
    createSchema(schemaName, "comment", catalogPath, null, true);
    NameIdentifier ident = NameIdentifier.of("m1", "c1", schemaName, "concurrent");
    CountDownLatch checkedAbsent = new CountDownLatch(2);
    EntityStore firstStore = independentNodeStore(ident, checkedAbsent);
    EntityStore secondStore = independentNodeStore(ident, checkedAbsent);
    String firstPath = catalogPath + "/" + schemaName + "/first";
    String secondPath = catalogPath + "/" + schemaName + "/second";
    long firstId = idGenerator.nextId();
    long secondId = idGenerator.nextId();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try (FilesetCatalogOperations firstOps =
            new FilesetCatalogOperations(firstStore, secretManager);
        FilesetCatalogOperations secondOps =
            new FilesetCatalogOperations(secondStore, secretManager)) {
      firstOps.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      secondOps.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      Future<Boolean> first =
          executor.submit(
              () -> createConcurrentFileset(firstOps, ident, firstPath, "first", firstId));
      Future<Boolean> second =
          executor.submit(
              () -> createConcurrentFileset(secondOps, ident, secondPath, "second", secondId));
      boolean firstWon = first.get(30, TimeUnit.SECONDS);
      boolean secondWon = second.get(30, TimeUnit.SECONDS);
      Assertions.assertNotEquals(firstWon, secondWon);
      FilesetEntity actual = store.get(ident, Entity.EntityType.FILESET, FilesetEntity.class);
      Assertions.assertEquals(firstWon ? firstId : secondId, actual.id());
      Assertions.assertEquals(firstWon ? "first" : "second", actual.comment());
      Assertions.assertEquals(
          actual.id(), StringIdentifier.fromProperties(actual.properties()).id());
      String winnerPath = firstWon ? firstPath : secondPath;
      try (FileSystem fs = FileSystem.newInstance(new Configuration())) {
        Assertions.assertTrue(fs.exists(new Path(winnerPath)));
        Assertions.assertEquals(
            new Path(winnerPath).makeQualified(fs.getUri(), fs.getWorkingDirectory()).toString(),
            new Path(actual.storageLocations().values().iterator().next()).toString());
      }
    } finally {
      executor.shutdownNow();
      Assertions.assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testCreateFilesetMapsSchemaDeletionDuringStoreWrite() throws IOException {
    long testId = generateTestId();
    String schemaName = "schema" + testId;
    String filesetName = "fileset" + testId;
    String catalogPath = TEST_ROOT_PATH + "/catalog" + testId;
    createSchema(schemaName, "comment", catalogPath, null, true);

    EntityStore racingStore = Mockito.spy(store);
    NoSuchEntityException deletedSchema =
        new NoSuchEntityException(
            NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE, "schema", schemaName);
    Mockito.doThrow(deletedSchema)
        .when(racingStore)
        .put(Mockito.any(FilesetEntity.class), Mockito.eq(false));

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(racingStore, secretManager)) {
      ops.initialize(
          ImmutableMap.of(DISABLE_FILESYSTEM_OPS, "true", LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);
      Map<String, String> filesetProperties =
          StringIdentifier.newPropertiesWithId(
              StringIdentifier.fromId(idGenerator.nextId()), Collections.emptyMap());

      NoSuchSchemaException exception =
          Assertions.assertThrows(
              NoSuchSchemaException.class,
              () ->
                  ops.createMultipleLocationFileset(
                      filesetIdent,
                      "comment",
                      Fileset.Type.MANAGED,
                      Collections.emptyMap(),
                      filesetProperties));
      Assertions.assertSame(deletedSchema, exception.getCause());
    }
  }

  @Test
  public void testListFilesets() throws IOException {
    final long testId = generateTestId();
    String schemaName = "schema" + testId;
    String comment = "comment" + testId;
    String schemaPath = TEST_ROOT_PATH + "/" + schemaName;

    createSchema(schemaName, comment, null, schemaPath);

    String[] filesets = {
      "fileset" + testId + "_1", "fileset" + testId + "_2", "fileset" + testId + "_3"
    };
    for (String fileset : filesets) {
      createFileset(fileset, schemaName, comment, Fileset.Type.MANAGED, null, null);
    }

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      Set<NameIdentifier> idents =
          Arrays.stream(ops.listFilesets(Namespace.of("m1", "c1", schemaName)))
              .collect(Collectors.toSet());
      Assertions.assertTrue(idents.size() >= 3);
      for (String fileset : filesets) {
        Assertions.assertTrue(idents.contains(NameIdentifier.of("m1", "c1", schemaName, fileset)));
      }
    }
  }

  @Test
  public void testListFilesetFiles() throws IOException {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String comment = "comment" + testId;
    final String filesetName = "fileset" + testId;
    final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;
    final NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);

    createSchema(schemaName, comment, null, schemaPath);
    createFileset(filesetName, schemaName, comment, Fileset.Type.MANAGED, null, null);

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);

      Path testDir = new Path(schemaPath + "/" + filesetName);
      FileSystem fs = testDir.getFileSystem(new Configuration());
      fs.mkdirs(testDir);
      fs.create(new Path(testDir, "test_file1.txt")).close();
      fs.create(new Path(testDir, "test_file2.txt")).close();
      fs.mkdirs(new Path(testDir, "test_subdir"));

      FileInfo[] files = ops.listFiles(filesetIdent, null, "/");

      Assertions.assertNotNull(files);
      Assertions.assertTrue(files.length >= 3);

      Set<String> fileNames = Arrays.stream(files).map(FileInfo::name).collect(Collectors.toSet());

      Assertions.assertTrue(fileNames.contains("test_file1.txt"));
      Assertions.assertTrue(fileNames.contains("test_file2.txt"));
      Assertions.assertTrue(fileNames.contains("test_subdir"));

      for (FileInfo file : files) {
        // verify file type related properties
        if (file.name().equals("test_file1.txt") || file.name().equals("test_file2.txt")) {
          Assertions.assertFalse(file.isDir(), "File should not be directory: " + file.name());
          Assertions.assertTrue(file.size() >= 0, "File size should be non-negative");
        } else if (file.name().equals("test_subdir")) {
          Assertions.assertTrue(file.isDir(), "Directory should be marked as directory");
          Assertions.assertEquals(0, file.size(), "Directory size should be 0");
        }
        // verify other properties
        Assertions.assertNotNull(file.name(), "File name should not be null");
        Assertions.assertNotNull(file.path(), "File path should not be null");
        Assertions.assertTrue(file.lastModified() > 0, "Last modified time should be positive");
      }
    }
  }

  @Test
  public void testListFilesetFilesWithFSOpsDisabled() throws Exception {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String comment = "comment" + testId;
    final String filesetName = "fileset" + testId;
    final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;
    final NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);

    createSchema(schemaName, comment, null, schemaPath);
    createFileset(filesetName, schemaName, comment, Fileset.Type.MANAGED, null, null);

    Map<String, String> catalogProps = Collections.singletonMap(DISABLE_FILESYSTEM_OPS, "true");

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(catalogProps, randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      UnsupportedOperationException ex =
          Assertions.assertThrows(
              UnsupportedOperationException.class,
              () -> ops.listFiles(filesetIdent, null, "/"),
              "Expected listFiles to throw UnsupportedOperationException when disableFSOps is true");
      Assertions.assertTrue(
          ex.getMessage().contains("Filesystem operations are disabled on this server"),
          "Exception message should mention 'Filesystem operations are disabled on this server'");
    }
  }

  @Test
  public void testListFilesetFilesWithNonExistentPath() throws IOException {
    final long testId = generateTestId();
    String schemaName = "schema" + testId;
    String comment = "comment" + testId;
    String schemaPath = TEST_ROOT_PATH + "/" + schemaName;
    String filesetName = "fileset" + testId;
    final String nonExistentSubPath = "/non_existent_file.txt";

    Schema schema = createSchema(schemaName, comment, null, schemaPath);
    Fileset fileset =
        createFileset(filesetName, schemaName, comment, Fileset.Type.MANAGED, null, null);
    final NameIdentifier filesetIdent =
        NameIdentifier.of("m1", "c1", schema.name(), fileset.name());

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      IllegalArgumentException ex =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () -> ops.listFiles(filesetIdent, null, nonExistentSubPath),
              "Listing a non-existent fileset directory should throw IllegalArgumentException");

      Assertions.assertTrue(
          ex.getMessage().contains("does not exist"),
          "Exception message should mention that the path does not exist");
    }
  }

  @ParameterizedTest
  @MethodSource("testRenameArguments")
  public void testRenameFileset(
      String name,
      String newName,
      Fileset.Type type,
      String catalogPath,
      String schemaPath,
      String storageLocation,
      String expect)
      throws IOException {
    String schemaName = "s24_" + name;
    String comment = "comment_s24";
    Map<String, String> catalogProps = Maps.newHashMap();
    if (catalogPath != null) {
      catalogProps.put(LOCATION, catalogPath);
    }

    NameIdentifier schemaIdent = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(catalogProps, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      if (!ops.schemaExists(schemaIdent)) {
        createSchema(schemaName, comment, catalogPath, schemaPath);
      }
      Fileset fileset =
          createFileset(name, schemaName, "comment", type, catalogPath, storageLocation);

      Assertions.assertEquals(name, fileset.name());
      Assertions.assertEquals(type, fileset.type());
      Assertions.assertEquals("comment", fileset.comment());

      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, name);
      Fileset loadedFileset = ops.loadFileset(filesetIdent);
      Assertions.assertEquals(name, loadedFileset.name());
      Assertions.assertEquals(type, loadedFileset.type());
      Assertions.assertEquals("comment", loadedFileset.comment());

      Fileset renamedFileset = ops.alterFileset(filesetIdent, FilesetChange.rename(newName));
      Assertions.assertEquals(newName, renamedFileset.name());
      Assertions.assertEquals(type, renamedFileset.type());
      Assertions.assertEquals("comment", renamedFileset.comment());
      Assertions.assertEquals(expect, renamedFileset.storageLocation());

      Fileset loadedRenamedFileset =
          ops.loadFileset(NameIdentifier.of("m1", "c1", schemaName, newName));
      Assertions.assertEquals(newName, loadedRenamedFileset.name());
      Assertions.assertEquals(type, loadedRenamedFileset.type());
      Assertions.assertEquals("comment", loadedRenamedFileset.comment());
      Assertions.assertEquals(expect, loadedRenamedFileset.storageLocation());
    }
  }

  @ParameterizedTest
  @EnumSource(Fileset.Type.class)
  void testRenameFilesetToExistingName(Fileset.Type type) throws IOException {
    String schemaName = "rename_conflict_" + generateTestId();
    String schemaPath = TEST_ROOT_PATH + "/" + schemaName;
    createSchema(schemaName, "schema", null, schemaPath);
    Fileset source =
        createFileset("source", schemaName, "source comment", type, null, schemaPath + "/source");
    Fileset target =
        createFileset("target", schemaName, "target comment", type, null, schemaPath + "/target");
    NameIdentifier sourceIdent = NameIdentifier.of("m1", "c1", schemaName, "source");
    NameIdentifier targetIdent = NameIdentifier.of("m1", "c1", schemaName, "target");

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      for (FilesetChange[] changes :
          new FilesetChange[][] {
            {FilesetChange.rename("target")},
            {FilesetChange.rename("intermediate"), FilesetChange.rename("target")}
          }) {
        FilesetAlreadyExistsException exception =
            Assertions.assertThrows(
                FilesetAlreadyExistsException.class, () -> ops.alterFileset(sourceIdent, changes));
        Assertions.assertEquals(
            "Fileset " + targetIdent + " already exists", exception.getMessage());
        Assertions.assertInstanceOf(EntityAlreadyExistsException.class, exception.getCause());
        Assertions.assertEquals(source.comment(), ops.loadFileset(sourceIdent).comment());
        Assertions.assertEquals(
            source.storageLocations(), ops.loadFileset(sourceIdent).storageLocations());
        Assertions.assertEquals(target.comment(), ops.loadFileset(targetIdent).comment());
        Assertions.assertEquals(
            target.storageLocations(), ops.loadFileset(targetIdent).storageLocations());
        Assertions.assertFalse(
            ops.filesetExists(NameIdentifier.of(sourceIdent.namespace(), "intermediate")));
      }
    }
  }

  @Test
  public void testAlterFilesetProperties() throws IOException {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String comment = "comment" + testId;
    final String filesetName = "fileset" + testId;
    final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;

    createSchema(schemaName, comment, null, schemaPath);
    Fileset fileset =
        createFileset(filesetName, schemaName, comment, Fileset.Type.MANAGED, null, null);

    FilesetChange change1 = FilesetChange.setProperty("k1", "v1");
    FilesetChange change2 = FilesetChange.removeProperty("k1");

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);

      Fileset fileset1 = ops.alterFileset(filesetIdent, change1);
      Assertions.assertEquals(filesetName, fileset1.name());
      Assertions.assertEquals(Fileset.Type.MANAGED, fileset1.type());
      Assertions.assertEquals(comment, fileset1.comment());
      Assertions.assertEquals(fileset.storageLocation(), fileset1.storageLocation());
      Map<String, String> props1 = fileset1.properties();
      Assertions.assertTrue(props1.containsKey("k1"));
      Assertions.assertEquals("v1", props1.get("k1"));

      Fileset fileset2 = ops.alterFileset(filesetIdent, change2);
      Assertions.assertEquals(filesetName, fileset2.name());
      Assertions.assertEquals(Fileset.Type.MANAGED, fileset2.type());
      Assertions.assertEquals(comment, fileset2.comment());
      Assertions.assertEquals(fileset.storageLocation(), fileset2.storageLocation());
      Map<String, String> props2 = fileset2.properties();
      Assertions.assertFalse(props2.containsKey("k1"));
    }
  }

  @Test
  void testAlterFilesetSecretSwitchesOnlyAfterCommit() throws IOException {
    String schemaName = "schema_secret_alter_" + generateTestId();
    createSchema(schemaName, "comment", null, TEST_ROOT_PATH + "/" + schemaName);
    createFileset("fileset", schemaName, "comment", Fileset.Type.MANAGED, null, null);
    NameIdentifier ident = NameIdentifier.of("m1", "c1", schemaName, "fileset");
    long filesetId = store.get(ident, Entity.EntityType.FILESET, FilesetEntity.class).id();
    SecretUrn urn = writeThroughUrn("fileset", filesetId, "k");
    EntityStore failingStore = Mockito.spy(store);

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(failingStore, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      ops.alterFileset(ident, bindSecret("k", "old"));
      Assertions.assertEquals(
          urn.toString(),
          store.get(ident, Entity.EntityType.FILESET, FilesetEntity.class).properties().get("k"));

      ops.alterFileset(ident, bindSecret("k", "new"));
      Assertions.assertEquals("new", secretManager.readSecret(urn));

      // The updater stages the secrets, then the store fails to write the entity.
      IOException failure = new IOException("fileset update failed");
      Mockito.doAnswer(
              invocation -> {
                Function<FilesetEntity, FilesetEntity> updater = invocation.getArgument(3);
                updater.apply(store.get(ident, Entity.EntityType.FILESET, FilesetEntity.class));
                throw failure;
              })
          .when(failingStore)
          .update(
              Mockito.eq(ident),
              Mockito.eq(FilesetEntity.class),
              Mockito.eq(Entity.EntityType.FILESET),
              any());
      FilesetChange[] failingChanges = {
        bindSecret("k", "newer"), FilesetChange.removeProperty("k"), bindSecret("k_new", "x")
      };
      for (FilesetChange change : failingChanges) {
        RuntimeException error =
            Assertions.assertThrows(RuntimeException.class, () -> ops.alterFileset(ident, change));
        Assertions.assertSame(failure, error.getCause());
      }
      Assertions.assertEquals("new", secretManager.readSecret(urn));
      // A first binding is readable as soon as it is written, so only rollback removes it.
      SecretUrn newUrn = writeThroughUrn("fileset", filesetId, "k_new");
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> secretManager.readSecret(newUrn));

      Mockito.reset(failingStore);
      ops.alterFileset(ident, FilesetChange.removeProperty("k"));
      Assertions.assertThrows(IllegalArgumentException.class, () -> secretManager.readSecret(urn));
    }
  }

  private static FilesetChange bindSecret(String key, String plaintext) {
    return FilesetChange.setSecretBinding(key, new SecretBinding("memory", plaintext));
  }

  @ParameterizedTest
  @CsvSource({"EXTERNAL,false", "MANAGED,false", "EXTERNAL,true", "MANAGED,true"})
  void testUpdateFilesetTypePreservesDataAndControlsDrop(
      Fileset.Type targetType, boolean cascade, @TempDir File root) throws IOException {
    String schemaName = "schema" + generateTestId();
    createSchema(schemaName, "schema comment", null, null);
    NameIdentifier ident = NameIdentifier.of("m1", "c1", schemaName, "fileset");
    Fileset.Type originalType =
        targetType == Fileset.Type.MANAGED ? Fileset.Type.EXTERNAL : Fileset.Type.MANAGED;
    File primary = new File(root, "primary");
    File backup = new File(root, "backup");
    Files.createDirectories(primary.toPath());
    Files.createDirectories(backup.toPath());
    Map<String, String> locations =
        ImmutableMap.of("primary", primary.toURI().toString(), "backup", backup.toURI().toString());
    Map<String, String> props =
        StringIdentifier.newPropertiesWithId(
            StringIdentifier.fromId(idGenerator.nextId()),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "primary", "k1", "v1"));

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      ops.createMultipleLocationFileset(ident, "comment", originalType, locations, props);
      for (File directory : Arrays.asList(primary, backup)) {
        Files.writeString(new File(directory, "data.txt").toPath(), "existing data");
      }
      FilesetEntity before = store.get(ident, Entity.EntityType.FILESET, FilesetEntity.class);

      // Repeating the conversion must preserve both metadata and existing data.
      for (int attempt = 0; attempt < 2; attempt++) {
        Fileset updated = ops.alterFileset(ident, FilesetChange.updateType(targetType));
        Assertions.assertEquals(targetType, updated.type());
        Assertions.assertEquals(before.name(), updated.name());
        Assertions.assertEquals(before.comment(), updated.comment());
        Assertions.assertEquals(before.storageLocations(), updated.storageLocations());
        Assertions.assertEquals(before.properties(), updated.properties());
        FilesetEntity persisted = store.get(ident, Entity.EntityType.FILESET, FilesetEntity.class);
        Assertions.assertEquals(before.id(), persisted.id());
        Assertions.assertEquals(before.namespace(), persisted.namespace());
        Assertions.assertEquals(targetType, persisted.filesetType());
        Assertions.assertEquals(before.auditInfo().creator(), persisted.auditInfo().creator());
        Assertions.assertEquals(
            before.auditInfo().createTime(), persisted.auditInfo().createTime());
        Assertions.assertNotNull(persisted.auditInfo().lastModifiedTime());
        for (File directory : Arrays.asList(primary, backup)) {
          Assertions.assertEquals(
              "existing data", Files.readString(new File(directory, "data.txt").toPath()));
        }
      }

      if (cascade) {
        Assertions.assertTrue(ops.dropSchema(NameIdentifier.of("m1", "c1", schemaName), true));
      } else {
        Assertions.assertTrue(ops.dropFileset(ident));
      }
      Assertions.assertFalse(store.exists(ident, Entity.EntityType.FILESET));
      for (File directory : Arrays.asList(primary, backup)) {
        if (targetType == Fileset.Type.EXTERNAL) {
          Assertions.assertEquals(
              "existing data", Files.readString(new File(directory, "data.txt").toPath()));
        } else {
          Assertions.assertFalse(directory.exists());
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testUpdateFilesetTypeWithOtherChanges(boolean disableFsOps) throws IOException {
    String schemaName = "schema" + generateTestId();
    createSchema(schemaName, "comment", null, null, true);
    NameIdentifier ident = NameIdentifier.of("m1", "c1", schemaName, "fileset");
    File missingLocation = new File(UNFORMALIZED_TEST_ROOT_PATH, "missing-" + schemaName);
    createFileset(
        "fileset",
        schemaName,
        "comment",
        Fileset.Type.EXTERNAL,
        null,
        missingLocation.toURI().toString(),
        true);
    FilesetEntity before = store.get(ident, Entity.EntityType.FILESET, FilesetEntity.class);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          ImmutableMap.of(DISABLE_FILESYSTEM_OPS, Boolean.toString(disableFsOps)),
          randomCatalogInfo(),
          FILESET_PROPERTIES_METADATA);
      Fileset updated =
          ops.alterFileset(
              ident,
              FilesetChange.updateType(Fileset.Type.MANAGED),
              FilesetChange.rename("renamed"),
              FilesetChange.updateComment("updated"),
              FilesetChange.setProperty("k1", "v1"));
      NameIdentifier renamed = NameIdentifier.of(ident.namespace(), "renamed");
      Assertions.assertEquals(Fileset.Type.MANAGED, updated.type());
      Assertions.assertEquals("renamed", updated.name());
      Assertions.assertEquals("updated", updated.comment());
      Assertions.assertEquals("v1", updated.properties().get("k1"));
      Assertions.assertFalse(store.exists(ident, Entity.EntityType.FILESET));
      Assertions.assertEquals(
          before.id(), store.get(renamed, Entity.EntityType.FILESET, FilesetEntity.class).id());
      Assertions.assertEquals(before.storageLocations(), updated.storageLocations());
      Assertions.assertFalse(missingLocation.exists());

      // Multiple type changes follow request order, like other fileset changes.
      Fileset reverted =
          ops.alterFileset(
              renamed,
              FilesetChange.updateType(Fileset.Type.MANAGED),
              FilesetChange.updateType(Fileset.Type.EXTERNAL));
      Assertions.assertEquals(Fileset.Type.EXTERNAL, reverted.type());
      Assertions.assertTrue(ops.dropFileset(renamed));
    }
  }

  @Test
  public void testFormalizePath() throws IOException, IllegalAccessException, InterruptedException {

    String[] paths =
        new String[] {"tmp/catalog", "/tmp/catalog", "file:/tmp/catalog", "file:///tmp/catalog"};

    String[] expected =
        new String[] {
          "file:" + Paths.get("").toAbsolutePath() + "/tmp/catalog",
          "file:/tmp/catalog",
          "file:/tmp/catalog",
          "file:/tmp/catalog"
        };

    HasPropertyMetadata hasPropertyMetadata =
        new HasPropertyMetadata() {
          @Override
          public PropertiesMetadata tablePropertiesMetadata() throws UnsupportedOperationException {
            return null;
          }

          @Override
          public PropertiesMetadata catalogPropertiesMetadata()
              throws UnsupportedOperationException {
            return new PropertiesMetadata() {
              @Override
              public Map<String, PropertyEntry<?>> propertyEntries() {
                return new FilesetCatalogPropertiesMetadata().propertyEntries();
              }
            };
          }

          @Override
          public PropertiesMetadata schemaPropertiesMetadata()
              throws UnsupportedOperationException {
            return null;
          }

          @Override
          public PropertiesMetadata filesetPropertiesMetadata()
              throws UnsupportedOperationException {
            return null;
          }

          @Override
          public PropertiesMetadata topicPropertiesMetadata() throws UnsupportedOperationException {
            return null;
          }

          @Override
          public PropertiesMetadata modelPropertiesMetadata() throws UnsupportedOperationException {
            return null;
          }

          @Override
          public PropertiesMetadata modelVersionPropertiesMetadata()
              throws UnsupportedOperationException {
            return null;
          }
        };

    try {
      FieldUtils.writeField(
          GravitinoEnv.getInstance(), "entityStore", new RelationalEntityStore(), true);
      try (FilesetCatalogOperations filesetCatalogOperations = new FilesetCatalogOperations()) {
        Map<String, String> map = ImmutableMap.of("default-filesystem", "file:///");
        filesetCatalogOperations.initialize(map, null, hasPropertyMetadata);
        for (int i = 0; i < paths.length; i++) {
          Path actual = filesetCatalogOperations.formalizePath(new Path(paths[i]), map);
          Assertions.assertEquals(expected[i], actual.toString());
        }
      }
    } finally {
      FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", null, true);
    }
  }

  @Test
  public void testUpdateFilesetComment() throws IOException {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String comment = "comment" + testId;
    final String name = "fileset" + testId;
    final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;

    createSchema(schemaName, comment, null, schemaPath);
    Fileset fileset = createFileset(name, schemaName, comment, Fileset.Type.MANAGED, null, null);

    FilesetChange change1 = FilesetChange.updateComment(comment + "_new");
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, name);

      Fileset fileset1 = ops.alterFileset(filesetIdent, change1);
      Assertions.assertEquals(name, fileset1.name());
      Assertions.assertEquals(Fileset.Type.MANAGED, fileset1.type());
      Assertions.assertEquals(comment + "_new", fileset1.comment());
      Assertions.assertEquals(fileset.storageLocation(), fileset1.storageLocation());
    }
  }

  @Test
  public void testCreateFilesetWithTooLongComment() throws IOException {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String name = "fileset" + testId;
    final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;
    createSchema(schemaName, "comment", null, schemaPath);

    String tooLongComment = StringUtils.repeat("a", EntityFieldLimits.MAX_COMMENT_LENGTH + 1);
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                createFileset(name, schemaName, tooLongComment, Fileset.Type.MANAGED, null, null));
    Assertions.assertEquals(
        "The comment of the fileset must not exceed 256 characters", exception.getMessage());

    // The fileset directory must not be created for a rejected fileset.
    Path filesetPath = new Path(schemaPath, name);
    FileSystem fs = filesetPath.getFileSystem(new Configuration());
    Assertions.assertFalse(fs.exists(filesetPath));

    createFileset(name, schemaName, "comment", Fileset.Type.MANAGED, null, null);
    Assertions.assertTrue(fs.exists(filesetPath));
  }

  @Test
  public void testUpdateFilesetCommentTooLong() throws IOException {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String comment = "comment" + testId;
    final String name = "fileset" + testId;
    final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;

    createSchema(schemaName, comment, null, schemaPath);
    createFileset(name, schemaName, comment, Fileset.Type.MANAGED, null, null);

    String tooLongComment = StringUtils.repeat("a", EntityFieldLimits.MAX_COMMENT_LENGTH + 1);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, name);

      IllegalArgumentException exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () -> ops.alterFileset(filesetIdent, FilesetChange.updateComment(tooLongComment)));
      Assertions.assertEquals(
          "The comment of the fileset must not exceed 256 characters", exception.getMessage());
      Assertions.assertEquals(comment, ops.loadFileset(filesetIdent).comment());
    }
  }

  @Test
  public void testRemoveFilesetComment() throws IOException {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String comment = "comment" + testId;
    final String filesetName = "fileset" + testId;
    final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;

    createSchema(schemaName, comment, null, schemaPath);
    Fileset fileset =
        createFileset(filesetName, schemaName, comment, Fileset.Type.MANAGED, null, null);

    FilesetChange change1 = FilesetChange.updateComment(null);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);

      Fileset fileset1 = ops.alterFileset(filesetIdent, change1);
      Assertions.assertEquals(filesetName, fileset1.name());
      Assertions.assertEquals(Fileset.Type.MANAGED, fileset1.type());
      Assertions.assertNull(fileset1.comment());
      Assertions.assertEquals(fileset.storageLocation(), fileset1.storageLocation());
    }
  }

  @Test
  public void testTestConnection() throws IOException {
    File firstLocation = new File(UNFORMALIZED_TEST_ROOT_PATH, "connection/first");
    File secondLocation = new File(UNFORMALIZED_TEST_ROOT_PATH, "connection/second");
    FileUtils.forceMkdir(firstLocation);
    FileUtils.forceMkdir(secondLocation);

    Map<String, String> properties = new HashMap<>();
    properties.put(LOCATION, firstLocation.toURI().toString());
    properties.put(
        PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "archive", secondLocation.toURI().toString());

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          properties, randomCatalogInfo("metalake", "catalog"), FILESET_PROPERTIES_METADATA);
      Assertions.assertDoesNotThrow(
          () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));
    }
  }

  @Test
  public void testResolveProbeLocationAllowsSchemeWithoutAuthority() throws IOException {
    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      Path path =
          catalogOperations.resolveProbeLocation(
              "hdfs:///warehouse", NameIdentifier.of("metalake", "catalog"));

      Assertions.assertEquals("hdfs", path.toUri().getScheme());
      Assertions.assertNull(path.toUri().getAuthority());
      Assertions.assertEquals("/warehouse", path.toUri().getPath());
    }
  }

  @Test
  public void testResolveProbeLocationReportsUnresolvedPlaceholderInAuthority() throws IOException {
    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      UnsupportedOperationException exception =
          Assertions.assertThrows(
              UnsupportedOperationException.class,
              () ->
                  catalogOperations.resolveProbeLocation(
                      "s3a://bucket{{schema}}", NameIdentifier.of("metalake", "catalog")));

      Assertions.assertEquals(
          "probe unsupported: unresolved placeholder {{schema}} in s3a://bucket{{schema}}; no "
              + "filesystem path was tested",
          exception.getMessage());
    }
  }

  @Test
  public void testInitializeRejectsNamedCatalogLocationThatIsAFile() throws IOException {
    File fileLocation = new File(UNFORMALIZED_TEST_ROOT_PATH, "connection/file-location");
    FileUtils.forceMkdir(fileLocation.getParentFile());
    FileUtils.touch(fileLocation);

    Map<String, String> properties =
        ImmutableMap.of(
            PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "archive", fileLocation.toURI().toString());

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      IllegalArgumentException exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  catalogOperations.initialize(
                      properties,
                      randomCatalogInfo("metalake", "catalog"),
                      FILESET_PROPERTIES_METADATA));
      Assertions.assertTrue(
          exception.getMessage().contains("Fileset catalog location cannot be a file"));
      Assertions.assertTrue(exception.getMessage().contains("location name: archive"));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testInitializeReportsNamedLocationAccessDenied(boolean failOnExists) throws IOException {
    Path path = new Path("s3a://test-bucket/private-prefix");
    FileSystem fileSystem = Mockito.mock(FileSystem.class);
    AccessDeniedException denied =
        new AccessDeniedException(path.toString(), null, "backend request ID");
    if (failOnExists) {
      when(fileSystem.exists(path)).thenThrow(denied);
    } else {
      when(fileSystem.exists(path)).thenReturn(true);
      when(fileSystem.getFileStatus(path)).thenThrow(denied);
    }

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      doReturn(fileSystem)
          .when(ops)
          .createFileSystemIfLoginMatches(
              Mockito.eq(path), Mockito.anyMap(), Mockito.anyString(), Mockito.any());
      ConnectionFailedException failure =
          Assertions.assertThrows(
              ConnectionFailedException.class,
              () ->
                  ops.initialize(
                      ImmutableMap.of(PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "s3", path.toString()),
                      randomCatalogInfo("metalake", "catalog"),
                      FILESET_PROPERTIES_METADATA));

      Assertions.assertEquals(
          "Failed to check Fileset catalog storage at location-s3 (access denied)",
          failure.getMessage());
      Assertions.assertNull(failure.getCause());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testFailedInitializeClosesTheFileSystemsItCreated(boolean locationIsAFile)
      throws IOException {
    Path checked = new Path("hdfs://cluster-a:8020/checked");
    Path failing = new Path("hdfs://cluster-b:8020/failing");
    FileSystem checkedFs = Mockito.mock(FileSystem.class);
    FileSystem failingFs = Mockito.mock(FileSystem.class);
    if (locationIsAFile) {
      FileStatus file = Mockito.mock(FileStatus.class);
      when(file.isFile()).thenReturn(true);
      when(failingFs.exists(failing)).thenReturn(true);
      when(failingFs.getFileStatus(failing)).thenReturn(file);
    } else {
      when(failingFs.exists(failing)).thenThrow(new IOException("Connection refused"));
    }

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      doReturn(checkedFs)
          .when(ops)
          .createFileSystemIfLoginMatches(Mockito.eq(checked), any(), any(), any());
      doReturn(failingFs)
          .when(ops)
          .createFileSystemIfLoginMatches(Mockito.eq(failing), any(), any(), any());
      RuntimeException failure =
          Assertions.assertThrows(
              RuntimeException.class,
              () ->
                  ops.initialize(
                      ImmutableMap.of(
                          PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "checked",
                          checked.toString(),
                          PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "failing",
                          failing.toString()),
                      randomCatalogInfo("metalake", "catalog"),
                      FILESET_PROPERTIES_METADATA));
      Class<? extends RuntimeException> expected =
          locationIsAFile ? IllegalArgumentException.class : ConnectionFailedException.class;
      Assertions.assertInstanceOf(expected, failure);
      // Checked before the try closes ops: no catalog keeps an ops whose initialization failed.
      Mockito.verify(checkedFs, Mockito.atLeastOnce()).close();
      Mockito.verify(failingFs, Mockito.atLeastOnce()).close();
      Assertions.assertTrue(ops.fileSystemExecutor.isShutdown());
      Assertions.assertTrue(ops.loginSettingsExecutor.isShutdown());
    }
  }

  @Test
  public void testFailedInitializeClosesTheFileSystemsItCreatedOnAnError() throws IOException {
    Path checked = new Path("hdfs://cluster-a:8020/checked");
    Path failing = new Path("hdfs://cluster-b:8020/failing");
    FileSystem checkedFs = Mockito.mock(FileSystem.class);
    FileSystem failingFs = Mockito.mock(FileSystem.class);
    // For example a class of the file system client that can no longer be loaded.
    NoClassDefFoundError error = new NoClassDefFoundError("org/example/Missing");
    when(failingFs.exists(failing)).thenThrow(error);

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      doReturn(checkedFs)
          .when(ops)
          .createFileSystemIfLoginMatches(Mockito.eq(checked), any(), any(), any());
      doReturn(failingFs)
          .when(ops)
          .createFileSystemIfLoginMatches(Mockito.eq(failing), any(), any(), any());
      NoClassDefFoundError thrown =
          Assertions.assertThrows(
              NoClassDefFoundError.class,
              () ->
                  ops.initialize(
                      ImmutableMap.of(
                          PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "checked",
                          checked.toString(),
                          PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "failing",
                          failing.toString()),
                      randomCatalogInfo("metalake", "catalog"),
                      FILESET_PROPERTIES_METADATA));
      Assertions.assertSame(error, thrown);
      Mockito.verify(checkedFs, Mockito.atLeastOnce()).close();
      Mockito.verify(failingFs, Mockito.atLeastOnce()).close();
      Assertions.assertTrue(ops.fileSystemExecutor.isShutdown());
      Assertions.assertTrue(ops.loginSettingsExecutor.isShutdown());
    }
  }

  @Test
  public void testFailedInitializeClosesEveryFileSystemWhenClosingOneFails() throws IOException {
    Path checked = new Path("hdfs://cluster-a:8020/checked");
    Path failing = new Path("hdfs://cluster-b:8020/failing");
    FileSystem checkedFs = Mockito.mock(FileSystem.class);
    FileSystem failingFs = Mockito.mock(FileSystem.class);
    when(failingFs.exists(failing)).thenThrow(new IOException("Connection refused"));
    // Whichever is closed first fails, so a cleanup that stops there leaves the other one open.
    // Only the close of the failed initialization fails, not the one of the try below.
    for (FileSystem fs : new FileSystem[] {checkedFs, failingFs}) {
      Mockito.doThrow(new IllegalStateException("close failed")).doNothing().when(fs).close();
    }

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      doReturn(checkedFs)
          .when(ops)
          .createFileSystemIfLoginMatches(Mockito.eq(checked), any(), any(), any());
      doReturn(failingFs)
          .when(ops)
          .createFileSystemIfLoginMatches(Mockito.eq(failing), any(), any(), any());
      Assertions.assertThrows(
          ConnectionFailedException.class,
          () ->
              ops.initialize(
                  ImmutableMap.of(
                      PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "checked",
                      checked.toString(),
                      PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "failing",
                      failing.toString()),
                  randomCatalogInfo("metalake", "catalog"),
                  FILESET_PROPERTIES_METADATA));
      Mockito.verify(checkedFs, Mockito.atLeastOnce()).close();
      Mockito.verify(failingFs, Mockito.atLeastOnce()).close();
    }
  }

  @Test
  public void testFailedInitializeKeepsItsErrorWhenClosingThrowsAnError() throws IOException {
    Path checked = new Path("hdfs://cluster-a:8020/checked");
    Path failing = new Path("hdfs://cluster-b:8020/failing");
    FileSystem checkedFs = Mockito.mock(FileSystem.class);
    FileSystem failingFs = Mockito.mock(FileSystem.class);
    when(failingFs.exists(failing)).thenThrow(new IOException("Connection refused"));
    LinkageError closeError = new LinkageError("close failed");
    // Only the close of the failed initialization fails, not the one of the try below.
    Mockito.doThrow(closeError).doNothing().when(checkedFs).close();

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      doReturn(checkedFs)
          .when(ops)
          .createFileSystemIfLoginMatches(Mockito.eq(checked), any(), any(), any());
      doReturn(failingFs)
          .when(ops)
          .createFileSystemIfLoginMatches(Mockito.eq(failing), any(), any(), any());
      ConnectionFailedException failure =
          Assertions.assertThrows(
              ConnectionFailedException.class,
              () ->
                  ops.initialize(
                      ImmutableMap.of(
                          PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "checked",
                          checked.toString(),
                          PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "failing",
                          failing.toString()),
                      randomCatalogInfo("metalake", "catalog"),
                      FILESET_PROPERTIES_METADATA));
      Assertions.assertEquals(1, failure.getSuppressed().length);
      Assertions.assertSame(closeError, failure.getSuppressed()[0]);
    }
  }

  @Test
  public void testTestConnectionRejectsDefaultCatalogLocationThatIsAFile() throws IOException {
    File fileLocation = new File(UNFORMALIZED_TEST_ROOT_PATH, "connection/default-file-location");
    FileUtils.forceMkdir(fileLocation.getParentFile());
    FileUtils.touch(fileLocation);

    Map<String, String> properties = ImmutableMap.of(LOCATION, fileLocation.toURI().toString());

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          properties, randomCatalogInfo("metalake", "catalog"), FILESET_PROPERTIES_METADATA);
      ConnectionFailedException exception =
          Assertions.assertThrows(
              ConnectionFailedException.class,
              () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));
      Assertions.assertTrue(
          exception.getMessage().contains("location (location is not a directory)"));
      Assertions.assertFalse(exception.getMessage().contains(fileLocation.toURI().toString()));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testGetFileSystemUsesRequestUserOnPoolThread(boolean cached) throws Exception {
    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      ops.initialize(ImmutableMap.of(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      List<String> users = recordFileSystemUsers(ops);
      startPoolThreadsAs(ops, "alice");

      Path path = new Path(TEST_ROOT_PATH, "pool_thread_user");
      PrincipalUtils.doAs(
          new UserPrincipal("bob"),
          () -> {
            if (cached) {
              // ops.close() closes the cached file system.
              ops.getFileSystemWithCache(path, ImmutableMap.of());
            } else {
              ops.getFileSystem(path, ImmutableMap.of()).close();
            }
            return null;
          });

      Assertions.assertEquals(Collections.singletonList("bob on alice"), users);
    }
  }

  @Test
  public void testTestConnectionUsesRequestUserOnPoolThread() throws Exception {
    File location = new File(UNFORMALIZED_TEST_ROOT_PATH, "connection/pool-thread-user");
    FileUtils.forceMkdir(location);

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      ops.initialize(
          ImmutableMap.of(LOCATION, location.toURI().toString()),
          randomCatalogInfo("metalake", "catalog"),
          FILESET_PROPERTIES_METADATA);
      List<String> users = recordFileSystemUsers(ops);
      startPoolThreadsAs(ops, "alice");

      PrincipalUtils.doAs(
          new UserPrincipal("bob"),
          () -> {
            ops.testConnection(NameIdentifier.of("metalake", "catalog"));
            return null;
          });

      Assertions.assertEquals(Collections.singletonList("bob on alice"), users);
    }
  }

  @Test
  public void testHdfsFileSystemProxyUsesGivenUser() throws Exception {
    List<ImpersonationHDFSFileSystemProxy.ProxyUserHandler> handlers = new ArrayList<>();
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager);
        MockedConstruction<ImpersonationHDFSFileSystemProxy> ignored =
            Mockito.mockConstruction(
                ImpersonationHDFSFileSystemProxy.class,
                (proxy, context) ->
                    handlers.add(
                        (ImpersonationHDFSFileSystemProxy.ProxyUserHandler)
                            context.arguments().get(3)))) {
      ops.initialize(ImmutableMap.of(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      // Called directly: construction mocks only intercept on the current thread.
      ops.createFileSystem(
          new Path("hdfs://localhost:8020/proxy_user"),
          ImmutableMap.of(),
          "hdfs",
          null,
          "bob",
          null);

      Assertions.assertEquals(1, handlers.size());
      Assertions.assertEquals(
          "bob", PrincipalUtils.doAs(new UserPrincipal("alice"), handlers.get(0)::getProxyUser));
    }
  }

  private static List<String> recordFileSystemUsers(FilesetCatalogOperations ops)
      throws IOException {
    List<String> users = new CopyOnWriteArrayList<>();
    Mockito.doAnswer(
            invocation -> {
              // The requested user, and the user whose Subject the pool thread carries.
              users.add(invocation.getArgument(4) + " on " + PrincipalUtils.getCurrentUserName());
              return invocation.callRealMethod();
            })
        .when(ops)
        .createFileSystem(any(), any(), any(), any(), any(), any());
    return users;
  }

  // The tests rely on a thread started inside Subject.doAs keeping that Subject, as it does up to
  // JDK 22. Revisit them when PrincipalUtils moves off Subject.getSubject, which later JDKs no
  // longer support. Keep the threads alive so that bob's request does not start new ones.
  private static void startPoolThreadsAs(FilesetCatalogOperations ops, String user)
      throws Exception {
    ops.fileSystemExecutor.allowCoreThreadTimeOut(false);
    PrincipalUtils.doAs(
        new UserPrincipal(user), () -> ops.fileSystemExecutor.prestartAllCoreThreads());
  }

  @ParameterizedTest
  @ValueSource(strings = {BUILTIN_HDFS_FS_PROVIDER, BUILTIN_LOCAL_FS_PROVIDER})
  public void testFileSystemCacheSeparatesAuthenticationSettings(String defaultProvider)
      throws Exception {
    File resourceA = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/a-site.xml");
    File resourceB = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/b-site.xml");
    FileUtils.writeStringToFile(resourceA, "<configuration/>", StandardCharsets.UTF_8);
    FileUtils.writeStringToFile(resourceB, "<configuration/>", StandardCharsets.UTF_8);
    // Listed here, not read from the code under test, so that dropping a setting there fails this
    // test.
    Map<String, String[]> settings =
        ImmutableMap.<String, String[]>builder()
            .put(AuthenticationConfig.AUTH_TYPE_KEY, new String[] {"simple", "kerberos"})
            .put(HADOOP_SECURITY_AUTHENTICATION, new String[] {"simple", "kerberos"})
            .put(
                GRAVITINO_BYPASS + HADOOP_SECURITY_AUTHENTICATION,
                new String[] {"simple", "kerberos"})
            // getFullAuthority adds this one to the authority of an hdfs:// path, so only the path
            // without a scheme checks that the key's settings hold it.
            .put(AuthenticationConfig.IMPERSONATION_ENABLE_KEY, new String[] {"false", "true"})
            .put(
                CONFIG_RESOURCES,
                new String[] {resourceA.getAbsolutePath(), resourceB.getAbsolutePath()})
            .build();
    Map<String, String[]> kerberosSettings = kerberosOnlySettings();

    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(defaultProvider)) {
      for (Path path : hdfsCacheKeyPaths(defaultProvider)) {
        assertSettingsSeparateFileSystems(ops, path, ImmutableMap.of(), settings);
        assertSettingsSeparateFileSystems(
            ops,
            path,
            ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "kerberos"),
            kerberosSettings);
        // The login compares the type ignoring case.
        assertSettingsSeparateFileSystems(
            ops,
            path,
            ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "KERBEROS"),
            kerberosSettings);
      }
    }
  }

  @Test
  public void testFileSystemCacheIgnoresTheCaseOfTheAuthenticationType() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // The login compares the type ignoring case, so these log in the same way.
      Assertions.assertSame(
          ops.getFileSystemWithCache(path, kerberosConf("kerberos")),
          ops.getFileSystemWithCache(path, kerberosConf("KERBEROS")));
    }
  }

  @Test
  public void testFileSystemCacheIgnoresKerberosSettingsWithSimpleAuthentication()
      throws Exception {
    Map<String, String> simple = ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "simple");
    Path path = new Path("hdfs://localhost:8020/cache_key");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      for (Map.Entry<String, String[]> setting : kerberosOnlySettings().entrySet()) {
        Assertions.assertSame(
            ops.getFileSystemWithCache(
                path, withSetting(simple, setting.getKey(), setting.getValue()[0])),
            ops.getFileSystemWithCache(
                path, withSetting(simple, setting.getKey(), setting.getValue()[1])),
            setting.getKey());
      }
    }
  }

  // These decide the login only with Kerberos authentication.
  private static Map<String, String[]> kerberosOnlySettings() {
    return ImmutableMap.<String, String[]>builder()
        .put(KerberosConfig.PRINCIPAL_KEY, new String[] {"svc@A.COM", "svc@B.COM"})
        .put(KerberosConfig.KEY_TAB_URI_KEY, new String[] {"file:///a.keytab", "file:///b.keytab"})
        .put(HADOOP_SECURITY_PRINCIPAL, new String[] {"svc@A.COM", "svc@B.COM"})
        .put(GRAVITINO_BYPASS + HADOOP_SECURITY_PRINCIPAL, new String[] {"svc@A.COM", "svc@B.COM"})
        .put(HADOOP_SECURITY_KEYTAB, new String[] {"/a.keytab", "/b.keytab"})
        .put(GRAVITINO_BYPASS + HADOOP_SECURITY_KEYTAB, new String[] {"/a.keytab", "/b.keytab"})
        .put(HADOOP_KRB5_CONF, new String[] {"/a-krb5.conf", "/b-krb5.conf"})
        .put(GRAVITINO_BYPASS + HADOOP_KRB5_CONF, new String[] {"/a-krb5.conf", "/b-krb5.conf"})
        .build();
  }

  @ParameterizedTest
  @ValueSource(strings = {BUILTIN_HDFS_FS_PROVIDER, BUILTIN_LOCAL_FS_PROVIDER})
  public void testFileSystemCacheSeparatesResolvedLoginSettings(String defaultProvider)
      throws Exception {
    File resource = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/shared-site.xml");
    FileUtils.writeStringToFile(
        resource,
        "<configuration><property><name>"
            + HADOOP_SECURITY_PRINCIPAL
            + "</name><value>svc@${tenant.realm}</value></property></configuration>",
        StandardCharsets.UTF_8);
    Map<String, String> first =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            CONFIG_RESOURCES,
            resource.getAbsolutePath(),
            GRAVITINO_BYPASS + "tenant.realm",
            "A.COM");
    Map<String, String> second =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            CONFIG_RESOURCES,
            resource.getAbsolutePath(),
            GRAVITINO_BYPASS + "tenant.realm",
            "B.COM");

    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(defaultProvider)) {
      for (Path path : hdfsCacheKeyPaths(defaultProvider)) {
        Assertions.assertNotSame(
            ops.getFileSystemWithCache(path, first), ops.getFileSystemWithCache(path, second));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {BUILTIN_HDFS_FS_PROVIDER, BUILTIN_LOCAL_FS_PROVIDER})
  public void testFileSystemCacheResolvesPrincipalWithKerberosAuthentication(String defaultProvider)
      throws Exception {
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(defaultProvider)) {
      // The login compares the type ignoring case.
      for (String kerberos : new String[] {"kerberos", "KERBEROS"}) {
        // The proxy switches Hadoop to Kerberos authentication before it expands the principal.
        Map<String, String> first =
            ImmutableMap.of(
                AuthenticationConfig.AUTH_TYPE_KEY,
                kerberos,
                HADOOP_SECURITY_PRINCIPAL,
                "svc-${" + HADOOP_SECURITY_AUTHENTICATION + "}@EXAMPLE.COM");
        Map<String, String> second =
            ImmutableMap.of(
                AuthenticationConfig.AUTH_TYPE_KEY,
                kerberos,
                HADOOP_SECURITY_PRINCIPAL,
                "svc-simple@EXAMPLE.COM");
        // What the first principal expands to.
        Map<String, String> expanded =
            ImmutableMap.of(
                AuthenticationConfig.AUTH_TYPE_KEY,
                kerberos,
                HADOOP_SECURITY_PRINCIPAL,
                "svc-kerberos@EXAMPLE.COM");
        for (Path path : hdfsCacheKeyPaths(defaultProvider)) {
          FileSystem fs = ops.getFileSystemWithCache(path, first);
          Assertions.assertNotSame(fs, ops.getFileSystemWithCache(path, second));
          Assertions.assertSame(fs, ops.getFileSystemWithCache(path, expanded));
        }
      }
    }
  }

  @Test
  public void testFileSystemCacheSeparatesKeysWithEqualHashCodes() throws Exception {
    // "Aa" and "BB" have the same hash code, so these keys differ only in what equals compares.
    Assertions.assertEquals("Aa".hashCode(), "BB".hashCode());
    Path path = new Path("hdfs://localhost:8020/cache_key");
    // Unlike KerberosConfig.PRINCIPAL_KEY, this key leaves the principal out of the authority,
    // so the first two keys differ only in their login settings.
    Map<String, String> aa =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY, "kerberos", HADOOP_SECURITY_PRINCIPAL, "Aa@A.COM");
    Map<String, String> bb =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY, "kerberos", HADOOP_SECURITY_PRINCIPAL, "BB@A.COM");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      Assertions.assertNotSame(
          ops.getFileSystemWithCache(path, aa), ops.getFileSystemWithCache(path, bb));
      Map<String, String> conf = filesetConf("svc@EXAMPLE.COM", "1");
      Assertions.assertNotSame(
          PrincipalUtils.doAs(
              new UserPrincipal("Aa"), () -> ops.getFileSystemWithCache(path, conf)),
          PrincipalUtils.doAs(
              new UserPrincipal("BB"), () -> ops.getFileSystemWithCache(path, conf)));
    }
  }

  @Test
  public void testFileSystemCacheIgnoresAuthenticationSettingsOfNonHdfsPaths() throws Exception {
    Map<String, String> simple = ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "simple");
    Map<String, String> kerberos =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            KerberosConfig.PRINCIPAL_KEY,
            "svc@A.COM");

    // Only HDFS file systems log in with these settings. The default provider here is local.
    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      ops.initialize(ImmutableMap.of(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      for (Path path :
          new Path[] {new Path(TEST_ROOT_PATH, "cache_key"), new Path("/tmp/cache_key")}) {
        Assertions.assertSame(
            ops.getFileSystemWithCache(path, simple), ops.getFileSystemWithCache(path, kerberos));
      }
      // Nor are they resolved, which reads the config.resources files.
      Mockito.verify(ops, never()).resolveHdfsLogin(any());
    }
  }

  @Test
  public void testFileSystemCacheResolvesLoginSettingsOncePerConfiguration() throws Exception {
    Map<String, String> conf =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            KerberosConfig.PRINCIPAL_KEY,
            "svc@A.COM");
    Path path = new Path("hdfs://localhost:8020/cache_key");

    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // Each request merges its own copy of the configuration.
      FileSystem fs = ops.getFileSystemWithCache(path, new HashMap<>(conf));
      // A cold lookup resolves the settings once; the new file system logs in with that resolution.
      Mockito.verify(ops, Mockito.times(1)).resolveHdfsLogin(any());
      Mockito.clearInvocations(ops);
      Assertions.assertSame(fs, ops.getFileSystemWithCache(path, new HashMap<>(conf)));
      // Resolving parses XML, so the second lookup must not do it again.
      Mockito.verify(ops, never()).resolveHdfsLogin(any());
    }
  }

  @Test
  public void testFileSystemCacheResolvesLoginSettingsUnderTheConnectionTimeout() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> conf =
        withSetting(
            filesetConf("svc@EXAMPLE.COM", "1"), FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "2");
    CountDownLatch stopped = new CountDownLatch(1);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // As if reading the config.resources files hung while the settings were resolved.
      Mockito.doAnswer(
              invocation -> {
                try {
                  new CountDownLatch(1).await();
                } catch (InterruptedException e) {
                  stopped.countDown();
                }
                return invocation.callRealMethod();
              })
          .when(ops)
          .resolveHdfsLogin(any());
      long start = System.nanoTime();
      GravitinoRuntimeException e =
          Assertions.assertThrows(
              GravitinoRuntimeException.class, () -> ops.getFileSystemWithCache(path, conf));
      // Waited for the resolution its timeout long, rather than failing without starting it.
      Assertions.assertTrue(System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(2));
      // The settings step timed out, not the file system step after it, with the timeout set.
      Assertions.assertTrue(
          e.getMessage().contains("Failed to resolve the login settings"), e.getMessage());
      Assertions.assertTrue(e.getMessage().contains("within 2 seconds"), e.getMessage());
      Assertions.assertInstanceOf(TimeoutException.class, e.getCause());
      // The timer thread may wake the caller before Caffeine removes the failed entry.
      awaitCondition(
          () -> ops.sharedHdfsLoginSettingsCache.asMap().isEmpty(),
          "the timed-out resolution stayed cached");
      // Verified before close() so this proves TimedTask's canceller interrupted it.
      Assertions.assertTrue(stopped.await(10, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testFileSystemCacheStopsACreationThatTimesOut() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> conf =
        withSetting(
            filesetConf("svc@EXAMPLE.COM", "1"), FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "3");
    CountDownLatch stopped = new CountDownLatch(1);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // Cached, so that only the creation runs under the timeout, which leaves a busy runner time
      // to start it.
      ops.sharedHdfsLoginSettingsCache.put(
          FilesetCatalogOperations.ConfKey.withoutIdentifier(conf),
          CompletableFuture.completedFuture(
              Optional.of(cachedSettings(ops.resolveHdfsLogin(conf).settings))));
      // As if connecting to a NameNode that does not answer.
      Mockito.doAnswer(
              invocation -> {
                try {
                  new CountDownLatch(1).await();
                } catch (InterruptedException e) {
                  stopped.countDown();
                }
                return null;
              })
          .when(ops)
          .createFileSystemIfLoginMatches(any(), any(), any(), any());
      GravitinoRuntimeException e =
          Assertions.assertThrows(
              GravitinoRuntimeException.class, () -> ops.getFileSystemWithCache(path, conf));
      // Reported with the timeout of this configuration, not the catalog's.
      Assertions.assertTrue(
          e.getCause().getMessage().contains("within 3 seconds"), e.getCause().getMessage());
      // The creation is interrupted, as before.
      Assertions.assertTrue(stopped.await(10, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testFileSystemCacheClosesTheFileSystemsItRemoves() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      FileSystem fs = ops.getFileSystemWithCache(path, filesetConf("svc@EXAMPLE.COM", "1"));
      ops.fileSystemCache.synchronous().invalidateAll();
      // The removal listener runs on another thread.
      Mockito.verify(fs, Mockito.timeout(10_000)).close();
    }
  }

  @Test
  public void testLoginSettingsComeFromTheConfigurationTheLoginUses() throws Exception {
    Map<String, String> conf = filesetConf("svc@EXAMPLE.COM", "1");
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager);
        MockedStatic<HDFSFileSystemProxy> proxy =
            mockStatic(HDFSFileSystemProxy.class, Mockito.CALLS_REAL_METHODS)) {
      FilesetCatalogOperations.HdfsLogin login = ops.resolveHdfsLogin(conf);
      // One read of the config.resources files, so that an edit cannot give the key other
      // settings than the configuration the file system logs in with.
      proxy.verify(() -> HDFSFileSystemProxy.hadoopConfiguration(any()), Mockito.times(1));
      proxy.verify(
          () -> HDFSFileSystemProxy.loginSettings(any(), Mockito.same(login.configuration)));
    }
  }

  @Test
  public void testFileSystemCacheWrapsAnErrorFromResolvingLoginSettings() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      NoClassDefFoundError error = new NoClassDefFoundError("org/example/Missing");
      Mockito.doThrow(error).when(ops).resolveHdfsLogin(any());
      // As when creating the file system, so that callers that catch exceptions handle it.
      GravitinoRuntimeException e =
          Assertions.assertThrows(
              GravitinoRuntimeException.class,
              () -> ops.getFileSystemWithCache(path, filesetConf("svc@EXAMPLE.COM", "1")));
      Assertions.assertSame(error, e.getCause());
    }
  }

  @Test
  public void testFileSystemCacheReportsPathAfterTheCatalogCloses() throws Exception {
    Path hdfsPath = new Path("hdfs://localhost:8020/cache_key");
    Path localPath = new Path(TEST_ROOT_PATH, "rejected");
    Map<String, String> conf = filesetConf("svc@EXAMPLE.COM", "1");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      ops.getFileSystemWithCache(hdfsPath, conf);
      Assertions.assertFalse(ops.sharedHdfsLoginSettingsCache.asMap().isEmpty());
      ops.close();
      Assertions.assertTrue(ops.loginSettingsExecutor.isShutdown());
      Assertions.assertTrue(ops.sharedHdfsLoginSettingsCache.asMap().isEmpty());
      // After the catalog closed, an HDFS lookup cannot resolve the settings again, and a local
      // lookup cannot create its file system.
      for (Path path : new Path[] {hdfsPath, localPath}) {
        GravitinoRuntimeException e =
            Assertions.assertThrows(
                GravitinoRuntimeException.class, () -> ops.getFileSystemWithCache(path, conf));
        Assertions.assertTrue(e.getMessage().contains(path.toString()), e.getMessage());
        Assertions.assertTrue(
            Throwables.getCausalChain(e).stream()
                .anyMatch(RejectedExecutionException.class::isInstance));
      }
      IOException e =
          Assertions.assertThrows(IOException.class, () -> ops.getFileSystem(localPath, conf));
      Assertions.assertTrue(e.getMessage().contains(localPath.toString()), e.getMessage());
      Assertions.assertInstanceOf(RejectedExecutionException.class, e.getCause());
    }
  }

  @Test
  public void testRetryingLookupKeepsLoginSettingsCachedMeanwhile() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> conf = filesetConf("svc@EXAMPLE.COM", "1");
    FilesetCatalogOperations.ConfKey sharedKey =
        FilesetCatalogOperations.ConfKey.withoutIdentifier(conf);
    Map<String, String> stale = ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "stale");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      Map<String, String> current = ops.resolveHdfsLogin(conf).settings;
      ops.sharedHdfsLoginSettingsCache.put(
          sharedKey, CompletableFuture.completedFuture(Optional.of(cachedSettings(stale))));
      // As if another lookup cached the current settings while this one checked the stale ones.
      Mockito.doAnswer(
              invocation -> {
                ops.sharedHdfsLoginSettingsCache.put(
                    sharedKey,
                    CompletableFuture.completedFuture(Optional.of(cachedSettings(current))));
                return invocation.callRealMethod();
              })
          .doCallRealMethod()
          .when(ops)
          .resolveHdfsLogin(any());
      Mockito.clearInvocations(ops);
      Assertions.assertNotNull(ops.getFileSystemWithCache(path, conf));
      // The retry takes the current settings from the cache instead of resolving them on the pool,
      // so both creations check the settings they were given.
      Mockito.verify(ops, Mockito.times(2))
          .createFileSystemIfLoginMatches(
              any(), any(), any(), Mockito.argThat(login -> login.configuration == null));
      Assertions.assertEquals(
          current,
          ops.sharedHdfsLoginSettingsCache.synchronous().getIfPresent(sharedKey).get().settings);
    }
  }

  @Test
  @Timeout(60)
  public void testConcurrentMissesShareOneLoginSettingsResolution() throws Exception {
    File resource = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/shared-site.xml");
    writePrincipal(resource, "svc-v1@EXAMPLE.COM");
    Map<String, String> conf =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            CONFIG_RESOURCES,
            resource.getAbsolutePath(),
            FILESYSTEM_CONNECTION_TIMEOUT_SECONDS,
            "30");
    FilesetCatalogOperations.ConfKey sharedKey =
        FilesetCatalogOperations.ConfKey.withoutIdentifier(conf);
    Path path = new Path("hdfs://localhost:8020/cache_key");
    CountDownLatch readV1 = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // The first miss reads svc-v1 from the XML and pauses right after loading the configuration.
      Mockito.doAnswer(
              invocation -> {
                Object hadoopConf = invocation.callRealMethod();
                readV1.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                return hadoopConf;
              })
          .doCallRealMethod()
          .when(ops)
          .loadHdfsConfiguration(any());
      try {
        Future<FileSystem> first = callers.submit(() -> ops.getFileSystemWithCache(path, conf));
        Assertions.assertTrue(readV1.await(10, TimeUnit.SECONDS));
        // A concurrent miss for the same configuration joins the in-flight AsyncCache entry
        // instead of starting a second read.
        AtomicReference<Thread> secondThread = new AtomicReference<>();
        Future<FileSystem> second =
            callers.submit(
                () -> {
                  secondThread.set(Thread.currentThread());
                  return ops.getFileSystemWithCache(path, conf);
                });
        // The joining caller waits only after the first caller's compute published the entry.
        awaitTimedWaiting(secondThread);
        Assertions.assertNotNull(ops.sharedHdfsLoginSettingsCache.getIfPresent(sharedKey));
        Assertions.assertEquals(1, ops.loginSettingsExecutor.getTaskCount());
        release.countDown();
        FileSystem firstFs = first.get(30, TimeUnit.SECONDS);
        FileSystem secondFs = second.get(30, TimeUnit.SECONDS);
        // Either caller may create the file system, which the other then joins.
        Assertions.assertSame(firstFs, secondFs);
        Assertions.assertEquals(1, ops.loginSettingsExecutor.getTaskCount());
        // The third lookup reuses the cached svc-v1 settings and filesystem without reading the
        // XML again.
        writePrincipal(resource, "svc-v2@EXAMPLE.COM");
        Assertions.assertSame(firstFs, ops.getFileSystemWithCache(path, conf));
        Assertions.assertEquals(
            "svc-v1@EXAMPLE.COM",
            ops.sharedHdfsLoginSettingsCache
                .synchronous()
                .getIfPresent(sharedKey)
                .get()
                .settings
                .get(KerberosConfig.PRINCIPAL_KEY));
      } finally {
        release.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testConcurrentMissesOfDifferentUsersIsolateConfigurations() throws Exception {
    File resource = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/shared-two-users-site.xml");
    writePrincipal(resource, "svc-v1@EXAMPLE.COM");
    Map<String, String> conf =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            CONFIG_RESOURCES,
            resource.getAbsolutePath(),
            FILESYSTEM_CONNECTION_TIMEOUT_SECONDS,
            "30");
    FilesetCatalogOperations.ConfKey sharedKey =
        FilesetCatalogOperations.ConfKey.withoutIdentifier(conf);
    Path path = new Path("hdfs://localhost:8020/cache_key");
    CountDownLatch readV1 = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      Mockito.doAnswer(
              invocation -> {
                Object hadoopConf = invocation.callRealMethod();
                readV1.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                return hadoopConf;
              })
          .doCallRealMethod()
          .when(ops)
          .loadHdfsConfiguration(any());
      try {
        UserPrincipal alice = new UserPrincipal("alice");
        UserPrincipal bob = new UserPrincipal("bob");
        Future<FileSystem> aliceFuture =
            callers.submit(
                () -> PrincipalUtils.doAs(alice, () -> ops.getFileSystemWithCache(path, conf)));
        Assertions.assertTrue(readV1.await(10, TimeUnit.SECONDS));
        AtomicReference<Thread> bobThread = new AtomicReference<>();
        Future<FileSystem> bobFuture =
            callers.submit(
                () -> {
                  bobThread.set(Thread.currentThread());
                  return PrincipalUtils.doAs(bob, () -> ops.getFileSystemWithCache(path, conf));
                });
        // Bob joins the in-flight resolution that Alice started, and waits only after Alice's
        // compute published the entry.
        awaitTimedWaiting(bobThread);
        Assertions.assertNotNull(ops.sharedHdfsLoginSettingsCache.getIfPresent(sharedKey));
        Assertions.assertEquals(1, ops.loginSettingsExecutor.getTaskCount());
        release.countDown();
        FileSystem aliceFs = aliceFuture.get(30, TimeUnit.SECONDS);
        FileSystem bobFs = bobFuture.get(30, TimeUnit.SECONDS);
        Assertions.assertNotSame(aliceFs, bobFs);
        ArgumentCaptor<Configuration> loginConfs = ArgumentCaptor.forClass(Configuration.class);
        Mockito.verify(ops, Mockito.times(2))
            .createFileSystem(any(), any(), any(), any(), any(), loginConfs.capture());
        List<Configuration> captured = loginConfs.getAllValues();
        Assertions.assertEquals(2, captured.size());
        Assertions.assertNotNull(captured.get(0));
        Assertions.assertNotNull(captured.get(1));
        // Each concurrent FileSystem creation gets its own Configuration instance.
        Assertions.assertNotSame(captured.get(0), captured.get(1));
        Assertions.assertEquals(
            "svc-v1@EXAMPLE.COM", captured.get(0).get(HADOOP_SECURITY_PRINCIPAL));
        Assertions.assertEquals(
            "svc-v1@EXAMPLE.COM", captured.get(1).get(HADOOP_SECURITY_PRINCIPAL));
        // Once for the shared in-flight lookup, once inside createFileSystemIfLoginMatches for the
        // second user whose cached HdfsLogin has no Configuration.
        Mockito.verify(ops, Mockito.times(2)).resolveHdfsLogin(any());
      } finally {
        release.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testTimedOutLoginSettingsResolutionDoesNotEvictActiveNewerResolution()
      throws Exception {
    File resource = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/active-newer-site.xml");
    writePrincipal(resource, "svc-v1@EXAMPLE.COM");
    Map<String, String> conf =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            CONFIG_RESOURCES,
            resource.getAbsolutePath(),
            FILESYSTEM_CONNECTION_TIMEOUT_SECONDS,
            "4");
    FilesetCatalogOperations.ConfKey sharedKey =
        FilesetCatalogOperations.ConfKey.withoutIdentifier(conf);
    Path path = new Path("hdfs://localhost:8020/cache_key");
    CountDownLatch readV1 = new CountDownLatch(1);
    CountDownLatch releaseV1 = new CountDownLatch(1);
    CountDownLatch readV2 = new CountDownLatch(1);
    CountDownLatch releaseV2 = new CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      Mockito.doAnswer(
              invocation -> {
                Object hadoopConf = invocation.callRealMethod();
                readV1.countDown();
                Uninterruptibles.awaitUninterruptibly(releaseV1);
                return hadoopConf;
              })
          .doAnswer(
              invocation -> {
                Object hadoopConf = invocation.callRealMethod();
                readV2.countDown();
                Uninterruptibles.awaitUninterruptibly(releaseV2);
                return hadoopConf;
              })
          .doCallRealMethod()
          .when(ops)
          .loadHdfsConfiguration(any());
      try {
        Future<GravitinoRuntimeException> first =
            callers.submit(
                () ->
                    Assertions.assertThrows(
                        GravitinoRuntimeException.class,
                        () -> ops.getFileSystemWithCache(path, conf)));
        Assertions.assertTrue(readV1.await(10, TimeUnit.SECONDS));
        Assertions.assertInstanceOf(
            TimeoutException.class, first.get(30, TimeUnit.SECONDS).getCause());
        // The timer thread may wake the caller before Caffeine removes the failed entry.
        awaitCondition(
            () -> ops.sharedHdfsLoginSettingsCache.asMap().isEmpty(),
            "the timed-out resolution stayed cached");

        writePrincipal(resource, "svc-v2@EXAMPLE.COM");
        // Start the newer v2 resolution and hold it active in the AsyncCache.
        Future<FileSystem> second = callers.submit(() -> ops.getFileSystemWithCache(path, conf));
        Assertions.assertTrue(readV2.await(10, TimeUnit.SECONDS));
        // The worker can start before the caller's compute publishes the entry.
        awaitCondition(
            () -> ops.sharedHdfsLoginSettingsCache.getIfPresent(sharedKey) != null,
            "the v2 resolution was never published");
        CompletableFuture<Optional<FilesetCatalogOperations.HdfsLogin>> activeV2 =
            ops.sharedHdfsLoginSettingsCache.getIfPresent(sharedKey);
        Assertions.assertNotNull(activeV2);

        // Let the timed-out v1 worker complete while activeV2 is still in flight.
        long completedBeforeRelease = ops.loginSettingsExecutor.getCompletedTaskCount();
        releaseV1.countDown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (ops.loginSettingsExecutor.getCompletedTaskCount() < completedBeforeRelease + 1) {
          Assertions.assertTrue(System.nanoTime() < deadline, "timed-out worker never finished");
          Thread.sleep(10);
        }
        // The timed-out TimedTask already failed, so activeV2 stays in place.
        Assertions.assertSame(activeV2, ops.sharedHdfsLoginSettingsCache.getIfPresent(sharedKey));

        releaseV2.countDown();
        FileSystem secondFs = second.get(30, TimeUnit.SECONDS);
        Assertions.assertSame(secondFs, ops.getFileSystemWithCache(path, conf));
        Assertions.assertEquals(
            "svc-v2@EXAMPLE.COM",
            ops.sharedHdfsLoginSettingsCache
                .synchronous()
                .getIfPresent(sharedKey)
                .get()
                .settings
                .get(KerberosConfig.PRINCIPAL_KEY));
      } finally {
        releaseV1.countDown();
        releaseV2.countDown();
        callers.shutdownNow();
      }
    }
  }

  private enum NewerLoginSettings {
    CACHED,
    EVICTED,
    EXPIRED
  }

  @ParameterizedTest
  @EnumSource(NewerLoginSettings.class)
  @Timeout(60)
  public void testTimedOutLoginSettingsResolutionDoesNotReplaceNewerOnes(
      NewerLoginSettings newerLoginSettings) throws Exception {
    File resource = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/racing-site.xml");
    writePrincipal(resource, "svc-v1@EXAMPLE.COM");
    Map<String, String> conf =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            CONFIG_RESOURCES,
            resource.getAbsolutePath(),
            FILESYSTEM_CONNECTION_TIMEOUT_SECONDS,
            "1");
    FilesetCatalogOperations.ConfKey sharedKey =
        FilesetCatalogOperations.ConfKey.withoutIdentifier(conf);
    Path path = new Path("hdfs://localhost:8020/cache_key");
    CountDownLatch readV1 = new CountDownLatch(1);
    CountDownLatch releaseV1 = new CountDownLatch(1);
    ExecutorService callers = Executors.newSingleThreadExecutor();
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // The first worker reads svc-v1 from the XML and pauses right after loading the
      // configuration, ignoring the timeout interrupt until released.
      Mockito.doAnswer(
              invocation -> {
                Object hadoopConf = invocation.callRealMethod();
                readV1.countDown();
                Uninterruptibles.awaitUninterruptibly(releaseV1);
                return hadoopConf;
              })
          .doCallRealMethod()
          .when(ops)
          .loadHdfsConfiguration(any());
      try {
        Future<GravitinoRuntimeException> first =
            callers.submit(
                () ->
                    Assertions.assertThrows(
                        GravitinoRuntimeException.class,
                        () -> ops.getFileSystemWithCache(path, conf)));
        Assertions.assertTrue(readV1.await(10, TimeUnit.SECONDS));
        GravitinoRuntimeException timeout = first.get(30, TimeUnit.SECONDS);
        Assertions.assertInstanceOf(TimeoutException.class, timeout.getCause());
        // The timer thread may wake the caller before Caffeine removes the failed entry.
        awaitCondition(
            () -> ops.sharedHdfsLoginSettingsCache.asMap().isEmpty(),
            "the timed-out resolution stayed cached");

        writePrincipal(resource, "svc-v2@EXAMPLE.COM");
        // The second lookup starts a fresh resolution, reads svc-v2, and caches it.
        FileSystem second = ops.getFileSystemWithCache(path, conf);
        if (newerLoginSettings == NewerLoginSettings.EVICTED) {
          Eviction<FilesetCatalogOperations.ConfKey, Optional<FilesetCatalogOperations.HdfsLogin>>
              eviction = ops.sharedHdfsLoginSettingsCache.synchronous().policy().eviction().get();
          long maximum = eviction.getMaximum();
          eviction.setMaximum(0);
          ops.sharedHdfsLoginSettingsCache.synchronous().cleanUp();
          eviction.setMaximum(maximum);
        } else if (newerLoginSettings == NewerLoginSettings.EXPIRED) {
          Expiration<FilesetCatalogOperations.ConfKey, Optional<FilesetCatalogOperations.HdfsLogin>>
              expiration =
                  ops.sharedHdfsLoginSettingsCache.synchronous().policy().expireAfterAccess().get();
          Duration expiresAfter = expiration.getExpiresAfter();
          expiration.setExpiresAfter(Duration.ZERO);
          ops.sharedHdfsLoginSettingsCache.synchronous().cleanUp();
          expiration.setExpiresAfter(expiresAfter);
        }
        if (newerLoginSettings != NewerLoginSettings.CACHED) {
          Assertions.assertNull(
              ops.sharedHdfsLoginSettingsCache.synchronous().getIfPresent(sharedKey));
        }

        // The second worker may count itself completed after its caller returned, so wait until
        // only the first worker is still running before reading the baseline.
        awaitCondition(
            () -> ops.loginSettingsExecutor.getActiveCount() == 1,
            "the second worker never finished");
        long completedBeforeRelease = ops.loginSettingsExecutor.getCompletedTaskCount();
        releaseV1.countDown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (ops.loginSettingsExecutor.getCompletedTaskCount() < completedBeforeRelease + 1) {
          Assertions.assertTrue(System.nanoTime() < deadline, "timed-out worker never finished");
          Thread.sleep(10);
        }
        if (newerLoginSettings == NewerLoginSettings.CACHED) {
          // Verify before calling getFileSystemWithCache so retry-once cannot mask an overwrite.
          Optional<FilesetCatalogOperations.HdfsLogin> cached =
              ops.sharedHdfsLoginSettingsCache.synchronous().getIfPresent(sharedKey);
          Assertions.assertNotNull(cached);
          Assertions.assertEquals(
              "svc-v2@EXAMPLE.COM", cached.get().settings.get(KerberosConfig.PRINCIPAL_KEY));
        } else {
          Assertions.assertNull(
              ops.sharedHdfsLoginSettingsCache.synchronous().getIfPresent(sharedKey));
        }
        Mockito.clearInvocations(ops);
        // The timed-out first worker did not put back svc-v1, so the next lookup gets svc-v2.
        Assertions.assertSame(second, ops.getFileSystemWithCache(path, conf));
        if (newerLoginSettings == NewerLoginSettings.CACHED) {
          Mockito.verify(ops, never()).resolveHdfsLogin(any());
        }
        Assertions.assertEquals(
            "svc-v2@EXAMPLE.COM",
            ops.sharedHdfsLoginSettingsCache
                .synchronous()
                .getIfPresent(sharedKey)
                .get()
                .settings
                .get(KerberosConfig.PRINCIPAL_KEY));
      } finally {
        releaseV1.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testInterruptedWaiterDoesNotCancelSharedLoginSettingsResolution() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> conf =
        withSetting(
            filesetConf("svc@EXAMPLE.COM", "1"), FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "30");
    FilesetCatalogOperations.ConfKey sharedKey =
        FilesetCatalogOperations.ConfKey.withoutIdentifier(conf);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      Mockito.doAnswer(
              invocation -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                return invocation.callRealMethod();
              })
          .when(ops)
          .resolveHdfsLogin(any());
      try {
        CountDownLatch firstLeft = new CountDownLatch(1);
        Future<FileSystem> first =
            callers.submit(
                () -> {
                  try {
                    return ops.getFileSystemWithCache(path, conf);
                  } finally {
                    firstLeft.countDown();
                  }
                });
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        AtomicReference<Thread> secondThread = new AtomicReference<>();
        Future<FileSystem> second =
            callers.submit(
                () -> {
                  secondThread.set(Thread.currentThread());
                  return ops.getFileSystemWithCache(path, conf);
                });
        // The joining caller waits only after the first caller's compute published the entry.
        awaitTimedWaiting(secondThread);
        CompletableFuture<Optional<FilesetCatalogOperations.HdfsLogin>> inFlight =
            ops.sharedHdfsLoginSettingsCache.getIfPresent(sharedKey);
        Assertions.assertNotNull(inFlight);
        // Cancelling the first caller interrupts only that caller; the shared task keeps running
        // for the second caller.
        first.cancel(true);
        Assertions.assertTrue(firstLeft.await(10, TimeUnit.SECONDS));
        Assertions.assertFalse(inFlight.isDone());
        Assertions.assertSame(inFlight, ops.sharedHdfsLoginSettingsCache.getIfPresent(sharedKey));
        release.countDown();
        Assertions.assertNotNull(second.get(30, TimeUnit.SECONDS));
        Assertions.assertNotNull(
            ops.sharedHdfsLoginSettingsCache.synchronous().getIfPresent(sharedKey));
        // The settings were resolved on the pool once, for both callers.
        Assertions.assertEquals(1, ops.loginSettingsExecutor.getTaskCount());
        // Once for the shared resolution, and once when the second caller, whose shared settings
        // carry no Configuration, checks them before it creates the file system.
        Mockito.verify(ops, Mockito.times(2)).resolveHdfsLogin(any());
      } finally {
        release.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testFileSystemCacheGivesALookupOneConnectionTimeout() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> conf =
        withSetting(
            filesetConf("svc@EXAMPLE.COM", "1"), FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "8");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // Resolving the settings takes half the timeout, and creating the file system takes more
      // than the other half, though less than a whole timeout.
      AtomicInteger resolutions = new AtomicInteger();
      Mockito.doAnswer(
              invocation -> {
                if (resolutions.getAndIncrement() == 0) {
                  Thread.sleep(4_000);
                }
                return invocation.callRealMethod();
              })
          .when(ops)
          .resolveHdfsLogin(any());
      Mockito.doAnswer(
              invocation -> {
                Thread.sleep(6_000);
                return Mockito.mock(FileSystem.class);
              })
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      startWorkers(ops);
      GravitinoRuntimeException e =
          Assertions.assertThrows(
              GravitinoRuntimeException.class, () -> ops.getFileSystemWithCache(path, conf));
      // Creating the file system timed out, with the time left after resolving the settings.
      Assertions.assertFalse(
          e.getMessage().contains("Failed to resolve the login settings"), e.getMessage());
      Assertions.assertTrue(
          Throwables.getCausalChain(e).stream().anyMatch(TimeoutException.class::isInstance));
    }
  }

  @Test
  @Timeout(60)
  public void testFileSystemCacheReportsItsOwnPathWhenSharedLoginSettingsFail() throws Exception {
    Path first = new Path("hdfs://localhost:8020/fileset_1");
    Path second = new Path("hdfs://localhost:8020/fileset_2");
    IllegalArgumentException failure = new IllegalArgumentException("bad principal");
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      Mockito.doAnswer(
              invocation -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                throw failure;
              })
          .when(ops)
          .resolveHdfsLogin(any());
      try {
        // The two filesets share the settings, and the second waits for the first to resolve them.
        Future<GravitinoRuntimeException> firstFailure =
            callers.submit(
                () ->
                    Assertions.assertThrows(
                        GravitinoRuntimeException.class,
                        () ->
                            ops.getFileSystemWithCache(
                                first,
                                withSetting(
                                    filesetConf("svc@A.COM", "1"),
                                    FILESYSTEM_CONNECTION_TIMEOUT_SECONDS,
                                    "30"))));
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        AtomicReference<Thread> secondCaller = new AtomicReference<>();
        Future<GravitinoRuntimeException> secondFailure =
            callers.submit(
                () -> {
                  secondCaller.set(Thread.currentThread());
                  return Assertions.assertThrows(
                      GravitinoRuntimeException.class,
                      () ->
                          ops.getFileSystemWithCache(
                              second,
                              withSetting(
                                  filesetConf("svc@A.COM", "2"),
                                  FILESYSTEM_CONNECTION_TIMEOUT_SECONDS,
                                  "30")));
                });
        awaitTimedWaiting(secondCaller);
        release.countDown();
        GravitinoRuntimeException e = secondFailure.get(10, TimeUnit.SECONDS);
        GravitinoRuntimeException other = firstFailure.get(10, TimeUnit.SECONDS);
        // The second fileset resolves them once more with its own configuration.
        Mockito.verify(ops, Mockito.times(2)).resolveHdfsLogin(any());
        Assertions.assertTrue(e.getMessage().contains(second.toString()), e.getMessage());
        Assertions.assertFalse(e.getMessage().contains(first.toString()), e.getMessage());
        Assertions.assertSame(failure, e.getCause());
        Assertions.assertTrue(other.getMessage().contains(first.toString()), other.getMessage());
        Assertions.assertNotSame(e, other);
      } finally {
        release.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testFileSystemCacheCreatesItsOwnFileSystemWhenAJoinedCreationFails()
      throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "joined_failure");
    FileSystem created = Mockito.mock(FileSystem.class);
    AtomicInteger creations = new AtomicInteger();
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // The first creation fails, as with a transient error, or a property that the key leaves out.
      Mockito.doAnswer(
              invocation -> {
                if (creations.getAndIncrement() > 0) {
                  return created;
                }
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                throw new IOException("Connection refused");
              })
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      try {
        Future<FileSystem> first =
            callers.submit(
                () ->
                    ops.getFileSystemWithCache(
                        path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "10")));
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        AtomicReference<Thread> secondCaller = new AtomicReference<>();
        Future<FileSystem> second =
            callers.submit(
                () -> {
                  secondCaller.set(Thread.currentThread());
                  return ops.getFileSystemWithCache(
                      path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "10"));
                });
        awaitTimedWaiting(secondCaller);
        release.countDown();
        // The lookup that joined the failed creation creates the file system itself, as each
        // lookup did before.
        Assertions.assertSame(created, second.get(10, TimeUnit.SECONDS));
        ExecutionException e =
            Assertions.assertThrows(
                ExecutionException.class, () -> first.get(10, TimeUnit.SECONDS));
        Assertions.assertTrue(
            Throwables.getCausalChain(e).stream()
                .anyMatch(t -> "Connection refused".equals(t.getMessage())));
        Mockito.verify(ops, Mockito.times(2))
            .createFileSystem(any(), any(), any(), any(), any(), any());
      } finally {
        release.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testRetryingLookupKeepsTheEntryOfALaterLoad() throws Exception {
    List<String> removed = new CopyOnWriteArrayList<>();
    AsyncCache<String, String> cache =
        Caffeine.newBuilder()
            .executor(Runnable::run)
            .removalListener((key, value, cause) -> removed.add(value + ":" + cause))
            .buildAsync();
    List<CompletableFuture<String>> loads = new CopyOnWriteArrayList<>();
    BiFunction<String, Executor, CompletableFuture<String>> load =
        (key, executor) -> {
          CompletableFuture<String> future = new CompletableFuture<>();
          loads.add(future);
          return future;
        };
    CompletableFuture<String> failing = cache.get("key", load);
    // The cache itself waits for each entry it holds.
    int cacheDependents = failing.getNumberOfDependents();
    long lookupDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    ExecutorService caller = Executors.newSingleThreadExecutor();
    try {
      Future<String> lookup =
          caller.submit(
              () ->
                  FilesetCatalogOperations.TimedTask.awaitEntry(
                      cache, "key", load, () -> lookupDeadline));
      awaitDependents(failing, cacheDependents + 1);
      // The configuration changed, and another lookup started a new load before the first failed.
      cache.synchronous().invalidate("key");
      CompletableFuture<String> later = cache.get("key", load);
      failing.completeExceptionally(new TimeoutException());
      // The waiting lookup retries and joins the later load rather than replacing it.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (later.getNumberOfDependents() <= cacheDependents && loads.size() == 2) {
        Assertions.assertTrue(System.nanoTime() < deadline, "the lookup never retried");
        Thread.sleep(10);
      }
      loads.forEach(future -> future.complete(future == later ? "later" : "replaced"));
      Assertions.assertEquals("later", lookup.get(10, TimeUnit.SECONDS));
      Assertions.assertEquals(2, loads.size());
      Assertions.assertEquals("later", cache.synchronous().getIfPresent("key"));
      // For the file system cache, a removed value is closed while its caller uses it.
      Assertions.assertEquals(Collections.emptyList(), removed);
    } finally {
      loads.forEach(future -> future.complete("released"));
      caller.shutdownNow();
    }
  }

  @Test
  @Timeout(60)
  public void testRetryingLookupLoadsItselfAfterEveryJoinedLoadFails() throws Exception {
    AsyncCache<String, String> cache = Caffeine.newBuilder().executor(Runnable::run).buildAsync();
    List<CompletableFuture<String>> loads = new CopyOnWriteArrayList<>();
    BiFunction<String, Executor, CompletableFuture<String>> load =
        (key, executor) -> {
          CompletableFuture<String> future = new CompletableFuture<>();
          loads.add(future);
          return future;
        };
    CompletableFuture<String> joined = cache.get("key", load);
    // The cache itself waits for each entry it holds.
    int cacheDependents = joined.getNumberOfDependents();
    long lookupDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    ExecutorService caller = Executors.newSingleThreadExecutor();
    try {
      Future<String> lookup =
          caller.submit(
              () ->
                  FilesetCatalogOperations.TimedTask.awaitEntry(
                      cache, "key", load, () -> lookupDeadline));
      // Three loads that other lookups started fail one after the other while the lookup waits.
      for (int i = 0; i < 2; i++) {
        awaitDependents(joined, cacheDependents + 1);
        cache.synchronous().invalidate("key");
        CompletableFuture<String> next = cache.get("key", load);
        joined.completeExceptionally(new IOException("Connection refused"));
        joined = next;
      }
      awaitDependents(joined, cacheDependents + 1);
      joined.completeExceptionally(new IOException("Connection refused"));
      // Then the lookup loads with its own configuration.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (loads.size() < 4) {
        Assertions.assertTrue(System.nanoTime() < deadline, "the lookup never loaded itself");
        Thread.sleep(10);
      }
      loads.get(3).complete("own");
      Assertions.assertEquals("own", lookup.get(10, TimeUnit.SECONDS));
      Assertions.assertEquals(4, loads.size());
    } finally {
      loads.forEach(future -> future.complete("released"));
      caller.shutdownNow();
    }
  }

  @Test
  @Timeout(60)
  public void testFileSystemCacheResolvesSharedLoginSettingsAgainWhenTheirLookupGivesUp()
      throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> first =
        withSetting(filesetConf("svc@A.COM", "1"), FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "6");
    Map<String, String> second =
        withSetting(filesetConf("svc@A.COM", "2"), FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "6");
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      AtomicInteger resolutions = new AtomicInteger();
      Mockito.doAnswer(
              invocation -> {
                if (resolutions.getAndIncrement() == 0) {
                  started.countDown();
                  Uninterruptibles.awaitUninterruptibly(release);
                }
                return invocation.callRealMethod();
              })
          .when(ops)
          .resolveHdfsLogin(any());
      startWorkers(ops);
      try {
        Future<FileSystem> firstLookup =
            callers.submit(() -> ops.getFileSystemWithCache(path, first));
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        // The second fileset waits for the settings that the first one is resolving, and has time
        // left when the first one gives up. The sleep spends part of the first lookup's timeout.
        Thread.sleep(3_000);
        CompletableFuture<Optional<FilesetCatalogOperations.HdfsLogin>> resolving =
            ops.sharedHdfsLoginSettingsCache.getIfPresent(
                FilesetCatalogOperations.ConfKey.withoutIdentifier(first));
        // Unless the runner was too slow, the second lookup waits for the settings still being
        // resolved.
        Assumptions.assumeTrue(
            resolving != null && !resolving.isDone(), "the first lookup gave up before");
        int waiting = resolving.getNumberOfDependents();
        Future<FileSystem> secondLookup =
            callers.submit(() -> ops.getFileSystemWithCache(path, second));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (resolving.getNumberOfDependents() <= waiting) {
          // Read first: once the settings are resolved, the second lookup finishes too.
          boolean secondDone = secondLookup.isDone();
          Assumptions.assumeFalse(resolving.isDone(), "the first lookup gave up before");
          Assertions.assertFalse(
              secondDone, "the second lookup did not wait for the settings being resolved");
          Assertions.assertTrue(System.nanoTime() < deadline, "the second lookup never waited");
          Thread.sleep(10);
        }
        Assertions.assertNotNull(secondLookup.get(10, TimeUnit.SECONDS));
        ExecutionException e =
            Assertions.assertThrows(
                ExecutionException.class, () -> firstLookup.get(10, TimeUnit.SECONDS));
        Assertions.assertTrue(
            e.getCause().getMessage().contains("Failed to resolve the login settings"),
            e.getCause().getMessage());
      } finally {
        release.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testInterruptedLookupLeavesTheSharedLoginSettingsToTheOthers() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService callers = Executors.newSingleThreadExecutor();
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      AtomicInteger resolutions = new AtomicInteger();
      Mockito.doAnswer(
              invocation -> {
                if (resolutions.getAndIncrement() == 0) {
                  started.countDown();
                  Uninterruptibles.awaitUninterruptibly(release);
                }
                return invocation.callRealMethod();
              })
          .when(ops)
          .resolveHdfsLogin(any());
      AtomicReference<Throwable> failure = new AtomicReference<>();
      try {
        Future<FileSystem> firstLookup =
            callers.submit(() -> ops.getFileSystemWithCache(path, filesetConf("svc@A.COM", "1")));
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        // The second fileset waits for the same settings and is interrupted.
        AtomicReference<Thread> second = new AtomicReference<>();
        second.set(
            new Thread(
                () -> {
                  try {
                    ops.getFileSystemWithCache(path, filesetConf("svc@A.COM", "2"));
                  } catch (Throwable t) {
                    failure.set(t);
                  }
                }));
        second.get().start();
        awaitTimedWaiting(second);
        second.get().interrupt();
        second.get().join(10_000);
        Assertions.assertFalse(
            second.get().isAlive(), "the caller kept waiting after the interrupt");
        Assertions.assertNotNull(failure.get(), "the caller returned without an exception");
        Assertions.assertInstanceOf(
            InterruptedException.class, Throwables.getRootCause(failure.get()));

        release.countDown();
        FileSystem firstFs = firstLookup.get(10, TimeUnit.SECONDS);
        Assertions.assertNotNull(firstFs);
        // A third fileset of the same settings finds them cached: the interrupted caller left the
        // entry in place.
        Assertions.assertSame(
            firstFs, ops.getFileSystemWithCache(path, filesetConf("svc@A.COM", "3")));
        // Only for the shared settings: the lookup that resolved them logs in with the
        // configuration it resolved them from.
        Mockito.verify(ops, Mockito.times(1)).resolveHdfsLogin(any());
      } finally {
        release.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testFileSystemCacheResolvesLoginSettingsBesideAHangingResolution() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> base =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY, "kerberos", HADOOP_SECURITY_PRINCIPAL, "svc@A.COM");
    Map<String, String> hanging = withSetting(base, FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "10");
    // Another configuration with the same hash code, which the settings cache keeps in the same
    // bucket. Its lookup would wait 10 seconds behind the hanging one.
    int padding =
        (FILESYSTEM_CONNECTION_TIMEOUT_SECONDS.hashCode() ^ "10".hashCode())
            - (FILESYSTEM_CONNECTION_TIMEOUT_SECONDS.hashCode() ^ "4".hashCode());
    Map<String, String> waiting =
        withSetting(
            withSetting(base, FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "4"),
            "padding",
            withHashCode("padding".hashCode() ^ padding));
    Assertions.assertEquals(
        FilesetCatalogOperations.ConfKey.withoutIdentifier(hanging).hashCode(),
        FilesetCatalogOperations.ConfKey.withoutIdentifier(waiting).hashCode());
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService caller = Executors.newSingleThreadExecutor();
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      AtomicInteger resolutions = new AtomicInteger();
      Mockito.doAnswer(
              invocation -> {
                if (resolutions.getAndIncrement() == 0) {
                  started.countDown();
                  Uninterruptibles.awaitUninterruptibly(release);
                }
                return invocation.callRealMethod();
              })
          .when(ops)
          .resolveHdfsLogin(any());
      try {
        caller.submit(() -> ops.getFileSystemWithCache(path, hanging));
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        long start = System.nanoTime();
        Assertions.assertNotNull(ops.getFileSystemWithCache(path, waiting));
        long waitedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        Assertions.assertTrue(waitedMillis < 5_000, "waited " + waitedMillis + " ms");
      } finally {
        release.countDown();
        caller.shutdownNow();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Timeout(60)
  public void testClosingTheCatalogDoesNotWaitForATaskBlockedInARead(boolean creating)
      throws Exception {
    ReadingChannel channel = new ReadingChannel();
    AtomicReference<Thread> worker = new AtomicReference<>();
    AtomicReference<ClassLoader> loader = new AtomicReference<>();
    Path path = new Path("hdfs://localhost:8020/cache_key");
    ExecutorService caller = Executors.newSingleThreadExecutor();
    FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER);
    try {
      if (creating) {
        // Like a file system provider reading through a FileChannel on a mount that does not
        // answer.
        Mockito.doAnswer(
                invocation -> {
                  runWithALoaderOfItsOwn(worker, loader);
                  return channel.read();
                })
            .when(ops)
            .createFileSystem(any(), any(), any(), any(), any(), any());
      } else {
        // Like a read through a FileChannel on a mount that does not answer, while resolving the
        // login settings.
        AtomicInteger resolutions = new AtomicInteger();
        Mockito.doAnswer(
                invocation -> {
                  if (resolutions.getAndIncrement() == 0) {
                    runWithALoaderOfItsOwn(worker, loader);
                    channel.read();
                  }
                  return invocation.callRealMethod();
                })
            .when(ops)
            .resolveHdfsLogin(any());
      }
      caller.submit(
          () ->
              ops.getFileSystemWithCache(
                  path,
                  withSetting(
                      filesetConf("svc@A.COM", "1"), FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "60")));
      Assertions.assertTrue(channel.reading.await(10, TimeUnit.SECONDS));
      CompletableFuture.runAsync(
              () -> {
                try {
                  ops.close();
                } catch (IOException e) {
                  throw new UncheckedIOException(e);
                }
              })
          .get(5, TimeUnit.SECONDS);
      // The task is interrupted on a thread of its own, which waits for the read, without holding
      // the lock of the pool.
      Assertions.assertTrue(channel.closing.await(10, TimeUnit.SECONDS));
      Assertions.assertEquals(
          "gravitino-fileset-close-interrupter", channel.closer.get().getName());
      assertNotStoppedWithTheCatalog(channel.closer.get());
      ThreadPoolExecutor pool = creating ? ops.fileSystemExecutor : ops.loginSettingsExecutor;
      Assertions.assertDoesNotThrow(
          () -> CompletableFuture.supplyAsync(pool::getPoolSize).get(5, TimeUnit.SECONDS),
          "the lock of the pool is held while the task is interrupted");
      // Its context class loader, which the class loader cleaner looks for, is now a child of the
      // one it ran with.
      ClassLoader released = worker.get().getContextClassLoader();
      Assertions.assertNotSame(loader.get(), released);
      Assertions.assertSame(loader.get(), released.getParent());
    } finally {
      channel.release.countDown();
      caller.shutdownNow();
      ops.close();
    }
  }

  @Test
  @Timeout(60)
  public void testTaskTimedOutByTheTimerIsInterruptedOnAThreadOfItsOwn() throws Exception {
    ReadingChannel channel = new ReadingChannel();
    ThreadPoolExecutor pool =
        new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
    ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1);
    // Started before the deadline is set, so that the task runs before it on a slow runner.
    pool.prestartAllCoreThreads();
    try {
      // Nobody waits for the task, so the timer fails it.
      FilesetCatalogOperations.TimedTask.start(
          pool,
          timer,
          Runnable::run,
          channel::read,
          System.nanoTime() + TimeUnit.SECONDS.toNanos(3));
      Assertions.assertTrue(channel.reading.await(10, TimeUnit.SECONDS));
      Assertions.assertTrue(channel.closing.await(10, TimeUnit.SECONDS));
      Assertions.assertEquals("gravitino-fileset-task-canceller", channel.closer.get().getName());
      assertNotStoppedWithTheCatalog(channel.closer.get());
      // The timer is not held by the interrupt.
      timer.schedule(() -> null, 10, TimeUnit.MILLISECONDS).get(10, TimeUnit.SECONDS);
    } finally {
      channel.release.countDown();
      pool.shutdownNow();
      timer.shutdownNow();
    }
  }

  @Test
  @Timeout(60)
  public void testLookupThatTimesOutReturnsWhileItsTaskIsInterrupted() throws Exception {
    ReadingChannel channel = new ReadingChannel();
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      Mockito.doAnswer(invocation -> channel.read())
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      startWorkers(ops);
      ExecutorService caller = Executors.newSingleThreadExecutor();
      try {
        Future<FileSystem> lookup =
            caller.submit(
                () ->
                    ops.getFileSystemWithCache(
                        new Path(TEST_ROOT_PATH, "reading"),
                        ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "3")));
        // The lookup returns at its deadline, while the interrupt of its task still waits.
        ExecutionException e =
            Assertions.assertThrows(
                ExecutionException.class, () -> lookup.get(10, TimeUnit.SECONDS));
        Assertions.assertInstanceOf(GravitinoRuntimeException.class, e.getCause());
        Assertions.assertTrue(channel.closing.await(10, TimeUnit.SECONDS));
        Assertions.assertEquals("gravitino-fileset-task-canceller", channel.closer.get().getName());
      } finally {
        channel.release.countDown();
        caller.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testFileSystemCacheCreatesAgainWhenAnInterruptedLookupsCreationHangs()
      throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "interrupted_and_hanging");
    FileSystem late = Mockito.mock(FileSystem.class);
    FileSystem created = Mockito.mock(FileSystem.class);
    AtomicInteger creations = new AtomicInteger();
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // Like a Kerberos login that ignores interrupts and hangs.
      Mockito.doAnswer(
              invocation -> {
                if (creations.getAndIncrement() > 0) {
                  return created;
                }
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                return late;
              })
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      AtomicReference<Throwable> failure = new AtomicReference<>();
      Thread first =
          new Thread(
              () -> {
                try {
                  ops.getFileSystemWithCache(
                      path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "3"));
                } catch (Throwable t) {
                  failure.set(t);
                }
              });
      startWorkers(ops);
      try {
        first.start();
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        first.interrupt();
        first.join(10_000);
        Assertions.assertNotNull(failure.get(), "the caller returned without an exception");
        Assertions.assertInstanceOf(
            InterruptedException.class, Throwables.getRootCause(failure.get()));
        // The creation still fails at the deadline of the lookup that started it, so a later
        // lookup creates the file system itself instead of waiting for the hanging one.
        long start = System.nanoTime();
        Assertions.assertSame(
            created,
            ops.getFileSystemWithCache(
                path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "10")));
        long waitedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        Assertions.assertTrue(waitedMillis < 8_000, "waited " + waitedMillis + " ms");
      } finally {
        release.countDown();
      }
      Mockito.verify(late, Mockito.timeout(10_000)).close();
      Mockito.verify(created, never()).close();
    }
  }

  /**
   * A channel whose read blocks until released. An interrupt closes it on the interrupting thread,
   * which then waits for the read, as for a file on a mount that does not answer.
   */
  private static final class ReadingChannel extends AbstractInterruptibleChannel {
    private final CountDownLatch reading = new CountDownLatch(1);
    private final CountDownLatch closing = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final AtomicReference<Thread> closer = new AtomicReference<>();

    FileSystem read() throws IOException {
      begin();
      try {
        reading.countDown();
        Uninterruptibles.awaitUninterruptibly(release);
        return null;
      } finally {
        end(false);
      }
    }

    @Override
    protected void implCloseChannel() {
      closer.set(Thread.currentThread());
      closing.countDown();
      Uninterruptibles.awaitUninterruptibly(release);
    }
  }

  // The class loader cleaner interrupts and waits for, when the class loader of the catalog is
  // released, each thread that it matches; here the catalog classes are those of the test.
  private static void assertNotStoppedWithTheCatalog(Thread thread) throws Exception {
    Method matches =
        Class.forName("org.apache.gravitino.utils.ClassLoaderResourceCleanerUtils")
            .getDeclaredMethod("runningWithClassLoader", Thread.class, ClassLoader.class);
    matches.setAccessible(true);
    Assertions.assertFalse(
        (boolean) matches.invoke(null, thread, FilesetCatalogOperations.class.getClassLoader()),
        thread + " runs with the class loader of the catalog");
  }

  // Gives the current thread a context class loader that no other thread has, as the catalog's.
  private static void runWithALoaderOfItsOwn(
      AtomicReference<Thread> worker, AtomicReference<ClassLoader> loader) {
    Thread current = Thread.currentThread();
    ClassLoader own = new ClassLoader(current.getContextClassLoader()) {};
    current.setContextClassLoader(own);
    worker.set(current);
    loader.set(own);
  }

  // Starts the pool threads before a lookup with a short timeout, so that its tasks do not wait
  // for new threads past its deadline on a slow runner.
  private static void startWorkers(FilesetCatalogOperations ops) {
    ops.fileSystemExecutor.prestartAllCoreThreads();
    ops.loginSettingsExecutor.prestartAllCoreThreads();
  }

  // Waits until the future has the given number of dependents, as when a thread waits for it.
  private static void awaitDependents(CompletableFuture<?> future, int dependents)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (future.getNumberOfDependents() < dependents) {
      Assertions.assertTrue(System.nanoTime() < deadline, "nothing waited for the future");
      Thread.sleep(10);
    }
  }

  // Waits until the thread waits with a timeout, as a lookup does for an entry being loaded.
  private static void awaitTimedWaiting(AtomicReference<Thread> thread)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (thread.get() == null || thread.get().getState() != Thread.State.TIMED_WAITING) {
      Assertions.assertTrue(System.nanoTime() < deadline, "the lookup never waited");
      Thread.sleep(10);
    }
  }

  // Waits until the condition holds, as for what another thread does after it wakes the caller.
  private static void awaitCondition(BooleanSupplier condition, String message)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean()) {
      Assertions.assertTrue(System.nanoTime() < deadline, message);
      Thread.sleep(10);
    }
  }

  // A configuration whose config.resources file sets the given principal with a variable, so its
  // login settings are cached per configuration.
  private static Map<String, String> expandingLoginConf(File resource, String principal)
      throws IOException {
    writePrincipal(resource, principal);
    return ImmutableMap.of(
        AuthenticationConfig.AUTH_TYPE_KEY,
        "kerberos",
        CONFIG_RESOURCES,
        resource.getAbsolutePath(),
        StringIdentifier.ID_KEY,
        "1");
  }

  // A string whose hash code is the given one.
  private static String withHashCode(int hashCode) {
    // The hash code of 'A' + d[0], ..., 'A' + d[6] is that of "AAAAAAA" plus the sum of
    // d[i] * 31^(6 - i), so d holds the digits of the difference in base 31.
    long rest = Integer.toUnsignedLong(hashCode - "AAAAAAA".hashCode());
    char[] chars = new char[7];
    for (int i = 6; i >= 0; i--) {
      chars[i] = (char) ('A' + rest % 31);
      rest /= 31;
    }
    return new String(chars);
  }

  @Test
  public void testConfKeyIgnoresOnlyTheFilesetIdentifier() {
    Map<String, String> none = ImmutableMap.of("k", "v");
    Map<String, String> one = withSetting(none, StringIdentifier.ID_KEY, "1");
    Map<String, String> two = withSetting(none, StringIdentifier.ID_KEY, "2");
    Map<String, String> nullIdentifier = new HashMap<>(none);
    nullIdentifier.put(StringIdentifier.ID_KEY, null);
    // The empty string has hash code 0, so its entry with a null value adds nothing to the hash.
    Map<String, String> extraKey = new HashMap<>(none);
    extraKey.put("", null);

    for (Map<String, String> other : Arrays.asList(two, none, nullIdentifier)) {
      assertKeysEqual(
          FilesetCatalogOperations.ConfKey.withoutIdentifier(one),
          FilesetCatalogOperations.ConfKey.withoutIdentifier(other));
      assertKeysDiffer(
          FilesetCatalogOperations.ConfKey.of(one), FilesetCatalogOperations.ConfKey.of(other));
    }
    // Same hash code, but the identifier is the only key that is ignored.
    Assertions.assertEquals(
        FilesetCatalogOperations.ConfKey.withoutIdentifier(one).hashCode(),
        FilesetCatalogOperations.ConfKey.withoutIdentifier(extraKey).hashCode());
    assertKeysDiffer(
        FilesetCatalogOperations.ConfKey.withoutIdentifier(one),
        FilesetCatalogOperations.ConfKey.withoutIdentifier(extraKey));

    // A key is never equal to one that ignores the identifier, even without an identifier.
    for (Map<String, String> conf : Arrays.asList(none, one)) {
      assertKeysDiffer(
          FilesetCatalogOperations.ConfKey.of(conf),
          FilesetCatalogOperations.ConfKey.withoutIdentifier(conf));
    }

    // A copy is equal, with the same hash code.
    for (FilesetCatalogOperations.ConfKey key :
        Arrays.asList(
            FilesetCatalogOperations.ConfKey.of(one),
            FilesetCatalogOperations.ConfKey.withoutIdentifier(one))) {
      assertKeysEqual(key, key.copy());
    }
    assertKeysEqual(
        FilesetCatalogOperations.ConfKey.withoutIdentifier(one).copy(),
        FilesetCatalogOperations.ConfKey.withoutIdentifier(two));
  }

  @Test
  public void testConfKeyComparesValuesOfMapsWithEqualHashCodes() {
    // A null value under "x" and another value under "y" give both maps the same hash code.
    Map<String, String> nullValue = new HashMap<>(ImmutableMap.of("k", "v"));
    nullValue.put("x", null);
    Map<String, String> missingKey =
        ImmutableMap.of("k", "v", "y", withHashCode("y".hashCode() ^ "x".hashCode()));
    Assertions.assertEquals(nullValue.hashCode(), missingKey.hashCode());
    // Same keys and the same hash code, different values.
    Map<String, String> value = ImmutableMap.of("k", "v", "a", "value");
    Map<String, String> otherValue =
        ImmutableMap.of("k", "v", "a", withHashCode("value".hashCode()));
    Assertions.assertNotEquals("value", otherValue.get("a"));

    List<List<Map<String, String>>> pairs =
        Arrays.asList(Arrays.asList(nullValue, missingKey), Arrays.asList(value, otherValue));
    List<Function<Map<String, String>, FilesetCatalogOperations.ConfKey>> keys =
        Arrays.asList(
            FilesetCatalogOperations.ConfKey::of,
            FilesetCatalogOperations.ConfKey::withoutIdentifier);
    for (List<Map<String, String>> pair : pairs) {
      for (Function<Map<String, String>, FilesetCatalogOperations.ConfKey> key : keys) {
        FilesetCatalogOperations.ConfKey first = key.apply(pair.get(0));
        FilesetCatalogOperations.ConfKey second = key.apply(pair.get(1));
        Assertions.assertEquals(first.hashCode(), second.hashCode());
        assertKeysDiffer(first, second);
      }
    }
  }

  private static void assertKeysEqual(
      FilesetCatalogOperations.ConfKey a, FilesetCatalogOperations.ConfKey b) {
    Assertions.assertEquals(a, b);
    Assertions.assertEquals(b, a);
    Assertions.assertEquals(a.hashCode(), b.hashCode());
  }

  private static void assertKeysDiffer(
      FilesetCatalogOperations.ConfKey a, FilesetCatalogOperations.ConfKey b) {
    Assertions.assertNotEquals(a, b);
    Assertions.assertNotEquals(b, a);
  }

  @Test
  public void testClosingTheCatalogDropsLoginSettingsOfConfigurationsThatExpandVariables()
      throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> conf =
        expandingLoginConf(
            new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/expanding-close-site.xml"),
            "svc-${user.name}@A.COM");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      FileSystem fs = ops.getFileSystemWithCache(path, conf);
      // The lookup that resolved the settings logs in with them; the next one caches them for
      // its configuration.
      Assertions.assertTrue(ops.hdfsLoginSettingsCache.asMap().isEmpty());
      Assertions.assertSame(fs, ops.getFileSystemWithCache(path, conf));
      Assertions.assertFalse(ops.hdfsLoginSettingsCache.asMap().isEmpty());
      // The shared entry only tells that the settings expand variables.
      Assertions.assertEquals(
          Optional.empty(),
          ops.sharedHdfsLoginSettingsCache
              .synchronous()
              .getIfPresent(FilesetCatalogOperations.ConfKey.withoutIdentifier(conf)));
      ops.close();
      Assertions.assertTrue(ops.sharedHdfsLoginSettingsCache.asMap().isEmpty());
      Assertions.assertTrue(ops.hdfsLoginSettingsCache.asMap().isEmpty());
    }
  }

  @Test
  public void testFileSystemCacheResolvesStaleLoginSettingsOfAConfigurationAgain()
      throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    File resource = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/expanding-stale-site.xml");
    Map<String, String> conf = expandingLoginConf(resource, "svc-v1-${user.name}@A.COM");
    FilesetCatalogOperations.ConfKey key = FilesetCatalogOperations.ConfKey.of(conf);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      ops.getFileSystemWithCache(path, conf);
      ops.getFileSystemWithCache(path, conf);
      Assertions.assertTrue(
          ops.hdfsLoginSettingsCache
              .synchronous()
              .getIfPresent(key)
              .settings
              .get(KerberosConfig.PRINCIPAL_KEY)
              .startsWith("svc-v1-"));
      writePrincipal(resource, "svc-v2-${user.name}@A.COM");
      // As if the file system expired, so the next lookup creates one with the cached settings,
      // which no longer match the config.resources file.
      ops.fileSystemCache.synchronous().invalidateAll();
      Mockito.clearInvocations(ops);
      Assertions.assertNotNull(ops.getFileSystemWithCache(path, conf));
      ArgumentCaptor<Configuration> loginConf = ArgumentCaptor.forClass(Configuration.class);
      Mockito.verify(ops, Mockito.times(1))
          .createFileSystem(any(), any(), any(), any(), any(), loginConf.capture());
      Assertions.assertTrue(
          loginConf.getValue().get(HADOOP_SECURITY_PRINCIPAL).startsWith("svc-v2-"),
          loginConf.getValue().get(HADOOP_SECURITY_PRINCIPAL));
      Assertions.assertTrue(
          ops.hdfsLoginSettingsCache
              .synchronous()
              .getIfPresent(key)
              .settings
              .get(KerberosConfig.PRINCIPAL_KEY)
              .startsWith("svc-v2-"));
    }
  }

  @Test
  public void testClosingTheCatalogDropsLoginSettingsWhenClosingAFileSystemThrowsAnError()
      throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> conf =
        expandingLoginConf(
            new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/expanding-error-site.xml"),
            "svc-${user.name}@A.COM");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      FileSystem fs = Mockito.mock(FileSystem.class);
      LinkageError error = new LinkageError("close failed");
      // Only the first close fails, not the one of the try.
      Mockito.doThrow(error).doNothing().when(fs).close();
      doReturn(fs).when(ops).createFileSystem(any(), any(), any(), any(), any(), any());
      // Twice, so that both levels of login settings are cached.
      ops.getFileSystemWithCache(path, conf);
      ops.getFileSystemWithCache(path, conf);
      Assertions.assertFalse(ops.sharedHdfsLoginSettingsCache.asMap().isEmpty());
      Assertions.assertFalse(ops.hdfsLoginSettingsCache.asMap().isEmpty());
      Assertions.assertSame(error, Assertions.assertThrows(LinkageError.class, ops::close));
      Assertions.assertTrue(ops.sharedHdfsLoginSettingsCache.asMap().isEmpty());
      Assertions.assertTrue(ops.hdfsLoginSettingsCache.asMap().isEmpty());
    }
  }

  @Test
  @Timeout(60)
  public void testClosingTheCatalogFailsAnInFlightTaskWithoutInterruptingItAgain()
      throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> conf =
        withSetting(filesetConf("svc@A.COM", "1"), FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "30");
    // Each thread that interrupts the resolution waits in the read until it is released, so a
    // canceller started for the task is still alive below.
    ReadingChannel channel = new ReadingChannel();
    ExecutorService callers = Executors.newSingleThreadExecutor();
    FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER);
    try {
      AtomicInteger resolutions = new AtomicInteger();
      Mockito.doAnswer(
              invocation -> {
                if (resolutions.getAndIncrement() == 0) {
                  channel.read();
                }
                return invocation.callRealMethod();
              })
          .when(ops)
          .resolveHdfsLogin(any());
      Future<GravitinoRuntimeException> lookup =
          callers.submit(
              () ->
                  Assertions.assertThrows(
                      GravitinoRuntimeException.class,
                      () -> ops.getFileSystemWithCache(path, conf)));
      Assertions.assertTrue(channel.reading.await(10, TimeUnit.SECONDS));
      FilesetCatalogOperations.ConfKey sharedKey =
          FilesetCatalogOperations.ConfKey.withoutIdentifier(conf);
      // The worker can start before the caller's compute publishes the entry.
      awaitCondition(
          () -> ops.sharedHdfsLoginSettingsCache.getIfPresent(sharedKey) != null,
          "the resolution was never published");
      CompletableFuture<Optional<FilesetCatalogOperations.HdfsLogin>> inFlight =
          ops.sharedHdfsLoginSettingsCache.getIfPresent(sharedKey);
      Assertions.assertNotNull(inFlight);
      Set<Thread> cancellersBefore = liveThreadsNamed("gravitino-fileset-task-canceller");
      ops.close();
      // Completed with null, which Caffeine removes without a log, and failed for its waiters.
      Assertions.assertTrue(inFlight.isDone());
      Assertions.assertFalse(inFlight.isCompletedExceptionally());
      Assertions.assertNull(inFlight.getNow(null));
      GravitinoRuntimeException e = lookup.get(10, TimeUnit.SECONDS);
      Assertions.assertTrue(e.getMessage().contains("catalog is closed"), e.getMessage());
      Assertions.assertTrue(
          Throwables.getCausalChain(e).stream()
              .anyMatch(RejectedExecutionException.class::isInstance));
      // close() interrupts the running worker itself, so the task starts no canceller.
      Assertions.assertTrue(channel.closing.await(10, TimeUnit.SECONDS));
      Assertions.assertEquals(
          "gravitino-fileset-close-interrupter", channel.closer.get().getName());
      Assertions.assertEquals(
          ImmutableSet.of(),
          Sets.difference(liveThreadsNamed("gravitino-fileset-task-canceller"), cancellersBefore));
      // The interrupted read fails the task after close() did, which must not replace the failure.
      channel.release.countDown();
      awaitCondition(ops.runningWorkers::isEmpty, "the worker never finished");
      Assertions.assertThrows(
          FilesetCatalogOperations.CatalogClosedException.class,
          () ->
              FilesetCatalogOperations.TimedTask.await(
                  inFlight, () -> System.nanoTime() + TimeUnit.SECONDS.toNanos(10)));
    } finally {
      channel.release.countDown();
      callers.shutdownNow();
      ops.close();
    }
  }

  private static Set<Thread> liveThreadsNamed(String name) {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(thread -> name.equals(thread.getName()))
        .collect(Collectors.toSet());
  }

  @Test
  @Timeout(60)
  public void testTimedTaskFinishingAfterCloseFailsClosedAndClosesItsResult() throws Exception {
    ThreadPoolExecutor executor =
        new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
    ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1);
    Set<FilesetCatalogOperations.TimedTask<?>> activeTasks = ConcurrentHashMap.newKeySet();
    AtomicBoolean closed = new AtomicBoolean();
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicReference<Thread> worker = new AtomicReference<>();
    FileSystem fs = Mockito.mock(FileSystem.class);
    AtomicBoolean closedInterrupted = new AtomicBoolean(true);
    Mockito.doAnswer(
            invocation -> {
              closedInterrupted.set(Thread.currentThread().isInterrupted());
              return null;
            })
        .when(fs)
        .close();
    try {
      FilesetCatalogOperations.TimedTask<FileSystem> timed =
          FilesetCatalogOperations.TimedTask.start(
              executor,
              timer,
              Runnable::run,
              activeTasks,
              closed::get,
              () -> {
                worker.set(Thread.currentThread());
                started.countDown();
                // Keeps the interrupt of close() for when the task returns.
                Uninterruptibles.awaitUninterruptibly(release);
                return fs;
              },
              System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
      Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
      // The catalog closes while the task runs, so the worker finds it closed on return. The
      // closer runs on the worker, which close() has interrupted.
      closed.set(true);
      worker.get().interrupt();
      release.countDown();
      executor.shutdown();
      Assertions.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
      Assertions.assertTrue(timed.isDone());
      Assertions.assertFalse(timed.isCompletedExceptionally());
      Assertions.assertNull(timed.getNow(null));
      Assertions.assertThrows(
          FilesetCatalogOperations.CatalogClosedException.class,
          () ->
              FilesetCatalogOperations.TimedTask.await(
                  timed, () -> System.nanoTime() + TimeUnit.SECONDS.toNanos(10)));
      Mockito.verify(fs, Mockito.times(1)).close();
      Assertions.assertFalse(closedInterrupted.get());
    } finally {
      release.countDown();
      executor.shutdownNow();
      timer.shutdownNow();
    }
  }

  @Test
  @Timeout(60)
  public void testTimedTaskKeepsTheFirstFailure() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1);
    Set<FilesetCatalogOperations.TimedTask<?>> activeTasks = ConcurrentHashMap.newKeySet();
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try {
      FilesetCatalogOperations.TimedTask<FileSystem> timed =
          FilesetCatalogOperations.TimedTask.start(
              executor,
              timer,
              Runnable::run,
              activeTasks,
              () -> false,
              () -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                throw new IOException("failed after close");
              },
              System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
      Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
      timed.failClosed();
      // The task fails later, which must not replace the failure that came first.
      release.countDown();
      executor.shutdown();
      Assertions.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
      Assertions.assertThrows(
          FilesetCatalogOperations.CatalogClosedException.class,
          () ->
              FilesetCatalogOperations.TimedTask.await(
                  timed, () -> System.nanoTime() + TimeUnit.SECONDS.toNanos(10)));
    } finally {
      release.countDown();
      executor.shutdownNow();
      timer.shutdownNow();
    }
  }

  @Test
  @Timeout(60)
  public void testLookupThatJoinedALoadReturningNullLoadsItself() throws Exception {
    AsyncCache<String, String> cache = Caffeine.newBuilder().executor(Runnable::run).buildAsync();
    CompletableFuture<String> joined =
        cache.get("key", (key, executor) -> new CompletableFuture<>());
    // The cache itself waits for each entry it holds.
    int cacheDependents = joined.getNumberOfDependents();
    AtomicInteger loads = new AtomicInteger();
    long lookupDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    ExecutorService caller = Executors.newSingleThreadExecutor();
    try {
      Future<String> lookup =
          caller.submit(
              () ->
                  FilesetCatalogOperations.TimedTask.awaitEntry(
                      cache,
                      "key",
                      (key, executor) -> {
                        loads.incrementAndGet();
                        return CompletableFuture.completedFuture("own");
                      },
                      () -> lookupDeadline));
      awaitDependents(joined, cacheDependents + 1);
      // As when the load of another caller found that its own configuration changed.
      joined.complete(null);
      Assertions.assertEquals("own", lookup.get(10, TimeUnit.SECONDS));
      Assertions.assertEquals(1, loads.get());
    } finally {
      joined.complete("released");
      caller.shutdownNow();
    }
  }

  @Test
  @Timeout(60)
  public void testLookupThatStartedALoadReturningNullReturnsNull() throws Exception {
    AsyncCache<String, String> cache = Caffeine.newBuilder().executor(Runnable::run).buildAsync();
    AtomicInteger loads = new AtomicInteger();
    long lookupDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    Assertions.assertNull(
        FilesetCatalogOperations.TimedTask.awaitEntry(
            cache,
            "key",
            (key, executor) -> {
              loads.incrementAndGet();
              return CompletableFuture.completedFuture(null);
            },
            () -> lookupDeadline));
    Assertions.assertEquals(1, loads.get());
    Assertions.assertNull(cache.getIfPresent("key"));
  }

  @Test
  public void testFileSystemCacheRejectsAnUnsupportedSchemeOnTheCallingThread() throws Exception {
    Path path = new Path("unknown://host/path");
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(ImmutableMap.of(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      // Checked on the calling thread, as before, so callers still get the
      // IllegalArgumentException.
      IllegalArgumentException cached =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () -> ops.getFileSystemWithCache(path, ImmutableMap.of()));
      Assertions.assertTrue(
          cached.getMessage().contains("Unsupported scheme"), cached.getMessage());
      IllegalArgumentException uncached =
          Assertions.assertThrows(
              IllegalArgumentException.class, () -> ops.getFileSystem(path, ImmutableMap.of()));
      Assertions.assertTrue(
          uncached.getMessage().contains("Unsupported scheme"), uncached.getMessage());
    }
  }

  @Test
  public void testLookupWithAZeroTimeoutStartsNoTask() throws Exception {
    Path hdfsPath = new Path("hdfs://localhost:8020/cache_key");
    Path localPath = new Path(TEST_ROOT_PATH, "zero_timeout");
    Map<String, String> conf =
        withSetting(
            filesetConf("svc@EXAMPLE.COM", "1"), FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "0");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // A task submitted to these would be rejected.
      ops.loginSettingsExecutor.shutdownNow();
      ops.fileSystemExecutor.shutdownNow();
      List<Exception> failures = new ArrayList<>();
      for (Path path : new Path[] {hdfsPath, localPath}) {
        failures.add(
            Assertions.assertThrows(
                GravitinoRuntimeException.class, () -> ops.getFileSystemWithCache(path, conf)));
      }
      failures.add(
          Assertions.assertThrows(IOException.class, () -> ops.getFileSystem(localPath, conf)));
      for (Exception e : failures) {
        List<Throwable> chain = Throwables.getCausalChain(e);
        Assertions.assertTrue(
            chain.stream().anyMatch(TimeoutException.class::isInstance), e.toString());
        Assertions.assertFalse(
            chain.stream().anyMatch(RejectedExecutionException.class::isInstance), e.toString());
      }
    }
  }

  @Test
  @Timeout(60)
  public void testClosingTheCatalogFailsTheLookupsWaitingInTheQueue() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    CountDownLatch blocked = new CountDownLatch(1);
    ExecutorService callers = Executors.newSingleThreadExecutor();
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // As if config.resources reads hung, holding every thread that resolves settings.
      int threads = ops.loginSettingsExecutor.getCorePoolSize();
      CountDownLatch started = new CountDownLatch(threads);
      for (int i = 0; i < threads; i++) {
        ops.loginSettingsExecutor.execute(
            () -> {
              started.countDown();
              Uninterruptibles.awaitUninterruptibly(blocked);
            });
      }
      try {
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        Future<GravitinoRuntimeException> lookup =
            callers.submit(
                () ->
                    Assertions.assertThrows(
                        GravitinoRuntimeException.class,
                        () ->
                            ops.getFileSystemWithCache(
                                path,
                                withSetting(
                                    filesetConf("svc@A.COM", "1"),
                                    FILESYSTEM_CONNECTION_TIMEOUT_SECONDS,
                                    "30"))));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (ops.loginSettingsExecutor.getQueue().isEmpty()) {
          if (lookup.isDone()) {
            Assertions.fail("the lookup ended before it queued: " + lookup.get());
          }
          Assertions.assertTrue(System.nanoTime() < deadline, "the lookup never queued");
          Thread.sleep(10);
        }
        ops.close();
        // Well before its timeout, and not blamed on config.resources.
        GravitinoRuntimeException e = lookup.get(10, TimeUnit.SECONDS);
        Assertions.assertTrue(e.getMessage().contains(path.toString()), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("catalog is closed"), e.getMessage());
        Assertions.assertInstanceOf(RejectedExecutionException.class, e.getCause());
      } finally {
        blocked.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testClosingTheCatalogFailsTheCreationsWaitingInTheQueue() throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "queued");
    CountDownLatch blocked = new CountDownLatch(1);
    ExecutorService callers = Executors.newSingleThreadExecutor();
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_LOCAL_FS_PROVIDER)) {
      // As if logins that do not answer held every thread that creates file systems.
      blockWorkers(ops.fileSystemExecutor, blocked);
      try {
        Future<GravitinoRuntimeException> lookup =
            callers.submit(
                () ->
                    Assertions.assertThrows(
                        GravitinoRuntimeException.class,
                        () ->
                            ops.getFileSystemWithCache(
                                path,
                                ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "30"))));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (ops.fileSystemExecutor.getQueue().isEmpty()) {
          if (lookup.isDone()) {
            Assertions.fail("the lookup ended before it queued: " + lookup.get());
          }
          Assertions.assertTrue(System.nanoTime() < deadline, "the lookup never queued");
          Thread.sleep(10);
        }
        ops.close();
        // Well before its timeout, and not blamed on the configuration.
        GravitinoRuntimeException e = lookup.get(10, TimeUnit.SECONDS);
        Assertions.assertTrue(e.getMessage().contains(path.toString()), e.getMessage());
        Assertions.assertTrue(
            e.getCause().getMessage().contains("catalog is closed"), e.getCause().getMessage());
        Assertions.assertInstanceOf(RejectedExecutionException.class, e.getCause().getCause());
      } finally {
        blocked.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testLookupsReportAFullQueue() throws Exception {
    Path localPath = new Path(TEST_ROOT_PATH, "full_queue");
    Path hdfsPath = new Path("hdfs://localhost:8020/cache_key");
    CountDownLatch blocked = new CountDownLatch(1);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_LOCAL_FS_PROVIDER)) {
      try {
        for (ThreadPoolExecutor pool :
            new ThreadPoolExecutor[] {ops.fileSystemExecutor, ops.loginSettingsExecutor}) {
          blockWorkers(pool, blocked);
          while (pool.getQueue().remainingCapacity() > 0) {
            pool.execute(() -> {});
          }
          // With the queue full, the pool starts threads up to its maximum before it rejects.
          while (pool.getPoolSize() < pool.getMaximumPoolSize()) {
            pool.execute(() -> Uninterruptibles.awaitUninterruptibly(blocked));
          }
        }
        GravitinoRuntimeException creation =
            Assertions.assertThrows(
                GravitinoRuntimeException.class,
                () -> ops.getFileSystemWithCache(localPath, ImmutableMap.of()));
        Assertions.assertTrue(
            creation.getCause().getMessage().contains("the queue is full"),
            creation.getCause().getMessage());
        Assertions.assertInstanceOf(
            RejectedExecutionException.class, creation.getCause().getCause());
        GravitinoRuntimeException resolution =
            Assertions.assertThrows(
                GravitinoRuntimeException.class,
                () -> ops.getFileSystemWithCache(hdfsPath, filesetConf("svc@A.COM", "1")));
        Assertions.assertTrue(
            resolution.getMessage().contains("the queue is full"), resolution.getMessage());
        Assertions.assertInstanceOf(RejectedExecutionException.class, resolution.getCause());
      } finally {
        blocked.countDown();
      }
    }
  }

  @Test
  public void testFileSystemCacheDecodesTheTimeoutOnlyWhenItCreates() throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "cached_timeout");
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(ImmutableMap.of(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      FileSystem fs = ops.getFileSystemWithCache(path, ImmutableMap.of());
      // A lookup that finds the file system cached does not read the timeout, as before.
      Assertions.assertSame(
          fs,
          ops.getFileSystemWithCache(
              path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "x")));
    }
  }

  @Test
  @Timeout(60)
  public void testClosingTheCatalogDropsLoginSettingsResolvedMeanwhile() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    CountDownLatch resolving = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch interruptedSeen = new CountDownLatch(1);
    ExecutorService callers = Executors.newSingleThreadExecutor();
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      Mockito.doAnswer(
              invocation -> {
                resolving.countDown();
                // Not stopped by the interrupt of close(), as a read that does not answer. Catching
                // it clears it, so that the resolution below does not depend on how reads handle
                // it.
                while (true) {
                  try {
                    release.await();
                    break;
                  } catch (InterruptedException e) {
                    interruptedSeen.countDown();
                  }
                }
                return invocation.callRealMethod();
              })
          .when(ops)
          .resolveHdfsLogin(any());
      try {
        Future<GravitinoRuntimeException> lookup =
            callers.submit(
                () ->
                    Assertions.assertThrows(
                        GravitinoRuntimeException.class,
                        () ->
                            ops.getFileSystemWithCache(
                                path,
                                withSetting(
                                    filesetConf("svc@A.COM", "1"),
                                    FILESYSTEM_CONNECTION_TIMEOUT_SECONDS,
                                    "30"))));
        Assertions.assertTrue(resolving.await(10, TimeUnit.SECONDS));
        ops.close();
        // Waiting caller fails at once when close() completes active tasks.
        GravitinoRuntimeException e = lookup.get(10, TimeUnit.SECONDS);
        Assertions.assertTrue(e.getMessage().contains("catalog is closed"), e.getMessage());
        Assertions.assertTrue(
            Throwables.getCausalChain(e).stream()
                .anyMatch(RejectedExecutionException.class::isInstance));
        // close() interrupts the resolution that is running from a thread of its own.
        Assertions.assertTrue(
            interruptedSeen.await(10, TimeUnit.SECONDS), "close() never interrupted the worker");
        long completedBeforeRelease = ops.loginSettingsExecutor.getCompletedTaskCount();
        release.countDown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (ops.loginSettingsExecutor.getCompletedTaskCount() < completedBeforeRelease + 1) {
          Assertions.assertTrue(System.nanoTime() < deadline, "worker never finished");
          Thread.sleep(10);
        }
        // The late result was dropped.
        Assertions.assertTrue(ops.sharedHdfsLoginSettingsCache.asMap().isEmpty());
      } finally {
        release.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  public void testClosingTheCatalogDropsLoginSettingsWhenClosingAFileSystemFails()
      throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      FileSystem fs = Mockito.mock(FileSystem.class);
      Mockito.doThrow(new IllegalStateException("close failed")).when(fs).close();
      doReturn(fs).when(ops).createFileSystem(any(), any(), any(), any(), any(), any());
      ops.getFileSystemWithCache(path, filesetConf("svc@EXAMPLE.COM", "1"));
      Assertions.assertFalse(ops.sharedHdfsLoginSettingsCache.asMap().isEmpty());
      ops.close();
      Mockito.verify(fs).close();
      Assertions.assertTrue(ops.sharedHdfsLoginSettingsCache.asMap().isEmpty());
    }
  }

  @Test
  public void testFileSystemCacheFindsCachedFileSystemWhileCreationsHang() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> conf =
        withSetting(
            filesetConf("svc@EXAMPLE.COM", "1"), FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "10");
    CountDownLatch release = new CountDownLatch(1);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      FileSystem fs = ops.getFileSystemWithCache(path, conf);
      // So that the idle thread left by the lookup does not time out before it takes a blocker.
      ops.fileSystemExecutor.allowCoreThreadTimeOut(false);
      // As if logins to a KDC that does not answer held every thread that creates file systems.
      int threads = ops.fileSystemExecutor.getCorePoolSize();
      CountDownLatch started = new CountDownLatch(threads);
      try {
        for (int i = 0; i < threads; i++) {
          ops.fileSystemExecutor.execute(
              () -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
              });
        }
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        // As if the settings of the configuration expired.
        ops.sharedHdfsLoginSettingsCache.synchronous().invalidateAll();
        ops.hdfsLoginSettingsCache.synchronous().invalidateAll();
        Mockito.clearInvocations(ops);
        Assertions.assertSame(fs, ops.getFileSystemWithCache(path, conf));
        // Resolved again, on the pool of its own.
        Mockito.verify(ops).resolveHdfsLogin(any());
      } finally {
        release.countDown();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testFileSystemCacheQueuesABurstOfLoginSettingsResolutions() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    CountDownLatch blocked = new CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(120);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // As if config.resources reads were slow, holding every thread that resolves settings.
      int threads = ops.loginSettingsExecutor.getCorePoolSize();
      CountDownLatch started = new CountDownLatch(threads);
      try {
        for (int i = 0; i < threads; i++) {
          ops.loginSettingsExecutor.execute(
              () -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(blocked);
              });
        }
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        // A resolution that its lookup gave up on leaves the queue.
        long start = System.nanoTime();
        GravitinoRuntimeException late =
            Assertions.assertThrows(
                GravitinoRuntimeException.class,
                () ->
                    ops.getFileSystemWithCache(
                        path,
                        withSetting(
                            filesetConf("svc-late@A.COM", "1"),
                            FILESYSTEM_CONNECTION_TIMEOUT_SECONDS,
                            "1")));
        // Waited its timeout in the queue, so it had been submitted.
        Assertions.assertTrue(System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(1));
        Assertions.assertInstanceOf(TimeoutException.class, late.getCause());
        // The timer thread may wake the caller before it takes the task out of the queue.
        awaitCondition(
            () -> ops.loginSettingsExecutor.getQueue().isEmpty(),
            "the timed-out resolution stayed queued");

        // A burst of cold lookups of different settings, as after a restart, waits in the queue.
        List<Future<FileSystem>> lookups = new ArrayList<>();
        for (int i = 0; i < 120; i++) {
          Map<String, String> conf =
              withSetting(
                  filesetConf("svc-" + i + "@A.COM", "1"),
                  FILESYSTEM_CONNECTION_TIMEOUT_SECONDS,
                  "30");
          lookups.add(callers.submit(() -> ops.getFileSystemWithCache(path, conf)));
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (ops.loginSettingsExecutor.getQueue().size() < 120) {
          for (Future<FileSystem> lookup : lookups) {
            if (lookup.isDone()) {
              lookup.get();
            }
          }
          Assertions.assertTrue(System.nanoTime() < deadline, "the lookups never queued");
          Thread.sleep(10);
        }
        blocked.countDown();
        for (Future<FileSystem> lookup : lookups) {
          Assertions.assertNotNull(lookup.get(30, TimeUnit.SECONDS));
        }
      } finally {
        blocked.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  public void testLoginSettingsExpireAnHourAfterTheirLastUse() throws Exception {
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      // Not after the write: a fileset in use would start failing within an hour of its
      // config.resources files becoming unreadable.
      Assertions.assertEquals(
          Optional.of(Duration.ofHours(1)),
          ops.sharedHdfsLoginSettingsCache
              .synchronous()
              .policy()
              .expireAfterAccess()
              .map(expiration -> expiration.getExpiresAfter()));
      Assertions.assertFalse(
          ops.sharedHdfsLoginSettingsCache.synchronous().policy().expireAfterWrite().isPresent());
      Assertions.assertEquals(
          Optional.of(1000L),
          ops.sharedHdfsLoginSettingsCache
              .synchronous()
              .policy()
              .eviction()
              .map(eviction -> eviction.getMaximum()));
      Assertions.assertEquals(
          Optional.of(Duration.ofHours(1)),
          ops.hdfsLoginSettingsCache
              .synchronous()
              .policy()
              .expireAfterAccess()
              .map(expiration -> expiration.getExpiresAfter()));
      Assertions.assertFalse(
          ops.hdfsLoginSettingsCache.synchronous().policy().expireAfterWrite().isPresent());
      Assertions.assertEquals(
          Optional.of(1000L),
          ops.hdfsLoginSettingsCache
              .synchronous()
              .policy()
              .eviction()
              .map(eviction -> eviction.getMaximum()));
    }
  }

  @Test
  public void testLoginSettingsOfAFilesetInUseExpireLast() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> first = filesetConf("svc-1@EXAMPLE.COM", "1");
    Map<String, String> second = filesetConf("svc-2@EXAMPLE.COM", "2");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      ops.getFileSystemWithCache(path, first);
      ops.getFileSystemWithCache(path, second);
      // Caffeine records reads and writes asynchronously; this applies them in order.
      ops.sharedHdfsLoginSettingsCache.synchronous().cleanUp();
      ops.getFileSystemWithCache(path, first);
      ops.sharedHdfsLoginSettingsCache.synchronous().cleanUp();
      Assertions.assertEquals(2, ops.sharedHdfsLoginSettingsCache.synchronous().estimatedSize());
      // A hit counts as a use, so the settings looked up last expire last.
      Assertions.assertEquals(
          FilesetCatalogOperations.ConfKey.withoutIdentifier(first),
          ops.sharedHdfsLoginSettingsCache
              .synchronous()
              .policy()
              .expireAfterAccess()
              .get()
              .youngest(1)
              .keySet()
              .iterator()
              .next());
    }
  }

  @Test
  @Timeout(60)
  public void testRejectionThrownByTheLoginResolutionIsNotReportedAsAFullQueue() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // A rejection from inside the resolution, while the catalog is open and its pool has room.
      Mockito.doThrow(new RejectedExecutionException("from Hadoop"))
          .when(ops)
          .resolveHdfsLogin(any());
      GravitinoRuntimeException e =
          Assertions.assertThrows(
              GravitinoRuntimeException.class,
              () -> ops.getFileSystemWithCache(path, filesetConf("svc@EXAMPLE.COM", "1")));
      String trace = Throwables.getStackTraceAsString(e);
      Assertions.assertTrue(trace.contains("Failed to resolve the login settings"), trace);
      Assertions.assertTrue(trace.contains("from Hadoop"), trace);
      Assertions.assertFalse(trace.contains("queue is full"), trace);
    }
  }

  @Test
  public void testLoginSettingsPoolKeepsAFewDaemonThreadsThatTimeOut() throws Exception {
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ThreadPoolExecutor pool = ops.loginSettingsExecutor;
      // More than one, so that a read that hangs does not hold up every other configuration.
      Assertions.assertTrue(pool.getCorePoolSize() >= 2, String.valueOf(pool.getCorePoolSize()));
      Assertions.assertTrue(
          pool.getMaximumPoolSize() <= 4, String.valueOf(pool.getMaximumPoolSize()));
      Assertions.assertEquals(pool.getCorePoolSize(), pool.getMaximumPoolSize());
      // Room for a burst of cold lookups, as the file system pool has.
      Assertions.assertEquals(1000, pool.getQueue().remainingCapacity());
      // Idle threads of an unused catalog go away, and none keeps the server running.
      Assertions.assertTrue(pool.allowsCoreThreadTimeOut());
      Assertions.assertEquals(5, pool.getKeepAliveTime(TimeUnit.SECONDS));
      Assertions.assertTrue(pool.submit(() -> Thread.currentThread().isDaemon()).get());
    }
  }

  @Test
  public void testInterruptedLookupReportsThatItWasGettingTheFileSystem() throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "interrupted");
    CountDownLatch release = new CountDownLatch(1);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // Still creating when the lookup waits for it, however late that is.
      Mockito.doAnswer(
              invocation -> {
                Uninterruptibles.awaitUninterruptibly(release);
                return invocation.callRealMethod();
              })
          .when(ops)
          .createFileSystemIfLoginMatches(any(), any(), any(), any());
      Thread.currentThread().interrupt();
      RuntimeException e;
      boolean interrupted;
      try {
        e =
            Assertions.assertThrows(
                RuntimeException.class, () -> ops.getFileSystem(path, ImmutableMap.of()));
      } finally {
        interrupted = Thread.interrupted();
        release.countDown();
      }
      // The lookup keeps the interrupt for its caller.
      Assertions.assertTrue(interrupted);
      Assertions.assertTrue(
          e.getMessage().contains("Interrupted when getting FileSystem"), e.getMessage());
      Assertions.assertInstanceOf(InterruptedException.class, e.getCause());
    }
  }

  @Test
  public void testInterruptedLookupReportsThatItWasResolvingLoginSettings() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    CountDownLatch release = new CountDownLatch(1);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // Still resolving when the lookup waits for it, however late that is.
      Mockito.doAnswer(
              invocation -> {
                Uninterruptibles.awaitUninterruptibly(release);
                return invocation.callRealMethod();
              })
          .when(ops)
          .resolveHdfsLogin(any());
      Thread.currentThread().interrupt();
      RuntimeException e;
      boolean interrupted;
      try {
        e =
            Assertions.assertThrows(
                RuntimeException.class,
                () -> ops.getFileSystemWithCache(path, filesetConf("svc@EXAMPLE.COM", "1")));
      } finally {
        interrupted = Thread.interrupted();
        release.countDown();
      }
      // The lookup keeps the interrupt for its caller.
      Assertions.assertTrue(interrupted);
      Assertions.assertTrue(
          e.getMessage().contains("Interrupted when resolving the login settings"), e.getMessage());
      Assertions.assertInstanceOf(InterruptedException.class, e.getCause());
    }
  }

  @Test
  public void testFileSystemCacheKeepsLoginSettingsWhenTheCallerChangesItsConfiguration()
      throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      Map<String, String> conf = new HashMap<>(filesetConf("svc@EXAMPLE.COM", "1"));
      FileSystem fs = ops.getFileSystemWithCache(path, conf);
      Assertions.assertSame(fs, ops.getFileSystemWithCache(path, conf));
      // The miss kept a copy of the configuration, so changing the caller's map does not change
      // the cached key.
      conf.put(HADOOP_SECURITY_PRINCIPAL, "other@EXAMPLE.COM");
      Mockito.clearInvocations(ops);
      Assertions.assertSame(
          fs, ops.getFileSystemWithCache(path, filesetConf("svc@EXAMPLE.COM", "1")));
      Mockito.verify(ops, never()).resolveHdfsLogin(any());
    }
  }

  @Test
  public void testFileSystemCacheReportsPathOfUnreadableLoginSettings() throws Exception {
    File resource = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/malformed-site.xml");
    FileUtils.writeStringToFile(resource, "<configuration>", StandardCharsets.UTF_8);
    Map<String, String> conf = ImmutableMap.of(CONFIG_RESOURCES, resource.getAbsolutePath());
    Path path = new Path("hdfs://localhost:8020/cache_key");

    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      GravitinoRuntimeException e =
          Assertions.assertThrows(
              GravitinoRuntimeException.class, () -> ops.getFileSystemWithCache(path, conf));
      Assertions.assertTrue(e.getMessage().contains(path.toString()), e.getMessage());
      // The cause is Hadoop's parse error, not the wrapper of the pool.
      Assertions.assertFalse(e.getCause() instanceof ExecutionException, e.getCause().toString());
      Assertions.assertInstanceOf(XMLStreamException.class, e.getCause().getCause());
    }
  }

  @Test
  public void testFileSystemCacheKeyHoldsLoginSettingsOfNewFileSystem() throws Exception {
    File resource = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/edited-site.xml");
    writePrincipal(resource, "svc-v1@EXAMPLE.COM");
    Map<String, String> conf =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            CONFIG_RESOURCES,
            resource.getAbsolutePath());
    // A plain key overrides the resource file, so this configuration still logs in as svc-v1.
    Map<String, String> svcV1 = withSetting(conf, HADOOP_SECURITY_PRINCIPAL, "svc-v1@EXAMPLE.COM");
    Path path = new Path("hdfs://localhost:8020/cache_key");

    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      FileSystem initial = ops.getFileSystemWithCache(path, conf);
      writePrincipal(resource, "svc-v2@EXAMPLE.COM");
      Mockito.clearInvocations(ops);
      List<FilesetCatalogOperations.HdfsLogin> logins = new CopyOnWriteArrayList<>();
      Mockito.doAnswer(
              invocation -> {
                FilesetCatalogOperations.HdfsLogin login =
                    (FilesetCatalogOperations.HdfsLogin) invocation.callRealMethod();
                logins.add(login);
                return login;
              })
          .when(ops)
          .resolveHdfsLogin(any());

      // The cached svc-v1 settings fail the check when Bob's file system is created, so the lookup
      // resolves them again and Bob logs in as svc-v2.
      UserPrincipal bob = new UserPrincipal("bob");
      FileSystem edited = PrincipalUtils.doAs(bob, () -> ops.getFileSystemWithCache(path, conf));
      ArgumentCaptor<Configuration> loginConf = ArgumentCaptor.forClass(Configuration.class);
      Mockito.verify(ops, Mockito.times(1))
          .createFileSystem(any(), any(), any(), any(), any(), loginConf.capture());
      Assertions.assertEquals(
          "svc-v2@EXAMPLE.COM", loginConf.getValue().get(HADOOP_SECURITY_PRINCIPAL));
      // Two resolutions: the check, and then the retry's, whose configuration Bob's file system
      // logs in with without resolving it again.
      Assertions.assertEquals(2, logins.size());
      Assertions.assertSame(logins.get(1).configuration, loginConf.getValue());
      Assertions.assertSame(
          edited, PrincipalUtils.doAs(bob, () -> ops.getFileSystemWithCache(path, conf)));
      Assertions.assertNotSame(
          edited, PrincipalUtils.doAs(bob, () -> ops.getFileSystemWithCache(path, svcV1)));

      // Rolling the XML back to svc-v1 makes the default user miss (svc-v2, defaultUser), detect
      // the stale svc-v2 entry, re-resolve svc-v1, and reuse the original cached svc-v1 client.
      writePrincipal(resource, "svc-v1@EXAMPLE.COM");
      Assertions.assertSame(initial, ops.getFileSystemWithCache(path, conf));
      Assertions.assertEquals(
          "svc-v1@EXAMPLE.COM",
          ops.sharedHdfsLoginSettingsCache
              .synchronous()
              .getIfPresent(FilesetCatalogOperations.ConfKey.withoutIdentifier(conf))
              .get()
              .settings
              .get(KerberosConfig.PRINCIPAL_KEY));
    }
  }

  @Test
  public void testFileSystemCacheKeyAuthorityIsBuiltFromResolvedLoginSettings() throws Exception {
    File resource = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/authority-site.xml");
    // The principal is only in the resource file, not in the properties.
    writePrincipal(resource, "svc@EXAMPLE.COM");
    Map<String, String> conf =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            CONFIG_RESOURCES,
            resource.getAbsolutePath());

    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      ops.getFileSystemWithCache(new Path("hdfs://nn:8020/p"), conf);
      ops.getFileSystemWithCache(new Path("/p"), conf);

      String encoded = HDFSFileSystemProxy.encodeLoginSettings(ops.resolveHdfsLogin(conf).settings);
      Set<String> authorities = new HashSet<>();
      for (FilesetCatalogOperations.FileSystemCacheKey key : ops.fileSystemCache.asMap().keySet()) {
        Field field =
            FilesetCatalogOperations.FileSystemCacheKey.class.getDeclaredField("authority");
        field.setAccessible(true);
        authorities.add((String) field.get(key));
      }
      // The principal of the resource file is in the authority, built by the provider for the path
      // with a scheme and for the one without. Each authority ends with the encoded settings.
      Assertions.assertEquals(
          ImmutableSet.of(
              "svc@nn:8020?impersonation_enabled=false|" + encoded,
              "svc@?impersonation_enabled=false|" + encoded),
          authorities);
    }
  }

  @Test
  public void testFileSystemCacheSeparatesAbsentAuthorityFromLiteralNullAuthority()
      throws Exception {
    File resource = new File(UNFORMALIZED_TEST_ROOT_PATH, "cache_key/defaultfs-site.xml");
    FileUtils.writeStringToFile(
        resource,
        "<configuration><property><name>fs.defaultFS</name>"
            + "<value>hdfs://primary</value></property></configuration>",
        StandardCharsets.UTF_8);
    Map<String, String> simpleConf = ImmutableMap.of(CONFIG_RESOURCES, resource.getAbsolutePath());
    Map<String, String> kerberosConf =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            KerberosConfig.PRINCIPAL_KEY,
            "svc@EXAMPLE.COM",
            CONFIG_RESOURCES,
            resource.getAbsolutePath());
    Path literalNullPath = new Path("hdfs://null/warehouse");
    Path absentAuthorityPath = new Path("hdfs:///warehouse");

    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      for (Map<String, String> conf : Arrays.asList(simpleConf, kerberosConf)) {
        FileSystem literalNullFs = ops.getFileSystemWithCache(literalNullPath, conf);
        FileSystem absentAuthorityFs = ops.getFileSystemWithCache(absentAuthorityPath, conf);
        Assertions.assertNotSame(literalNullFs, absentAuthorityFs);
        Assertions.assertSame(literalNullFs, ops.getFileSystemWithCache(literalNullPath, conf));
        Assertions.assertSame(
            absentAuthorityFs, ops.getFileSystemWithCache(absentAuthorityPath, conf));
      }
    }
  }

  @Test
  public void testFileSystemOfCachedLoginSettingsLogsInWithTheConfigurationItChecked()
      throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    Map<String, String> conf = filesetConf("svc@EXAMPLE.COM", "1");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      ops.getFileSystemWithCache(path, conf);
      List<FilesetCatalogOperations.HdfsLogin> logins = new CopyOnWriteArrayList<>();
      Mockito.doAnswer(
              invocation -> {
                FilesetCatalogOperations.HdfsLogin login =
                    (FilesetCatalogOperations.HdfsLogin) invocation.callRealMethod();
                logins.add(login);
                return login;
              })
          .when(ops)
          .resolveHdfsLogin(any());
      Mockito.clearInvocations(ops);

      // Bob finds the settings cached but no file system, so his is created after a check.
      PrincipalUtils.doAs(new UserPrincipal("bob"), () -> ops.getFileSystemWithCache(path, conf));
      Assertions.assertEquals(1, logins.size());
      ArgumentCaptor<Configuration> loginConf = ArgumentCaptor.forClass(Configuration.class);
      Mockito.verify(ops).createFileSystem(any(), any(), any(), any(), any(), loginConf.capture());
      Assertions.assertSame(logins.get(0).configuration, loginConf.getValue());
    }
  }

  @Test
  public void testFileSystemCacheFailsWhenLoginSettingsKeepChanging() throws Exception {
    Map<String, String> conf =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            KerberosConfig.PRINCIPAL_KEY,
            "svc@EXAMPLE.COM");
    Path path = new Path("hdfs://localhost:8020/cache_key");

    FilesetCatalogOperations.ConfKey sharedKey =
        FilesetCatalogOperations.ConfKey.withoutIdentifier(conf);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      ops.sharedHdfsLoginSettingsCache.put(
          sharedKey,
          CompletableFuture.completedFuture(
              Optional.of(
                  cachedSettings(ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "stale")))));
      // As if another lookup cached settings that are stale again while this one checked the stale
      // ones, so the retry fails the check too.
      Mockito.doAnswer(
              invocation -> {
                ops.sharedHdfsLoginSettingsCache.put(
                    sharedKey,
                    CompletableFuture.completedFuture(
                        Optional.of(
                            cachedSettings(
                                ImmutableMap.of(
                                    AuthenticationConfig.AUTH_TYPE_KEY, "stale again")))));
                return invocation.callRealMethod();
              })
          .doCallRealMethod()
          .when(ops)
          .resolveHdfsLogin(any());

      GravitinoRuntimeException e =
          Assertions.assertThrows(
              GravitinoRuntimeException.class, () -> ops.getFileSystemWithCache(path, conf));
      Assertions.assertTrue(e.getMessage().contains(path.toString()), e.getMessage());
      // It gives up after the retry checks the settings it finds in the cache, not on a failure.
      Assertions.assertNull(e.getCause());
      Mockito.verify(ops, Mockito.times(2))
          .createFileSystemIfLoginMatches(any(), any(), any(), any());
      Mockito.verify(ops, Mockito.times(2)).resolveHdfsLogin(any());
    }
  }

  @Test
  public void testFileSystemCacheReportsPathOfUnresolvableLoginSettings() throws Exception {
    // Hadoop fails a lookup that needs 20 or more variable substitutions.
    ImmutableMap.Builder<String, String> conf =
        ImmutableMap.<String, String>builder()
            .put(AuthenticationConfig.AUTH_TYPE_KEY, "kerberos")
            .put(HADOOP_SECURITY_PRINCIPAL, "${v0}")
            .put("v21", "svc@EXAMPLE.COM");
    for (int i = 0; i < 21; i++) {
      conf.put("v" + i, "${v" + (i + 1) + "}");
    }
    Path path = new Path("hdfs://localhost:8020/cache_key");

    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      GravitinoRuntimeException e =
          Assertions.assertThrows(
              GravitinoRuntimeException.class,
              () -> ops.getFileSystemWithCache(path, conf.build()));
      Assertions.assertTrue(e.getMessage().contains(path.toString()), e.getMessage());
      Assertions.assertInstanceOf(IllegalStateException.class, e.getCause());
      Assertions.assertTrue(
          e.getCause().getMessage().contains("Variable substitution depth too large"),
          e.getCause().getMessage());
    }
  }

  @Test
  public void testHdfsFileSystemUsesTheGivenConfiguration() throws Exception {
    Configuration hadoopConf = HDFSFileSystemProxy.hadoopConfiguration(ImmutableMap.of());
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(ImmutableMap.of(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      // The scheme selects the HDFS proxy, and the local path needs no NameNode.
      try (FileSystem fs =
          ops.createFileSystem(
              new Path(TEST_ROOT_PATH), ImmutableMap.of(), "hdfs", null, "bob", hadoopConf)) {
        Assertions.assertSame(hadoopConf, fs.getConf());
      }
    }
  }

  @Test
  public void testFileSystemCacheSharesLoginSettingsAcrossFilesets() throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      FileSystem fs = ops.getFileSystemWithCache(path, filesetConf("svc@EXAMPLE.COM", "1"));
      Mockito.clearInvocations(ops);
      // Filesets inheriting the same settings differ only in identifier and share one entry.
      Assertions.assertSame(
          fs, ops.getFileSystemWithCache(path, filesetConf("svc@EXAMPLE.COM", "2")));
      Mockito.verify(ops, never()).resolveHdfsLogin(any());
    }
  }

  @Test
  public void testFileSystemCacheResolvesLoginSettingsOfEachFilesetThatExpandsVariables()
      throws Exception {
    String principal = "svc-${" + StringIdentifier.ID_KEY + "}@EXAMPLE.COM";
    Path path = new Path("hdfs://localhost:8020/cache_key");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      FileSystem first = ops.getFileSystemWithCache(path, filesetConf(principal, "1"));
      // Cold lookup resolves once and passes its Configuration to createFileSystem.
      Mockito.verify(ops, Mockito.times(1)).resolveHdfsLogin(any());
      FileSystem second = ops.getFileSystemWithCache(path, filesetConf(principal, "2"));
      Assertions.assertNotSame(first, second);
      ArgumentCaptor<Configuration> loginConf = ArgumentCaptor.forClass(Configuration.class);
      Mockito.verify(ops, Mockito.times(2))
          .createFileSystem(any(), any(), any(), any(), any(), loginConf.capture());
      Assertions.assertEquals(
          "svc-2@EXAMPLE.COM", loginConf.getValue().get(HADOOP_SECURITY_PRINCIPAL));

      // The first lookup returned fresh settings without storing in hdfsLoginSettingsCache;
      // the next lookup caches it there, after which both hit without resolving again.
      Mockito.clearInvocations(ops);
      Assertions.assertSame(first, ops.getFileSystemWithCache(path, filesetConf(principal, "1")));
      Mockito.verify(ops, Mockito.times(1)).resolveHdfsLogin(any());
      Mockito.clearInvocations(ops);
      Assertions.assertSame(first, ops.getFileSystemWithCache(path, filesetConf(principal, "1")));
      Assertions.assertSame(second, ops.getFileSystemWithCache(path, filesetConf(principal, "2")));
      Mockito.verify(ops, never()).resolveHdfsLogin(any());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"kerberos", "KERBEROS"})
  void testFileSystemCacheResolvesAuthenticationOfEachFilesetThatExpandsIt(String kerberosType)
      throws Exception {
    Path path = new Path("hdfs://localhost:8020/cache_key");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      FileSystem kerberos =
          ops.getFileSystemWithCache(path, identifierAuthenticationConf(kerberosType));
      Assertions.assertNotSame(
          kerberos, ops.getFileSystemWithCache(path, identifierAuthenticationConf("simple")));
    }
  }

  @Test
  @Timeout(60)
  public void testFileSystemCacheWaitsForAFileSystemBeingCreatedUntilItsOwnDeadline()
      throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "shared_wait");
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_LOCAL_FS_PROVIDER)) {
      Mockito.doAnswer(
              invocation -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                return invocation.callRealMethod();
              })
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      try {
        Future<FileSystem> slow =
            callers.submit(
                () ->
                    ops.getFileSystemWithCache(
                        path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "30")));
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        long start = System.nanoTime();
        GravitinoRuntimeException shortWait =
            Assertions.assertThrows(
                GravitinoRuntimeException.class,
                () ->
                    ops.getFileSystemWithCache(
                        path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "1")));
        long elapsedSeconds = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start);
        Assertions.assertTrue(elapsedSeconds < 10, "waited " + elapsedSeconds + "s");
        Assertions.assertTrue(
            Throwables.getCausalChain(shortWait).stream()
                .anyMatch(TimeoutException.class::isInstance));
        release.countDown();
        Assertions.assertNotNull(slow.get(10, TimeUnit.SECONDS));
        Mockito.verify(ops, Mockito.times(1))
            .createFileSystem(any(), any(), any(), any(), any(), any());
      } finally {
        release.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testFileSystemCacheCreatesAgainWhenALookupWithLessTimeGivesUp() throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "retry_after_short_timeout");
    CountDownLatch firstStarted = new CountDownLatch(1);
    CountDownLatch releaseFirst = new CountDownLatch(1);
    AtomicInteger creations = new AtomicInteger();
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_LOCAL_FS_PROVIDER)) {
      Mockito.doAnswer(
              invocation -> {
                if (creations.getAndIncrement() == 0) {
                  firstStarted.countDown();
                  Uninterruptibles.awaitUninterruptibly(releaseFirst);
                }
                return invocation.callRealMethod();
              })
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      startWorkers(ops);
      try {
        Future<GravitinoRuntimeException> shortCaller =
            callers.submit(
                () ->
                    Assertions.assertThrows(
                        GravitinoRuntimeException.class,
                        () ->
                            ops.getFileSystemWithCache(
                                path,
                                ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "1"))));
        Assertions.assertTrue(firstStarted.await(10, TimeUnit.SECONDS));
        // The worker may start before the short caller's entry is published.
        awaitCondition(() -> !ops.fileSystemCache.asMap().isEmpty(), "entry never published");
        CompletableFuture<FileSystem> shortLoad =
            ops.fileSystemCache.asMap().values().iterator().next();
        // Second caller joins the short caller's load, sees it fail at 1s, and starts its own.
        AtomicReference<Thread> longThread = new AtomicReference<>();
        Future<FileSystem> longCaller =
            callers.submit(
                () -> {
                  longThread.set(Thread.currentThread());
                  return ops.getFileSystemWithCache(
                      path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "15"));
                });
        // A long caller that arrives late may never wait for the short caller's load.
        awaitCondition(
            () ->
                longThread.get() != null
                        && longThread.get().getState() == Thread.State.TIMED_WAITING
                    || longCaller.isDone(),
            "the long caller neither waited nor finished");
        // Unless the runner was too slow, the short caller's load is still in flight, so the long
        // caller waits for it, not for its own.
        Assumptions.assumeFalse(
            shortLoad.isDone() || longCaller.isDone(), "the short caller's load ended first");
        FileSystem fs = longCaller.get(30, TimeUnit.SECONDS);
        Assertions.assertNotNull(fs);
        Assertions.assertTrue(
            Throwables.getCausalChain(shortCaller.get(10, TimeUnit.SECONDS)).stream()
                .anyMatch(TimeoutException.class::isInstance));
        Assertions.assertEquals(2, creations.get());
      } finally {
        releaseFirst.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testFileSystemCreatedAfterTimeoutIsClosed() throws Exception {
    FileSystem late = Mockito.mock(FileSystem.class);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch timedOut = new CountDownLatch(1);
    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      ops.initialize(ImmutableMap.of(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      startWorkers(ops);
      // Like a Kerberos login that swallows the interrupt of the timeout.
      Mockito.doAnswer(
              invocation -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(timedOut);
                Thread.interrupted();
                return late;
              })
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      try {
        Assertions.assertThrows(
            GravitinoRuntimeException.class,
            () ->
                ops.getFileSystemWithCache(
                    new Path(TEST_ROOT_PATH, "late"),
                    ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "2")));
        // Names the cause when the lookup failed before its creation started.
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS), "the creation never started");
      } finally {
        timedOut.countDown();
      }
      Mockito.verify(late, Mockito.timeout(10_000)).close();
    }
  }

  @Test
  @Timeout(60)
  public void testFileSystemCreatedAfterInterruptIsClosed() throws Exception {
    FileSystem late = Mockito.mock(FileSystem.class);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_LOCAL_FS_PROVIDER)) {
      Mockito.doAnswer(
              invocation -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                return late;
              })
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      ExecutorService caller = Executors.newSingleThreadExecutor();
      try {
        CountDownLatch left = new CountDownLatch(1);
        Future<FileSystem> lookup =
            caller.submit(
                () -> {
                  try {
                    return ops.getFileSystem(
                        new Path(TEST_ROOT_PATH, "late_interrupt"),
                        ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "30"));
                  } finally {
                    left.countDown();
                  }
                });
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        lookup.cancel(true);
        // The uncached caller observes the interrupt and cancels the TimedTask before the worker
        // returns.
        Assertions.assertTrue(left.await(10, TimeUnit.SECONDS));
        release.countDown();
        Mockito.verify(late, Mockito.timeout(10_000)).close();
      } finally {
        release.countDown();
        caller.shutdownNow();
      }
    }
  }

  @Test
  @Timeout(60)
  public void testInterruptedLookupLeavesTheFileSystemToTheCache() throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "interrupted_leaves_cached");
    FileSystem created = Mockito.mock(FileSystem.class);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService caller = Executors.newSingleThreadExecutor();
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_LOCAL_FS_PROVIDER)) {
      Mockito.doAnswer(
              invocation -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                return created;
              })
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      try {
        CountDownLatch left = new CountDownLatch(1);
        Future<FileSystem> lookup =
            caller.submit(
                () -> {
                  try {
                    return ops.getFileSystemWithCache(
                        path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "30"));
                  } finally {
                    left.countDown();
                  }
                });
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        lookup.cancel(true);
        // The interrupted caller has given up before the creation it started returns.
        Assertions.assertTrue(left.await(10, TimeUnit.SECONDS));
        release.countDown();
        Assertions.assertSame(
            created,
            ops.getFileSystemWithCache(
                path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "30")));
      } finally {
        release.countDown();
        caller.shutdownNow();
      }
      Mockito.verify(ops, Mockito.times(1))
          .createFileSystem(any(), any(), any(), any(), any(), any());
      Mockito.verify(created, never()).close();
    }
  }

  @Test
  @Timeout(60)
  public void testClosingTheCatalogClosesAFileSystemCreatedAfterwards() throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "created_after_close");
    FileSystem created = Mockito.mock(FileSystem.class);
    AtomicBoolean closedInterrupted = new AtomicBoolean(true);
    CountDownLatch closed = new CountDownLatch(1);
    Mockito.doAnswer(
            invocation -> {
              closedInterrupted.set(Thread.currentThread().isInterrupted());
              closed.countDown();
              return null;
            })
        .when(created)
        .close();
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService caller = Executors.newSingleThreadExecutor();
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // Closes the late file system on the worker, which close() has interrupted.
      ops.resultCloser = Runnable::run;
      // Like a Kerberos login that ignores the interrupt of the shutdown, and returns only once
      // close() has interrupted the worker.
      Mockito.doAnswer(
              invocation -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!Thread.currentThread().isInterrupted()) {
                  if (System.nanoTime() > deadline) {
                    throw new AssertionError("close() never interrupted the worker");
                  }
                  // Unlike Thread.sleep, keeps the interrupt flag.
                  LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
                }
                return created;
              })
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      try {
        Future<FileSystem> lookup =
            caller.submit(
                () ->
                    ops.getFileSystemWithCache(
                        path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "60")));
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        // Closing the catalog does not wait for the file system being created.
        long start = System.nanoTime();
        ops.close();
        long closingMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        Assertions.assertTrue(closingMillis < 5_000, "closed in " + closingMillis + " ms");
        // The waiting lookup fails immediately with catalog closed.
        ExecutionException e =
            Assertions.assertThrows(
                ExecutionException.class, () -> lookup.get(10, TimeUnit.SECONDS));
        Assertions.assertTrue(
            Throwables.getCausalChain(e).stream()
                .anyMatch(t -> String.valueOf(t.getMessage()).contains("catalog is closed")),
            Throwables.getStackTraceAsString(e));
        release.countDown();
      } finally {
        release.countDown();
        caller.shutdownNow();
      }
      Mockito.verify(created, Mockito.timeout(10_000)).close();
      // The interrupt of closing the catalog does not reach the close of the file system.
      Assertions.assertTrue(closed.await(10, TimeUnit.SECONDS));
      Assertions.assertFalse(closedInterrupted.get());
    }
  }

  @Test
  @Timeout(60)
  public void testClosingTheCatalogClosesAFileSystemCreatedAfterwardsWithoutTheCache()
      throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "created_after_close_uncached");
    FileSystem created = Mockito.mock(FileSystem.class);
    AtomicBoolean closedInterrupted = new AtomicBoolean(true);
    CountDownLatch closed = new CountDownLatch(1);
    Mockito.doAnswer(
            invocation -> {
              closedInterrupted.set(Thread.currentThread().isInterrupted());
              closed.countDown();
              return null;
            })
        .when(created)
        .close();
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService caller = Executors.newSingleThreadExecutor();
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      // Closes the late file system on the worker, which close() has interrupted.
      ops.resultCloser = Runnable::run;
      // Returns only once close() has interrupted the worker.
      Mockito.doAnswer(
              invocation -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!Thread.currentThread().isInterrupted()) {
                  if (System.nanoTime() > deadline) {
                    throw new AssertionError("close() never interrupted the worker");
                  }
                  // Unlike Thread.sleep, keeps the interrupt flag.
                  LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
                }
                return created;
              })
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      try {
        Future<FileSystem> lookup =
            caller.submit(
                () ->
                    ops.getFileSystem(
                        path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "60")));
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        ops.close();
        release.countDown();
        ExecutionException e =
            Assertions.assertThrows(
                ExecutionException.class, () -> lookup.get(10, TimeUnit.SECONDS));
        IOException failure = Assertions.assertInstanceOf(IOException.class, e.getCause());
        Assertions.assertTrue(failure.getMessage().contains(path.toString()), failure.getMessage());
        Assertions.assertTrue(
            failure.getMessage().contains("the fileset catalog is closed"), failure.getMessage());
      } finally {
        release.countDown();
        caller.shutdownNow();
      }
      // The worker closes the file system once, after it cleared the interrupt of close().
      Assertions.assertTrue(closed.await(10, TimeUnit.SECONDS));
      awaitCondition(ops.runningWorkers::isEmpty, "the worker never finished");
      Mockito.verify(created, Mockito.times(1)).close();
      Assertions.assertFalse(closedInterrupted.get());
    }
  }

  @Test
  @Timeout(60)
  public void testTaskFailingAfterTheCatalogClosedReportsTheClose() throws Exception {
    ExecutorService pool = Executors.newSingleThreadExecutor();
    ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1);
    Set<FilesetCatalogOperations.TimedTask<?>> activeTasks = ConcurrentHashMap.newKeySet();
    AtomicBoolean isClosed = new AtomicBoolean();
    CountDownLatch release = new CountDownLatch(1);
    try {
      FilesetCatalogOperations.TimedTask<Object> task =
          FilesetCatalogOperations.TimedTask.start(
              pool,
              timer,
              Runnable::run,
              activeTasks,
              isClosed::get,
              () -> {
                Uninterruptibles.awaitUninterruptibly(release);
                throw new InterruptedIOException("interrupted by close");
              },
              System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
      // The task fails after close() set the flag and before it failed the active tasks, as when
      // the interrupt of close() wakes the task.
      isClosed.set(true);
      release.countDown();
      awaitCondition(task::isDone, "the task never failed");
      Assertions.assertThrows(
          FilesetCatalogOperations.CatalogClosedException.class,
          () ->
              FilesetCatalogOperations.TimedTask.await(
                  task, () -> System.nanoTime() + TimeUnit.SECONDS.toNanos(10)));
    } finally {
      release.countDown();
      pool.shutdownNow();
      timer.shutdownNow();
    }
  }

  @Test
  public void testClosingTheCatalogClosesEveryFileSystemWhenClosingSomeThrowsAnError()
      throws Exception {
    FileSystem first = Mockito.mock(FileSystem.class);
    FileSystem second = Mockito.mock(FileSystem.class);
    FileSystem healthy = Mockito.mock(FileSystem.class);
    LinkageError firstError = new LinkageError("first close failed");
    LinkageError secondError = new LinkageError("second close failed");
    Mockito.doThrow(firstError).when(first).close();
    Mockito.doThrow(secondError).when(second).close();
    FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_LOCAL_FS_PROVIDER);
    ops.fileSystemCache.put(
        new FilesetCatalogOperations.FileSystemCacheKey("hdfs", "cluster-a:8020"),
        CompletableFuture.completedFuture(first));
    ops.fileSystemCache.put(
        new FilesetCatalogOperations.FileSystemCacheKey("hdfs", "cluster-b:8020"),
        CompletableFuture.completedFuture(second));
    ops.fileSystemCache.put(
        new FilesetCatalogOperations.FileSystemCacheKey("hdfs", "cluster-c:8020"),
        CompletableFuture.completedFuture(healthy));

    LinkageError thrown = Assertions.assertThrows(LinkageError.class, ops::close);
    // The order of the cache decides which error is thrown and which is suppressed.
    Assertions.assertTrue(thrown == firstError || thrown == secondError, String.valueOf(thrown));
    Assertions.assertArrayEquals(
        new Throwable[] {thrown == firstError ? secondError : firstError}, thrown.getSuppressed());
    Mockito.verify(first).close();
    Mockito.verify(second).close();
    Mockito.verify(healthy).close();

    // A second close() closes no file system again.
    ops.close();
    Mockito.verify(first, Mockito.times(1)).close();
    Mockito.verify(second, Mockito.times(1)).close();
    Mockito.verify(healthy, Mockito.times(1)).close();
  }

  @Test
  @Timeout(60)
  public void testLookupSeeingTheCatalogClosedAfterItsEntryCompletedRemovesTheEntry()
      throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "completed_then_closed");
    FileSystem created = Mockito.mock(FileSystem.class);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicReference<Thread> callerThread = new AtomicReference<>();
    ExecutorService caller = Executors.newSingleThreadExecutor();
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_LOCAL_FS_PROVIDER)) {
      Mockito.doAnswer(
              invocation -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
                return created;
              })
          .when(ops)
          .createFileSystem(any(), any(), any(), any(), any(), any());
      try {
        Future<FileSystem> lookup =
            caller.submit(
                () -> {
                  callerThread.set(Thread.currentThread());
                  return ops.getFileSystemWithCache(
                      path, ImmutableMap.of(FILESYSTEM_CONNECTION_TIMEOUT_SECONDS, "30"));
                });
        Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
        awaitTimedWaiting(callerThread);
        Assertions.assertEquals(1, ops.fileSystemCache.asMap().size());
        CompletableFuture<FileSystem> entry =
            ops.fileSystemCache.asMap().values().iterator().next();
        // A CompletableFuture runs its last dependent first, so the worker closes the catalog
        // after completing the entry with the file system and before the waiting lookup wakes up.
        // This is the JDK implementation, stable since JDK 9; a change would turn the test into a
        // race, not a silent pass.
        entry.thenRun(
            () -> {
              try {
                ops.close();
              } catch (IOException e) {
                throw new UncheckedIOException(e);
              }
            });
        release.countDown();
        ExecutionException e =
            Assertions.assertThrows(
                ExecutionException.class, () -> lookup.get(10, TimeUnit.SECONDS));
        Assertions.assertTrue(
            Throwables.getCausalChain(e).stream()
                .anyMatch(t -> String.valueOf(t.getMessage()).contains("catalog is closed")),
            Throwables.getStackTraceAsString(e));
        // The lookup removed the entry that close() had already swept.
        Assertions.assertTrue(ops.fileSystemCache.asMap().isEmpty());
      } finally {
        release.countDown();
        caller.shutdownNow();
      }
    }
  }

  @Test
  public void testLookupAfterCloseDoesNotReturnCachedFileSystem() throws Exception {
    Path path = new Path(TEST_ROOT_PATH, "cached_then_closed");
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_LOCAL_FS_PROVIDER)) {
      FileSystem fs = ops.getFileSystemWithCache(path, ImmutableMap.of());
      ops.close();
      Mockito.verify(fs).close();
      // Calling close() a second time does not close the cached file system twice.
      ops.close();
      Mockito.verify(fs, Mockito.times(1)).close();
      GravitinoRuntimeException e =
          Assertions.assertThrows(
              GravitinoRuntimeException.class,
              () -> ops.getFileSystemWithCache(path, ImmutableMap.of()));
      Assertions.assertTrue(
          Throwables.getCausalChain(e).stream()
              .anyMatch(t -> String.valueOf(t.getMessage()).contains("catalog is closed")),
          Throwables.getStackTraceAsString(e));
    }
  }

  @Test
  @Timeout(60)
  public void testPoolsForgetTheThreadsOfFinishedTasks() throws Exception {
    try (FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER)) {
      Assertions.assertNotNull(
          ops.getFileSystemWithCache(
              new Path("hdfs://localhost:8020/cache_key"), filesetConf("svc@A.COM", "1")));
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!ops.runningWorkers.isEmpty()) {
        Assertions.assertTrue(System.nanoTime() < deadline, ops.runningWorkers.toString());
        Thread.sleep(10);
      }
    }
  }

  @Test
  @Timeout(60)
  public void testClosingTheCatalogDropsTheQueuedTasks() throws Exception {
    CountDownLatch never = new CountDownLatch(1);
    AtomicBoolean ran = new AtomicBoolean();
    FilesetCatalogOperations ops = newOpsWithStubbedHdfs(BUILTIN_HDFS_FS_PROVIDER);
    List<ThreadPoolExecutor> pools =
        Arrays.asList(ops.fileSystemExecutor, ops.loginSettingsExecutor);
    try {
      try {
        for (ThreadPoolExecutor pool : pools) {
          int threads = pool.getCorePoolSize();
          CountDownLatch started = new CountDownLatch(threads);
          for (int i = 0; i < threads; i++) {
            pool.execute(
                () -> {
                  started.countDown();
                  try {
                    never.await();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                });
          }
          Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
          pool.execute(() -> ran.set(true));
          Assertions.assertEquals(1, pool.getQueue().size());
        }
      } finally {
        ops.close();
      }
      for (ThreadPoolExecutor pool : pools) {
        Assertions.assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
      }
      Assertions.assertFalse(ran.get());
    } finally {
      never.countDown();
    }
  }

  @Test
  @Timeout(60)
  public void testATaskThatStartsAfterTheCatalogClosesIsInterrupted() throws Exception {
    CountDownLatch hold = new CountDownLatch(1);
    AtomicBoolean interrupted = new AtomicBoolean();
    AtomicReference<ClassLoader> released = new AtomicReference<>();
    ClassLoader loader = new ClassLoader(getClass().getClassLoader()) {};
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      ThreadFactory threads = ops.fileSystemExecutor.getThreadFactory();
      ops.fileSystemExecutor.setThreadFactory(
          worker ->
              threads.newThread(
                  () -> {
                    Uninterruptibles.awaitUninterruptibly(hold);
                    worker.run();
                  }));
      Thread current = Thread.currentThread();
      ClassLoader previous = current.getContextClassLoader();
      current.setContextClassLoader(loader);
      Future<?> task;
      try {
        task =
            ops.fileSystemExecutor.submit(
                () -> {
                  interrupted.set(Thread.currentThread().isInterrupted());
                  released.set(Thread.currentThread().getContextClassLoader());
                });
      } finally {
        current.setContextClassLoader(previous);
      }
      ops.close();
      hold.countDown();
      task.get(10, TimeUnit.SECONDS);
      Assertions.assertTrue(interrupted.get());
      Assertions.assertNotSame(loader, released.get());
      Assertions.assertSame(loader, released.get().getParent());
    } finally {
      hold.countDown();
    }
  }

  @Test
  @Timeout(60)
  public void testTaskIsNotSubmittedOnceItsTimerIsShutDown() throws Exception {
    AtomicBoolean ran = new AtomicBoolean();
    ThreadPoolExecutor pool =
        new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
    ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1);
    timer.shutdownNow();
    try {
      Assertions.assertThrows(
          RejectedExecutionException.class,
          () ->
              FilesetCatalogOperations.TimedTask.start(
                  pool,
                  timer,
                  Runnable::run,
                  () -> ran.getAndSet(true),
                  System.nanoTime() + TimeUnit.SECONDS.toNanos(30)));
      Assertions.assertEquals(0, pool.getLargestPoolSize());
      Assertions.assertFalse(ran.get());
    } finally {
      pool.shutdownNow();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Timeout(60)
  public void testRejectedTaskCancelsItsTimeout(boolean error) throws Exception {
    ThreadPoolExecutor pool =
        new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>()) {
          @Override
          public void execute(Runnable command) {
            if (error) {
              throw new OutOfMemoryError("unable to create native thread");
            }
            super.execute(command);
          }
        };
    pool.shutdown();
    ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1);
    timer.setRemoveOnCancelPolicy(true);
    try {
      Class<? extends Throwable> expected =
          error ? OutOfMemoryError.class : RejectedExecutionException.class;
      Assertions.assertThrows(
          expected,
          () ->
              FilesetCatalogOperations.TimedTask.start(
                  pool,
                  timer,
                  Runnable::run,
                  () -> "done",
                  System.nanoTime() + TimeUnit.SECONDS.toNanos(30)));
      Assertions.assertTrue(timer.getQueue().isEmpty());
    } finally {
      timer.shutdownNow();
    }
  }

  @Test
  public void testResultCloserIsSharedAcrossCatalogInstances() throws Exception {
    try (FilesetCatalogOperations first = new FilesetCatalogOperations(store, secretManager);
        FilesetCatalogOperations second = new FilesetCatalogOperations(store, secretManager)) {
      Assertions.assertSame(first.resultCloser, second.resultCloser);
    }
  }

  private static Map<String, String> identifierAuthenticationConf(String identifier) {
    return ImmutableMap.of(
        HADOOP_SECURITY_AUTHENTICATION,
        "${" + StringIdentifier.ID_KEY + "}",
        HADOOP_SECURITY_PRINCIPAL,
        "svc@EXAMPLE.COM",
        StringIdentifier.ID_KEY,
        identifier);
  }

  private static Map<String, String> kerberosConf(String authType) {
    return ImmutableMap.of(
        AuthenticationConfig.AUTH_TYPE_KEY,
        authType,
        HADOOP_SECURITY_PRINCIPAL,
        "svc@EXAMPLE.COM",
        StringIdentifier.ID_KEY,
        "1");
  }

  // Holds every thread of the pool until the latch is released.
  private static void blockWorkers(ThreadPoolExecutor pool, CountDownLatch blocked)
      throws InterruptedException {
    int threads = pool.getCorePoolSize();
    CountDownLatch started = new CountDownLatch(threads);
    for (int i = 0; i < threads; i++) {
      pool.execute(
          () -> {
            started.countDown();
            Uninterruptibles.awaitUninterruptibly(blocked);
          });
    }
    Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
  }

  // Settings as the cache holds them, without a Hadoop Configuration.
  private static FilesetCatalogOperations.HdfsLogin cachedSettings(Map<String, String> settings) {
    return new FilesetCatalogOperations.HdfsLogin(null, settings);
  }

  private static void writePrincipal(File resource, String principal) throws IOException {
    FileUtils.writeStringToFile(
        resource,
        "<configuration><property><name>"
            + HADOOP_SECURITY_PRINCIPAL
            + "</name><value>"
            + principal
            + "</value></property></configuration>",
        StandardCharsets.UTF_8);
  }

  // A real HDFS file system needs a NameNode, and a Kerberos login needs a KDC.
  private FilesetCatalogOperations newOpsWithStubbedHdfs(String defaultProvider)
      throws IOException {
    FilesetCatalogOperations ops = Mockito.spy(new FilesetCatalogOperations(store, secretManager));
    ops.initialize(
        ImmutableMap.of(DEFAULT_FS_PROVIDER, defaultProvider),
        randomCatalogInfo("m1", "c1"),
        FILESET_PROPERTIES_METADATA);
    Mockito.doAnswer(invocation -> Mockito.mock(FileSystem.class))
        .when(ops)
        .createFileSystem(any(), any(), any(), any(), any(), any());
    return ops;
  }

  // An absolute HDFS path, and a path without a scheme when HDFS is the default provider.
  private static Path[] hdfsCacheKeyPaths(String defaultProvider) {
    Path absolute = new Path("hdfs://localhost:8020/cache_key");
    return BUILTIN_HDFS_FS_PROVIDER.equals(defaultProvider)
        ? new Path[] {absolute, new Path("/cache_key")}
        : new Path[] {absolute};
  }

  private static void assertSettingsSeparateFileSystems(
      FilesetCatalogOperations ops,
      Path path,
      Map<String, String> base,
      Map<String, String[]> settings) {
    for (Map.Entry<String, String[]> setting : settings.entrySet()) {
      Map<String, String> first = withSetting(base, setting.getKey(), setting.getValue()[0]);
      Map<String, String> second = withSetting(base, setting.getKey(), setting.getValue()[1]);
      FileSystem fs = ops.getFileSystemWithCache(path, first);
      Assertions.assertSame(
          fs, ops.getFileSystemWithCache(path, withSetting(first, "k", "v")), setting.getKey());
      Assertions.assertNotSame(fs, ops.getFileSystemWithCache(path, second), setting.getKey());
    }
  }

  private static Map<String, String> withSetting(
      Map<String, String> conf, String key, String value) {
    return ImmutableMap.<String, String>builder().putAll(conf).put(key, value).build();
  }

  // The merged configuration of a Kerberos fileset with the given identifier.
  private static Map<String, String> filesetConf(String principal, String identifier) {
    return ImmutableMap.of(
        AuthenticationConfig.AUTH_TYPE_KEY,
        "kerberos",
        HADOOP_SECURITY_PRINCIPAL,
        principal,
        StringIdentifier.ID_KEY,
        identifier);
  }

  @Test
  public void testTestConnectionWithoutCatalogLocation() throws IOException {
    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          ImmutableMap.of(), randomCatalogInfo("metalake", "catalog"), FILESET_PROPERTIES_METADATA);
      IllegalArgumentException exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));
      Assertions.assertTrue(exception.getMessage().contains("no catalog-level location"));
    }
  }

  @Test
  public void testTestConnectionWithFilesystemOperationsDisabled() throws IOException {
    File fileLocation = new File(UNFORMALIZED_TEST_ROOT_PATH, "connection/disabled-file-location");
    FileUtils.forceMkdir(fileLocation.getParentFile());
    FileUtils.touch(fileLocation);

    Map<String, String> properties =
        ImmutableMap.of(
            PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "archive",
            fileLocation.toURI().toString(),
            DISABLE_FILESYSTEM_OPS,
            "true");

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      Assertions.assertDoesNotThrow(
          () ->
              catalogOperations.initialize(
                  properties,
                  randomCatalogInfo("metalake", "catalog"),
                  FILESET_PROPERTIES_METADATA));
      Assertions.assertThrows(
          UnsupportedOperationException.class,
          () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));
    }
  }

  @Test
  public void testTestConnectionResolvesCatalogPlaceholder() throws IOException {
    File catalogLocation = new File(UNFORMALIZED_TEST_ROOT_PATH, "placeholder/catalog");
    FileUtils.forceMkdir(catalogLocation);
    String location =
        new File(UNFORMALIZED_TEST_ROOT_PATH, "placeholder").toURI().toString() + "{{catalog}}";

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          ImmutableMap.of(LOCATION, location),
          randomCatalogInfo("metalake", "catalog"),
          FILESET_PROPERTIES_METADATA);
      Assertions.assertDoesNotThrow(
          () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));
    }
  }

  @Test
  @Timeout(60)
  public void testTestConnectionReportsAProbeQueuedWhenTheCatalogCloses() throws Exception {
    File catalogLocation = new File(UNFORMALIZED_TEST_ROOT_PATH, "probe_closed/catalog");
    FileUtils.forceMkdir(catalogLocation);
    String location =
        new File(UNFORMALIZED_TEST_ROOT_PATH, "probe_closed").toURI().toString() + "{{catalog}}";
    CountDownLatch blocked = new CountDownLatch(1);
    ExecutorService callers = Executors.newSingleThreadExecutor();
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          ImmutableMap.of(LOCATION, location),
          randomCatalogInfo("metalake", "catalog"),
          FILESET_PROPERTIES_METADATA);
      blockWorkers(ops.fileSystemExecutor, blocked);
      try {
        Future<ConnectionFailedException> probe =
            callers.submit(
                () ->
                    Assertions.assertThrows(
                        ConnectionFailedException.class,
                        () -> ops.testConnection(NameIdentifier.of("metalake", "catalog"))));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (ops.fileSystemExecutor.getQueue().isEmpty()) {
          if (probe.isDone()) {
            Assertions.fail("the probe ended before it queued: " + probe.get());
          }
          Assertions.assertTrue(System.nanoTime() < deadline, "the probe never queued");
          Thread.sleep(10);
        }
        ops.close();
        // At once, and as a closed catalog rather than a failed probe.
        ConnectionFailedException e = probe.get(10, TimeUnit.SECONDS);
        Assertions.assertTrue(e.getMessage().contains("(catalog closed)"), e.getMessage());
        // A probe submitted after close() finishes is classified the same way.
        ConnectionFailedException afterClose =
            Assertions.assertThrows(
                ConnectionFailedException.class,
                () -> ops.testConnection(NameIdentifier.of("metalake", "catalog")));
        Assertions.assertTrue(
            afterClose.getMessage().contains("(catalog closed)"), afterClose.getMessage());
      } finally {
        blocked.countDown();
        callers.shutdownNow();
      }
    }
  }

  @Test
  public void testTestConnectionUsesTheConnectionTimeoutOfTheLocation() throws IOException {
    File catalogLocation = new File(UNFORMALIZED_TEST_ROOT_PATH, "probe_conf/catalog");
    FileUtils.forceMkdir(catalogLocation);
    String location =
        new File(UNFORMALIZED_TEST_ROOT_PATH, "probe_conf").toURI().toString() + "{{catalog}}";
    String prefix = FilesetCatalogPropertiesMetadata.FS_GRAVITINO_PATH_CONFIG_PREFIX;

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          ImmutableMap.of(
              LOCATION,
              location,
              prefix + "local",
              "file:///",
              prefix
                  + "local."
                  + FilesetCatalogPropertiesMetadata.FILESYSTEM_CONNECTION_TIMEOUT_SECONDS,
              "0"),
          randomCatalogInfo("metalake", "catalog"),
          FILESET_PROPERTIES_METADATA);
      // The timeout given for the location, not the catalog's, so the probe does not start.
      ConnectionFailedException exception =
          Assertions.assertThrows(
              ConnectionFailedException.class,
              () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));
      Assertions.assertTrue(exception.getMessage().contains("(timeout)"), exception.getMessage());
    }
  }

  @Test
  public void testTestConnectionReportsUnresolvedPlaceholderWithoutProbingStaticParent()
      throws IOException {
    String location =
        new File(UNFORMALIZED_TEST_ROOT_PATH, "placeholder").toURI().toString()
            + "{{catalog}}/{{schema}}";
    String resolvedLocation = location.replace("{{catalog}}", "catalog");

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          ImmutableMap.of(LOCATION, location),
          randomCatalogInfo("metalake", "catalog"),
          FILESET_PROPERTIES_METADATA);
      ConnectionFailedException exception =
          Assertions.assertThrows(
              ConnectionFailedException.class,
              () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));
      Assertions.assertTrue(
          exception
              .getMessage()
              .contains(
                  "location (probe unsupported: unresolved placeholder {{schema}} in "
                      + resolvedLocation
                      + "; no filesystem path was tested)"));
    }
  }

  @Test
  public void testTestConnectionAggregatesLocationFailures() throws IOException {
    Map<String, String> properties =
        ImmutableMap.of(
            PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "primary",
            "unsupported://primary/{{catalog}}",
            PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "archive",
            "unsupported://archive/{{catalog}}");

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          properties, randomCatalogInfo("metalake", "catalog"), FILESET_PROPERTIES_METADATA);
      ConnectionFailedException exception =
          Assertions.assertThrows(
              ConnectionFailedException.class,
              () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));
      Assertions.assertTrue(
          exception.getMessage().contains("location-primary (probe unsupported)"));
      Assertions.assertTrue(
          exception.getMessage().contains("location-archive (probe unsupported)"));
      Assertions.assertFalse(exception.getMessage().contains("unsupported://"));
    }
  }

  @Test
  public void testTestConnectionAllowsMissingCatalogLocations() throws IOException {
    String missingBase =
        new File(UNFORMALIZED_TEST_ROOT_PATH, "missing-" + UUID.randomUUID()).toURI().toString();
    Map<String, String> properties =
        ImmutableMap.of(
            LOCATION,
            missingBase + "/default",
            PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "archive",
            missingBase + "/archive");

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          properties, randomCatalogInfo("metalake", "catalog"), FILESET_PROPERTIES_METADATA);
      Assertions.assertDoesNotThrow(
          () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));
    }
  }

  @Test
  void testTestConnectionReportsMissingGcsCredentialFile() throws IOException {
    File credentialFile = new File(UNFORMALIZED_TEST_ROOT_PATH, "missing-service-account.json");
    Assertions.assertFalse(credentialFile.exists());
    Map<String, String> properties =
        ImmutableMap.of(
            LOCATION,
            "gs://test-connection-bucket/catalog",
            GRAVITINO_GCS_SERVICE_ACCOUNT_FILE,
            credentialFile.getAbsolutePath());

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          properties, randomCatalogInfo("metalake", "catalog"), FILESET_PROPERTIES_METADATA);
      ConnectionFailedException exception =
          Assertions.assertThrows(
              ConnectionFailedException.class,
              () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));

      Assertions.assertEquals(
          "Failed to test Fileset catalog connection: location (filesystem initialization failed; "
              + "check credentials and configuration)",
          exception.getMessage());
      Assertions.assertFalse(exception.getMessage().contains(credentialFile.getAbsolutePath()));
      Assertions.assertNull(exception.getCause());
    }
  }

  @ParameterizedTest
  @MethodSource("fileSystemInitializationFailures")
  void testTestConnectionClassifiesFileSystemInitializationFailure(
      IOException failure, String expectedCategory) throws IOException, IllegalAccessException {
    FileSystemProvider provider = Mockito.mock(FileSystemProvider.class);
    when(provider.getFileSystem(any(), any())).thenThrow(failure);

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          ImmutableMap.of(LOCATION, TEST_ROOT_PATH),
          randomCatalogInfo("metalake", "catalog"),
          FILESET_PROPERTIES_METADATA);
      FieldUtils.writeField(
          catalogOperations, "fileSystemProvidersMap", ImmutableMap.of("file", provider), true);
      ConnectionFailedException exception =
          Assertions.assertThrows(
              ConnectionFailedException.class,
              () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));

      Assertions.assertEquals(
          "Failed to test Fileset catalog connection: location (" + expectedCategory + ")",
          exception.getMessage());
      Assertions.assertNull(exception.getCause());
    }
  }

  @Test
  void testTestConnectionPreservesLocationNotFoundAfterInitialization()
      throws IOException, IllegalAccessException {
    Path location = new Path(TEST_ROOT_PATH);
    FileSystem fileSystem = Mockito.mock(FileSystem.class);
    when(fileSystem.getUri()).thenReturn(location.toUri());
    when(fileSystem.getWorkingDirectory()).thenReturn(new Path("/"));
    when(fileSystem.listStatusIterator(any()))
        .thenThrow(
            new IOException("Cannot list location", new FileNotFoundException(TEST_ROOT_PATH)));
    FileSystemProvider provider = Mockito.mock(FileSystemProvider.class);
    when(provider.getFileSystem(any(), any())).thenReturn(fileSystem);

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          ImmutableMap.of(LOCATION, TEST_ROOT_PATH),
          randomCatalogInfo("metalake", "catalog"),
          FILESET_PROPERTIES_METADATA);
      FieldUtils.writeField(
          catalogOperations, "fileSystemProvidersMap", ImmutableMap.of("file", provider), true);
      ConnectionFailedException exception =
          Assertions.assertThrows(
              ConnectionFailedException.class,
              () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));

      Assertions.assertEquals(
          "Failed to test Fileset catalog connection: location (location not found)",
          exception.getMessage());
      Mockito.verify(fileSystem).close();
    }
  }

  @Test
  public void testTestConnectionAggregatesLocationResolutionAndProbeFailures() throws IOException {
    String unsupportedLocation = "unsupported://archive/{{catalog}}";
    Map<String, String> properties =
        ImmutableMap.of(
            PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "primary",
            "{{schema}}",
            PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "archive",
            unsupportedLocation);

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          properties, randomCatalogInfo("metalake", "catalog"), FILESET_PROPERTIES_METADATA);
      ConnectionFailedException exception =
          Assertions.assertThrows(
              ConnectionFailedException.class,
              () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));
      Assertions.assertTrue(
          exception
              .getMessage()
              .contains(
                  "location-primary (probe unsupported: unresolved placeholder {{schema}} in "
                      + "{{schema}}; no filesystem path was tested)"));
      Assertions.assertTrue(
          exception.getMessage().contains("location-archive (probe unsupported)"));
      Assertions.assertFalse(exception.getMessage().contains(unsupportedLocation));
    }
  }

  @Test
  public void testTestConnectionUsesVendedCredential() throws Exception {
    File location = new File(UNFORMALIZED_TEST_ROOT_PATH, "credential-vending");
    FileUtils.forceMkdir(location);
    Map<String, String> properties =
        ImmutableMap.of(
            LOCATION,
            location.toURI().toString(),
            CredentialConstants.CREDENTIAL_PROVIDERS,
            TestFilesetCredentialProvider.TYPE);
    AtomicBoolean credentialObserved = new AtomicBoolean(false);

    class CredentialAwareProvider extends LocalFileSystemProvider
        implements SupportsCredentialVending {
      @Override
      public FileSystem getFileSystem(Path path, Map<String, String> config) throws IOException {
        Configuration hadoopConfiguration = FileSystemUtils.createCompatibleConfiguration(config);
        Credential[] credentials =
            FileSystemUtils.getGvfsCredentialProvider(hadoopConfiguration).getCredentials();
        Assertions.assertEquals(1, credentials.length);
        Assertions.assertEquals(
            TestFilesetCredentialProvider.TYPE, credentials[0].credentialType());
        credentialObserved.set(true);
        return super.getFileSystem(path, config);
      }
    }
    FileSystemProvider provider = new CredentialAwareProvider();

    try (CatalogCredentialManager credentialManager =
            new CatalogCredentialManager("catalog", properties);
        FilesetCatalogOperations catalogOperations =
            new FilesetCatalogOperations(store, secretManager, () -> credentialManager)) {
      catalogOperations.initialize(
          properties, randomCatalogInfo("metalake", "catalog"), FILESET_PROPERTIES_METADATA);
      FieldUtils.writeField(
          catalogOperations, "fileSystemProvidersMap", ImmutableMap.of("file", provider), true);
      catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog"));
      Assertions.assertTrue(credentialObserved.get());
    }
  }

  @Test
  public void testTestConnectionUsesMultipleMatchingCredentialProviders() throws Exception {
    File location = new File(UNFORMALIZED_TEST_ROOT_PATH, "multiple-credential-providers");
    FileUtils.forceMkdir(location);
    Map<String, String> properties =
        ImmutableMap.of(
            LOCATION,
            location.toURI().toString(),
            CredentialConstants.CREDENTIAL_PROVIDERS,
            TestFilesetCredentialProvider.TYPE + "," + TestFilesetSecondCredentialProvider.TYPE);
    AtomicBoolean credentialsObserved = new AtomicBoolean(false);

    class CredentialAwareProvider extends LocalFileSystemProvider
        implements SupportsCredentialVending {
      @Override
      public FileSystem getFileSystem(Path path, Map<String, String> config) throws IOException {
        Configuration hadoopConfiguration = FileSystemUtils.createCompatibleConfiguration(config);
        Credential[] credentials =
            FileSystemUtils.getGvfsCredentialProvider(hadoopConfiguration).getCredentials();
        Assertions.assertEquals(2, credentials.length);
        Assertions.assertEquals(
            Set.of(TestFilesetCredentialProvider.TYPE, TestFilesetSecondCredentialProvider.TYPE),
            Arrays.stream(credentials).map(Credential::credentialType).collect(Collectors.toSet()));
        credentialsObserved.set(true);
        return super.getFileSystem(path, config);
      }
    }
    FileSystemProvider provider = new CredentialAwareProvider();

    try (CatalogCredentialManager credentialManager =
            new CatalogCredentialManager("catalog", properties);
        FilesetCatalogOperations catalogOperations =
            new FilesetCatalogOperations(store, secretManager, () -> credentialManager)) {
      catalogOperations.initialize(
          properties, randomCatalogInfo("metalake", "catalog"), FILESET_PROPERTIES_METADATA);
      FieldUtils.writeField(
          catalogOperations, "fileSystemProvidersMap", ImmutableMap.of("file", provider), true);
      catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog"));
      Assertions.assertTrue(credentialsObserved.get());
    }
  }

  @Test
  public void testTestConnectionReportsUnsupportedLocationProbe() throws IOException {
    String location = "unsupported://host/path";

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager)) {
      catalogOperations.initialize(
          ImmutableMap.of(LOCATION, location),
          randomCatalogInfo("metalake", "catalog"),
          FILESET_PROPERTIES_METADATA);
      ConnectionFailedException exception =
          Assertions.assertThrows(
              ConnectionFailedException.class,
              () -> catalogOperations.testConnection(NameIdentifier.of("metalake", "catalog")));
      Assertions.assertTrue(exception.getMessage().contains("location (probe unsupported)"));
      Assertions.assertFalse(exception.getMessage().contains(location));
    }
  }

  @Test
  void testCloseDoesNotCloseSharedCredentialManager() throws IOException {
    CatalogCredentialManager credentialManager = Mockito.mock(CatalogCredentialManager.class);

    try (FilesetCatalogOperations catalogOperations =
        new FilesetCatalogOperations(store, secretManager, () -> credentialManager)) {
      Assertions.assertSame(credentialManager, catalogOperations.catalogCredentialManager());
    }

    Mockito.verify(credentialManager, Mockito.never()).close();
  }

  @Test
  void testTrailSlash() throws IOException {
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {

      String location = "hdfs://localhost:9000";
      Map<String, String> catalogProperties = Maps.newHashMap();
      catalogProperties.put(LOCATION, location);

      ops.initialize(catalogProperties, randomCatalogInfo(), FILESET_PROPERTIES_METADATA);

      String schemaName = "schema1024";
      NameIdentifier nameIdentifier = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);

      Map<String, String> schemaProperties = Maps.newHashMap();
      schemaProperties.put(LOCATION, "hdfs://localhost:9000/user1");
      StringIdentifier stringId = StringIdentifier.fromId(idGenerator.nextId());
      schemaProperties =
          Maps.newHashMap(StringIdentifier.newPropertiesWithId(stringId, schemaProperties));

      Map<String, String> finalSchemaProperties = schemaProperties;

      // If not fixed by #5296, this method will throw java.lang.IllegalArgumentException:
      // java.net.URISyntaxException: Relative path in absolute URI: hdfs://localhost:9000schema1024
      // After #5296, this method will throw java.lang.RuntimeException: Failed to create
      // schema m1.c1.schema1024 location hdfs://localhost:9000/user1
      Exception exception =
          Assertions.assertThrows(
              Exception.class,
              () -> ops.createSchema(nameIdentifier, "comment", finalSchemaProperties));
      Assertions.assertTrue(exception.getCause() instanceof ConnectException);
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "..",
        "../outside",
        "/../outside",
        "/dir/../../outside",
        "dir/../file",
        " /../outside ",
        "/file\u0000name",
        "\u0000file",
        "/file\u0000"
      })
  void testRejectUnsafeSubPaths(String subPath) throws IOException {
    try (FilesetCatalogOperations operations =
        pathValidationOperations(mockFilesetForPathValidation())) {
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> operations.getFileLocation(PATH_VALIDATION_FILESET, subPath, null));
    }
  }

  @ParameterizedTest
  @MethodSource("validLocations")
  void testPreserveValidLocations(String storageLocation, String subPath, String expected)
      throws IOException {
    Fileset fileset = mockFilesetForPathValidation();
    when(fileset.storageLocations()).thenReturn(ImmutableMap.of("primary", storageLocation));
    try (FilesetCatalogOperations operations = pathValidationOperations(fileset)) {
      Assertions.assertEquals(
          expected, operations.getFileLocation(PATH_VALIDATION_FILESET, subPath, null));
    }
  }

  @Test
  void testSelectedLocationDefinesBoundary() throws IOException {
    Fileset fileset = mockFilesetForPathValidation();
    when(fileset.storageLocations())
        .thenReturn(
            ImmutableMap.of(
                "primary", "s3a://bucket/primary", "archive", "hdfs://namenode:8020/archive"));
    try (FilesetCatalogOperations operations = pathValidationOperations(fileset)) {
      Assertions.assertEquals(
          "s3a://bucket/primary/data",
          operations.getFileLocation(PATH_VALIDATION_FILESET, "/data", null));
      Assertions.assertEquals(
          "hdfs://namenode:8020/archive/data",
          operations.getFileLocation(PATH_VALIDATION_FILESET, "/data", "archive"));
      for (String location : fileset.storageLocations().keySet()) {
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> operations.getFileLocation(PATH_VALIDATION_FILESET, "/../outside", location));
      }
    }
  }

  @Test
  void testRejectAuthorityChangeAtFilesystemRoot() throws IOException {
    Fileset fileset = mockFilesetForPathValidation();
    when(fileset.storageLocations()).thenReturn(ImmutableMap.of("primary", "/"));
    try (FilesetCatalogOperations operations = pathValidationOperations(fileset)) {
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> operations.getFileLocation(PATH_VALIDATION_FILESET, "//other-host/outside", null));
    }
  }

  @ParameterizedTest
  @EnumSource(FilesetDataOperation.class)
  void testOperationHeadersCannotBypassValidation(FilesetDataOperation operation)
      throws IOException {
    try (FilesetCatalogOperations operations =
        pathValidationOperations(mockFilesetForPathValidation())) {
      CallerContext.CallerContextHolder.set(
          CallerContext.builder()
              .withContext(
                  ImmutableMap.of(
                      FilesetAuditConstants.HTTP_HEADER_FILESET_DATA_OPERATION, operation.name()))
              .build());
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> operations.getFileLocation(PATH_VALIDATION_FILESET, "/../outside", null));
    } finally {
      CallerContext.CallerContextHolder.remove();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "/", "/.", "/./", "//", "///"})
  void testRenameCannotTargetRootAliases(String subPath) throws IOException {
    try (FilesetCatalogOperations operations =
        pathValidationOperations(mockFilesetForPathValidation())) {
      CallerContext.CallerContextHolder.set(
          CallerContext.builder()
              .withContext(
                  ImmutableMap.of(
                      FilesetAuditConstants.HTTP_HEADER_FILESET_DATA_OPERATION,
                      FilesetDataOperation.RENAME.name()))
              .build());
      Assertions.assertThrows(
          GravitinoRuntimeException.class,
          () -> operations.getFileLocation(PATH_VALIDATION_FILESET, subPath, null));
    } finally {
      CallerContext.CallerContextHolder.remove();
    }
  }

  @Test
  void testRenameAllowsNonRootPathAlias() throws IOException {
    try (FilesetCatalogOperations operations =
        pathValidationOperations(mockFilesetForPathValidation())) {
      CallerContext.CallerContextHolder.set(
          CallerContext.builder()
              .withContext(
                  ImmutableMap.of(
                      FilesetAuditConstants.HTTP_HEADER_FILESET_DATA_OPERATION,
                      FilesetDataOperation.RENAME.name()))
              .build());
      Assertions.assertEquals(
          "file:///storage/fileset/dir/./file",
          operations.getFileLocation(PATH_VALIDATION_FILESET, "/dir/./file", null));
    } finally {
      CallerContext.CallerContextHolder.remove();
    }
  }

  @Test
  void testListFilesCannotReachSiblingSentinel(@TempDir File tempDir) throws IOException {
    File root = new File(tempDir, "root");
    File outside = new File(tempDir, "root-sibling");
    Files.createDirectories(root.toPath());
    Files.createDirectories(outside.toPath());
    Files.writeString(new File(outside, "sentinel.txt").toPath(), "outside the fileset");
    Fileset fileset = mockFilesetForPathValidation();
    when(fileset.storageLocations())
        .thenReturn(ImmutableMap.of("primary", root.toURI().toString()));

    try (FilesetCatalogOperations operations = pathValidationOperations(fileset);
        FileSystem fs = FileSystem.newInstanceLocal(new Configuration(false))) {
      doReturn(Collections.emptyMap())
          .when(operations)
          .mergeUpLevelConfigurations(any(), any(), any());
      doReturn(fs).when(operations).getFileSystemWithCache(any(), any());
      Assertions.assertEquals(1, fs.listStatus(new Path(outside.toURI())).length);
      Assertions.assertEquals(0, operations.listFiles(PATH_VALIDATION_FILESET, null, "/").length);
      Mockito.clearInvocations(operations);

      for (String subPath :
          new String[] {"/../root-sibling", "/../root-sibling/sentinel.txt", "/../missing"}) {
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> operations.listFiles(PATH_VALIDATION_FILESET, null, subPath));
      }
      Mockito.verify(operations, Mockito.never()).mergeUpLevelConfigurations(any(), any(), any());
      Mockito.verify(operations, Mockito.never()).getFileSystemWithCache(any(), any());
    }
  }

  @Test
  void testListFilesPreservesLiteralEncodedNames(@TempDir File tempDir) throws IOException {
    File root = new File(tempDir, "root");
    File child = new File(root, "%2e%2e");
    Files.createDirectories(child.toPath());
    Files.writeString(new File(child, "a..b + caf\u00e9.txt").toPath(), "inside the fileset");
    Fileset fileset = mockFilesetForPathValidation();
    when(fileset.storageLocations())
        .thenReturn(ImmutableMap.of("primary", root.toURI().toString()));

    try (FilesetCatalogOperations operations = pathValidationOperations(fileset);
        FileSystem fs = FileSystem.newInstanceLocal(new Configuration(false))) {
      doReturn(Collections.emptyMap())
          .when(operations)
          .mergeUpLevelConfigurations(any(), any(), any());
      doReturn(fs).when(operations).getFileSystemWithCache(any(), any());
      FileInfo[] files = operations.listFiles(PATH_VALIDATION_FILESET, null, "/%2e%2e");
      Assertions.assertEquals(1, files.length);
      Assertions.assertEquals("a..b + caf\u00e9.txt", files[0].name());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"dir\\name", "..\\outside", "dir\\..\\outside"})
  void testListFilesPreservesLiteralBackslashes(String childName, @TempDir File tempDir)
      throws IOException {
    Assumptions.assumeFalse(Path.WINDOWS, "Backslashes are path separators on Windows");
    File root = new File(tempDir, "root");
    File child = new File(root, childName);
    Files.createDirectories(child.toPath());
    Files.writeString(new File(child, "file\\name.txt").toPath(), "inside the fileset");
    String storageLocation = root.toURI().toString();
    Fileset fileset = mockFilesetForPathValidation();
    when(fileset.storageLocations()).thenReturn(ImmutableMap.of("primary", storageLocation));

    try (FilesetCatalogOperations operations = pathValidationOperations(fileset);
        FileSystem fs = FileSystem.newInstanceLocal(new Configuration(false))) {
      doReturn(Collections.emptyMap())
          .when(operations)
          .mergeUpLevelConfigurations(any(), any(), any());
      doReturn(fs).when(operations).getFileSystemWithCache(any(), any());
      String subPath = "/" + childName;
      Assertions.assertEquals(
          storageLocation + childName,
          operations.getFileLocation(PATH_VALIDATION_FILESET, subPath, null));
      FileInfo[] files = operations.listFiles(PATH_VALIDATION_FILESET, null, subPath);
      Assertions.assertEquals(1, files.length);
      Assertions.assertEquals("file\\name.txt", files[0].name());
    }
  }

  @Test
  public void testGetFileLocation() throws IOException {
    final long testId = generateTestId();
    final String catalogName = "catalog" + testId;
    final String schemaName = "schema" + testId;
    final String comment = "comment" + testId;
    final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;
    final String filesetName = "fileset" + testId;
    final String storageLocation =
        TEST_ROOT_PATH + "/" + catalogName + "/" + schemaName + "/" + filesetName;

    createSchema(schemaName, comment, null, schemaPath);
    Fileset fileset =
        createFileset(
            filesetName, schemaName, comment, Fileset.Type.MANAGED, null, storageLocation);

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);
      // test sub path starts with "/"
      String subPath1 = "/test/test.parquet";
      String fileLocation1 = ops.getFileLocation(filesetIdent, subPath1);
      Assertions.assertEquals(
          String.format("%s%s", fileset.storageLocation(), subPath1), fileLocation1);

      // test sub path not starts with "/"
      String subPath2 = "test/test.parquet";
      String fileLocation2 = ops.getFileLocation(filesetIdent, subPath2);
      Assertions.assertEquals(
          String.format("%s/%s", fileset.storageLocation(), subPath2), fileLocation2);

      // test sub path is null
      String subPath3 = null;
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> ops.getFileLocation(filesetIdent, subPath3));

      // test sub path is blank but not null
      String subPath4 = "";
      String fileLocation3 = ops.getFileLocation(filesetIdent, subPath4);
      Assertions.assertEquals(fileset.storageLocation(), fileLocation3);
    }

    // test mount a single file
    final String filesetName2 = "test_get_file_location_2";
    final String filesetLocation2 =
        TEST_ROOT_PATH + "/" + catalogName + "/" + schemaName + "/" + filesetName2;
    Path filesetLocationPath2 = new Path(filesetLocation2);
    createFileset(filesetName2, schemaName, comment, Fileset.Type.MANAGED, null, filesetLocation2);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager);
        FileSystem localFileSystem = filesetLocationPath2.getFileSystem(new Configuration())) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName2);
      // replace fileset location to a single file
      Assertions.assertTrue(localFileSystem.exists(filesetLocationPath2));
      Assertions.assertTrue(localFileSystem.getFileStatus(filesetLocationPath2).isDirectory());
      localFileSystem.delete(filesetLocationPath2, true);
      localFileSystem.create(filesetLocationPath2);
      Assertions.assertTrue(localFileSystem.exists(filesetLocationPath2));
      Assertions.assertTrue(localFileSystem.getFileStatus(filesetLocationPath2).isFile());

      String subPath = "/year=2024/month=07/day=22/test.parquet";
      Map<String, String> contextMap = Maps.newHashMap();
      contextMap.put(
          FilesetAuditConstants.HTTP_HEADER_FILESET_DATA_OPERATION,
          FilesetDataOperation.RENAME.name());
      CallerContext callerContext = CallerContext.builder().withContext(contextMap).build();
      CallerContext.CallerContextHolder.set(callerContext);

      // We have removed the check for single file in getFileLocation method.
      Assertions.assertDoesNotThrow(() -> ops.getFileLocation(filesetIdent, subPath));
    } finally {
      CallerContext.CallerContextHolder.remove();
    }

    // test rename with an empty subPath
    String filesetName3 = "test_get_file_location_3";
    String filesetLocation3 =
        TEST_ROOT_PATH + "/" + catalogName + "/" + schemaName + "/" + filesetName3;
    Path filesetLocationPath3 = new Path(filesetLocation3);
    createFileset(filesetName3, schemaName, comment, Fileset.Type.MANAGED, null, filesetLocation3);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager);
        FileSystem localFileSystem = filesetLocationPath3.getFileSystem(new Configuration())) {
      ops.initialize(Maps.newHashMap(), randomCatalogInfo(), FILESET_PROPERTIES_METADATA);
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName3);
      // replace fileset location to a single file
      Assertions.assertTrue(localFileSystem.exists(filesetLocationPath3));
      Assertions.assertTrue(localFileSystem.getFileStatus(filesetLocationPath3).isDirectory());
      localFileSystem.delete(filesetLocationPath3, true);
      localFileSystem.create(filesetLocationPath3);
      Assertions.assertTrue(localFileSystem.exists(filesetLocationPath3));
      Assertions.assertTrue(localFileSystem.getFileStatus(filesetLocationPath3).isFile());

      Map<String, String> contextMap = Maps.newHashMap();
      contextMap.put(
          FilesetAuditConstants.HTTP_HEADER_FILESET_DATA_OPERATION,
          FilesetDataOperation.RENAME.name());
      CallerContext callerContext = CallerContext.builder().withContext(contextMap).build();
      CallerContext.CallerContextHolder.set(callerContext);
      Assertions.assertThrows(
          GravitinoRuntimeException.class, () -> ops.getFileLocation(filesetIdent, ""));
    } finally {
      CallerContext.CallerContextHolder.remove();
    }

    // test storage location end with "/"
    String filesetName4 = "test_get_file_location_4";
    String filesetLocation4 =
        TEST_ROOT_PATH + "/" + catalogName + "/" + schemaName + "/" + filesetName4 + "/";
    NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName4);
    Fileset mockFileset = Mockito.mock(Fileset.class);
    when(mockFileset.name()).thenReturn(filesetName4);
    when(mockFileset.storageLocation()).thenReturn(filesetLocation4);
    when(mockFileset.storageLocations())
        .thenReturn(ImmutableMap.of(LOCATION_NAME_UNKNOWN, filesetLocation4));
    when(mockFileset.properties())
        .thenReturn(ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, LOCATION_NAME_UNKNOWN));

    // Constructed, so that its pools exist; the close() of a mock shuts down neither these nor the
    // scheduler.
    FilesetCatalogOperations constructed =
        Mockito.mock(
            FilesetCatalogOperations.class,
            Mockito.withSettings().useConstructor(store, secretManager));
    ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1);
    try (FilesetCatalogOperations mockOps = constructed) {
      mockOps.hadoopConf = new Configuration();
      mockOps.conf = Maps.newHashMap();
      mockOps.scheduler = scheduler;
      mockOps.fileSystemCache =
          Caffeine.newBuilder()
              .expireAfterAccess(1000 * 60 * 60 /* 1 hour */, TimeUnit.MILLISECONDS)
              .removalListener(
                  (ignored, value, cause) -> {
                    if (value == null) {
                      return;
                    }
                    try {
                      ((FileSystem) value).close();
                    } catch (IOException e) {
                      // Ignore
                    }
                  })
              .scheduler(Scheduler.forScheduledExecutorService(mockOps.scheduler))
              .buildAsync();
      FieldUtils.writeField(
          mockOps,
          "fileSystemProvidersMap",
          ImmutableMap.<String, FileSystemProvider>builder()
              .putAll(FileSystemUtils.getFileSystemProviders())
              .build(),
          true);
      // Set by initialize, which the mock skips.
      FieldUtils.writeField(mockOps, "propertiesMetadata", FILESET_PROPERTIES_METADATA, true);
      when(mockOps.loadFileset(filesetIdent)).thenReturn(mockFileset);
      when(mockOps.getConf()).thenReturn(Maps.newHashMap());
      String subPath = "/test/test.parquet";
      when(mockOps.getFileLocation(filesetIdent, subPath)).thenCallRealMethod();
      when(mockOps.getFileLocation(filesetIdent, subPath, null)).thenCallRealMethod();
      when(mockOps.createFileSystemIfLoginMatches(any(), any(), any(), any()))
          .thenAnswer(invocation -> FileSystem.newInstance(new Configuration()));
      when(mockOps.getFileSystemWithCache(any(), any())).thenCallRealMethod();
      String fileLocation = mockOps.getFileLocation(filesetIdent, subPath);
      Assertions.assertEquals(
          String.format("%s%s", mockFileset.storageLocation(), subPath.substring(1)), fileLocation);

      FileSystem fs1 =
          mockOps.getFileSystemWithCache(new Path("file:///dir1/subdir/file1"), mockOps.getConf());

      FileSystem fs2 =
          mockOps.getFileSystemWithCache(new Path("file:///dir1/subdir/file2"), mockOps.getConf());

      Assertions.assertNotNull(fs1);
      Assertions.assertSame(fs1, fs2);
      Mockito.verify(mockOps, Mockito.times(1))
          .createFileSystemIfLoginMatches(any(), any(), any(), any());
      fs1.close();
    } catch (Exception e) {
      throw new RuntimeException(e);
    } finally {
      constructed.fileSystemExecutor.shutdownNow();
      constructed.loginSettingsExecutor.shutdownNow();
      scheduler.shutdownNow();
    }
  }

  @Test
  public void testCreateSchemaWithDifferentUser() throws Exception {
    // Create schema with user "alice"
    UserPrincipal principal = new UserPrincipal("alice");
    Schema schemaCreatedByAlice =
        PrincipalUtils.doAs(
            principal,
            () -> {
              final long testId = generateTestId();
              final String schemaName = "schema" + testId;
              final String comment = "comment" + testId;
              final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;
              return createSchema(schemaName, comment, null, schemaPath, false);
            });

    Assertions.assertNotNull(schemaCreatedByAlice);
    Assertions.assertEquals("alice", schemaCreatedByAlice.auditInfo().creator());

    UserPrincipal bobPrincipal = new UserPrincipal("bob");
    Schema schemaCreatedByBob =
        PrincipalUtils.doAs(
            bobPrincipal,
            () -> {
              final long testId = generateTestId();
              final String schemaName = "schema" + testId;
              final String comment = "comment" + testId;
              final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;
              // Create schema with user "bob"
              return createSchema(schemaName, comment, null, schemaPath, false);
            });
    Assertions.assertNotNull(schemaCreatedByBob);
    Assertions.assertEquals("bob", schemaCreatedByBob.auditInfo().creator());

    UserPrincipal lucyPrincipal = new UserPrincipal("lucy");
    Schema schemaCreatedByLucy =
        PrincipalUtils.doAs(
            lucyPrincipal,
            () -> {
              final long testId = generateTestId();
              final String schemaName = "schema" + testId;
              final String comment = "comment" + testId;
              final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;
              // Create schema with user "lucy"
              return createSchema(schemaName, comment, null, schemaPath, false);
            });
    Assertions.assertNotNull(schemaCreatedByLucy);
    Assertions.assertEquals("lucy", schemaCreatedByLucy.auditInfo().creator());
  }

  @Test
  public void testLocationPlaceholdersWithException() throws IOException {
    // test empty placeholder value
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String filesetName = "fileset" + testId;
    String storageLocation = TEST_ROOT_PATH + "/{{fileset}}/{{user}}/{{id}}";

    createSchema(schemaName, null, null, null);

    Exception exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                createFileset(
                    filesetName,
                    schemaName,
                    "comment",
                    Fileset.Type.MANAGED,
                    null,
                    storageLocation,
                    ImmutableMap.of("user", "tom")));
    Assertions.assertEquals("No value found for placeholder: user", exception.getMessage());

    // test placeholder value not found
    String storageLocation1 = TEST_ROOT_PATH + "/{{fileset}}/{{}}";
    Exception exception1 =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                createFileset(
                    filesetName,
                    schemaName,
                    "comment",
                    Fileset.Type.MANAGED,
                    null,
                    storageLocation1,
                    ImmutableMap.of("user", "tom")));
    Assertions.assertEquals(
        "Placeholder in location should not be empty, location: " + storageLocation1,
        exception1.getMessage());
  }

  @ParameterizedTest
  @MethodSource("locationWithPlaceholdersArguments")
  public void testPlaceholdersInLocation(
      String name,
      Fileset.Type type,
      String catalogPath,
      String schemaPath,
      String storageLocation,
      Map<String, String> placeholders,
      String expect)
      throws IOException {
    String schemaName = "s1_" + name;
    String comment = "comment_s1";
    Map<String, String> catalogProps = Maps.newHashMap();
    if (catalogPath != null) {
      catalogProps.put(LOCATION, catalogPath);
    }

    NameIdentifier schemaIdent = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(catalogProps, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      if (!ops.schemaExists(schemaIdent)) {
        createSchema(schemaName, comment, catalogPath, schemaPath);
      }
      Fileset fileset =
          createFileset(
              name, schemaName, "comment", type, catalogPath, storageLocation, placeholders);

      Assertions.assertEquals(name, fileset.name());
      Assertions.assertEquals(type, fileset.type());
      Assertions.assertEquals("comment", fileset.comment());
      Assertions.assertEquals(expect, fileset.storageLocation());
      placeholders.forEach((k, v) -> Assertions.assertEquals(fileset.properties().get(k), v));

      // Test load
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, name);
      Fileset loadedFileset = ops.loadFileset(filesetIdent);
      Assertions.assertEquals(name, loadedFileset.name());
      Assertions.assertEquals(type, loadedFileset.type());
      Assertions.assertEquals("comment", loadedFileset.comment());
      Assertions.assertEquals(expect, loadedFileset.storageLocation());

      // Test drop
      ops.dropFileset(filesetIdent);
      Path expectedPath = new Path(expect);
      FileSystem fs = expectedPath.getFileSystem(new Configuration());
      if (type == Fileset.Type.MANAGED) {
        Assertions.assertFalse(fs.exists(expectedPath));
      } else {
        Assertions.assertTrue(fs.exists(expectedPath));
      }
      // clean expected path if exist
      fs.delete(expectedPath, true);

      // Test drop non-existent fileset
      Assertions.assertFalse(ops.dropFileset(filesetIdent), "fileset should be non-existent");
    }
  }

  @ParameterizedTest
  @MethodSource("multipleLocationsArguments")
  public void testMultipleLocations(
      String name,
      Fileset.Type type,
      Map<String, String> catalogPaths,
      Map<String, String> schemaPaths,
      Map<String, String> storageLocations,
      Map<String, String> filesetProps,
      Map<String, String> expect)
      throws IOException {
    String schemaName = "s1_" + name;
    String comment = "comment_s1";

    NameIdentifier schemaIdent = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(catalogPaths, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      if (!ops.schemaExists(schemaIdent)) {
        createMultiLocationSchema(schemaName, comment, catalogPaths, schemaPaths);
      }
      Fileset fileset =
          createMultiLocationFileset(
              name, schemaName, "comment", type, catalogPaths, storageLocations, filesetProps);

      Assertions.assertEquals(name, fileset.name());
      Assertions.assertEquals(type, fileset.type());
      Assertions.assertEquals("comment", fileset.comment());
      Assertions.assertEquals(expect, fileset.storageLocations());
      Assertions.assertEquals(
          fileset.storageLocation(), fileset.storageLocations().get(LOCATION_NAME_UNKNOWN));
      Assertions.assertNotNull(fileset.properties().get(PROPERTY_DEFAULT_LOCATION_NAME));
      if (filesetProps != null && filesetProps.containsKey(PROPERTY_DEFAULT_LOCATION_NAME)) {
        Assertions.assertEquals(
            filesetProps.get(PROPERTY_DEFAULT_LOCATION_NAME),
            fileset.properties().get(PROPERTY_DEFAULT_LOCATION_NAME));
      }
      if (filesetProps == null || !filesetProps.containsKey(PROPERTY_DEFAULT_LOCATION_NAME)) {}

      // Test load
      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, name);
      Fileset loadedFileset = ops.loadFileset(filesetIdent);
      Assertions.assertEquals(name, loadedFileset.name());
      Assertions.assertEquals(type, loadedFileset.type());
      Assertions.assertEquals("comment", loadedFileset.comment());
      Assertions.assertEquals(expect, loadedFileset.storageLocations());
      Assertions.assertEquals(
          loadedFileset.storageLocation(),
          loadedFileset.storageLocations().get(LOCATION_NAME_UNKNOWN));

      // Test drop
      Assertions.assertTrue(ops.dropFileset(filesetIdent));
      for (Map.Entry<String, String> location : expect.entrySet()) {
        Path expectedPath = new Path(location.getValue());
        FileSystem fs = expectedPath.getFileSystem(new Configuration());
        if (type == Fileset.Type.MANAGED) {
          Assertions.assertFalse(fs.exists(expectedPath));
        } else {
          Assertions.assertTrue(
              fs.exists(expectedPath),
              "location with name "
                  + location.getKey()
                  + " should exist, path: "
                  + location.getValue());
        }
      }

      // clean expected path if exist
      try (FileSystem fs = FileSystem.newInstance(new Configuration())) {
        for (String location : expect.values()) {
          fs.delete(new Path(location), true);
        }
      }

      // Test drop non-existent fileset
      Assertions.assertFalse(ops.dropFileset(filesetIdent), "fileset should be non-existent");
    }
  }

  @Test
  public void testCreateFilesetRejectsInheritedTooLongLocationName() throws IOException {
    String tooLongLocationName =
        StringUtils.repeat("l", EntityFieldLimits.MAX_STORAGE_LOCATION_NAME_LENGTH + 1);
    String locationPath = TEST_ROOT_PATH + "/inherited_long_location";
    Map<String, String> catalogPaths =
        ImmutableMap.of(
            PROPERTY_MULTIPLE_LOCATIONS_PREFIX + tooLongLocationName, locationPath + "_catalog");
    Map<String, String> schemaPaths =
        ImmutableMap.of(
            PROPERTY_MULTIPLE_LOCATIONS_PREFIX + tooLongLocationName, locationPath + "_schema");

    // The location name is inherited from the catalog location.
    createMultiLocationSchema("s_inherit_catalog", "comment", ImmutableMap.of(), ImmutableMap.of());
    assertInheritedLocationRejected(
        "s_inherit_catalog",
        catalogPaths,
        locationPath + "_catalog/s_inherit_catalog/fileset_inherit");

    // The location name is inherited from the schema location.
    createMultiLocationSchema("s_inherit_schema", "comment", ImmutableMap.of(), schemaPaths);
    assertInheritedLocationRejected(
        "s_inherit_schema", ImmutableMap.of(), locationPath + "_schema/fileset_inherit");
  }

  private void assertInheritedLocationRejected(
      String schemaName, Map<String, String> catalogPaths, String filesetPath) throws IOException {
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                createMultiLocationFileset(
                    "fileset_inherit",
                    schemaName,
                    null,
                    Fileset.Type.MANAGED,
                    catalogPaths,
                    ImmutableMap.of(),
                    null));
    Assertions.assertEquals(
        "The storage location name of the fileset must not exceed 256 characters",
        exception.getMessage());

    // No directory is left behind for the rejected fileset.
    Path path = new Path(filesetPath);
    try (FileSystem fs = path.getFileSystem(new Configuration())) {
      Assertions.assertFalse(fs.exists(path));
    }
  }

  @Test
  public void testCreateMultipleLocationsWithExceptions() throws IOException {
    // empty location name in catalog location
    Map<String, String> illegalLocations =
        ImmutableMap.of(PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "", TEST_ROOT_PATH + "/catalog31_1");
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      Exception exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  ops.initialize(
                      illegalLocations,
                      randomCatalogInfo("m1", "c1"),
                      FILESET_PROPERTIES_METADATA));
      Assertions.assertEquals("Location name must not be blank", exception.getMessage());

      // empty location name in schema location
      ops.initialize(ImmutableMap.of(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);
      exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  createMultiLocationSchema("s1", "comment", ImmutableMap.of(), illegalLocations));
      Assertions.assertEquals("Location name must not be blank", exception.getMessage());

      // empty location in catalog location
      Map<String, String> illegalLocations2 =
          new HashMap<String, String>() {
            {
              put(PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1", null);
            }
          };
      exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  ops.initialize(
                      illegalLocations2,
                      randomCatalogInfo("m1", "c1"),
                      FILESET_PROPERTIES_METADATA));
      Assertions.assertEquals(
          "Location value must not be blank for location name: v1", exception.getMessage());

      // empty location in schema location
      exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  createMultiLocationSchema(
                      "s1", "comment", ImmutableMap.of(), ImmutableMap.of("location", "")));
      Assertions.assertEquals(
          "The value of the schema property location must not be blank", exception.getMessage());

      // storage location is parent of schema location
      Schema multipLocationSchema =
          createMultiLocationSchema(
              "s1",
              "comment",
              ImmutableMap.of(),
              ImmutableMap.of(
                  PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1", TEST_ROOT_PATH + "/s1/a/b/c"));
      exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  createMultiLocationFileset(
                      "fileset_test",
                      multipLocationSchema.name(),
                      null,
                      Fileset.Type.MANAGED,
                      ImmutableMap.of(),
                      ImmutableMap.of(LOCATION_NAME_UNKNOWN, TEST_ROOT_PATH + "/s1/a"),
                      null));
      Assertions.assertTrue(
          exception
              .getMessage()
              .contains(
                  "The fileset property default-location-name must be set and must be one of the fileset locations"),
          "Exception message: " + exception.getMessage());

      // empty location name in storage location
      exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  createMultiLocationFileset(
                      "fileset_test",
                      "s1",
                      null,
                      Fileset.Type.MANAGED,
                      ImmutableMap.of(),
                      ImmutableMap.of("", TEST_ROOT_PATH + "/fileset31"),
                      null));
      Assertions.assertEquals("Location name must not be blank", exception.getMessage());

      // too long location name in storage location
      String tooLongLocationName =
          StringUtils.repeat("l", EntityFieldLimits.MAX_STORAGE_LOCATION_NAME_LENGTH + 1);
      exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  createMultiLocationFileset(
                      "fileset_test",
                      "s1",
                      null,
                      Fileset.Type.MANAGED,
                      ImmutableMap.of(),
                      ImmutableMap.of(tooLongLocationName, TEST_ROOT_PATH + "/fileset31"),
                      null));
      Assertions.assertEquals(
          "The storage location name of the fileset must not exceed 256 characters",
          exception.getMessage());

      // empty fileset storage location
      exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  createMultiLocationFileset(
                      "fileset_test",
                      "s1",
                      null,
                      Fileset.Type.MANAGED,
                      ImmutableMap.of(),
                      ImmutableMap.of("location1", ""),
                      null));
      Assertions.assertEquals(
          "Storage location must not be blank for location name: location1",
          exception.getMessage());
    }
  }

  @Test
  public void testGetTargetLocation() throws IOException {
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          Collections.emptyMap(), randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);

      Fileset fileset = Mockito.mock(Fileset.class);
      when(fileset.name()).thenReturn("fileset_single_location");
      when(fileset.storageLocations())
          .thenReturn(ImmutableMap.of(LOCATION_NAME_UNKNOWN, "file://a/b/c"));
      when(fileset.properties())
          .thenReturn(ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, LOCATION_NAME_UNKNOWN));
      Assertions.assertEquals("file://a/b/c", ops.getTargetLocation(fileset));

      try (MockedStatic<CallerContext.CallerContextHolder> callerContextHolder =
          mockStatic(CallerContext.CallerContextHolder.class)) {
        CallerContext callerContext = Mockito.mock(CallerContext.class);
        when(callerContext.context())
            .thenReturn(
                ImmutableMap.of(
                    CredentialConstants.HTTP_HEADER_CURRENT_LOCATION_NAME, LOCATION_NAME_UNKNOWN));
        callerContextHolder.when(CallerContext.CallerContextHolder::get).thenReturn(callerContext);
        Assertions.assertEquals("file://a/b/c", ops.getTargetLocation(fileset));
      }

      Fileset filesetWithMultipleLocation = Mockito.mock(Fileset.class);
      when(filesetWithMultipleLocation.name()).thenReturn("fileset_multiple_location");
      when(filesetWithMultipleLocation.storageLocations())
          .thenReturn(
              ImmutableMap.of(
                  LOCATION_NAME_UNKNOWN,
                  "file://a/b/c",
                  "location_1",
                  "file://a/b/d",
                  "location_2",
                  "file://a/b/e"));
      when(filesetWithMultipleLocation.properties())
          .thenReturn(ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "location_1"));
      Assertions.assertEquals("file://a/b/d", ops.getTargetLocation(filesetWithMultipleLocation));

      try (MockedStatic<CallerContext.CallerContextHolder> callerContextHolder =
          mockStatic(CallerContext.CallerContextHolder.class)) {
        CallerContext callerContext = Mockito.mock(CallerContext.class);
        when(callerContext.context())
            .thenReturn(
                ImmutableMap.of(
                    CredentialConstants.HTTP_HEADER_CURRENT_LOCATION_NAME, "location_2"));
        callerContextHolder.when(CallerContext.CallerContextHolder::get).thenReturn(callerContext);
        Assertions.assertEquals("file://a/b/e", ops.getTargetLocation(filesetWithMultipleLocation));
      }
    }
  }

  @Test
  @Timeout(20)
  void testGetFileSystemTimeoutThrowsException() throws Exception {
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "entityStore", new RelationalEntityStore(), true);

    try (FilesetCatalogOperations filesetCatalogOperations = new FilesetCatalogOperations()) {
      LocalFileSystemProvider localFileSystemProvider = Mockito.mock(LocalFileSystemProvider.class);
      when(localFileSystemProvider.scheme()).thenReturn("file");
      when(localFileSystemProvider.getFileSystem(Mockito.any(Path.class), Mockito.anyMap()))
          .thenAnswer(
              invocation -> {
                // Block 100s, however, the timeout is set to 6s by default in
                // FilesetCatalogOperations, so it's expected to be over within 10s
                Awaitility.await().forever().until(() -> false);
                return new LocalFileSystem();
              });
      Map<String, FileSystemProvider> fileSystemProviderMapOriginal = new HashMap<>();
      fileSystemProviderMapOriginal.put("file", localFileSystemProvider);
      FieldUtils.writeField(
          filesetCatalogOperations, "fileSystemProvidersMap", fileSystemProviderMapOriginal, true);

      FieldUtils.writeField(
          filesetCatalogOperations, "propertiesMetadata", FILESET_PROPERTIES_METADATA, true);

      // We use Annotation `Timeout` to make sure the test will not run forever as `getFileSystem`
      // will throw IOException after timeout(6s)
      Exception e =
          Assertions.assertThrows(
              IOException.class,
              () -> {
                try {
                  filesetCatalogOperations.getFileSystem(
                      new Path("file:///tmp"), ImmutableMap.of());
                } catch (Exception xe) {
                  throw xe;
                }
              });

      Assertions.assertTrue(e.getMessage().contains("Failed to get FileSystem for path"));
    }
  }

  @Test
  void testGetFileSystemWithCacheErrorDoesNotExposeConfiguration() throws IOException {
    String catalogPath = TEST_ROOT_PATH + "/catalog_fs_error_" + generateTestId();
    Path path = new Path(catalogPath);
    Map<String, String> conf =
        ImmutableMap.of(
            "s3-access-key-id", "DUMMY_ACCESS_KEY_ID",
            "s3-secret-access-key", "DUMMY_SECRET_ACCESS_KEY");
    IOException cause = new IOException("Failed to create file system");

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      ops.fileSystemCache.synchronous().invalidateAll();
      Mockito.doThrow(cause)
          .when(ops)
          .createFileSystemIfLoginMatches(
              Mockito.eq(path), Mockito.eq(conf), Mockito.anyString(), Mockito.any());

      GravitinoRuntimeException e =
          Assertions.assertThrows(
              GravitinoRuntimeException.class, () -> ops.getFileSystemWithCache(path, conf));

      Assertions.assertSame(cause, e.getCause());
      Assertions.assertTrue(e.getMessage().contains(catalogPath));
      Assertions.assertFalse(e.getMessage().contains("DUMMY_ACCESS_KEY_ID"));
      Assertions.assertFalse(e.getMessage().contains("DUMMY_SECRET_ACCESS_KEY"));
    }
  }

  private static Stream<Arguments> multipleLocationsArguments() {
    return Stream.of(
        // Honor the catalog location
        Arguments.of(
            "fileset51",
            Fileset.Type.MANAGED,
            ImmutableMap.of(
                LOCATION,
                TEST_ROOT_PATH + "/catalog31_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/catalog31_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/catalog31_2/{{schema}}/{{fileset}}"),
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/catalog31_1/s1_fileset51/fileset51",
                "v1",
                TEST_ROOT_PATH + "/catalog31_1/s1_fileset51/fileset51",
                "v2",
                TEST_ROOT_PATH + "/catalog31_2/s1_fileset51/fileset51")),
        Arguments.of(
            // honor the schema location
            "fileset52",
            Fileset.Type.MANAGED,
            ImmutableMap.of(),
            ImmutableMap.of(
                LOCATION,
                TEST_ROOT_PATH + "/s1_fileset52_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/s1_fileset52_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/s1_fileset52_2/{{fileset}}"),
            ImmutableMap.of(),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v2"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/s1_fileset52_1/fileset52",
                "v1",
                TEST_ROOT_PATH + "/s1_fileset52_1/fileset52",
                "v2",
                TEST_ROOT_PATH + "/s1_fileset52_2/fileset52")),
        Arguments.of(
            // honor the schema location
            "fileset53",
            Fileset.Type.MANAGED,
            ImmutableMap.of(
                LOCATION,
                TEST_ROOT_PATH + "/catalog32_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/catalog32_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/catalog32_2/{{schema}}/{{fileset}}"),
            ImmutableMap.of(
                LOCATION,
                TEST_ROOT_PATH + "/s1_fileset53_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/s1_fileset53_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/s1_fileset53_2/{{fileset}}"),
            ImmutableMap.of(),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "unknown"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/s1_fileset53_1/fileset53",
                "v1",
                TEST_ROOT_PATH + "/s1_fileset53_1/fileset53",
                "v2",
                TEST_ROOT_PATH + "/s1_fileset53_2/fileset53")),
        Arguments.of(
            // honor the storage location
            "fileset54",
            Fileset.Type.MANAGED,
            ImmutableMap.of(
                LOCATION,
                TEST_ROOT_PATH + "/catalog33_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/catalog33_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/catalog33_2/{{schema}}/{{fileset}}"),
            ImmutableMap.of(
                LOCATION,
                TEST_ROOT_PATH + "/s1_fileset54_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/s1_fileset54_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/s1_fileset54_2/{{fileset}}"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset54_1",
                "v1",
                TEST_ROOT_PATH + "/fileset54_1",
                "v2",
                TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset54_1",
                "v1",
                TEST_ROOT_PATH + "/fileset54_1",
                "v2",
                TEST_ROOT_PATH + "/fileset54_2")),
        Arguments.of(
            // honor the storage location
            "fileset55",
            Fileset.Type.MANAGED,
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset55_1",
                "v1",
                TEST_ROOT_PATH + "/fileset55_1",
                "v2",
                TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset55_1",
                "v1",
                TEST_ROOT_PATH + "/fileset55_1",
                "v2",
                TEST_ROOT_PATH + "/fileset55_2")),
        Arguments.of(
            // honor the storage location
            "fileset56",
            Fileset.Type.MANAGED,
            ImmutableMap.of(
                LOCATION,
                TEST_ROOT_PATH + "/catalog34_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/catalog34_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/catalog34_2/{{schema}}/{{fileset}}"),
            ImmutableMap.of(),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset56_1",
                "v1",
                TEST_ROOT_PATH + "/fileset56_1",
                "v2",
                TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset56_1",
                "v1",
                TEST_ROOT_PATH + "/fileset56_1",
                "v2",
                TEST_ROOT_PATH + "/fileset56_2")),
        Arguments.of(
            // honor partial catalog/schema/fileset locations
            "fileset510",
            Fileset.Type.MANAGED,
            ImmutableMap.of(
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/catalog34_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/catalog34_2",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v3",
                TEST_ROOT_PATH + "/catalog34_3"),
            ImmutableMap.of(
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/s1_fileset510_2",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v3",
                TEST_ROOT_PATH + "/s1_{{fileset}}_3",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v4",
                TEST_ROOT_PATH + "/s1_fileset510_4"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset510",
                "v3",
                TEST_ROOT_PATH + "/fileset510_3",
                "v4",
                TEST_ROOT_PATH + "/fileset510_4",
                "v5",
                TEST_ROOT_PATH + "/{{fileset}}_5"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v5"),
            ImmutableMap.<String, String>builder()
                .put(LOCATION_NAME_UNKNOWN, TEST_ROOT_PATH + "/fileset510")
                .put("v1", TEST_ROOT_PATH + "/catalog34_1/s1_fileset510/fileset510")
                .put("v2", TEST_ROOT_PATH + "/s1_fileset510_2/fileset510")
                .put("v3", TEST_ROOT_PATH + "/fileset510_3")
                .put("v4", TEST_ROOT_PATH + "/fileset510_4")
                .put("v5", TEST_ROOT_PATH + "/fileset510_5")
                .build()),
        Arguments.of(
            // test without unnamed storage location
            "fileset511",
            Fileset.Type.MANAGED,
            ImmutableMap.of(
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/catalog34_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/catalog34_2/{{schema}}/{{fileset}}"),
            ImmutableMap.of(),
            ImmutableMap.of(
                "v1", TEST_ROOT_PATH + "/fileset511_1", "v2", TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                "v1", TEST_ROOT_PATH + "/fileset511_1", "v2", TEST_ROOT_PATH + "/fileset511_2")),
        Arguments.of(
            // test single location without unnamed storage location
            "fileset512",
            Fileset.Type.MANAGED,
            ImmutableMap.of(
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/catalog34_2/{{schema}}/{{fileset}}"),
            ImmutableMap.of(),
            ImmutableMap.of("v1", TEST_ROOT_PATH + "/{{fileset}}_2"),
            null,
            ImmutableMap.of("v1", TEST_ROOT_PATH + "/fileset512_2")),
        Arguments.of(
            // honor the storage location
            "fileset57",
            Fileset.Type.EXTERNAL,
            ImmutableMap.of(
                LOCATION,
                TEST_ROOT_PATH + "/catalog35_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/catalog35_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/catalog35_2/{{schema}}/{{fileset}}"),
            ImmutableMap.of(
                LOCATION,
                TEST_ROOT_PATH + "/s1_fileset57_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/s1_fileset57_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/s1_fileset57_2/{{fileset}}"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset57_1",
                "v1",
                TEST_ROOT_PATH + "/fileset57_1",
                "v2",
                TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset57_1",
                "v1",
                TEST_ROOT_PATH + "/fileset57_1",
                "v2",
                TEST_ROOT_PATH + "/fileset57_2")),
        Arguments.of(
            // honor the storage location
            "fileset58",
            Fileset.Type.EXTERNAL,
            ImmutableMap.of(),
            ImmutableMap.of(
                LOCATION,
                TEST_ROOT_PATH + "/s1_fileset58_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                TEST_ROOT_PATH + "/s1_fileset58_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                TEST_ROOT_PATH + "/s1_fileset58_2/{{fileset}}"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset58_1",
                "v1",
                TEST_ROOT_PATH + "/fileset58_1",
                "v2",
                TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset58_1",
                "v1",
                TEST_ROOT_PATH + "/fileset58_1",
                "v2",
                TEST_ROOT_PATH + "/fileset58_2")),
        Arguments.of(
            // honor the storage location
            "fileset59",
            Fileset.Type.EXTERNAL,
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset59",
                "v1",
                TEST_ROOT_PATH + "/fileset59",
                "v2",
                TEST_ROOT_PATH + "/{{fileset}}"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset59",
                "v1",
                TEST_ROOT_PATH + "/fileset59",
                "v2",
                TEST_ROOT_PATH + "/fileset59")),
        // Honor the catalog location
        Arguments.of(
            "fileset501",
            Fileset.Type.MANAGED,
            ImmutableMap.of(
                LOCATION,
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog301_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog301_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog301_2/{{schema}}/{{fileset}}"),
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/catalog301_1/s1_fileset501/fileset501",
                "v1",
                TEST_ROOT_PATH + "/catalog301_1/s1_fileset501/fileset501",
                "v2",
                TEST_ROOT_PATH + "/catalog301_2/s1_fileset501/fileset501")),
        Arguments.of(
            // honor the schema location
            "fileset502",
            Fileset.Type.MANAGED,
            ImmutableMap.of(),
            ImmutableMap.of(
                LOCATION,
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset502_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset502_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset502_2/{{fileset}}"),
            ImmutableMap.of(),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/s1_fileset502_1/fileset502",
                "v1",
                TEST_ROOT_PATH + "/s1_fileset502_1/fileset502",
                "v2",
                TEST_ROOT_PATH + "/s1_fileset502_2/fileset502")),
        Arguments.of(
            // honor the schema location
            "fileset503",
            Fileset.Type.MANAGED,
            ImmutableMap.of(
                LOCATION,
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog302_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog302_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog302_2/{{schema}}/{{fileset}}"),
            ImmutableMap.of(
                LOCATION,
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset503_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset503_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset503_2/{{fileset}}"),
            ImmutableMap.of(),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/s1_fileset503_1/fileset503",
                "v1",
                TEST_ROOT_PATH + "/s1_fileset503_1/fileset503",
                "v2",
                TEST_ROOT_PATH + "/s1_fileset503_2/fileset503")),
        Arguments.of(
            // honor the storage location
            "fileset504",
            Fileset.Type.MANAGED,
            ImmutableMap.of(
                LOCATION,
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog303_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog303_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog303_2/{{schema}}/{{fileset}}"),
            ImmutableMap.of(
                LOCATION,
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset504_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset504_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset504_2/{{fileset}}"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset504_1",
                "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset504_1",
                "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset504_1",
                "v1",
                TEST_ROOT_PATH + "/fileset504_1",
                "v2",
                TEST_ROOT_PATH + "/fileset504_2")),
        Arguments.of(
            // honor the storage location
            "fileset505",
            Fileset.Type.MANAGED,
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset505_1",
                "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset505_1",
                "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset505_1",
                "v1",
                TEST_ROOT_PATH + "/fileset505_1",
                "v2",
                TEST_ROOT_PATH + "/fileset505_2")),
        Arguments.of(
            // honor the storage location
            "fileset506",
            Fileset.Type.MANAGED,
            ImmutableMap.of(
                LOCATION,
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog304_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog304_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog304_2/{{schema}}/{{fileset}}"),
            ImmutableMap.of(),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset506_1",
                "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset506_1",
                "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset506_1",
                "v1",
                TEST_ROOT_PATH + "/fileset506_1",
                "v2",
                TEST_ROOT_PATH + "/fileset506_2")),
        Arguments.of(
            // honor the storage location
            "fileset507",
            Fileset.Type.EXTERNAL,
            ImmutableMap.of(
                LOCATION,
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog305_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog305_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/catalog305_2"),
            ImmutableMap.of(
                LOCATION,
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset507_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset507_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset507_2"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset507_1",
                "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset507_1",
                "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset507_1",
                "v1",
                TEST_ROOT_PATH + "/fileset507_1",
                "v2",
                TEST_ROOT_PATH + "/fileset507_2")),
        Arguments.of(
            // honor the storage location
            "fileset508",
            Fileset.Type.EXTERNAL,
            ImmutableMap.of(),
            ImmutableMap.of(
                LOCATION,
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset508_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset508_1",
                PROPERTY_MULTIPLE_LOCATIONS_PREFIX + "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset508_2"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset508_1",
                "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset508_1",
                "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset508_1",
                "v1",
                TEST_ROOT_PATH + "/fileset508_1",
                "v2",
                TEST_ROOT_PATH + "/fileset508_2")),
        Arguments.of(
            // honor the storage location
            "fileset509",
            Fileset.Type.EXTERNAL,
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset509_1",
                "v1",
                UNFORMALIZED_TEST_ROOT_PATH + "/fileset509_1",
                "v2",
                UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}_2"),
            ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "v1"),
            ImmutableMap.of(
                LOCATION_NAME_UNKNOWN,
                TEST_ROOT_PATH + "/fileset509_1",
                "v1",
                TEST_ROOT_PATH + "/fileset509_1",
                "v2",
                TEST_ROOT_PATH + "/fileset509_2")));
  }

  private static Stream<Arguments> locationWithPlaceholdersArguments() {
    return Stream.of(
        // placeholders in catalog location
        Arguments.of(
            "fileset41",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/{{catalog}}-{{schema}}-{{fileset}}/workspace/{{user}}",
            null,
            null,
            ImmutableMap.of("placeholder-user", "tom"),
            TEST_ROOT_PATH + "/c1-s1_fileset41-fileset41/workspace/tom"),
        // placeholders in schema location
        Arguments.of(
            "fileset42",
            Fileset.Type.MANAGED,
            null,
            TEST_ROOT_PATH + "/{{catalog}}-{{schema}}-{{fileset}}/workspace/{{user}}",
            null,
            ImmutableMap.of("placeholder-user", "tom"),
            TEST_ROOT_PATH + "/c1-s1_fileset42-fileset42/workspace/tom"),
        // placeholders in schema location
        Arguments.of(
            "fileset43",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/{{catalog}}",
            TEST_ROOT_PATH + "/{{catalog}}-{{schema}}-{{fileset}}/workspace/{{user}}",
            null,
            ImmutableMap.of("placeholder-user", "tom"),
            TEST_ROOT_PATH + "/c1-s1_fileset43-fileset43/workspace/tom"),
        // placeholders in storage location
        Arguments.of(
            "fileset44",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/{{catalog}}",
            TEST_ROOT_PATH + "/{{schema}}",
            TEST_ROOT_PATH + "/{{catalog}}-{{schema}}-{{fileset}}/workspace/{{user}}",
            ImmutableMap.of("placeholder-user", "tom"),
            TEST_ROOT_PATH + "/c1-s1_fileset44-fileset44/workspace/tom"),
        // placeholders in storage location
        Arguments.of(
            "fileset45",
            Fileset.Type.MANAGED,
            null,
            null,
            TEST_ROOT_PATH + "/{{catalog}}-{{schema}}-{{fileset}}/workspace/{{user}}",
            ImmutableMap.of("placeholder-user", "tom"),
            TEST_ROOT_PATH + "/c1-s1_fileset45-fileset45/workspace/tom"),
        // placeholders in storage location
        Arguments.of(
            "fileset46",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/{{catalog}}",
            null,
            TEST_ROOT_PATH + "/{{catalog}}-{{schema}}-{{fileset}}/workspace/{{user}}",
            ImmutableMap.of("placeholder-user", "tom"),
            TEST_ROOT_PATH + "/c1-s1_fileset46-fileset46/workspace/tom"),
        // placeholders in storage location
        Arguments.of(
            "fileset47",
            Fileset.Type.EXTERNAL,
            TEST_ROOT_PATH + "/{{catalog}}",
            TEST_ROOT_PATH + "/{{schema}}",
            TEST_ROOT_PATH + "/{{catalog}}-{{schema}}-{{fileset}}/workspace/{{user}}",
            ImmutableMap.of("placeholder-user", "jack"),
            TEST_ROOT_PATH + "/c1-s1_fileset47-fileset47/workspace/jack"),
        // placeholders in storage location
        Arguments.of(
            "fileset48",
            Fileset.Type.EXTERNAL,
            TEST_ROOT_PATH + "/{{catalog}}",
            null,
            TEST_ROOT_PATH + "/{{catalog}}-{{schema}}-{{fileset}}/workspace/{{user}}",
            ImmutableMap.of("placeholder-user", "jack"),
            TEST_ROOT_PATH + "/c1-s1_fileset48-fileset48/workspace/jack"),
        // placeholders in storage location
        Arguments.of(
            "fileset49",
            Fileset.Type.EXTERNAL,
            null,
            null,
            TEST_ROOT_PATH + "/{{catalog}}-{{schema}}-{{fileset}}/workspace/{{user}}",
            ImmutableMap.of("placeholder-user", "jack"),
            TEST_ROOT_PATH + "/c1-s1_fileset49-fileset49/workspace/jack"));
  }

  private static Stream<Arguments> locationArguments() {
    return Stream.of(
        // Honor the catalog location
        Arguments.of(
            "fileset11",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog21",
            null,
            null,
            TEST_ROOT_PATH + "/catalog21/s1_fileset11/fileset11"),
        Arguments.of(
            // honor the catalog location with placeholder
            "fileset11",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog21/{{schema}}/{{fileset}}",
            null,
            null,
            TEST_ROOT_PATH + "/catalog21/s1_fileset11/fileset11"),
        Arguments.of(
            // honor the schema location
            "fileset12",
            Fileset.Type.MANAGED,
            null,
            TEST_ROOT_PATH + "/s1_fileset12",
            null,
            TEST_ROOT_PATH + "/s1_fileset12/fileset12"),
        Arguments.of(
            // honor the schema location with placeholder
            "fileset12",
            Fileset.Type.MANAGED,
            null,
            TEST_ROOT_PATH + "/{{schema}}/{{fileset}}",
            null,
            TEST_ROOT_PATH + "/s1_fileset12/fileset12"),
        Arguments.of(
            // honor the schema location
            "fileset13",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog22",
            TEST_ROOT_PATH + "/s1_fileset13",
            null,
            TEST_ROOT_PATH + "/s1_fileset13/fileset13"),
        Arguments.of(
            // honor the schema location with placeholder
            "fileset13",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog22",
            TEST_ROOT_PATH + "/{{schema}}/{{fileset}}",
            null,
            TEST_ROOT_PATH + "/s1_fileset13/fileset13"),
        Arguments.of(
            // honor the storage location
            "fileset14",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog23",
            TEST_ROOT_PATH + "/s1_fileset14",
            TEST_ROOT_PATH + "/fileset14",
            TEST_ROOT_PATH + "/fileset14"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset14",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog23",
            TEST_ROOT_PATH + "/{{schema}}",
            TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset14"),
        Arguments.of(
            // honor the storage location
            "fileset15",
            Fileset.Type.MANAGED,
            null,
            null,
            TEST_ROOT_PATH + "/fileset15",
            TEST_ROOT_PATH + "/fileset15"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset15",
            Fileset.Type.MANAGED,
            null,
            null,
            TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset15"),
        Arguments.of(
            // honor the storage location
            "fileset16",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog24",
            null,
            TEST_ROOT_PATH + "/fileset16",
            TEST_ROOT_PATH + "/fileset16"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset16",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog24",
            null,
            TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset16"),
        Arguments.of(
            // honor the storage location
            "fileset17",
            Fileset.Type.EXTERNAL,
            TEST_ROOT_PATH + "/catalog25",
            TEST_ROOT_PATH + "/s1_fileset17",
            TEST_ROOT_PATH + "/fileset17",
            TEST_ROOT_PATH + "/fileset17"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset17",
            Fileset.Type.EXTERNAL,
            TEST_ROOT_PATH + "/catalog25",
            TEST_ROOT_PATH + "/s1_fileset17",
            TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset17"),
        Arguments.of(
            // honor the storage location
            "fileset18",
            Fileset.Type.EXTERNAL,
            null,
            TEST_ROOT_PATH + "/s1_fileset18",
            TEST_ROOT_PATH + "/fileset18",
            TEST_ROOT_PATH + "/fileset18"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset18",
            Fileset.Type.EXTERNAL,
            null,
            TEST_ROOT_PATH + "/s1_fileset18",
            TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset18"),
        Arguments.of(
            // honor the storage location
            "fileset19",
            Fileset.Type.EXTERNAL,
            null,
            null,
            TEST_ROOT_PATH + "/fileset19",
            TEST_ROOT_PATH + "/fileset19"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset19",
            Fileset.Type.EXTERNAL,
            null,
            null,
            TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset19"),
        // Honor the catalog location
        Arguments.of(
            "fileset101",
            Fileset.Type.MANAGED,
            UNFORMALIZED_TEST_ROOT_PATH + "/catalog201",
            null,
            null,
            TEST_ROOT_PATH + "/catalog201/s1_fileset101/fileset101"),
        Arguments.of(
            // Honor the catalog location with placeholder
            "fileset101",
            Fileset.Type.MANAGED,
            UNFORMALIZED_TEST_ROOT_PATH + "/catalog201/{{schema}}/{{fileset}}",
            null,
            null,
            TEST_ROOT_PATH + "/catalog201/s1_fileset101/fileset101"),
        Arguments.of(
            // honor the schema location
            "fileset102",
            Fileset.Type.MANAGED,
            null,
            UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset102",
            null,
            TEST_ROOT_PATH + "/s1_fileset102/fileset102"),
        Arguments.of(
            // honor the schema location with placeholder
            "fileset102",
            Fileset.Type.MANAGED,
            null,
            UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset102/{{fileset}}",
            null,
            TEST_ROOT_PATH + "/s1_fileset102/fileset102"),
        Arguments.of(
            // honor the schema location
            "fileset103",
            Fileset.Type.MANAGED,
            UNFORMALIZED_TEST_ROOT_PATH + "/catalog202",
            UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset103",
            null,
            TEST_ROOT_PATH + "/s1_fileset103/fileset103"),
        Arguments.of(
            // honor the schema location with placeholder
            "fileset103",
            Fileset.Type.MANAGED,
            UNFORMALIZED_TEST_ROOT_PATH + "/catalog202",
            UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset103/{{fileset}}",
            null,
            TEST_ROOT_PATH + "/s1_fileset103/fileset103"),
        Arguments.of(
            // honor the storage location
            "fileset104",
            Fileset.Type.MANAGED,
            UNFORMALIZED_TEST_ROOT_PATH + "/catalog203",
            UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset104",
            UNFORMALIZED_TEST_ROOT_PATH + "/fileset104",
            TEST_ROOT_PATH + "/fileset104"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset104",
            Fileset.Type.MANAGED,
            UNFORMALIZED_TEST_ROOT_PATH + "/catalog203",
            UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset104",
            UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset104"),
        Arguments.of(
            // honor the storage location
            "fileset105",
            Fileset.Type.MANAGED,
            null,
            null,
            UNFORMALIZED_TEST_ROOT_PATH + "/fileset105",
            TEST_ROOT_PATH + "/fileset105"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset105",
            Fileset.Type.MANAGED,
            null,
            null,
            UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset105"),
        Arguments.of(
            // honor the storage location
            "fileset106",
            Fileset.Type.MANAGED,
            UNFORMALIZED_TEST_ROOT_PATH + "/catalog204",
            null,
            UNFORMALIZED_TEST_ROOT_PATH + "/fileset106",
            TEST_ROOT_PATH + "/fileset106"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset106",
            Fileset.Type.MANAGED,
            UNFORMALIZED_TEST_ROOT_PATH + "/catalog204",
            null,
            UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset106"),
        Arguments.of(
            // honor the storage location
            "fileset107",
            Fileset.Type.EXTERNAL,
            UNFORMALIZED_TEST_ROOT_PATH + "/catalog205",
            UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset107",
            UNFORMALIZED_TEST_ROOT_PATH + "/fileset107",
            TEST_ROOT_PATH + "/fileset107"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset107",
            Fileset.Type.EXTERNAL,
            UNFORMALIZED_TEST_ROOT_PATH + "/catalog205",
            UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset107",
            UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset107"),
        Arguments.of(
            // honor the storage location
            "fileset108",
            Fileset.Type.EXTERNAL,
            null,
            UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset108",
            UNFORMALIZED_TEST_ROOT_PATH + "/fileset108",
            TEST_ROOT_PATH + "/fileset108"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset108",
            Fileset.Type.EXTERNAL,
            null,
            UNFORMALIZED_TEST_ROOT_PATH + "/s1_fileset108",
            UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset108"),
        Arguments.of(
            // honor the storage location
            "fileset109",
            Fileset.Type.EXTERNAL,
            null,
            null,
            UNFORMALIZED_TEST_ROOT_PATH + "/fileset109",
            TEST_ROOT_PATH + "/fileset109"),
        Arguments.of(
            // honor the storage location with placeholder
            "fileset109",
            Fileset.Type.EXTERNAL,
            null,
            null,
            UNFORMALIZED_TEST_ROOT_PATH + "/{{fileset}}",
            TEST_ROOT_PATH + "/fileset109"));
  }

  private static Stream<Arguments> testRenameArguments() {
    return Stream.of(
        // Honor the catalog location
        Arguments.of(
            "fileset31",
            "fileset31_new",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog21",
            null,
            null,
            TEST_ROOT_PATH + "/catalog21/s24_fileset31/fileset31"),
        Arguments.of(
            // honor the schema location
            "fileset32",
            "fileset32_new",
            Fileset.Type.MANAGED,
            null,
            TEST_ROOT_PATH + "/s24_fileset32",
            null,
            TEST_ROOT_PATH + "/s24_fileset32/fileset32"),
        Arguments.of(
            // honor the schema location
            "fileset33",
            "fileset33_new",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog22",
            TEST_ROOT_PATH + "/s24_fileset33",
            null,
            TEST_ROOT_PATH + "/s24_fileset33/fileset33"),
        Arguments.of(
            // honor the storage location
            "fileset34",
            "fileset34_new",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog23",
            TEST_ROOT_PATH + "/s24_fileset34",
            TEST_ROOT_PATH + "/fileset34",
            TEST_ROOT_PATH + "/fileset34"),
        Arguments.of(
            // honor the storage location
            "fileset35",
            "fileset35_new",
            Fileset.Type.MANAGED,
            null,
            null,
            TEST_ROOT_PATH + "/fileset35",
            TEST_ROOT_PATH + "/fileset35"),
        Arguments.of(
            // honor the storage location
            "fileset36",
            "fileset36_new",
            Fileset.Type.MANAGED,
            TEST_ROOT_PATH + "/catalog24",
            null,
            TEST_ROOT_PATH + "/fileset36",
            TEST_ROOT_PATH + "/fileset36"),
        Arguments.of(
            // honor the storage location
            "fileset37",
            "fileset37_new",
            Fileset.Type.EXTERNAL,
            TEST_ROOT_PATH + "/catalog25",
            TEST_ROOT_PATH + "/s24_fileset37",
            TEST_ROOT_PATH + "/fileset37",
            TEST_ROOT_PATH + "/fileset37"),
        Arguments.of(
            // honor the storage location
            "fileset38",
            "fileset38_new",
            Fileset.Type.EXTERNAL,
            null,
            TEST_ROOT_PATH + "/s24_fileset38",
            TEST_ROOT_PATH + "/fileset38",
            TEST_ROOT_PATH + "/fileset38"),
        Arguments.of(
            // honor the storage location
            "fileset39",
            "fileset39_new",
            Fileset.Type.EXTERNAL,
            null,
            null,
            TEST_ROOT_PATH + "/fileset39",
            TEST_ROOT_PATH + "/fileset39"));
  }

  @Test
  public void testDropFilesetKeepsFilesWhenMetadataDropIsRejected() throws IOException {
    String schemaName = "schema_drop_rejected";
    String filesetName = "fileset_drop_rejected";
    String catalogPath = TEST_ROOT_PATH + "/catalog_drop_rejected";
    createSchema(schemaName, "comment", catalogPath, null);
    Fileset fileset =
        createFileset(filesetName, schemaName, "comment", Fileset.Type.MANAGED, catalogPath, null);

    Path filesetPath = new Path(fileset.storageLocation());
    FileSystem fs = filesetPath.getFileSystem(new Configuration());
    Assertions.assertTrue(fs.exists(filesetPath));

    NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);
    EntityStore rejectingStore = Mockito.spy(store);
    Mockito.doThrow(new OptimisticLockException("fileset was modified concurrently"))
        .when(rejectingStore)
        .deleteAndGet(
            Mockito.eq(filesetIdent),
            Mockito.eq(Entity.EntityType.FILESET),
            Mockito.eq(FilesetEntity.class),
            Mockito.any());

    try (FilesetCatalogOperations ops =
        new FilesetCatalogOperations(rejectingStore, secretManager)) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      Assertions.assertThrows(OptimisticLockException.class, () -> ops.dropFileset(filesetIdent));
    }

    // The drop was refused, so the fileset row still advertises this location. Deleting the files
    // anyway would leave that row pointing at data that is gone.
    Assertions.assertTrue(fs.exists(filesetPath));
    Assertions.assertEquals(
        filesetName,
        store.get(filesetIdent, Entity.EntityType.FILESET, FilesetEntity.class).name());

    fs.delete(filesetPath, true);
  }

  @Test
  public void testDropFilesetRollsBackMetadataWhenStorageDeletionFails() throws IOException {
    String schemaName = "schema_drop_storage_failure";
    String filesetName = "fileset_drop_storage_failure";
    String catalogPath = TEST_ROOT_PATH + "/catalog_drop_storage_failure";
    createSchema(schemaName, "comment", catalogPath, null);
    Fileset fileset =
        createFileset(filesetName, schemaName, "comment", Fileset.Type.MANAGED, catalogPath, null);
    NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);

    FileSystem failingFileSystem = Mockito.mock(FileSystem.class);
    when(failingFileSystem.exists(any(Path.class))).thenReturn(true);
    when(failingFileSystem.delete(any(Path.class), Mockito.eq(true)))
        .thenThrow(new IOException("permission denied"));

    try (FilesetCatalogOperations ops =
        Mockito.spy(new FilesetCatalogOperations(store, secretManager))) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      doReturn(failingFileSystem).when(ops).getFileSystemWithCache(any(Path.class), any(Map.class));

      RuntimeException failure =
          Assertions.assertThrows(RuntimeException.class, () -> ops.dropFileset(filesetIdent));
      Assertions.assertTrue(failure.getMessage().contains("Failed to delete fileset"));
    }

    // The failed physical cleanup aborts the outer transaction, so the fileset remains visible and
    // a caller can repair its filesystem permissions and retry the drop.
    FilesetEntity survivingFileset =
        store.get(filesetIdent, Entity.EntityType.FILESET, FilesetEntity.class);
    Assertions.assertEquals(fileset.storageLocation(), survivingFileset.storageLocation());

    store.delete(filesetIdent, Entity.EntityType.FILESET);
    new Path(fileset.storageLocation())
        .getFileSystem(new Configuration())
        .delete(new Path(fileset.storageLocation()), true);
  }

  @Test
  public void testDropFilesetSucceedsWhenTheLocationDisappearsFirst() throws IOException {
    String schemaName = "schema_drop_vanished";
    String filesetName = "fileset_drop_vanished";
    String catalogPath = TEST_ROOT_PATH + "/catalog_drop_vanished";
    createSchema(schemaName, "comment", catalogPath, null);
    Fileset fileset =
        createFileset(filesetName, schemaName, "comment", Fileset.Type.MANAGED, catalogPath, null);

    Path filesetPath = new Path(fileset.storageLocation());
    FileSystem fs = filesetPath.getFileSystem(new Configuration());
    Assertions.assertTrue(fs.exists(filesetPath));
    // Somebody else removed the location already. A drop that finds nothing left to delete has
    // nothing to complain about.
    Assertions.assertTrue(fs.delete(filesetPath, true));

    NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, filesetName);
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          ImmutableMap.of(LOCATION, catalogPath),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      Assertions.assertTrue(ops.dropFileset(filesetIdent));
      Assertions.assertFalse(ops.dropFileset(filesetIdent), "fileset should be non-existent");
    }
  }

  private Schema createSchema(String name, String comment, String catalogPath, String schemaPath)
      throws IOException {
    return createSchema(name, comment, catalogPath, schemaPath, false);
  }

  private Schema createSchema(
      String name, String comment, String catalogPath, String schemaPath, boolean disableFsOps)
      throws IOException {
    long schemaId = idGenerator.nextId();
    // stub schema
    doReturn(new SchemaIds(1L, 1L, schemaId))
        .when(spySchemaMetaService)
        .getSchemaIdByMetalakeNameAndCatalogNameAndSchemaName(
            Mockito.anyString(), Mockito.anyString(), Mockito.eq(name));

    Map<String, String> props = Maps.newHashMap();
    props.put(DISABLE_FILESYSTEM_OPS, String.valueOf(disableFsOps));
    if (catalogPath != null) {
      props.put(LOCATION, catalogPath);
    }

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(props, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);

      NameIdentifier schemaIdent = NameIdentifierUtil.ofSchema("m1", "c1", name);
      Map<String, String> schemaProps = Maps.newHashMap();
      StringIdentifier stringId = StringIdentifier.fromId(schemaId);
      schemaProps = Maps.newHashMap(StringIdentifier.newPropertiesWithId(stringId, schemaProps));

      if (schemaPath != null) {
        schemaProps.put(FilesetSchemaPropertiesMetadata.LOCATION, schemaPath);
      }

      return ops.createSchema(schemaIdent, comment, schemaProps);
    }
  }

  private Schema createMultiLocationSchema(
      String name,
      String comment,
      Map<String, String> catalogPaths,
      Map<String, String> schemaPaths)
      throws IOException {
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(catalogPaths, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);

      NameIdentifier schemaIdent = NameIdentifierUtil.ofSchema("m1", "c1", name);
      Map<String, String> schemaProps = Maps.newHashMap();
      StringIdentifier stringId = StringIdentifier.fromId(idGenerator.nextId());
      schemaProps = Maps.newHashMap(StringIdentifier.newPropertiesWithId(stringId, schemaProps));
      schemaProps.putAll(schemaPaths);

      return ops.createSchema(schemaIdent, comment, schemaProps);
    }
  }

  private Fileset createMultiLocationFileset(
      String name,
      String schemaName,
      String comment,
      Fileset.Type type,
      Map<String, String> catalogPaths,
      Map<String, String> storageLocations,
      Map<String, String> filesetProps)
      throws IOException {
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(catalogPaths, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);

      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, name);
      StringIdentifier stringId = StringIdentifier.fromId(idGenerator.nextId());
      Map<String, String> newFilesetProps =
          Maps.newHashMap(StringIdentifier.newPropertiesWithId(stringId, filesetProps));

      return ops.createMultipleLocationFileset(
          filesetIdent, comment, type, storageLocations, newFilesetProps);
    }
  }

  private Fileset createFileset(
      String name,
      String schemaName,
      String comment,
      Fileset.Type type,
      String catalogPath,
      String storageLocation)
      throws IOException {
    return createFileset(name, schemaName, comment, type, catalogPath, storageLocation, false);
  }

  private Fileset createFileset(
      String name,
      String schemaName,
      String comment,
      Fileset.Type type,
      String catalogPath,
      String storageLocation,
      boolean disableFsOps)
      throws IOException {
    Map<String, String> props = Maps.newHashMap();
    props.put(DISABLE_FILESYSTEM_OPS, String.valueOf(disableFsOps));
    if (catalogPath != null) {
      props.put(LOCATION, catalogPath);
    }

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(props, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);

      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, name);
      Map<String, String> filesetProps = Maps.newHashMap();
      StringIdentifier stringId = StringIdentifier.fromId(idGenerator.nextId());
      filesetProps = Maps.newHashMap(StringIdentifier.newPropertiesWithId(stringId, filesetProps));

      return ops.createFileset(filesetIdent, comment, type, storageLocation, filesetProps);
    }
  }

  private Fileset createFileset(
      String name,
      String schemaName,
      String comment,
      Fileset.Type type,
      String catalogPath,
      String storageLocation,
      Map<String, String> filesetProps)
      throws IOException {
    Map<String, String> props = Maps.newHashMap();
    if (catalogPath != null) {
      props.put(LOCATION, catalogPath);
    }

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(props, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);

      NameIdentifier filesetIdent = NameIdentifier.of("m1", "c1", schemaName, name);
      filesetProps = filesetProps == null ? Maps.newHashMap() : filesetProps;
      StringIdentifier stringId = StringIdentifier.fromId(idGenerator.nextId());
      filesetProps = Maps.newHashMap(StringIdentifier.newPropertiesWithId(stringId, filesetProps));

      return ops.createFileset(filesetIdent, comment, type, storageLocation, filesetProps);
    }
  }

  private void createFunction(NameIdentifier ident) {
    new ManagedFunctionOperations(store, idGenerator)
        .registerFunction(
            ident,
            "comment",
            FunctionType.SCALAR,
            true,
            FunctionDefinitions.of(
                FunctionDefinitions.of(
                    new FunctionParam[0],
                    Types.IntegerType.get(),
                    new FunctionImpl[] {
                      FunctionImpls.ofJava(FunctionImpl.RuntimeType.SPARK, "com.example.TestUDF")
                    })));
  }

  private long generateTestId() {
    return idGenerator.nextId();
  }

  @Test
  public void testMergeUpLevelConfigurations() throws Exception {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;
    final String filesetName = "fileset" + testId;

    Map<String, String> catalogProps = Maps.newHashMap();
    catalogProps.put(LOCATION, TEST_ROOT_PATH);
    catalogProps.put("catalog-prop", "catalog-value");
    catalogProps.put("common-prop", "catalog-common-value");

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(catalogProps, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);

      // Create schema
      NameIdentifier schemaIdent = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);
      Map<String, String> schemaProps = Maps.newHashMap();
      schemaProps.put(LOCATION, schemaPath);
      schemaProps.put("schema-prop", "schema-value");
      schemaProps.put("common-prop", "schema-common-value"); // Override catalog common-prop
      StringIdentifier stringId = StringIdentifier.fromId(idGenerator.nextId());
      schemaProps = Maps.newHashMap(StringIdentifier.newPropertiesWithId(stringId, schemaProps));
      Schema schema = ops.createSchema(schemaIdent, "comment", schemaProps);

      Path schemaTestPath = new Path(schemaPath);
      Map<String, String> schemaResult =
          ops.mergeUpLevelConfigurations(schemaIdent, schema.properties(), schemaTestPath);

      // Verify schema props override catalog configs (schema location overrides catalog location)
      Assertions.assertEquals(schemaPath, schemaResult.get(LOCATION));
      Assertions.assertEquals("catalog-value", schemaResult.get("catalog-prop"));
      // Verify schema props are included
      Assertions.assertEquals("schema-value", schemaResult.get("schema-prop"));
      // Verify property override: schema props override catalog props
      Assertions.assertEquals("schema-common-value", schemaResult.get("common-prop"));

      // Create fileset
      NameIdentifier filesetIdent =
          NameIdentifierUtil.ofFileset("m1", "c1", schemaName, filesetName);
      Map<String, String> filesetProps = Maps.newHashMap();
      filesetProps.put("fileset-prop", "fileset-value");
      filesetProps.put("common-prop", "fileset-common-value"); // Override schema common-prop
      StringIdentifier filesetStringId = StringIdentifier.fromId(idGenerator.nextId());
      filesetProps =
          Maps.newHashMap(StringIdentifier.newPropertiesWithId(filesetStringId, filesetProps));
      Fileset fileset =
          ops.createFileset(
              filesetIdent,
              "comment",
              Fileset.Type.MANAGED,
              schemaPath + "/" + filesetName,
              filesetProps);

      // Test fileset level configuration merging
      Path filesetPath = new Path(schemaPath + "/" + filesetName);
      Map<String, String> filesetResult =
          ops.mergeUpLevelConfigurations(filesetIdent, fileset.properties(), filesetPath);

      // Verify schema props are included (schema location overrides catalog location)
      Assertions.assertEquals(schemaPath, filesetResult.get(LOCATION));
      Assertions.assertEquals("catalog-value", filesetResult.get("catalog-prop"));
      // Verify schema props are included
      Assertions.assertEquals("schema-value", filesetResult.get("schema-prop"));
      // Verify fileset props are included
      Assertions.assertEquals("fileset-value", filesetResult.get("fileset-prop"));
      // Verify property override: fileset props override schema props, which override catalog props
      // Order: catalog -> schema.properties() -> fileset props
      Assertions.assertEquals("fileset-common-value", filesetResult.get("common-prop"));
    }
  }

  @Test
  public void testMergeUpLevelConfigurationsWithMultipleLocationConfigs() throws Exception {
    final long testId = generateTestId();
    final String schemaName = "schema" + testId;
    final String schemaPath = TEST_ROOT_PATH + "/" + schemaName;

    // Define two different location base paths (scheme://authority)
    // Use different authorities to distinguish them
    final String location1BasePath = "s3://bucket1";
    final String location2BasePath = "s3://bucket2";

    Map<String, String> catalogProps = Maps.newHashMap();
    catalogProps.put(LOCATION, TEST_ROOT_PATH);
    // Define location1: fs.path.config.cluster1 = <base_location> (scheme://authority)
    catalogProps.put(
        FilesetCatalogPropertiesMetadata.FS_GRAVITINO_PATH_CONFIG_PREFIX + "cluster1",
        location1BasePath);
    // Add user-defined configs for location1
    catalogProps.put(
        FilesetCatalogPropertiesMetadata.FS_GRAVITINO_PATH_CONFIG_PREFIX + "cluster1.aws-ak",
        "AK1");
    catalogProps.put(
        FilesetCatalogPropertiesMetadata.FS_GRAVITINO_PATH_CONFIG_PREFIX + "cluster1.aws-sk",
        "SK1");
    // Define location2: fs.path.config.cluster2 = <base_location> (scheme://authority)
    catalogProps.put(
        FilesetCatalogPropertiesMetadata.FS_GRAVITINO_PATH_CONFIG_PREFIX + "cluster2",
        location2BasePath);
    // Add user-defined configs for location2
    catalogProps.put(
        FilesetCatalogPropertiesMetadata.FS_GRAVITINO_PATH_CONFIG_PREFIX + "cluster2.aws-ak",
        "AK2");
    catalogProps.put(
        FilesetCatalogPropertiesMetadata.FS_GRAVITINO_PATH_CONFIG_PREFIX + "cluster2.endpoint",
        "s3://endpoint2");

    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(catalogProps, randomCatalogInfo("m1", "c1"), FILESET_PROPERTIES_METADATA);

      // Create schema
      NameIdentifier schemaIdent = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);
      Map<String, String> schemaProps = Maps.newHashMap();
      schemaProps.put(LOCATION, schemaPath);
      StringIdentifier stringId = StringIdentifier.fromId(idGenerator.nextId());
      schemaProps = Maps.newHashMap(StringIdentifier.newPropertiesWithId(stringId, schemaProps));
      Schema schema = ops.createSchema(schemaIdent, "comment", schemaProps);

      // Test with path that matches location1 (same scheme://authority)
      Path testPath1 = new Path(location1BasePath + "/fileset1");
      Map<String, String> result1 =
          ops.mergeUpLevelConfigurations(schemaIdent, schema.properties(), testPath1);
      // Verify location1's configs are extracted from FS_GRAVITINO_PATH_CONFIG_PREFIX
      Assertions.assertEquals("AK1", result1.get("aws-ak"));
      Assertions.assertEquals("SK1", result1.get("aws-sk"));
      Assertions.assertNull(result1.get("endpoint")); // Should not have location2's config

      // Test with path that matches location2 (same scheme://authority)
      Path testPath2 = new Path(location2BasePath + "/fileset2");
      Map<String, String> result2 =
          ops.mergeUpLevelConfigurations(schemaIdent, schema.properties(), testPath2);
      // Verify location2's configs are extracted from FS_GRAVITINO_PATH_CONFIG_PREFIX
      Assertions.assertEquals("AK2", result2.get("aws-ak"));
      Assertions.assertEquals("s3://endpoint2", result2.get("endpoint"));
      Assertions.assertNull(result2.get("aws-sk")); // Should not have location1's config

      // Test with path that doesn't match any location (different scheme://authority)
      Path testPath3 = new Path("s3://bucket3/fileset3");
      Map<String, String> result3 =
          ops.mergeUpLevelConfigurations(schemaIdent, schema.properties(), testPath3);
      // Verify no location-specific configs are extracted from FS_GRAVITINO_PATH_CONFIG_PREFIX
      Assertions.assertNull(result3.get("aws-ak"));
      Assertions.assertNull(result3.get("aws-sk"));
      Assertions.assertNull(result3.get("endpoint"));
    }
  }

  @Test
  public void testMergeResolvesSecrets() throws Exception {
    long entityId = idGenerator.nextId();
    SecretUrn urn =
        SecretUrn.buildWriteThrough(
            "memory",
            Map.of(
                SecretConstants.ATTR_ENTITY_TYPE, "schema",
                SecretConstants.ATTR_ENTITY_ID, String.valueOf(entityId),
                SecretConstants.ATTR_PROPERTY_KEY, "aws-sk"));
    seedSecret(urn, "super-secret");

    String schemaName = "schema_secret_" + generateTestId();
    String schemaPath = TEST_ROOT_PATH + "/" + schemaName;
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          Maps.newHashMap(Map.of(LOCATION, TEST_ROOT_PATH)),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);

      NameIdentifier schemaIdent = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);
      Map<String, String> schemaProps =
          Maps.newHashMap(
              StringIdentifier.newPropertiesWithId(
                  StringIdentifier.fromId(entityId),
                  Map.of(LOCATION, schemaPath, "aws-sk", urn.toString())));
      Schema schema = ops.createSchema(schemaIdent, "comment", schemaProps);
      Assertions.assertEquals(urn.toString(), schema.properties().get("aws-sk"));

      Map<String, String> merged =
          ops.mergeUpLevelConfigurations(schemaIdent, schema.properties(), new Path(schemaPath));
      Assertions.assertEquals("super-secret", merged.get("aws-sk"));
      Assertions.assertEquals(urn.toString(), schema.properties().get("aws-sk"));
    }
  }

  @Test
  public void testDropCascadeSecrets() throws Exception {
    long schemaId = idGenerator.nextId();
    long filesetId = idGenerator.nextId();
    SecretUrn schemaUrn = writeThroughUrn("schema", schemaId, "schema-sk");
    SecretUrn filesetUrn = writeThroughUrn("fileset", filesetId, "fileset-sk");
    seedSecret(schemaUrn, "schema-secret");
    seedSecret(filesetUrn, "fileset-secret");

    String schemaName = "schema_cascade_" + generateTestId();
    String catalogPath = TEST_ROOT_PATH + "/catalog_cascade_" + generateTestId();
    String schemaPath = catalogPath + "/" + schemaName;
    try (FilesetCatalogOperations ops = new FilesetCatalogOperations(store, secretManager)) {
      ops.initialize(
          Maps.newHashMap(Map.of(LOCATION, catalogPath)),
          randomCatalogInfo("m1", "c1"),
          FILESET_PROPERTIES_METADATA);
      NameIdentifier schemaIdent = NameIdentifierUtil.ofSchema("m1", "c1", schemaName);
      ops.createSchema(
          schemaIdent,
          "comment",
          Maps.newHashMap(
              StringIdentifier.newPropertiesWithId(
                  StringIdentifier.fromId(schemaId),
                  Map.of(LOCATION, schemaPath, "schema-sk", schemaUrn.toString()))));
      ops.createFileset(
          NameIdentifierUtil.ofFileset("m1", "c1", schemaName, "fs_cascade"),
          "comment",
          Fileset.Type.MANAGED,
          null,
          Maps.newHashMap(
              StringIdentifier.newPropertiesWithId(
                  StringIdentifier.fromId(filesetId),
                  Map.of("fileset-sk", filesetUrn.toString()))));

      Assertions.assertTrue(ops.dropSchema(schemaIdent, true));
      Assertions.assertEquals("schema-secret", secretManager.readSecret(schemaUrn));
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> secretManager.readSecret(filesetUrn));
    }
  }

  private static Stream<Arguments> validLocations() {
    return Stream.of(
        Arguments.of("file:///storage/fileset", "", "file:///storage/fileset"),
        Arguments.of("file:///storage/fileset", "/", "file:///storage/fileset/"),
        Arguments.of("file:///storage/fileset/", "dir/file", "file:///storage/fileset/dir/file"),
        Arguments.of("file:///storage/fileset/.", "/child", "file:///storage/fileset/./child"),
        Arguments.of("file:///storage/fileset", "/dir/file", "file:///storage/fileset/dir/file"),
        Arguments.of("file:///storage/fileset", "/a..b", "file:///storage/fileset/a..b"),
        Arguments.of(
            "file:///storage/fileset", "/dir/./file", "file:///storage/fileset/dir/./file"),
        Arguments.of("file:///storage/fileset", "/%2e%2e", "file:///storage/fileset/%2e%2e"),
        Arguments.of("file:///storage/fileset", "/a + b", "file:///storage/fileset/a + b"),
        Arguments.of("file:///", "/child", "file:///child"),
        Arguments.of("/", "/child", "/child"),
        Arguments.of("/storage/fileset", "child", "/storage/fileset/child"),
        Arguments.of(
            "hdfs://namenode:8020/fileset", "/child", "hdfs://namenode:8020/fileset/child"),
        Arguments.of(
            "hdfs://namenode:8020/fileset",
            "/dir\\name.txt",
            "hdfs://namenode:8020/fileset/dir\\name.txt"),
        Arguments.of("s3a://bucket/prefix", "/dir\\name.txt", "s3a://bucket/prefix/dir\\name.txt"),
        Arguments.of("gs://bucket/prefix", "/dir\\name.txt", "gs://bucket/prefix/dir\\name.txt"),
        Arguments.of("s3a://bucket/prefix", "/..\\outside", "s3a://bucket/prefix/..\\outside"),
        Arguments.of("s3a://bucket/prefix", "\\..\\outside", "s3a://bucket/prefix/\\..\\outside"),
        Arguments.of(
            "s3a://bucket/prefix", "/dir\\..\\outside", "s3a://bucket/prefix/dir\\..\\outside"),
        Arguments.of("s3a://bucket/prefix", "/child", "s3a://bucket/prefix/child"),
        Arguments.of("s3a://bucket", "/child", "s3a://bucket/child"),
        Arguments.of("s3a://bucket", "", "s3a://bucket"),
        Arguments.of(
            "abfs://container@account.dfs.core.windows.net/prefix",
            "/child",
            "abfs://container@account.dfs.core.windows.net/prefix/child"));
  }

  private Fileset mockFilesetForPathValidation() {
    Fileset fileset = Mockito.mock(Fileset.class);
    when(fileset.name()).thenReturn(PATH_VALIDATION_FILESET.name());
    when(fileset.properties())
        .thenReturn(ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "primary"));
    when(fileset.storageLocations())
        .thenReturn(ImmutableMap.of("primary", "file:///storage/fileset"));
    return fileset;
  }

  private FilesetCatalogOperations pathValidationOperations(Fileset fileset) {
    FilesetCatalogOperations operations =
        Mockito.spy(
            new FilesetCatalogOperations(
                Mockito.mock(EntityStore.class), Mockito.mock(SecretManager.class)));
    doReturn(fileset).when(operations).loadFileset(PATH_VALIDATION_FILESET);
    return operations;
  }

  private static Stream<Arguments> fileSystemInitializationFailures() {
    String missingConfiguration =
        "filesystem initialization failed; check credentials and configuration";
    return Stream.of(
        Arguments.of(new FileNotFoundException("/private/credential.json"), missingConfiguration),
        Arguments.of(
            new IOException(
                "Cannot initialize filesystem",
                new FileNotFoundException("/private/credential.json")),
            missingConfiguration),
        Arguments.of(new AccessDeniedException("/private/credential.json"), "access denied"),
        Arguments.of(
            new IOException("Cannot initialize filesystem", new TimeoutException()), "timeout"),
        Arguments.of(new IOException("Cannot initialize filesystem"), "probe failed"));
  }

  private static void seedSecret(SecretUrn urn, String plaintext) {
    secretManager.getRegistry().getProvider(urn.providerName()).writeSecretVersion(urn, plaintext);
  }

  private static SecretUrn writeThroughUrn(String entityType, long entityId, String key) {
    return SecretUrn.buildWriteThrough(
        "memory",
        Map.of(
            SecretConstants.ATTR_ENTITY_TYPE, entityType,
            SecretConstants.ATTR_ENTITY_ID, String.valueOf(entityId),
            SecretConstants.ATTR_PROPERTY_KEY, key));
  }

  private EntityStore independentNodeStore(NameIdentifier ident, CountDownLatch checkedAbsent)
      throws Exception {
    RelationalEntityStore node = new RelationalEntityStore();
    FieldUtils.writeField(node, "backend", FieldUtils.readField(store, "backend", true), true);
    FieldUtils.writeField(node, "cache", new NoOpsCache(Mockito.mock(Config.class)), true);
    EntityStore racingStore = Mockito.spy(node);
    Mockito.doAnswer(
            invocation -> {
              boolean exists = (boolean) invocation.callRealMethod();
              Assertions.assertFalse(exists);
              checkedAbsent.countDown();
              Assertions.assertTrue(checkedAbsent.await(30, TimeUnit.SECONDS));
              return exists;
            })
        .when(racingStore)
        .exists(ident, Entity.EntityType.FILESET);
    return racingStore;
  }

  private boolean createConcurrentFileset(
      FilesetCatalogOperations ops,
      NameIdentifier ident,
      String location,
      String comment,
      long id) {
    try {
      ops.createMultipleLocationFileset(
          ident,
          comment,
          Fileset.Type.MANAGED,
          ImmutableMap.of("default", location),
          ImmutableMap.of(StringIdentifier.ID_KEY, StringIdentifier.fromId(id).toString()));
      return true;
    } catch (FilesetAlreadyExistsException expected) {
      return false;
    }
  }
}
