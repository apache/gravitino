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

package org.apache.gravitino.spark.connector.plugin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.auth.AuthProperties;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.exceptions.UnauthorizedException;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.gravitino.spark.connector.catalog.GravitinoCatalogManager;
import org.apache.gravitino.spark.connector.catalog.SparkCatalogKind;
import org.apache.gravitino.spark.connector.iceberg.extensions.GravitinoIcebergSparkSessionExtensions;
import org.apache.gravitino.spark.connector.plugin.GravitinoDriverPlugin.DynamicBearerTokenProvider;
import org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.plugin.PluginContext;
import org.apache.spark.sql.RuntimeConfig;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.internal.StaticSQLConf;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import scala.Option;

/**
 * Tests what the plugin does with the bindings it is given. The bindings here are made up, so these
 * assertions hold on every Spark version and do not restate what the version modules declare.
 */
public class TestGravitinoDriverPlugin {

  private static final String COMMA = ",";
  private static final String AUTHZ_EXTENSION = "org.example.AuthorizationExtensions";
  private static final String USER_EXTENSION = "org.example.UserExtensions";
  private static final String HIVE_CATALOG = "org.example.HiveCatalog";
  private static final String ICEBERG_CATALOG = "org.example.IcebergCatalog";
  private static final String PAIMON_CATALOG = "org.example.PaimonCatalog";
  private static final String GLUE_CATALOG = "org.example.GlueCatalog";
  private static final String JDBC_CATALOG = "org.example.JdbcCatalog";
  private static final String DORIS_CATALOG = "org.example.DorisCatalog";
  private static final String POSTGRESQL_CATALOG = "org.example.PostgreSqlCatalog";

  @ParameterizedTest
  @MethodSource("invalidConnectionConfigurations")
  void testMissingOrBlankConnectionSettingsSkipInitialization(
      @Nullable String uri, @Nullable String metalake) {
    for (String failFast : Arrays.asList(null, "false")) {
      SparkConf sparkConf = connectionConf(uri, metalake);
      if (failFast != null) {
        sparkConf.set(GravitinoSparkConfig.GRAVITINO_FAIL_FAST, failFast);
      }
      sparkConf.set(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key(), USER_EXTENSION);
      sparkConf.set("spark.sql.catalog.existing", HIVE_CATALOG);
      sparkConf.set(GravitinoSparkConfig.GRAVITINO_ENABLE_ICEBERG_SUPPORT, "true");
      SparkConf originalConf = sparkConf.clone();
      SparkContext sparkContext = mock(SparkContext.class);
      when(sparkContext.conf()).thenReturn(sparkConf);
      GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

      assertEquals(Collections.emptyMap(), plugin.init(sparkContext, mock(PluginContext.class)));

      Assertions.assertArrayEquals(originalConf.getAll(), sparkConf.getAll());
      Mockito.verify(sparkContext, Mockito.never()).sparkUser();
      Assertions.assertDoesNotThrow(plugin::shutdown);
    }
  }

  @ParameterizedTest
  @MethodSource("invalidConnectionConfigurations")
  void testFailFastRejectsMissingOrBlankConnectionSettings(
      @Nullable String uri, @Nullable String metalake) {
    SparkConf sparkConf = connectionConf(uri, metalake);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_FAIL_FAST, "true");
    SparkContext sparkContext = mock(SparkContext.class);
    when(sparkContext.conf()).thenReturn(sparkConf);
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> plugin.init(sparkContext, mock(PluginContext.class)));

    assertTrue(exception.getMessage().contains("should not be empty"));
    Mockito.verify(sparkContext, Mockito.never()).sparkUser();
    Assertions.assertDoesNotThrow(plugin::shutdown);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testValidConnectionSettingsStillRegisterCatalogs(boolean failFast) {
    SparkConf sparkConf = connectionConf("http://localhost:8090", "test");
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_FAIL_FAST, String.valueOf(failFast));
    SparkContext sparkContext = mock(SparkContext.class);
    when(sparkContext.conf()).thenReturn(sparkConf);
    when(sparkContext.sparkUser()).thenReturn("spark-user");
    GravitinoCatalogManager catalogManager = mock(GravitinoCatalogManager.class);
    Catalog catalog = catalogWithProvider("hive");
    when(catalogManager.getCatalogs()).thenReturn(ImmutableMap.of("my_hive", catalog));

    try (MockedStatic<GravitinoCatalogManager> managerClass =
        Mockito.mockStatic(GravitinoCatalogManager.class)) {
      managerClass
          .when(
              () ->
                  GravitinoCatalogManager.create(
                      Mockito.eq(sparkConf), Mockito.eq("spark-user"), Mockito.any()))
          .thenReturn(catalogManager);
      GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

      assertEquals(Collections.emptyMap(), plugin.init(sparkContext, mock(PluginContext.class)));

      Mockito.verify(catalogManager).loadRelationalCatalogs();
      assertEquals(HIVE_CATALOG, sparkConf.get("spark.sql.catalog.my_hive"));
      assertEquals(AUTHZ_EXTENSION, sparkConf.get(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key()));
      plugin.shutdown();
      plugin.shutdown();
      Mockito.verify(catalogManager).close();
    }
  }

  @ParameterizedTest
  @MethodSource("initializationFailureScenarios")
  void testInitializationFailureCleansUpBeforeSkippingOrRethrowing(
      @Nullable String failFast,
      RuntimeException failure,
      boolean failDuringCreate,
      boolean failDuringClose) {
    SparkConf sparkConf = connectionConf("http://localhost:8090", "test");
    if (failFast != null) {
      sparkConf.set(GravitinoSparkConfig.GRAVITINO_FAIL_FAST, failFast);
    }
    sparkConf.set(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key(), USER_EXTENSION);
    sparkConf.set("spark.sql.catalog.existing", HIVE_CATALOG);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_ENABLE_ICEBERG_SUPPORT, "true");
    SparkConf originalConf = sparkConf.clone();
    SparkContext sparkContext = mock(SparkContext.class);
    when(sparkContext.conf()).thenReturn(sparkConf);
    when(sparkContext.sparkUser()).thenReturn("spark-user");
    GravitinoCatalogManager catalogManager = mock(GravitinoCatalogManager.class);
    RuntimeException closeFailure = new IllegalStateException("Manager cleanup failed");
    if (!failDuringCreate) {
      Mockito.doThrow(failure).when(catalogManager).loadRelationalCatalogs();
    }
    if (failDuringClose) {
      Mockito.doThrow(closeFailure).when(catalogManager).close();
    }

    try (MockedStatic<GravitinoCatalogManager> managerClass =
        Mockito.mockStatic(GravitinoCatalogManager.class)) {
      MockedStatic.Verification createManager =
          () ->
              GravitinoCatalogManager.create(
                  Mockito.eq(sparkConf), Mockito.eq("spark-user"), Mockito.any());
      if (failDuringCreate) {
        managerClass.when(createManager).thenThrow(failure);
      } else {
        managerClass.when(createManager).thenReturn(catalogManager);
      }
      GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

      if (Boolean.parseBoolean(failFast)) {
        Assertions.assertSame(
            failure,
            Assertions.assertThrows(
                RuntimeException.class,
                () -> plugin.init(sparkContext, mock(PluginContext.class))));
      } else {
        assertEquals(Collections.emptyMap(), plugin.init(sparkContext, mock(PluginContext.class)));
      }

      Assertions.assertArrayEquals(originalConf.getAll(), sparkConf.getAll());
      Mockito.verify(catalogManager, Mockito.never()).getCatalogs();
      Mockito.verify(catalogManager, Mockito.times(failDuringCreate ? 0 : 1)).close();
      if (failDuringClose) {
        Assertions.assertArrayEquals(new Throwable[] {closeFailure}, failure.getSuppressed());
      }
      Assertions.assertDoesNotThrow(plugin::shutdown);
      Mockito.verify(catalogManager, Mockito.times(failDuringCreate ? 0 : 1)).close();
    }
  }

  @ParameterizedTest
  @MethodSource("invalidClientConfigurations")
  void testInvalidClientConfigurationDoesNotLeaveASharedManager(
      String configKey, String configValue, boolean failFast) {
    SparkConf sparkConf = connectionConf("http://localhost:8090", "test");
    sparkConf.set(configKey, configValue);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_FAIL_FAST, String.valueOf(failFast));
    SparkConf originalConf = sparkConf.clone();
    SparkContext sparkContext = mock(SparkContext.class);
    when(sparkContext.conf()).thenReturn(sparkConf);
    when(sparkContext.sparkUser()).thenReturn("spark-user");
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    try {
      if (failFast) {
        IllegalArgumentException failure =
            Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> plugin.init(sparkContext, mock(PluginContext.class)));
        if (GravitinoSparkConfig.GRAVITINO_AUTH_TYPE.equals(configKey)) {
          assertTrue(failure.getMessage().contains(GravitinoSparkConfig.GRAVITINO_BASIC_USERNAME));
        }
      } else {
        assertEquals(Collections.emptyMap(), plugin.init(sparkContext, mock(PluginContext.class)));
      }

      Assertions.assertArrayEquals(originalConf.getAll(), sparkConf.getAll());
      Assertions.assertThrows(IllegalStateException.class, GravitinoCatalogManager::get);
      GravitinoCatalogManager replacement =
          GravitinoCatalogManager.create(
              new SparkConf(false), "spark-user", identity -> mock(GravitinoClient.class));
      replacement.close();
    } finally {
      plugin.shutdown();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"impl", "IMPL", "ImPl"})
  void testExplicitLanceAuthentication(String implKey) {
    String key = "spark.sql.catalog.lance";
    SparkConf conf =
        new SparkConf(false)
            .set(key, "org.lance.spark.LanceNamespaceSparkCatalog")
            .set(key + "." + implKey, "rest")
            .set(key + ".uri", "http://127.0.0.1:1/lance");
    String header = key + ".headers.Authorization";

    GravitinoDriverPlugin.configureExplicitLanceAuthentication(conf, () -> "alice");
    assertFalse(conf.contains(header));

    conf.set(key + ".gravitino.lance.useSparkUser", "true");
    conf.set(GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, "kerberos");
    GravitinoDriverPlugin.configureExplicitLanceAuthentication(conf, () -> "alice");
    assertFalse(conf.contains(header));

    conf.remove(GravitinoSparkConfig.GRAVITINO_AUTH_TYPE);
    GravitinoDriverPlugin.configureExplicitLanceAuthentication(conf, () -> "alice");
    assertEquals("Basic YWxpY2U6dW51c2Vk", conf.get(header));

    conf.remove(header);
    conf.set(key + ".headers.authorization", "Bearer explicit");
    GravitinoDriverPlugin.configureExplicitLanceAuthentication(conf, () -> "alice");
    assertEquals("Bearer explicit", conf.get(header));
    assertFalse(conf.contains(key + ".headers.authorization"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testExplicitLanceAuthenticationFailureRespectsFailFast(boolean failFast) {
    String key = "spark.sql.catalog.lance";
    SparkConf conf =
        connectionConf("http://localhost:8090", "test")
            .set(GravitinoSparkConfig.GRAVITINO_FAIL_FAST, String.valueOf(failFast))
            .set(key, "org.lance.spark.LanceNamespaceSparkCatalog")
            .set(key + ".impl", "rest")
            .set(key + ".gravitino.lance.useSparkUser", "true")
            .set(key + ".headers.X-Region", "region-a")
            .set(key + ".headers.x-region", "region-b");
    SparkConf originalConf = conf.clone();
    SparkContext sparkContext = mock(SparkContext.class);
    when(sparkContext.conf()).thenReturn(conf);
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    try (MockedStatic<GravitinoCatalogManager> managerClass =
        Mockito.mockStatic(GravitinoCatalogManager.class)) {
      if (failFast) {
        IllegalArgumentException failure =
            Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> plugin.init(sparkContext, mock(PluginContext.class)));
        assertTrue(failure.getMessage().contains("Conflicting Lance HTTP header values"));
      } else {
        assertEquals(Collections.emptyMap(), plugin.init(sparkContext, mock(PluginContext.class)));
      }
      Assertions.assertArrayEquals(originalConf.getAll(), conf.getAll());
      managerClass.verifyNoInteractions();
      Mockito.verify(sparkContext, Mockito.never()).sparkUser();
      Assertions.assertDoesNotThrow(plugin::shutdown);
    }
  }

  @Test
  void testInvalidFailFastSettingIsRejected() {
    SparkConf sparkConf = connectionConf("http://localhost:8090", "test");
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_FAIL_FAST, "invalid");
    SparkContext sparkContext = mock(SparkContext.class);
    when(sparkContext.conf()).thenReturn(sparkConf);
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    Assertions.assertThrows(
        IllegalArgumentException.class, () -> plugin.init(sparkContext, mock(PluginContext.class)));
    Mockito.verify(sparkContext, Mockito.never()).sparkUser();
  }

  @Test
  void testIcebergExtensionName() {
    Assertions.assertEquals(
        IcebergSparkSessionExtensions.class.getName(),
        GravitinoDriverPlugin.ICEBERG_SPARK_EXTENSIONS);
  }

  @Test
  void testAlwaysRegistersTheBoundAuthorizationExtension() {
    SparkConf sparkConf = new SparkConf(false);

    new GravitinoDriverPlugin(withoutPaimon()).registerSqlExtensions(sparkConf);

    assertEquals(AUTHZ_EXTENSION, sparkConf.get(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key()));
  }

  @Test
  void testDoesNotDuplicateAuthorizationExtension() {
    SparkConf sparkConf = new SparkConf(false);
    sparkConf.set(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key(), AUTHZ_EXTENSION);

    new GravitinoDriverPlugin(withoutPaimon()).registerSqlExtensions(sparkConf);

    assertEquals(AUTHZ_EXTENSION, sparkConf.get(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key()));
  }
  /**
   * Paimon publishes no paimon-spark artifact for every Spark version and Scala version this
   * connector supports, so some builds bind no Paimon catalog. Registering the Paimon session
   * extension there would fail SparkSession construction, so the plugin must skip it whenever the
   * binding is absent.
   */
  @Test
  void testPaimonExtensionIsSkippedWithoutAPaimonBinding() {
    assertFalse(registeredExtensions(withoutPaimon()).contains(paimonExtension()));
  }

  /**
   * The same skip, reached through the opt-in flag rather than by calling the guarded method
   * directly. This is the composition that matters in production: a user carries
   * enablePaimonSupport=true onto a build that bound no Paimon catalog, and the flag must not be
   * enough to queue the extension.
   */
  @Test
  void testThePaimonFlagAloneDoesNotQueueTheExtensionWithoutABinding() {
    SparkConf sparkConf = new SparkConf(false);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_ENABLE_PAIMON_SUPPORT, "true");
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    plugin.registerOptInExtensions(sparkConf);
    plugin.registerSqlExtensions(sparkConf);

    String extensions = sparkConf.get(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key());
    assertFalse(extensions.contains(paimonExtension()), extensions);
  }

  /**
   * A user may set spark.sql.extensions themselves. The plugin has to merge its own extensions into
   * that value rather than replace it, so seed a foreign extension: seeding only the one the plugin
   * is about to add cannot tell merging apart from overwriting.
   */
  @Test
  void testMergesIntoExtensionsTheUserAlreadySet() {
    SparkConf sparkConf = new SparkConf(false);
    sparkConf.set(
        StaticSQLConf.SPARK_SESSION_EXTENSIONS().key(), USER_EXTENSION + COMMA + AUTHZ_EXTENSION);

    new GravitinoDriverPlugin(withoutPaimon()).registerSqlExtensions(sparkConf);

    String extensions = sparkConf.get(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key());
    assertTrue(extensions.contains(USER_EXTENSION), extensions);
    assertEquals(
        1,
        Arrays.stream(extensions.split(COMMA)).filter(AUTHZ_EXTENSION::equals).count(),
        extensions);
  }

  /** The catalog every provider resolves to comes from the bindings, not from a fixed table. */
  @Test
  void testEveryProviderResolvesToTheClassBoundForItsKind() {
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withPaimon());

    assertEquals(HIVE_CATALOG, classFor(plugin, "hive"));
    assertEquals(ICEBERG_CATALOG, classFor(plugin, "lakehouse-iceberg"));
    assertEquals(PAIMON_CATALOG, classFor(plugin, "lakehouse-paimon"));
    assertEquals(GLUE_CATALOG, classFor(plugin, "glue"));
    assertEquals(POSTGRESQL_CATALOG, classFor(plugin, "jdbc-postgresql"));
    // Supported generic JDBC backends share one catalog.
    assertEquals(JDBC_CATALOG, classFor(plugin, "jdbc-mysql"));
    assertEquals(JDBC_CATALOG, classFor(plugin, "jdbc-doris"));
    assertEquals(JDBC_CATALOG, classFor(plugin, "jdbc-starrocks"));
    assertEquals(JDBC_CATALOG, classFor(plugin, "jdbc-oceanbase"));
  }

  @Test
  void testDorisProviderUsesGenericCatalogByDefaultAndSpecializedCatalogWhenEnabled() {
    Catalog dorisCatalog = catalogWithProvider("jdbc-doris");
    SparkConf sparkConf = new SparkConf(false);
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withDoris());

    plugin.registerGravitinoCatalogs(sparkConf, ImmutableMap.of("doris", dorisCatalog));
    assertEquals(JDBC_CATALOG, sparkConf.get("spark.sql.catalog.doris"));

    SparkConf specializedConf = new SparkConf(false);
    specializedConf.set(GravitinoSparkConfig.GRAVITINO_ENABLE_DORIS_SUPPORT, "true");
    GravitinoDriverPlugin specializedPlugin = new GravitinoDriverPlugin(withDoris());
    specializedPlugin.registerOptInExtensions(specializedConf);
    specializedPlugin.registerGravitinoCatalogs(
        specializedConf, ImmutableMap.of("doris", dorisCatalog));
    assertEquals(DORIS_CATALOG, specializedConf.get("spark.sql.catalog.doris"));
  }

  @Test
  void testAKindThisBuildBoundNoCatalogForResolvesToNothing() {
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    // Paimon and Doris are optional bindings; use Paimon to exercise an omitted binding.
    // Providers that map to no kind at all are TestSparkCatalogKind's subject.
    Assertions.assertNull(plugin.catalogClassName(SparkCatalogKind.LAKEHOUSE_PAIMON));
  }

  @Test
  void testRegisteringACatalogWritesTheBoundClassUnderItsName() {
    SparkConf sparkConf = new SparkConf(false);

    new GravitinoDriverPlugin(withoutPaimon())
        .registerCatalog(sparkConf, "my_hive", SparkCatalogKind.HIVE);

    assertEquals(HIVE_CATALOG, sparkConf.get("spark.sql.catalog.my_hive"));
  }

  @Test
  void testACatalogThisBuildCannotServeIsNotRegistered() {
    SparkConf sparkConf = new SparkConf(false);
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    plugin.registerCatalog(sparkConf, "my_paimon", SparkCatalogKind.LAKEHOUSE_PAIMON);

    // Asserting that nothing at all was written also catches a future edit that writes some
    // unrelated key.
    assertEquals(0, sparkConf.getAll().length, Arrays.toString(sparkConf.getAll()));
  }

  /**
   * registerCatalog takes a resolved kind and rejects a missing one rather than treating it as "no
   * catalog": a provider that maps to no kind has to be reported by the caller, which still has the
   * provider name in hand.
   */
  @Test
  void testRegisterCatalogRejectsAMissingKind() {
    SparkConf sparkConf = new SparkConf(false);
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    Assertions.assertThrows(
        NullPointerException.class, () -> plugin.registerCatalog(sparkConf, "my_kafka", null));
  }

  /** Composes the two steps production takes: provider to kind, then kind to the bound class. */
  private static String classFor(GravitinoDriverPlugin plugin, String provider) {
    return plugin.catalogClassName(SparkCatalogKind.fromProvider(provider));
  }

  /**
   * Iceberg and Paimon are opt-in, in two respects: a catalog of either kind must not be registered
   * unless its flag is set, and neither one's session extensions may be queued. Both gates sit
   * above the methods the other tests call, so this goes through registerOptInExtensions and
   * registerGravitinoCatalogs, with the flags set through the conf keys users actually write, so a
   * key wired to the wrong flag fails here.
   */
  @Test
  void testAnOptInCatalogAndItsExtensionsAreRegisteredOnlyWhenItsFlagIsSet() {
    for (boolean iceberg : new boolean[] {false, true}) {
      for (boolean paimon : new boolean[] {false, true}) {
        SparkConf sparkConf = new SparkConf(false);
        sparkConf.set(
            GravitinoSparkConfig.GRAVITINO_ENABLE_ICEBERG_SUPPORT, String.valueOf(iceberg));
        sparkConf.set(GravitinoSparkConfig.GRAVITINO_ENABLE_PAIMON_SUPPORT, String.valueOf(paimon));
        GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withPaimon());
        plugin.registerOptInExtensions(sparkConf);

        plugin.registerGravitinoCatalogs(
            sparkConf,
            ImmutableMap.<String, Catalog>builder()
                .put("my_iceberg", catalogWithProvider("lakehouse-iceberg"))
                .put("my_paimon", catalogWithProvider("lakehouse-paimon"))
                .put("my_hive", catalogWithProvider("hive"))
                .put("my_mysql", catalogWithProvider("jdbc-mysql"))
                .put("my_postgresql", catalogWithProvider("jdbc-postgresql"))
                // Three shapes that must all be skipped. null and "" stop at the blank-provider
                // guard, null being the one that pins it since fromProvider rejects null; kafka is
                // a non-blank provider this connector maps to no kind.
                .put("no_provider", catalogWithProvider(null))
                .put("blank_provider", catalogWithProvider(""))
                .put("my_kafka", catalogWithProvider("kafka"))
                .build());
        plugin.registerSqlExtensions(sparkConf);

        String flags = "iceberg=" + iceberg + " paimon=" + paimon;
        // Assert the class, not just the key: the kind reaching registerCatalog has to be the one
        // this catalog's own provider maps to, and only the value shows that.
        assertEquals(
            iceberg ? ICEBERG_CATALOG : null,
            sparkConf.get("spark.sql.catalog.my_iceberg", null),
            flags);
        assertEquals(
            paimon ? PAIMON_CATALOG : null,
            sparkConf.get("spark.sql.catalog.my_paimon", null),
            flags);
        // Catalogs behind no flag are registered either way.
        assertEquals(HIVE_CATALOG, sparkConf.get("spark.sql.catalog.my_hive", null), flags);
        assertEquals(JDBC_CATALOG, sparkConf.get("spark.sql.catalog.my_mysql", null), flags);
        assertEquals(
            POSTGRESQL_CATALOG, sparkConf.get("spark.sql.catalog.my_postgresql", null), flags);
        assertFalse(sparkConf.contains("spark.sql.catalog.no_provider"), flags);
        assertFalse(sparkConf.contains("spark.sql.catalog.blank_provider"), flags);
        assertFalse(sparkConf.contains("spark.sql.catalog.my_kafka"), flags);

        String extensions = sparkConf.get(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key());
        assertEquals(
            iceberg,
            extensions.contains(GravitinoDriverPlugin.ICEBERG_SPARK_EXTENSIONS),
            flags + " -> " + extensions);
        assertEquals(
            iceberg,
            extensions.contains(GravitinoIcebergSparkSessionExtensions.class.getName()),
            flags + " -> " + extensions);
        assertEquals(
            paimon,
            extensions.contains(GravitinoDriverPlugin.PAIMON_SPARK_EXTENSIONS),
            flags + " -> " + extensions);
      }
    }
  }

  @Test
  void testUnknownJdbcProviderFailsRegistration() {
    SparkConf sparkConf = new SparkConf(false);
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                plugin.registerGravitinoCatalogs(
                    sparkConf,
                    ImmutableMap.of("my_clickhouse", catalogWithProvider("jdbc-clickhouse"))));

    assertEquals(
        "Catalog my_clickhouse has unsupported JDBC provider jdbc-clickhouse. "
            + "It may be served by a separate extension jar.",
        exception.getMessage());
    assertFalse(sparkConf.contains("spark.sql.catalog.my_clickhouse"));
  }

  @Test
  void testExtensionCatalogIsRegisteredForUnknownJdbcProvider() {
    SparkConf sparkConf = new SparkConf(false);
    SparkBindings bindings =
        requiredCatalogs()
            .extensionCatalog("JDBC-CLICKHOUSE", "org.example.ClickHouseCatalog")
            .build();
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(bindings);

    plugin.registerGravitinoCatalogs(
        sparkConf, ImmutableMap.of("my_clickhouse", catalogWithProvider("jdbc-clickhouse")));

    assertEquals("org.example.ClickHouseCatalog", sparkConf.get("spark.sql.catalog.my_clickhouse"));
  }

  @Test
  void testExistingSparkCatalogIsPreservedForUnknownJdbcProvider() {
    SparkConf sparkConf = new SparkConf(false);
    sparkConf.set("spark.sql.catalog.my_clickhouse", "org.example.ExistingCatalog");
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    plugin.registerGravitinoCatalogs(
        sparkConf, ImmutableMap.of("my_clickhouse", catalogWithProvider("jdbc-clickhouse")));

    assertEquals("org.example.ExistingCatalog", sparkConf.get("spark.sql.catalog.my_clickhouse"));
  }

  @Test
  void testInitClosesCatalogManagerWhenRegistrationFails() {
    SparkConf sparkConf =
        new SparkConf(false)
            .set(GravitinoSparkConfig.GRAVITINO_URI, "http://127.0.0.1:8090")
            .set(GravitinoSparkConfig.GRAVITINO_METALAKE, "metalake");
    SparkContext sparkContext = mock(SparkContext.class);
    when(sparkContext.conf()).thenReturn(sparkConf);
    when(sparkContext.sparkUser()).thenReturn("user");
    GravitinoCatalogManager catalogManager = mock(GravitinoCatalogManager.class);
    Catalog clickhouse = catalogWithProvider("jdbc-clickhouse");
    when(catalogManager.getCatalogs()).thenReturn(ImmutableMap.of("my_clickhouse", clickhouse));
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    try (MockedStatic<GravitinoCatalogManager> global = mockStatic(GravitinoCatalogManager.class)) {
      global
          .when(
              () ->
                  GravitinoCatalogManager.create(Mockito.any(), Mockito.anyString(), Mockito.any()))
          .thenReturn(catalogManager);

      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> plugin.init(sparkContext, mock(PluginContext.class)));
      plugin.shutdown();

      Mockito.verify(catalogManager, Mockito.times(1)).close();
    }
  }

  /**
   * In a build that binds both catalogs, with the opt-in flags off, each skipped Iceberg or Paimon
   * catalog gets a warning that names the catalog and the flag to set.
   */
  @Test
  void testSkippingAnOptInCatalogLogsTheFlagToSet() {
    SparkConf sparkConf = new SparkConf(false);
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withPaimon());

    List<String> warnings =
        warningsDuring(
            () ->
                plugin.registerGravitinoCatalogs(
                    sparkConf,
                    ImmutableMap.of(
                        "my_iceberg", catalogWithProvider("lakehouse-iceberg"),
                        "my_paimon", catalogWithProvider("lakehouse-paimon"))));

    assertFalse(sparkConf.contains("spark.sql.catalog.my_iceberg"));
    assertFalse(sparkConf.contains("spark.sql.catalog.my_paimon"));
    assertTrue(
        warnings.stream()
            .anyMatch(
                m ->
                    m.contains("my_iceberg")
                        && m.contains(GravitinoSparkConfig.GRAVITINO_ENABLE_ICEBERG_SUPPORT)),
        warnings.toString());
    assertTrue(
        warnings.stream()
            .anyMatch(
                m ->
                    m.contains("my_paimon")
                        && m.contains(GravitinoSparkConfig.GRAVITINO_ENABLE_PAIMON_SUPPORT)),
        warnings.toString());
  }

  /**
   * A build without a Paimon catalog does not point at the Paimon flag, since setting it would not
   * register the catalog.
   */
  @Test
  void testSkippedPaimonCatalogInBuildWithoutPaimonDoesNotNameTheFlag() {
    SparkConf sparkConf = new SparkConf(false);
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(withoutPaimon());

    List<String> warnings =
        warningsDuring(
            () ->
                plugin.registerGravitinoCatalogs(
                    sparkConf,
                    ImmutableMap.of("my_paimon", catalogWithProvider("lakehouse-paimon"))));

    assertFalse(sparkConf.contains("spark.sql.catalog.my_paimon"));
    assertTrue(
        warnings.stream()
            .anyMatch(
                m ->
                    m.contains("my_paimon")
                        && m.contains("no LAKEHOUSE_PAIMON catalog is available")),
        warnings.toString());
    assertTrue(
        warnings.stream()
            .noneMatch(m -> m.contains(GravitinoSparkConfig.GRAVITINO_ENABLE_PAIMON_SUPPORT)),
        warnings.toString());
  }

  /** Runs {@code action} and returns the WARN messages the plugin logger emits meanwhile. */
  private static List<String> warningsDuring(Runnable action) {
    LoggerContext loggerContext =
        (LoggerContext) LogManager.getContext(GravitinoDriverPlugin.class.getClassLoader(), false);
    CapturingAppender appender = new CapturingAppender();
    appender.start();
    loggerContext.getLogger(GravitinoDriverPlugin.class.getName()).addAppender(appender);
    try {
      action.run();
    } finally {
      loggerContext.getLogger(GravitinoDriverPlugin.class.getName()).removeAppender(appender);
      appender.stop();
    }
    return new ArrayList<>(appender.warnings);
  }

  /** Collects the WARN messages the plugin logs. */
  private static final class CapturingAppender extends AbstractAppender {

    private final List<String> warnings = Collections.synchronizedList(new ArrayList<>());

    private CapturingAppender() {
      super("capturing", null, null, true, null);
    }

    @Override
    public void append(LogEvent event) {
      if (Level.WARN.equals(event.getLevel())) {
        warnings.add(event.getMessage().getFormattedMessage());
      }
    }
  }

  private static Catalog catalogWithProvider(String provider) {
    Catalog catalog = Mockito.mock(Catalog.class);
    Mockito.when(catalog.provider()).thenReturn(provider);
    return catalog;
  }

  private static String registeredExtensions(SparkBindings bindings) {
    SparkConf sparkConf = new SparkConf(false);
    GravitinoDriverPlugin plugin = new GravitinoDriverPlugin(bindings);
    plugin.registerPaimonExtensionsIfSupported();
    plugin.registerSqlExtensions(sparkConf);
    return sparkConf.get(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key());
  }

  private static String paimonExtension() {
    return GravitinoDriverPlugin.PAIMON_SPARK_EXTENSIONS;
  }

  private static SparkBindings withoutPaimon() {
    return requiredCatalogs().build();
  }

  private static SparkBindings withPaimon() {
    return requiredCatalogs().catalog(SparkCatalogKind.LAKEHOUSE_PAIMON, PAIMON_CATALOG).build();
  }

  private static SparkBindings withDoris() {
    return requiredCatalogs().catalog(SparkCatalogKind.DORIS, DORIS_CATALOG).build();
  }

  private static SparkBindings.Builder requiredCatalogs() {
    return SparkBindings.builder()
        .authorizationExtension(AUTHZ_EXTENSION)
        .catalog(SparkCatalogKind.HIVE, HIVE_CATALOG)
        .catalog(SparkCatalogKind.LAKEHOUSE_ICEBERG, ICEBERG_CATALOG)
        .catalog(SparkCatalogKind.GLUE, GLUE_CATALOG)
        .catalog(SparkCatalogKind.JDBC, JDBC_CATALOG)
        .catalog(SparkCatalogKind.JDBC_POSTGRESQL, POSTGRESQL_CATALOG);
  }

  @Test
  void testTokenAuthTypeBuildsClient() {
    SparkConf sparkConf = tokenAuthConf();
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "a-token");

    // build() no longer contacts the server; the token is resolved on first use.
    GravitinoClient client =
        GravitinoDriverPlugin.createGravitinoClient(
            "http://127.0.0.1:1", "metalake", sparkConf, "user", ImmutableMap.of());
    Assertions.assertNotNull(client);
    client.close();
  }

  @Test
  void testTokenProviderReturnsBearerToken() {
    SparkConf sparkConf = tokenAuthConf();
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "a-token");

    assertEquals(
        "Bearer a-token",
        new String(
            new DynamicBearerTokenProvider(sparkConf).getTokenData(), StandardCharsets.UTF_8));
  }

  @Test
  void testTokenIsResolvedOnEveryRequest() {
    SparkConf sparkConf = tokenAuthConf();
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "first-token");
    DynamicBearerTokenProvider provider = new DynamicBearerTokenProvider(sparkConf);

    assertEquals("Bearer first-token", new String(provider.getTokenData(), StandardCharsets.UTF_8));

    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "second-token");

    assertEquals(
        "Bearer second-token", new String(provider.getTokenData(), StandardCharsets.UTF_8));
  }

  @Test
  void testTokenFileTakesPrecedenceAndIsRereadEveryRequest(@TempDir Path tempDir)
      throws IOException {
    Path tokenFile = tempDir.resolve("token");
    Files.write(tokenFile, "file-token\n".getBytes(StandardCharsets.UTF_8));
    SparkConf sparkConf = tokenAuthConf();
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "conf-token");
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_FILE, tokenFile.toString());
    DynamicBearerTokenProvider provider = new DynamicBearerTokenProvider(sparkConf);

    assertEquals("Bearer file-token", new String(provider.getTokenData(), StandardCharsets.UTF_8));

    Files.write(tokenFile, "rotated-token\n".getBytes(StandardCharsets.UTF_8));

    assertEquals(
        "Bearer rotated-token", new String(provider.getTokenData(), StandardCharsets.UTF_8));
  }

  @Test
  void testTokenAuthTypeWithoutTokenFails() {
    SparkConf sparkConf = tokenAuthConf();

    // build() succeeds without a token; the failure surfaces on first use when the
    // token provider tries to resolve the token.
    GravitinoClient client =
        GravitinoDriverPlugin.createGravitinoClient(
            "http://127.0.0.1:1", "metalake", sparkConf, "user", ImmutableMap.of());
    IllegalArgumentException e =
        Assertions.assertThrows(IllegalArgumentException.class, client::listCatalogs);
    Assertions.assertTrue(e.getMessage().contains(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE));
    Assertions.assertTrue(e.getMessage().contains(GravitinoSparkConfig.GRAVITINO_TOKEN_FILE));
    client.close();
  }

  /**
   * Every new session starts with the application's token file in its configuration. A token the
   * session sets itself must still win, and a session that sets nothing uses the application's.
   */
  @Test
  void testSessionOwnTokenWinsInRealSparkSession(@TempDir Path tempDir) throws IOException {
    Path appTokenFile = tempDir.resolve("driver.token");
    Files.write(appTokenFile, "app-file-token\n".getBytes(StandardCharsets.UTF_8));
    Path userTokenFile = tempDir.resolve("user.token");
    Files.write(userTokenFile, "user-file-token\n".getBytes(StandardCharsets.UTF_8));
    SparkSession root =
        SparkSession.builder()
            .master("local[1]")
            .appName("test-session-token-resolution")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.sql.warehouse.dir", tempDir.resolve("warehouse").toUri().toString())
            .config(GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, AuthProperties.TOKEN_AUTH_TYPE)
            .config(GravitinoSparkConfig.GRAVITINO_TOKEN_FILE, appTokenFile.toString())
            .getOrCreate();
    try {
      SparkConf sparkConf = root.sparkContext().conf();
      // A reused SparkContext would not carry the token file.
      assertEquals(
          appTokenFile.toString(), sparkConf.get(GravitinoSparkConfig.GRAVITINO_TOKEN_FILE, null));

      SparkSession valueSession = root.newSession();
      assertEquals(
          appTokenFile.toString(),
          valueSession.conf().get(GravitinoSparkConfig.GRAVITINO_TOKEN_FILE));
      valueSession.conf().set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "session-token");
      SparkSession.setActiveSession(valueSession);
      assertEquals("session-token", GravitinoDriverPlugin.resolveToken(sparkConf));

      SparkSession fileSession = root.newSession();
      fileSession.conf().set(GravitinoSparkConfig.GRAVITINO_TOKEN_FILE, userTokenFile.toString());
      SparkSession.setActiveSession(fileSession);
      assertEquals("user-file-token", GravitinoDriverPlugin.resolveToken(sparkConf));

      SparkSession.setActiveSession(root.newSession());
      assertEquals("app-file-token", GravitinoDriverPlugin.resolveToken(sparkConf));
    } finally {
      SparkSession.clearActiveSession();
      SparkSession.clearDefaultSession();
      root.stop();
    }
  }

  /** Within the session's own configuration the token file wins over the literal token. */
  @Test
  void testSessionTokenFileWinsOverSessionTokenValue(@TempDir Path tempDir) throws IOException {
    Path sessionTokenFile = tempDir.resolve("session.token");
    Files.write(sessionTokenFile, "session-file-token\n".getBytes(StandardCharsets.UTF_8));
    SparkConf sparkConf = tokenAuthConf();
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "app-value-token");

    try (MockedStatic<SparkSession> sparkSessions =
        mockActiveSession(sessionTokenFile.toString(), "session-value-token")) {
      assertEquals("session-file-token", GravitinoDriverPlugin.resolveToken(sparkConf));
    }
  }

  /**
   * The session inherits the application's token file and sets its own literal token, which wins
   * although the application also sets a literal token. The session's token is trimmed.
   */
  @Test
  void testSessionTokenValueWinsWhenApplicationSetsBothKeys(@TempDir Path tempDir)
      throws IOException {
    Path appTokenFile = tempDir.resolve("driver.token");
    Files.write(appTokenFile, "app-file-token\n".getBytes(StandardCharsets.UTF_8));
    SparkConf sparkConf = tokenAuthConf();
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_FILE, appTokenFile.toString());
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "app-value-token");

    try (MockedStatic<SparkSession> sparkSessions =
        mockActiveSession(appTokenFile.toString(), " session-token\n")) {
      assertEquals("session-token", GravitinoDriverPlugin.resolveToken(sparkConf));
    }
  }

  /** An empty token file set by the session fails instead of using the application's token. */
  @Test
  void testEmptySessionTokenFileFails(@TempDir Path tempDir) throws IOException {
    Path appTokenFile = tempDir.resolve("driver.token");
    Files.write(appTokenFile, "app-file-token\n".getBytes(StandardCharsets.UTF_8));
    Path sessionTokenFile = tempDir.resolve("session.token");
    Files.write(sessionTokenFile, new byte[0]);
    SparkConf sparkConf = tokenAuthConf();
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_FILE, appTokenFile.toString());

    try (MockedStatic<SparkSession> sparkSessions =
        mockActiveSession(sessionTokenFile.toString(), null)) {
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> GravitinoDriverPlugin.resolveToken(sparkConf));
    }
  }

  @Test
  void testSkipsCatalogAlreadyConfiguredInSpark() {
    SparkConf sparkConf =
        new SparkConf(false).set("spark.sql.catalog.existing", "example.UserCatalog");
    Catalog catalog = mock(Catalog.class);
    when(catalog.provider()).thenReturn("hive");

    new GravitinoDriverPlugin(withoutPaimon())
        .registerGravitinoCatalogs(sparkConf, Collections.singletonMap("existing", catalog));

    assertEquals("example.UserCatalog", sparkConf.get("spark.sql.catalog.existing"));
  }

  private static Stream<Arguments> invalidConnectionConfigurations() {
    return Stream.of(
        Arguments.of(null, null),
        Arguments.of(null, "test"),
        Arguments.of("", "test"),
        Arguments.of(" \t", "test"),
        Arguments.of("http://localhost:8090", null),
        Arguments.of("http://localhost:8090", ""),
        Arguments.of("http://localhost:8090", " \t"));
  }

  private static Stream<Arguments> initializationFailureScenarios() {
    return Stream.<String>of(null, "false", "true")
        .flatMap(
            failFast ->
                Stream.of(
                    Arguments.of(
                        failFast,
                        new IllegalArgumentException("Invalid client cache size"),
                        true,
                        false),
                    Arguments.of(
                        failFast,
                        new ConnectionFailedException(
                            new ConnectException("Connection refused"), "Catalog discovery failed"),
                        false,
                        false),
                    Arguments.of(
                        failFast,
                        new UnauthorizedException("Authentication rejected"),
                        false,
                        false),
                    Arguments.of(
                        failFast,
                        new ConnectionFailedException("Catalog discovery failed"),
                        false,
                        true)));
  }

  private static Stream<Arguments> invalidClientConfigurations() {
    return Stream.of(
        Arguments.of(
            GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, AuthProperties.BASIC_AUTH_TYPE, false),
        Arguments.of(
            GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, AuthProperties.BASIC_AUTH_TYPE, true),
        Arguments.of(GravitinoSparkConfig.GRAVITINO_CLIENT_CACHE_MAX_SIZE, "-1", false),
        Arguments.of(GravitinoSparkConfig.GRAVITINO_CLIENT_CACHE_MAX_SIZE, "-1", true));
  }

  private static SparkConf connectionConf(@Nullable String uri, @Nullable String metalake) {
    SparkConf sparkConf = new SparkConf(false);
    if (uri != null) {
      sparkConf.set(GravitinoSparkConfig.GRAVITINO_URI, uri);
    }
    if (metalake != null) {
      sparkConf.set(GravitinoSparkConfig.GRAVITINO_METALAKE, metalake);
    }
    return sparkConf;
  }

  private static SparkConf tokenAuthConf() {
    SparkConf sparkConf = new SparkConf(false);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, AuthProperties.TOKEN_AUTH_TYPE);
    return sparkConf;
  }

  /** Makes a mocked session with the given token settings the active session. */
  private static MockedStatic<SparkSession> mockActiveSession(
      @Nullable String tokenFile, @Nullable String tokenValue) {
    RuntimeConfig sessionConf = mock(RuntimeConfig.class);
    when(sessionConf.getOption(GravitinoSparkConfig.GRAVITINO_TOKEN_FILE))
        .thenReturn(Option.apply(tokenFile));
    when(sessionConf.getOption(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE))
        .thenReturn(Option.apply(tokenValue));
    SparkSession session = mock(SparkSession.class);
    when(session.conf()).thenReturn(sessionConf);
    MockedStatic<SparkSession> sparkSessions = Mockito.mockStatic(SparkSession.class);
    try {
      sparkSessions.when(SparkSession::getActiveSession).thenReturn(Option.apply(session));
    } catch (RuntimeException e) {
      sparkSessions.close();
      throw e;
    }
    return sparkSessions;
  }
}
