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

package org.apache.gravitino.spark.connector.iceberg;

import static org.mockito.Mockito.mock;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.credential.CredentialConstants;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.gravitino.spark.connector.catalog.GravitinoCatalogManager;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Tests Iceberg REST endpoint selection for Spark catalogs. */
public class TestGravitinoIcebergCatalogRestRouting {

  @BeforeAll
  static void initCatalogManager() {
    GravitinoClient gravitinoClient = mock(GravitinoClient.class);
    GravitinoCatalogManager.create(new SparkConf(false), "user", identity -> gravitinoClient);
  }

  @AfterAll
  static void cleanupCatalogManager() {
    GravitinoCatalogManager.get().close();
  }

  @Test
  void testRoutingDisabledSkipsDiscovery() {
    Map<String, String> sessionConfig =
        ImmutableMap.of(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED, "false");
    AtomicBoolean discoveryCalled = new AtomicBoolean();

    // Routing disabled must skip even the credential-providers check: a catalog with static
    // credentials is exactly what stays on the legacy path here.
    Optional<String> result =
        GravitinoIcebergCatalog.resolveIcebergRestUri(
            hiveProperties(),
            sessionConfig::get,
            () -> {
              discoveryCalled.set(true);
              return Optional.of("http://discovered/iceberg");
            });

    Assertions.assertFalse(result.isPresent());
    Assertions.assertFalse(discoveryCalled.get());
  }

  @Test
  void testEligibleCatalogWithNativeFileIoAndNoCredentialProvidersFails() {
    IllegalStateException exception =
        Assertions.assertThrows(
            IllegalStateException.class,
            () ->
                GravitinoIcebergCatalog.resolveIcebergRestUri(
                    s3HiveProperties(), key -> null, Optional::empty));

    Assertions.assertTrue(
        exception.getMessage().contains(CredentialConstants.CREDENTIAL_PROVIDERS));
  }

  @ParameterizedTest
  @CsvSource({
    "s3, jdbc-user-password, false",
    "s3a, 'jdbc-user-password, s3-token', true",
    "s3n, s3-secret-key, true",
    "s3, aws-irsa, true",
    "s3, aws-secret-key, false",
    "s3, gcs-token, false",
    "s3, GcS-ToKeN, false",
    "s3, ' , ', false",
    "gs, gcs-token, true",
    "gs, s3-token, false",
    "abfss, adls-token, true",
    "wasbs, azure-account-key, true",
    "oss, oss-token, true",
    "oss, oss-secret-key, true",
    "oss, dlf-secret-key, false",
    "s3, custom-storage-provider, true",
    "file, jdbc-user-password, true"
  })
  void testJdbcWarehouseStorageProvider(String scheme, String providers, boolean canRoute) {
    Map<String, String> properties =
        ImmutableMap.of(
            IcebergConstants.CATALOG_BACKEND,
            "jdbc",
            IcebergConstants.WAREHOUSE,
            scheme + "://warehouse/path",
            CredentialConstants.CREDENTIAL_PROVIDERS,
            providers);
    String endpoint = "http://configured/iceberg";
    Map<String, String> config =
        ImmutableMap.of(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_URI, endpoint);
    if (canRoute) {
      Assertions.assertEquals(
          Optional.of(endpoint),
          GravitinoIcebergCatalog.resolveIcebergRestUri(properties, config::get, Optional::empty));
    } else {
      IllegalStateException failure =
          Assertions.assertThrows(
              IllegalStateException.class,
              () ->
                  GravitinoIcebergCatalog.resolveIcebergRestUri(
                      properties, config::get, Optional::empty));
      Assertions.assertTrue(
          failure.getMessage().contains(CredentialConstants.CREDENTIAL_PROVIDERS));
    }
  }

  @Test
  void testEligibleCatalogWithoutNativeFileIoSkipsCredentialProvidersCheck() {
    // hdfs:// has no native Iceberg FileIO, so routing carries no risk of dropping static
    // credentials even without credential-providers configured.
    Optional<String> result =
        GravitinoIcebergCatalog.resolveIcebergRestUri(
            hiveProperties(), key -> null, () -> Optional.of("http://discovered/iceberg"));

    Assertions.assertEquals("http://discovered/iceberg", result.get());
  }

  @Test
  void testManualUriTakesPrecedenceOverDiscovery() {
    Map<String, String> sessionConfig =
        ImmutableMap.of(
            GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_URI, "http://configured/iceberg");
    AtomicBoolean discoveryCalled = new AtomicBoolean();

    Optional<String> result =
        GravitinoIcebergCatalog.resolveIcebergRestUri(
            hivePropertiesWithCredentialProviders(),
            sessionConfig::get,
            () -> {
              discoveryCalled.set(true);
              return Optional.of("http://discovered/iceberg");
            });

    Assertions.assertEquals("http://configured/iceberg", result.get());
    Assertions.assertFalse(discoveryCalled.get());
  }

  @Test
  void testNoEndpointFailsWhenRoutingNotExplicitlySet() {
    IllegalStateException exception =
        Assertions.assertThrows(
            IllegalStateException.class,
            () ->
                GravitinoIcebergCatalog.resolveIcebergRestUri(
                    hivePropertiesWithCredentialProviders(), key -> null, Optional::empty));

    Assertions.assertTrue(
        exception
            .getMessage()
            .contains(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED));
  }

  @Test
  void testNoEndpointFailsWhenRoutingExplicitlyEnabled() {
    Map<String, String> sessionConfig =
        ImmutableMap.of(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED, "true");

    IllegalStateException exception =
        Assertions.assertThrows(
            IllegalStateException.class,
            () ->
                GravitinoIcebergCatalog.resolveIcebergRestUri(
                    hivePropertiesWithCredentialProviders(), sessionConfig::get, Optional::empty));

    Assertions.assertTrue(
        exception
            .getMessage()
            .contains(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED));
  }

  @Test
  void testInvalidRoutingSettingFails() {
    Map<String, String> sessionConfig =
        ImmutableMap.of(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED, "yes");

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                GravitinoIcebergCatalog.resolveIcebergRestUri(
                    hiveProperties(), sessionConfig::get, Optional::empty));

    Assertions.assertTrue(
        exception
            .getMessage()
            .contains(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED));
  }

  @Test
  void testDiscoveryFailureFailsWhenRoutingNotExplicitlySet() {
    RuntimeException discoveryFailure = new RuntimeException("connection refused");

    IllegalStateException exception =
        Assertions.assertThrows(
            IllegalStateException.class,
            () ->
                GravitinoIcebergCatalog.resolveIcebergRestUri(
                    hivePropertiesWithCredentialProviders(),
                    key -> null,
                    () -> {
                      throw discoveryFailure;
                    }));

    Assertions.assertSame(discoveryFailure, exception.getCause());
  }

  @Test
  void testDiscoveryFailureFailsWhenRoutingExplicitlyEnabled() {
    Map<String, String> sessionConfig =
        ImmutableMap.of(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED, "true");
    RuntimeException discoveryFailure = new RuntimeException("connection refused");

    IllegalStateException exception =
        Assertions.assertThrows(
            IllegalStateException.class,
            () ->
                GravitinoIcebergCatalog.resolveIcebergRestUri(
                    hivePropertiesWithCredentialProviders(),
                    sessionConfig::get,
                    () -> {
                      throw discoveryFailure;
                    }));

    Assertions.assertSame(discoveryFailure, exception.getCause());
    Assertions.assertTrue(
        exception
            .getMessage()
            .contains(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED));
    Assertions.assertTrue(
        exception.getMessage().contains(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_URI));
  }

  @Test
  void testNonRoutableBackendSkipsDiscovery() {
    AtomicBoolean discoveryCalled = new AtomicBoolean();

    Optional<String> result =
        GravitinoIcebergCatalog.resolveIcebergRestUri(
            ImmutableMap.of(IcebergConstants.CATALOG_BACKEND, "rest"),
            key -> null,
            () -> {
              discoveryCalled.set(true);
              return Optional.of("http://discovered/iceberg");
            });

    Assertions.assertFalse(result.isPresent());
    Assertions.assertFalse(discoveryCalled.get());
  }

  @Test
  void testAutoRoutedRestClientConfigStripsPrefixFromRealSparkConf() {
    SparkConf sparkConf = new SparkConf(false);
    sparkConf.set(
        GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_CONFIG_PREFIX + "rest.auth.type", "basic");
    sparkConf.set(
        GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_CONFIG_PREFIX + "rest.auth.basic.username",
        "admin");

    Map<String, String> result =
        GravitinoIcebergCatalog.getAutoRoutedIcebergRestClientConfig(sparkConf);

    Assertions.assertEquals("basic", result.get("rest.auth.type"));
    Assertions.assertEquals("admin", result.get("rest.auth.basic.username"));
  }

  @Test
  void testRoutedCatalogDoesNotRequireBackendJdbcDriver() {
    SparkConf sparkConf = new SparkConf(false);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_URI, "http://manual/iceberg");

    Map<String, String> result =
        new GravitinoIcebergCatalog()
            .buildSparkCatalogProperties(
                "iceberg_jdbc",
                CaseInsensitiveStringMap.empty(),
                jdbcPropertiesWithMissingDriver(),
                sparkConf,
                Optional::empty);

    Assertions.assertEquals("http://manual/iceberg", result.get(IcebergConstants.URI));
  }

  @Test
  void testLegacyCatalogPreloadsBackendJdbcDriver() {
    SparkConf sparkConf = new SparkConf(false);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED, "false");

    RuntimeException exception =
        Assertions.assertThrows(
            RuntimeException.class,
            () ->
                new GravitinoIcebergCatalog()
                    .buildSparkCatalogProperties(
                        "iceberg_jdbc",
                        CaseInsensitiveStringMap.empty(),
                        jdbcPropertiesWithMissingDriver(),
                        sparkConf,
                        Optional::empty));
    Assertions.assertInstanceOf(ClassNotFoundException.class, exception.getCause());
  }

  private static ImmutableMap<String, String> hiveProperties() {
    return ImmutableMap.of(IcebergConstants.CATALOG_BACKEND, "hive");
  }

  private static ImmutableMap<String, String> hivePropertiesWithCredentialProviders() {
    return ImmutableMap.of(
        IcebergConstants.CATALOG_BACKEND,
        "hive",
        CredentialConstants.CREDENTIAL_PROVIDERS,
        "s3-token");
  }

  private static ImmutableMap<String, String> s3HiveProperties() {
    return ImmutableMap.of(
        IcebergConstants.CATALOG_BACKEND, "hive",
        IcebergConstants.WAREHOUSE, "s3://bucket/path");
  }

  private static ImmutableMap<String, String> jdbcPropertiesWithMissingDriver() {
    return ImmutableMap.of(
        IcebergConstants.CATALOG_BACKEND,
        "jdbc",
        IcebergConstants.URI,
        "jdbc:postgresql://localhost:5432/iceberg",
        IcebergConstants.GRAVITINO_JDBC_DRIVER,
        "org.example.MissingDriver",
        IcebergConstants.WAREHOUSE,
        "s3://bucket/path",
        CredentialConstants.CREDENTIAL_PROVIDERS,
        "s3-token");
  }
}
