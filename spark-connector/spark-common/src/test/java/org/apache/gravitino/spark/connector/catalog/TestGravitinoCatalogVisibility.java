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
package org.apache.gravitino.spark.connector.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.auth.AuthProperties;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.gravitino.spark.connector.jdbc.GravitinoJdbcCatalog;
import org.apache.gravitino.spark.connector.plugin.GravitinoDriverPlugin;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.CatalogPlugin;
import org.apache.spark.sql.connector.catalog.NamespaceChange;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Runtime coverage for both Spark discovery paths and initialized catalog eviction. */
public class TestGravitinoCatalogVisibility {
  private SparkSession session;
  private Map<String, Catalog> visible;
  private final AtomicBoolean failDiscovery = new AtomicBoolean();

  @BeforeEach
  void setUp() {
    GravitinoCatalogManager.create(
        new SparkConf(false), "user", identity -> mock(GravitinoClient.class));
    session =
        SparkSession.builder()
            .master("local[1]")
            .appName("catalog-visibility")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .config(
                "spark.sql.extensions",
                "org.apache.gravitino.spark.connector.catalog.GravitinoCatalogVisibilitySparkSessionExtensions")
            .config("spark.sql.catalog.managed", TestCatalog.class.getName())
            .config("spark.sql.catalog.native_catalog", NativeCatalog.class.getName())
            .getOrCreate();
    visible = new HashMap<>();
    visible.put("managed", mock(Catalog.class));
    GravitinoCatalogVisibility$.MODULE$.enable(
        session,
        Set.of("managed"),
        () -> {
          if (failDiscovery.get()) {
            throw new IllegalStateException("Temporary metadata failure");
          }
          return visible;
        });
  }

  @AfterEach
  void tearDown() {
    session.stop();
    SparkSession.clearActiveSession();
    SparkSession.clearDefaultSession();
    try {
      GravitinoCatalogManager.get().close();
    } catch (IllegalStateException e) {
      // Most tests inject discovery directly and do not create a manager.
    }
  }

  @Test
  void testReenabledSessionCatalogLoadsChangedProperties() {
    GravitinoCatalogManager.get().close();
    GravitinoClient client = mock(GravitinoClient.class);
    Catalog original = mock(Catalog.class);
    Catalog updated = mock(Catalog.class);
    for (Catalog catalog : new Catalog[] {original, updated}) {
      when(catalog.name()).thenReturn("late");
      when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    }
    when(original.properties()).thenReturn(Map.of("uri", "old"));
    when(updated.properties()).thenReturn(Map.of("uri", "new"));
    when(client.loadCatalog("late")).thenReturn(original, updated);
    visible.clear();
    visible.put("late", original);
    when(client.listCatalogsInfo(false))
        .thenAnswer(invocation -> visible.values().toArray(new Catalog[0]));
    GravitinoCatalogManager manager =
        GravitinoCatalogManager.create(new SparkConf(false), "user", identity -> client);
    SparkSession second = session.newSession();
    SparkSession.setActiveSession(second);
    second.conf().set("spark.sql.catalog.late", TestCatalog.class.getName());
    GravitinoCatalogVisibility.enable(second);
    CatalogPlugin initial = second.sessionState().catalogManager().catalog("late");
    assertEquals("old", manager.getGravitinoCatalogInfo("late").properties().get("uri"));
    visible.clear();
    assertFalse(
        second.catalog().listCatalogs().collectAsList().stream()
            .anyMatch(c -> c.name().equals("late")));
    visible.put("late", updated);
    assertNotSame(initial, second.sessionState().catalogManager().catalog("late"));
    assertEquals("new", manager.getGravitinoCatalogInfo("late").properties().get("uri"));
  }

  @Test
  void testReenableAfterEvictionByAnotherIdentity() {
    GravitinoCatalogManager.get().close();
    SparkConf conf = new SparkConf(false);
    conf.set(GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, AuthProperties.TOKEN_AUTH_TYPE);
    conf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "application-token");
    GravitinoClient client = mock(GravitinoClient.class);
    Catalog original = mock(Catalog.class);
    Catalog updated = mock(Catalog.class);
    for (Catalog catalog : new Catalog[] {original, updated}) {
      when(catalog.name()).thenReturn("managed");
      when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    }
    when(original.properties()).thenReturn(Map.of("uri", "old"));
    when(updated.properties()).thenReturn(Map.of("uri", "new"));
    when(client.loadCatalog("managed")).thenReturn(original, updated);
    when(client.listCatalogsInfo(false))
        .thenAnswer(invocation -> visible.values().toArray(new Catalog[0]));
    GravitinoCatalogManager manager = GravitinoCatalogManager.create(conf, "user", id -> client);
    SparkSession second = session.newSession();
    SparkSession.setActiveSession(second);
    second.conf().set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "token-a");
    visible.put("managed", original);
    GravitinoCatalogVisibility.enable(second);
    CatalogPlugin initial = second.sessionState().catalogManager().catalog("managed");
    assertEquals("old", manager.getGravitinoCatalogInfo("managed").properties().get("uri"));
    second.conf().set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "token-b");
    visible.clear();
    assertFalse(
        second.catalog().listCatalogs().collectAsList().stream()
            .anyMatch(c -> c.name().equals("managed")));
    visible.put("managed", updated);
    second.conf().set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "token-a");
    assertNotSame(initial, second.sessionState().catalogManager().catalog("managed"));
    assertEquals("new", manager.getGravitinoCatalogInfo("managed").properties().get("uri"));
  }

  @Test
  void testExtensionRegistrationDoesNotIncludeNativeCatalogOfSameClass() {
    SparkSession second = session.newSession();
    String provider = NativeCatalog.class.getName();
    second.conf().set("spark.sql.catalog.extension", provider);
    second
        .conf()
        .set(GravitinoSparkConfig.GRAVITINO_REGISTERED_CATALOG_PREFIX + "extension", provider);
    assertEquals(Set.of("managed", "extension"), SparkCatalogCacheAccess.managedNames(second));
    second.conf().set("spark.sql.catalog.extension", "org.example.Replacement");
    assertEquals(Set.of("managed"), SparkCatalogCacheAccess.managedNames(second));
  }

  @Test
  void testDisableAndRestoreInitializedCurrentCatalog() {
    CatalogPlugin initial = session.sessionState().catalogManager().catalog("managed");
    CatalogPlugin nativeCatalog = session.sessionState().catalogManager().catalog("native_catalog");
    session.catalog().setCurrentCatalog("managed");
    assertVisible(true);
    assertEquals(
        "default", session.sql("SHOW NAMESPACES IN managed").collectAsList().get(0).getString(0));

    visible.clear();
    assertVisible(false);
    assertThrows(Exception.class, () -> session.sql("SHOW NAMESPACES IN managed").collectAsList());
    assertSame(nativeCatalog, session.sessionState().catalogManager().catalog("native_catalog"));

    visible.put("managed", mock(Catalog.class));
    assertVisible(true);
    assertNotSame(initial, session.sessionState().catalogManager().catalog("managed"));
    assertEquals("managed", session.catalog().currentCatalog());
    assertEquals(
        "default", session.sql("SHOW NAMESPACES IN managed").collectAsList().get(0).getString(0));
  }

  @Test
  void testInitiallyDisabledCatalogAndPattern() {
    visible.clear();
    assertVisible(false);
    assertEquals(0, session.sql("SHOW CATALOGS LIKE 'managed'").count());
    visible.put("managed", mock(Catalog.class));
    assertVisible(true);
    assertEquals(1, session.sql("SHOW CATALOGS LIKE 'managed'").count());
  }

  @Test
  void testFailedDiscoveryPreservesInitializedConnector() {
    CatalogPlugin initial = session.sessionState().catalogManager().catalog("managed");
    failDiscovery.set(true);
    assertThrows(IllegalStateException.class, () -> session.catalog().listCatalogs());
    failDiscovery.set(false);
    assertSame(initial, session.sessionState().catalogManager().catalog("managed"));
  }

  @Test
  void testSessionsReconcileIndependentlyAndEnableIsIdempotent() {
    SparkSession second = session.newSession();
    Map<String, Catalog> secondVisible = new HashMap<>(visible);
    GravitinoCatalogVisibility$.MODULE$.enable(second, Set.of("managed"), () -> secondVisible);
    GravitinoCatalogVisibility$.MODULE$.enable(session, Set.of("managed"), () -> Map.of());
    assertVisible(true);
    visible.clear();
    assertVisible(false);
    assertTrue(
        second.catalog().listCatalogs().collectAsList().stream()
            .anyMatch(catalog -> catalog.name().equals("managed")));
  }

  @Test
  void testPublicEntryUsesOwningSessionCredentialsForCatalogApi() {
    GravitinoCatalogManager.get().close();
    SparkConf conf = new SparkConf(false);
    conf.set(GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, AuthProperties.TOKEN_AUTH_TYPE);
    conf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "application-token");
    Catalog catalog = mock(Catalog.class);
    when(catalog.name()).thenReturn("managed");
    when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(catalog.properties()).thenReturn(Map.of());
    GravitinoCatalogManager.create(
        conf,
        "application-user",
        identity -> {
          GravitinoClient client = mock(GravitinoClient.class);
          when(client.listCatalogsInfo(false))
              .thenAnswer(
                  invocation ->
                      "allowed".equals(GravitinoDriverPlugin.resolveToken(conf))
                          ? new Catalog[] {catalog}
                          : new Catalog[0]);
          return client;
        });
    SparkSession allowed = session.newSession();
    SparkSession denied = session.newSession();
    allowed.conf().set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "allowed");
    denied.conf().set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "denied");
    GravitinoCatalogVisibility.enable(allowed);
    GravitinoCatalogVisibility.enable(denied);
    CatalogPlugin nativeCatalog = allowed.sessionState().catalogManager().catalog("native_catalog");
    SparkSession.setActiveSession(denied);
    assertTrue(
        allowed.catalog().listCatalogs().collectAsList().stream()
            .anyMatch(c -> c.name().equals("managed")));
    SparkSession.setActiveSession(allowed);
    assertFalse(
        denied.catalog().listCatalogs().collectAsList().stream()
            .anyMatch(c -> c.name().equals("managed")));
    allowed.conf().set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "denied");
    assertFalse(
        allowed.catalog().listCatalogs().collectAsList().stream()
            .anyMatch(c -> c.name().equals("managed")));
    assertSame(nativeCatalog, allowed.sessionState().catalogManager().catalog("native_catalog"));
  }

  @Test
  void testDisabledConfiguredDefaultDoesNotBreakShowCatalogs() {
    SparkSession second = session.newSession();
    SparkSession.setActiveSession(second);
    second.conf().set("spark.sql.defaultCatalog", "managed");
    visible.clear();
    GravitinoCatalogVisibility$.MODULE$.enable(second, Set.of("managed"), () -> visible);
    assertFalse(
        second.sql("SHOW CATALOGS").collectAsList().stream()
            .anyMatch(row -> row.getString(0).equals("managed")));
    assertEquals("managed", second.catalog().currentCatalog());
    visible.put("managed", mock(Catalog.class));
    assertEquals(
        "default", second.sql("SHOW NAMESPACES IN managed").collectAsList().get(0).getString(0));
  }

  @Test
  void testSqlExtensionEnablesReconciliationWithoutExplicitInitialization() {
    GravitinoCatalogManager.get().close();
    Catalog catalog = visible.get("managed");
    when(catalog.name()).thenReturn("managed");
    when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(catalog.properties()).thenReturn(Map.of());
    GravitinoClient client = mock(GravitinoClient.class);
    when(client.listCatalogsInfo(false))
        .thenAnswer(invocation -> visible.values().toArray(new Catalog[0]));
    GravitinoCatalogManager.create(new SparkConf(false), "user", identity -> client);
    SparkSession second = session.newSession();
    assertTrue(
        second.sql("SHOW CATALOGS").collectAsList().stream()
            .anyMatch(row -> row.getString(0).equals("managed")));
    visible.clear();
    assertFalse(
        second.sql("SHOW CATALOGS").collectAsList().stream()
            .anyMatch(row -> row.getString(0).equals("managed")));
    assertFalse(
        second.catalog().listCatalogs().collectAsList().stream()
            .anyMatch(c -> c.name().equals("managed")));
  }

  private void assertVisible(boolean expected) {
    assertEquals(
        expected,
        session.catalog().listCatalogs().collectAsList().stream()
            .anyMatch(catalog -> catalog.name().equals("managed")));
    assertEquals(
        expected,
        session.sql("SHOW CATALOGS").collectAsList().stream()
            .anyMatch(row -> row.getString(0).equals("managed")));
    assertFalse(session.sql("SHOW CATALOGS LIKE 'spark_catalog'").collectAsList().isEmpty());
  }

  /** A native catalog in the same package, which must not be treated as Gravitino-managed. */
  public static class NativeCatalog implements CatalogPlugin {
    private String name;

    @Override
    public void initialize(String name, CaseInsensitiveStringMap options) {
      this.name = name;
    }

    @Override
    public String name() {
      return name;
    }
  }

  /** Minimal catalog that allows a real Spark session to initialize and cache it. */
  public static class TestCatalog extends GravitinoJdbcCatalog {
    private String name;

    @Override
    public void initialize(String name, CaseInsensitiveStringMap options) {
      this.name = name;
    }

    @Override
    public String name() {
      return name;
    }

    @Override
    public String[] defaultNamespace() {
      return new String[] {"default"};
    }

    @Override
    public String[][] listNamespaces() {
      return new String[][] {{"default"}};
    }

    @Override
    public String[][] listNamespaces(String[] namespace) {
      return new String[0][];
    }

    @Override
    public Map<String, String> loadNamespaceMetadata(String[] namespace) {
      return Map.of();
    }

    @Override
    public void createNamespace(String[] namespace, Map<String, String> metadata) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void alterNamespace(String[] namespace, NamespaceChange... changes) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean dropNamespace(String[] namespace, boolean cascade) {
      throw new UnsupportedOperationException();
    }
  }
}
