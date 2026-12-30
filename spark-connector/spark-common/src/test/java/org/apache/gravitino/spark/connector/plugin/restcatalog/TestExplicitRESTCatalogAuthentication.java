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

package org.apache.gravitino.spark.connector.plugin.restcatalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.CatalogPlugin;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests explicit REST authentication across Spark session initialization and catalog loading. */
public class TestExplicitRESTCatalogAuthentication {

  private static final String CATALOG_PREFIX = "spark.sql.catalog.sales.";
  private static final String PLUGIN_PACKAGE =
      "org.apache.gravitino.spark.connector.plugin.restcatalog.";

  @TempDir Path warehouse;

  @AfterEach
  void clearSessions() {
    SparkSession.clearActiveSession();
    SparkSession.clearDefaultSession();
  }

  @Test
  void testExplicitHeadersCanBeUpdatedBeforeFirstCatalogUse() throws IOException {
    for (String header :
        Arrays.asList("headers.Authorization", "headers.AUTHORIZATION", "HEADERS.authorization")) {
      try (SparkSession session =
          sessionBuilder()
              .config(CATALOG_PREFIX + header, "Bearer original")
              .config(CATALOG_PREFIX + "HEADERS.X-Region", "east")
              .getOrCreate()) {
        session.conf().set(CATALOG_PREFIX + header, "Bearer updated");
        session.conf().set(CATALOG_PREFIX + "HEADERS.X-Region", "west");
        // Inspect the options Spark delivers on first use without requiring the Lance runtime.
        session.conf().set("spark.sql.catalog.sales", InspectingCatalog.class.getName());
        InspectingCatalog catalog =
            (InspectingCatalog) session.sessionState().catalogManager().catalog("sales");
        assertEquals("Bearer updated", catalog.options.get("headers.Authorization"));
        assertEquals("west", catalog.options.get("headers.x-region"));
        assertEquals(
            1,
            catalog.options.asCaseSensitiveMap().keySet().stream()
                .filter(key -> "headers.Authorization".equalsIgnoreCase(key))
                .count());
        assertEquals(
            1,
            catalog.options.asCaseSensitiveMap().keySet().stream()
                .filter(key -> "headers.x-region".equalsIgnoreCase(key))
                .count());
      }
    }
  }

  @Test
  void testGeneratedAuthorizationCanBeOverriddenBeforeFirstCatalogUse() throws IOException {
    try (SparkSession session = sessionBuilder().getOrCreate()) {
      String authorizationKey = CATALOG_PREFIX + "headers.Authorization";
      assertTrue(session.conf().get(authorizationKey).startsWith("Basic "));
      session.conf().set(authorizationKey, "Bearer replacement");
      session.conf().set("spark.sql.catalog.sales", InspectingCatalog.class.getName());
      InspectingCatalog catalog =
          (InspectingCatalog) session.sessionState().catalogManager().catalog("sales");
      assertEquals("Bearer replacement", catalog.options.get("headers.Authorization"));
      assertEquals(
          1,
          catalog.options.asCaseSensitiveMap().keySet().stream()
              .filter(key -> "headers.Authorization".equalsIgnoreCase(key))
              .count());
    }
  }

  @Test
  void testExplicitAuthenticationWithoutLanceClasses() throws Exception {
    ClassLoader originalLoader = Thread.currentThread().getContextClassLoader();
    URL pluginClasses =
        GravitinoLakehouseRESTDiscoveryPlugin.class
            .getProtectionDomain()
            .getCodeSource()
            .getLocation();
    try (URLClassLoader loader = new WithoutLanceClassLoader(pluginClasses, originalLoader)) {
      Thread.currentThread().setContextClassLoader(loader);
      assertThrows(
          ClassNotFoundException.class,
          () -> loader.loadClass("org.lance.namespace.client.apache.ApiException"));
      assertThrows(
          ClassNotFoundException.class,
          () -> loader.loadClass("org.lance.spark.LanceNamespaceSparkCatalog"));
      assertEquals(
          loader,
          loader.loadClass(PLUGIN_PACKAGE + "lance.LanceRESTCatalogProvider").getClassLoader());
      try (SparkSession session = sessionBuilder().getOrCreate()) {
        assertEquals(1, session.sql("SELECT 1").head().getInt(0));
        String expected =
            "Basic "
                + Base64.getEncoder()
                    .encodeToString(
                        (session.sparkContext().sparkUser() + ":unused")
                            .getBytes(StandardCharsets.UTF_8));
        assertEquals(expected, session.conf().get(CATALOG_PREFIX + "headers.Authorization"));
        assertFalse(session.sparkContext().conf().contains("spark.sql.gravitino.lanceREST.uri"));
        assertEquals(
            "org.lance.spark.LanceNamespaceSparkCatalog",
            session.conf().get("spark.sql.catalog.sales"));
      }
    } finally {
      Thread.currentThread().setContextClassLoader(originalLoader);
    }
  }

  private SparkSession.Builder sessionBuilder() {
    return SparkSession.builder()
        .master("local[1]")
        .appName("explicit-rest-authentication")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.warehouse.dir", warehouse.toUri().toString())
        .config("spark.plugins", GravitinoLakehouseRESTDiscoveryPlugin.class.getName())
        .config(GravitinoSparkConfig.GRAVITINO_FAIL_FAST, "true")
        .config("spark.sql.catalog.sales", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config(CATALOG_PREFIX + "impl", "rest")
        .config(CATALOG_PREFIX + "uri", "http://127.0.0.1:1/lance")
        .config(CATALOG_PREFIX + "parent", "sales")
        .config(CATALOG_PREFIX + "gravitino.lance.useSparkUser", "true");
  }

  /** Captures the options Spark supplies when it first initializes a catalog. */
  public static class InspectingCatalog implements CatalogPlugin {

    private CaseInsensitiveStringMap options;

    /** Creates a catalog whose options can be inspected by the test. */
    public InspectingCatalog() {}

    @Override
    public void initialize(String name, CaseInsensitiveStringMap options) {
      this.options = options;
    }

    @Override
    public String name() {
      return "sales";
    }
  }

  private static class WithoutLanceClassLoader extends URLClassLoader {

    private WithoutLanceClassLoader(URL pluginClasses, ClassLoader parent) {
      super(new URL[] {pluginClasses}, parent);
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      synchronized (getClassLoadingLock(name)) {
        if (name.startsWith("org.lance.")) {
          throw new ClassNotFoundException(name);
        }
        if (!name.startsWith(PLUGIN_PACKAGE)) {
          return super.loadClass(name, resolve);
        }
        Class<?> loaded = findLoadedClass(name);
        if (loaded == null) {
          loaded = findClass(name);
        }
        if (resolve) {
          resolveClass(loaded);
        }
        return loaded;
      }
    }
  }
}
