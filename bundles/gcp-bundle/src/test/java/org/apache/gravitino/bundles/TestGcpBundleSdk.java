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
package org.apache.gravitino.bundles;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.Manifest;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * Checks the Google API client libraries in the gcp bundle: the Jackson that they use is relocated
 * and is not outdated, and the Google JSON factory works from the bundle jar alone.
 */
class TestGcpBundleSdk {

  private static final File BUNDLE = new File(System.getProperty("shadowJarPath"));
  private static final String SHADED = "org.apache.gravitino.gcp.shaded.";
  private static final String JACKSON_CORE_POM =
      "META-INF/maven/com.fasterxml.jackson.core/jackson-core/pom.properties";

  @Test
  void testJacksonIsRelocated() throws Exception {
    try (JarFile jar = new JarFile(BUNDLE)) {
      assertFalse(
          jar.stream().anyMatch(e -> e.getName().startsWith("com/fasterxml/")),
          "Jackson classes must be relocated");
      assertTrue(
          jar.stream()
              .anyMatch(
                  e ->
                      e.getName()
                          .equals(
                              SHADED.replace('.', '/')
                                  + "com/fasterxml/jackson/core/JsonFactory.class")),
          "Relocated jackson-core is missing");
    }
  }

  @Test
  void testJacksonUsedByGoogleApiClientIsNotOutdated() throws Exception {
    try (URLClassLoader loader = newLoader()) {
      Class<?> packageVersion =
          loader.loadClass(SHADED + "com.fasterxml.jackson.core.json.PackageVersion");
      Object version = packageVersion.getField("VERSION").get(null);
      Class<?> versionClass = version.getClass();
      int[] actual = {
        (int) versionClass.getMethod("getMajorVersion").invoke(version),
        (int) versionClass.getMethod("getMinorVersion").invoke(version),
        (int) versionClass.getMethod("getPatchLevel").invoke(version)
      };
      assertTrue(compare(actual, new int[] {2, 18, 11}) >= 0, "Outdated Jackson: " + version);
    }
  }

  /**
   * The relocated jackson-core has no pom.properties of its own: the one in the jar comes from
   * hadoop-client-runtime, whose shaded Jackson lives under {@code org/apache/hadoop/shaded}. The
   * bundled license directory shows the jackson-core release that is relocated.
   */
  @Test
  void testBundledJacksonCoreLicenseMatchesVersion() throws Exception {
    try (JarFile jar = new JarFile(BUNDLE)) {
      List<String> versions = new ArrayList<>();
      String prefix = "META-INF/licenses/com.fasterxml.jackson.core/jackson-core/";
      jar.stream()
          .map(JarEntry::getName)
          .filter(n -> n.startsWith(prefix) && n.endsWith("/META-INF/LICENSE"))
          .forEach(
              n -> versions.add(n.substring(prefix.length(), n.indexOf('/', prefix.length()))));
      assertEquals(1, versions.size(), versions.toString());
      String[] parts = versions.get(0).split("\\.");
      int[] actual = {
        Integer.parseInt(parts[0]), Integer.parseInt(parts[1]), Integer.parseInt(parts[2])
      };
      assertTrue(compare(actual, new int[] {2, 18, 11}) >= 0, "Outdated jackson-core " + versions);

      // The only jackson-core pom.properties is the one of hadoop-client-runtime.
      Properties properties = new Properties();
      try (InputStream in = jar.getInputStream(jar.getEntry(JACKSON_CORE_POM))) {
        properties.load(in);
      }
      assertTrue(
          jar.stream()
              .anyMatch(
                  e ->
                      e.getName()
                          .equals(
                              "org/apache/hadoop/shaded/com/fasterxml/jackson/core/JsonFactory.class")),
          "The jackson-core pom.properties " + properties + " belongs to hadoop-client-runtime");
    }
  }

  /**
   * Parses and writes JSON with the Jackson factory of the Google API client, which the GCS
   * connector uses for every GCS JSON API and OAuth response.
   */
  @Test
  void testGoogleJacksonFactoryParsesAndWritesJson() throws Exception {
    try (URLClassLoader loader = newLoader()) {
      Class<?> factoryClass =
          loader.loadClass("com.google.api.client.json.jackson2.JacksonFactory");
      Object factory = factoryClass.getMethod("getDefaultInstance").invoke(null);
      Class<?> jsonFactory = loader.loadClass("com.google.api.client.json.JsonFactory");

      String json =
          "{\"kind\":\"storage#object\",\"name\":\"dir/file.txt\",\"size\":\"5\","
              + "\"generation\":\"1712345678901234\",\"metadata\":{\"k\":\"v\"},"
              + "\"acl\":[{\"entity\":\"allUsers\"}]}";
      Method fromInputStream =
          jsonFactory.getMethod("fromInputStream", InputStream.class, Charset.class, Class.class);
      @SuppressWarnings("unchecked")
      Map<String, Object> parsed =
          (Map<String, Object>)
              fromInputStream.invoke(
                  factory,
                  new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)),
                  StandardCharsets.UTF_8,
                  loader.loadClass("com.google.api.client.json.GenericJson"));
      assertEquals("dir/file.txt", parsed.get("name"));
      assertEquals("1712345678901234", parsed.get("generation"));
      assertEquals("v", ((Map<?, ?>) parsed.get("metadata")).get("k"));
      assertEquals(1, ((List<?>) parsed.get("acl")).size());

      String written =
          (String) jsonFactory.getMethod("toString", Object.class).invoke(factory, parsed);
      assertTrue(written.contains("\"name\":\"dir/file.txt\""), written);
      assertTrue(written.contains("\"metadata\":{\"k\":\"v\"}"), written);

      // The parser that the factory creates is the relocated Jackson one.
      Object parser = jsonFactory.getMethod("createJsonParser", String.class).invoke(factory, json);
      Object jacksonParser = field(parser, "parser");
      assertTrue(
          jacksonParser.getClass().getName().startsWith(SHADED + "com.fasterxml.jackson.core."),
          jacksonParser.getClass().getName());
    }
  }

  @Test
  void testClassFilesAreJava8Compatible() throws Exception {
    try (JarFile jar = new JarFile(BUNDLE)) {
      for (JarEntry entry : (Iterable<JarEntry>) jar.stream()::iterator) {
        if (!entry.getName().endsWith(".class")) {
          continue;
        }
        try (InputStream in = jar.getInputStream(entry)) {
          byte[] header = new byte[8];
          assertEquals(8, in.read(header), entry.getName());
          int major = ((header[6] & 0xff) << 8) | (header[7] & 0xff);
          assertTrue(major <= 52, entry.getName() + " needs a newer JDK than 8 (" + major + ")");
        }
      }
    }
  }

  @Test
  void testNoMultiReleaseClassesAndNoNativeLibraries() throws Exception {
    try (JarFile jar = new JarFile(BUNDLE)) {
      Manifest manifest = jar.getManifest();
      assertFalse(
          manifest != null
              && "true".equalsIgnoreCase(manifest.getMainAttributes().getValue("Multi-Release")),
          "The bundle must not be multi-release");
      assertFalse(
          jar.stream().anyMatch(e -> e.getName().startsWith("META-INF/versions/")),
          "Multi-release classes must be excluded");
      // snappy-java, shaded into hadoop-client-runtime, ships its compression natives. Any other
      // native library would be new: for example the QUIC natives that the Netty modules bring in
      // when a new release of the Google clients depends on them.
      List<String> natives = new ArrayList<>();
      jar.stream()
          .map(JarEntry::getName)
          .filter(
              n ->
                  n.startsWith("META-INF/native/")
                      || n.endsWith(".so")
                      || n.endsWith(".dylib")
                      || n.endsWith(".dll")
                      || n.endsWith(".jnilib"))
          .filter(n -> !n.startsWith("org/xerial/snappy/"))
          .forEach(natives::add);
      assertTrue(natives.isEmpty(), "Unexpected native libraries: " + natives);
    }
  }

  private static Object field(Object target, String name) throws Exception {
    Field field = target.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }

  private static int compare(int[] actual, int[] minimum) {
    for (int i = 0; i < minimum.length; i++) {
      if (actual[i] != minimum[i]) {
        return Integer.compare(actual[i], minimum[i]);
      }
    }
    return 0;
  }

  private static URLClassLoader newLoader() throws Exception {
    URL[] urls = {
      BUNDLE.toURI().toURL(),
      LoggerFactory.class.getProtectionDomain().getCodeSource().getLocation()
    };
    // The ordinary test classpath also contains the unshaded libraries, so the bundle is loaded
    // in isolation from the platform class loader.
    return new URLClassLoader(urls, ClassLoader.getPlatformClassLoader());
  }
}
