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

import static org.apache.gravitino.bundles.IcebergBundleTestSupport.LOOPBACK;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

/**
 * Checks the Iceberg GCP bundle: the class files, the libraries in it, and the GCS file IO of
 * Iceberg reading an object from a local Cloud Storage endpoint, over HTTP and over TLS. The bundle
 * is loaded in an isolated class loader, together with iceberg-gcp and the Iceberg API only.
 */
class TestIcebergGcpBundle {

  private static final String SHADED = "org/apache/iceberg/gcp/shaded/";

  // The versions of Jackson and Netty in the Iceberg 1.12.0 GCP bundle. A new Iceberg release
  // changes them: audit the new versions (legal files and exemptions) before updating the test.
  private static final String JACKSON_VERSION = "2.22.2";
  private static final String NETTY_VERSION = "4.2.18.Final";

  // Netty ships JCTools classes for JDK 9+ (VarHandle) and only loads them there.
  private static final String JCTOOLS_VARHANDLE =
      SHADED + "io/netty/util/internal/shaded/org/jctools/queues/varhandle/";

  // Libraries that Iceberg 1.12.0 packages with Java 11 class files (major version 55): Caffeine
  // 3.x and the GCS analytics core. The bundle is only used by the Gravitino server (Java 17) and
  // by Iceberg, which requires Java 11 or later.
  private static final String[] JAVA_11_LIBRARIES = {
    "com/github/benmanes/caffeine/", "com/google/cloud/gcs/analyticscore/"
  };

  private static final byte[] CONTENT = "hello".getBytes(StandardCharsets.UTF_8);

  @Test
  void testClassFilesAreJava8CompatibleExceptKnownJava11Libraries() throws Exception {
    String[] exempt = new String[JAVA_11_LIBRARIES.length + 1];
    System.arraycopy(JAVA_11_LIBRARIES, 0, exempt, 0, JAVA_11_LIBRARIES.length);
    exempt[JAVA_11_LIBRARIES.length] = JCTOOLS_VARHANDLE;
    assertEquals(new TreeMap<String, Integer>(), IcebergBundleTestSupport.classesAbove(52, exempt));
    // Nothing needs more than Java 11.
    assertEquals(new TreeMap<String, Integer>(), IcebergBundleTestSupport.classesAbove(55));
  }

  @Test
  void testNoMultiReleaseClasses() throws Exception {
    IcebergBundleTestSupport.assertNotMultiRelease();
  }

  @Test
  void testOnlyKnownNativeLibraries() throws Exception {
    // gRPC (Netty tcnative and epoll) and Conscrypt; there are no other natives.
    for (String library : IcebergBundleTestSupport.nativeLibraries()) {
      assertTrue(
          library.startsWith("META-INF/native/")
              && (library.contains("io_grpc_netty_shaded_netty_") || library.contains("conscrypt")),
          "Unexpected native library " + library);
    }
  }

  @Test
  void testJacksonIsRelocatedAndNotOutdated() throws Exception {
    assertFalse(IcebergBundleTestSupport.hasEntryStartingWith("com/fasterxml/"));
    try (URLClassLoader loader = IcebergBundleTestSupport.newLoader()) {
      Class<?> packageVersion =
          loader.loadClass(
              SHADED.replace('/', '.') + "com.fasterxml.jackson.core.json.PackageVersion");
      Object version = packageVersion.getField("VERSION").get(null);
      Class<?> versionClass = version.getClass();
      String actual =
          versionClass.getMethod("getMajorVersion").invoke(version)
              + "."
              + versionClass.getMethod("getMinorVersion").invoke(version)
              + "."
              + versionClass.getMethod("getPatchLevel").invoke(version);
      // The class and the pom.properties of the bundle agree, and the version is not outdated.
      Map<String, String> declared =
          IcebergBundleTestSupport.versionsOf("com.fasterxml.jackson.core", "jackson-core");
      assertEquals(
          new HashSet<>(java.util.Collections.singleton(actual)), new HashSet<>(declared.values()));
      assertEquals(JACKSON_VERSION, actual);
    }
  }

  @Test
  void testGuavaIsTheVersionOfTheProject() throws Exception {
    Map<String, String> versions = IcebergBundleTestSupport.versionsOf("com.google.guava", "guava");
    assertEquals(1, versions.size());
    assertEquals(System.getProperty("guavaVersion"), versions.values().iterator().next());
  }

  @Test
  void testNettyVersion() throws Exception {
    assertEquals(
        java.util.Collections.singletonMap(
            "META-INF/maven/io.netty/netty-common/pom.properties", NETTY_VERSION),
        IcebergBundleTestSupport.versionsOf("io.netty", "netty-common"));
  }

  @Test
  void testRelocatedReferencesAreBundled() throws Exception {
    assertEquals(
        new TreeMap<String, Set<String>>(),
        IcebergBundleTestSupport.missingRelocatedReferences(
            SHADED, SHADED + "io/netty/pkitesting/"));
  }

  @Test
  void testGcsFileIOReadsFromLocalEndpoint() throws Exception {
    Recorder recorder = new Recorder();
    HttpServer server = HttpServer.create(new InetSocketAddress(LOOPBACK, 0), 0);
    server.createContext("/", recorder);
    server.start();
    try {
      readThroughGcsFileIO("http://127.0.0.1:" + server.getAddress().getPort(), recorder);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testGcsFileIOReadsFromLocalTlsEndpoint() throws Exception {
    Recorder recorder = new Recorder();
    try (TlsServer server = new TlsServer()) {
      server.handle("/", recorder);
      readThroughGcsFileIO(server.url(""), recorder);
    }
  }

  private static void readThroughGcsFileIO(String host, Recorder recorder) throws Exception {
    ClassLoader previous = Thread.currentThread().getContextClassLoader();
    try (URLClassLoader loader =
        IcebergBundleTestSupport.newLoader(
            org.apache.iceberg.io.FileIO.class,
            org.apache.iceberg.common.DynMethods.class,
            org.apache.iceberg.gcp.gcs.GCSFileIO.class,
            org.apache.iceberg.CatalogUtil.class,
            org.apache.iceberg.relocated.com.google.common.collect.Lists.class)) {
      // Iceberg loads some classes through the context class loader.
      Thread.currentThread().setContextClassLoader(loader);
      Class<?> fileIO = loader.loadClass("org.apache.iceberg.gcp.gcs.GCSFileIO");
      Object io = fileIO.getConstructor().newInstance();
      Map<String, String> properties = new HashMap<>();
      properties.put("gcs.service.host", host);
      properties.put("gcs.project-id", "test-project");
      properties.put("gcs.no-auth", "true");
      fileIO.getMethod("initialize", Map.class).invoke(io, properties);
      try {
        Object input = fileIO.getMethod("newInputFile", String.class).invoke(io, "gs://bucket/key");
        Class<?> inputFile = loader.loadClass("org.apache.iceberg.io.InputFile");
        assertEquals(5L, inputFile.getMethod("getLength").invoke(input));
        try (InputStream in = (InputStream) inputFile.getMethod("newStream").invoke(input)) {
          assertEquals(
              "hello", new String(IcebergBundleTestSupport.readAll(in), StandardCharsets.UTF_8));
        }
      } finally {
        fileIO.getMethod("close").invoke(io);
      }
    } finally {
      Thread.currentThread().setContextClassLoader(previous);
    }
    assertTrue(
        recorder.requests.stream().anyMatch(r -> r.startsWith("GET /storage/v1/b/bucket/o/key")),
        recorder.requests.toString());
    assertTrue(
        recorder.requests.stream().anyMatch(r -> r.contains("alt=media")),
        recorder.requests.toString());
    // The JSON of the object metadata was parsed with the Jackson of the bundle.
    assertTrue(recorder.unexpected.isEmpty(), recorder.unexpected.toString());
  }

  /** Answers the metadata and the media request of gs://bucket/key with five bytes. */
  private static final class Recorder implements HttpHandler {
    final List<String> requests = new CopyOnWriteArrayList<>();
    final List<String> unexpected = new CopyOnWriteArrayList<>();

    @Override
    public void handle(HttpExchange exchange) throws IOException {
      String uri = exchange.getRequestURI().toString();
      requests.add(exchange.getRequestMethod() + " " + uri);
      String path = exchange.getRequestURI().getPath();
      byte[] body;
      if (!"GET".equals(exchange.getRequestMethod()) || !path.endsWith("/bucket/o/key")) {
        unexpected.add(exchange.getRequestMethod() + " " + uri);
        body =
            "{\"error\":{\"code\":404,\"message\":\"unexpected\"}}"
                .getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(404, body.length);
      } else if (uri.contains("alt=media")) {
        body = CONTENT;
        exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
        exchange.sendResponseHeaders(200, body.length);
      } else {
        body =
            ("{\"kind\":\"storage#object\",\"bucket\":\"bucket\",\"name\":\"key\","
                    + "\"size\":\"5\",\"generation\":\"1\",\"metageneration\":\"1\","
                    + "\"contentType\":\"application/octet-stream\","
                    + "\"updated\":\"2024-01-01T00:00:00.000Z\","
                    + "\"timeCreated\":\"2024-01-01T00:00:00.000Z\"}")
                .getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, body.length);
      }
      try (OutputStream out = exchange.getResponseBody()) {
        out.write(body);
      }
    }
  }
}
