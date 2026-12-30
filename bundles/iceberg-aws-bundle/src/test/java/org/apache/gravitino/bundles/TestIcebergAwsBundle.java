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

import static org.apache.gravitino.bundles.IcebergBundleTestSupport.BUNDLE;
import static org.apache.gravitino.bundles.IcebergBundleTestSupport.LOOPBACK;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.jar.JarFile;
import org.junit.jupiter.api.Test;

/**
 * Checks the Iceberg AWS bundle: the class files, the libraries in it, and the S3 file IO of
 * Iceberg talking to a local S3 endpoint with the default HTTP client of the AWS SDK, over HTTP and
 * over TLS. The bundle is loaded in an isolated class loader, together with the Iceberg API only.
 */
class TestIcebergAwsBundle {

  // Netty ships JCTools classes for JDK 9+ (VarHandle) and only loads them there.
  private static final String JCTOOLS_VARHANDLE =
      "org/apache/iceberg/aws/shaded/io/netty/util/internal/shaded/org/jctools/queues/varhandle/";

  // The OpenSSL support of Netty needs netty-tcnative, which the bundle does not package. Netty
  // only loads these classes when the OpenSSL provider is selected, and the bundle never selects it
  // (the same as in Iceberg 1.11.0).
  private static final String NETTY_TCNATIVE =
      "org/apache/iceberg/aws/shaded/io/netty/internal/tcnative/";

  // Netty uses the optional netty-pkitesting only to generate test certificates.
  private static final String NETTY_PKITESTING =
      "org/apache/iceberg/aws/shaded/io/netty/pkitesting/";

  // The version of Netty in the Iceberg 1.12.0 AWS bundle. A new Iceberg release changes it: audit
  // the new version (legal files and exemptions) before updating the test.
  private static final String NETTY_VERSION = "4.2.18.Final";

  private static final byte[] CONTENT = "hello".getBytes(StandardCharsets.UTF_8);

  @Test
  void testClassFilesAreJava8CompatibleExceptNettyVarHandle() throws Exception {
    assertEquals(
        new java.util.TreeMap<String, Integer>(),
        IcebergBundleTestSupport.classesAbove(52, JCTOOLS_VARHANDLE));
  }

  @Test
  void testNoMultiReleaseClasses() throws Exception {
    IcebergBundleTestSupport.assertNotMultiRelease();
  }

  @Test
  void testOnlyAwsCrtNativeLibraries() throws Exception {
    assertFalse(IcebergBundleTestSupport.nativeLibraries().isEmpty());
    for (String library : IcebergBundleTestSupport.nativeLibraries()) {
      assertTrue(library.contains("aws-crt-jni"), "Unexpected native library " + library);
    }
  }

  @Test
  void testNoLog4j() throws Exception {
    for (String prefix : new String[] {"org/apache/log4j/", "org/apache/logging/log4j/"}) {
      assertFalse(IcebergBundleTestSupport.hasEntryStartingWith(prefix), prefix);
    }
  }

  @Test
  void testLibrariesAreRelocatedOrPinned() throws Exception {
    // Netty and Jackson of the AWS SDK are relocated by Iceberg.
    assertFalse(IcebergBundleTestSupport.hasEntryStartingWith("io/netty/"));
    assertFalse(IcebergBundleTestSupport.hasEntryStartingWith("com/fasterxml/"));
    assertTrue(
        IcebergBundleTestSupport.hasEntryStartingWith("org/apache/iceberg/aws/shaded/io/netty/"));
    // The libraries Iceberg 1.12.0 does not relocate: the Apache HTTP client 5 and Caffeine.
    assertEquals(
        1,
        IcebergBundleTestSupport.versionsOf("org.apache.httpcomponents.client5", "httpclient5")
            .size());
    assertFalse(IcebergBundleTestSupport.hasEntryStartingWith("org/apache/http/"));
    assertFalse(
        IcebergBundleTestSupport.versionsOf("software.amazon.awssdk", "apache5-client").isEmpty());
    assertTrue(
        IcebergBundleTestSupport.versionsOf("software.amazon.awssdk", "apache-client").isEmpty(),
        "The Apache HTTP client 4 of the AWS SDK is no longer part of the bundle");
  }

  @Test
  void testRelocatedReferencesAreBundled() throws Exception {
    assertEquals(
        new java.util.TreeMap<String, java.util.Set<String>>(),
        IcebergBundleTestSupport.missingRelocatedReferences(
            "org/apache/iceberg/aws/shaded/", NETTY_TCNATIVE, NETTY_PKITESTING));
  }

  @Test
  void testNettyVersion() throws Exception {
    assertEquals(
        java.util.Collections.singletonMap(
            "META-INF/maven/io.netty/netty-common/pom.properties", NETTY_VERSION),
        IcebergBundleTestSupport.versionsOf("io.netty", "netty-common"));
    try (JarFile jar = new JarFile(BUNDLE)) {
      // The version file of Netty is the one that the relocated classes read.
      assertNotNull(jar.getEntry("META-INF/io.netty.versions.properties"));
    }
  }

  @Test
  void testS3FileIOReadsFromLocalEndpoint() throws Exception {
    Recorder recorder = new Recorder();
    HttpServer server = HttpServer.create(new InetSocketAddress(LOOPBACK, 0), 0);
    server.createContext("/", recorder);
    server.start();
    try {
      readThroughS3FileIO("http://127.0.0.1:" + server.getAddress().getPort(), recorder);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testS3FileIOReadsFromLocalTlsEndpoint() throws Exception {
    Recorder recorder = new Recorder();
    try (TlsServer server = new TlsServer()) {
      server.handle("/", recorder);
      readThroughS3FileIO(server.url(""), recorder);
    }
  }

  private static void readThroughS3FileIO(String endpoint, Recorder recorder) throws Exception {
    ClassLoader previous = Thread.currentThread().getContextClassLoader();
    try {
      readThroughS3FileIO0(endpoint, recorder);
    } finally {
      Thread.currentThread().setContextClassLoader(previous);
    }
  }

  private static void readThroughS3FileIO0(String endpoint, Recorder recorder) throws Exception {
    try (URLClassLoader loader =
        IcebergBundleTestSupport.newLoader(
            org.apache.iceberg.io.FileIO.class,
            org.apache.iceberg.common.DynMethods.class,
            org.apache.iceberg.aws.s3.S3FileIO.class,
            org.apache.iceberg.CatalogUtil.class,
            dev.failsafe.Failsafe.class,
            org.apache.iceberg.relocated.com.google.common.collect.Lists.class)) {
      // Iceberg loads the HTTP client configuration through the context class loader.
      Thread.currentThread().setContextClassLoader(loader);
      Class<?> fileIO = loader.loadClass("org.apache.iceberg.aws.s3.S3FileIO");
      Object io = fileIO.getConstructor().newInstance();
      Map<String, String> properties = new HashMap<>();
      properties.put("s3.endpoint", endpoint);
      properties.put("s3.path-style-access", "true");
      properties.put("client.region", "us-east-1");
      properties.put("s3.access-key-id", "test-access-key");
      properties.put("s3.secret-access-key", "test-secret-key");
      fileIO.getMethod("initialize", Map.class).invoke(io, properties);
      try {
        Object input = fileIO.getMethod("newInputFile", String.class).invoke(io, "s3://bucket/key");
        Class<?> inputFile = loader.loadClass("org.apache.iceberg.io.InputFile");
        assertEquals(5L, inputFile.getMethod("getLength").invoke(input));
        try (java.io.InputStream in =
            (java.io.InputStream)
                loader
                    .loadClass("org.apache.iceberg.io.SeekableInputStream")
                    .cast(inputFile.getMethod("newStream").invoke(input))) {
          assertEquals(
              "hello", new String(IcebergBundleTestSupport.readAll(in), StandardCharsets.UTF_8));
        }
      } finally {
        fileIO.getMethod("close").invoke(io);
      }
    }
    assertTrue(
        recorder.requests.stream().anyMatch(r -> r.startsWith("HEAD /bucket/key")),
        recorder.requests.toString());
    assertTrue(
        recorder.requests.stream().anyMatch(r -> r.startsWith("GET /bucket/key")),
        recorder.requests.toString());
    // Requests are signed with the given static credentials.
    for (String authorization : recorder.authorizations) {
      assertTrue(
          authorization.startsWith("AWS4-HMAC-SHA256 Credential=test-access-key/"), authorization);
    }
    // The default HTTP client of the AWS SDK in the bundle is the Apache HTTP client 5.
    for (String userAgent : recorder.userAgents) {
      assertTrue(userAgent.contains("http#Apache5"), userAgent);
    }
  }

  /** Answers HEAD and GET of s3://bucket/key with the five bytes of CONTENT. */
  private static final class Recorder implements HttpHandler {
    final List<String> requests = new CopyOnWriteArrayList<>();
    final List<String> authorizations = new CopyOnWriteArrayList<>();
    final List<String> userAgents = new CopyOnWriteArrayList<>();

    @Override
    public void handle(HttpExchange exchange) throws java.io.IOException {
      requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
      authorizations.add(String.valueOf(exchange.getRequestHeaders().getFirst("Authorization")));
      userAgents.add(String.valueOf(exchange.getRequestHeaders().getFirst("User-Agent")));
      exchange.getResponseHeaders().add("ETag", "\"etag\"");
      exchange.getResponseHeaders().add("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
      if ("HEAD".equals(exchange.getRequestMethod())) {
        // The HttpServer does not send a content length for HEAD, so set it.
        exchange.getResponseHeaders().set("Content-Length", String.valueOf(CONTENT.length));
        exchange.sendResponseHeaders(200, -1);
        exchange.close();
        return;
      }
      String range = exchange.getRequestHeaders().getFirst("Range");
      exchange.sendResponseHeaders(range == null ? 200 : 206, CONTENT.length);
      try (OutputStream out = exchange.getResponseBody()) {
        out.write(CONTENT);
      }
    }
  }
}
