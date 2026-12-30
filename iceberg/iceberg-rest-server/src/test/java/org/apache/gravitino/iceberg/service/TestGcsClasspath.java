/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.gravitino.iceberg.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestGcsClasspath {
  private static final byte[] OBJECT = "hello".getBytes(StandardCharsets.UTF_8);
  private static final byte[] METADATA =
      ("{\"kind\":\"storage#object\",\"bucket\":\"bucket\",\"name\":\"key\","
              + "\"size\":\"5\",\"generation\":\"1\",\"metageneration\":\"1\"}")
          .getBytes(StandardCharsets.UTF_8);

  @Test
  void testGcsFileIOReadsAndWritesOnTheTestClasspath() throws Exception {
    assertSingleClass("com/google/api/services/storage/model/StorageObject.class");
    assertSingleClass("com/google/api/client/googleapis/GoogleUtils.class");

    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
    AtomicReference<byte[]> uploaded = new AtomicReference<>();
    server.createContext(
        "/upload/storage/v1/b/bucket/o",
        exchange -> {
          try (exchange) {
            // The server closes a connection whose request body is unread, and the client may then
            // lose the upload it sends on that connection.
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().set("Location", endpoint + "/upload-session");
            exchange.sendResponseHeaders(200, -1);
          }
        });
    server.createContext(
        "/upload-session",
        exchange -> {
          try (exchange) {
            uploaded.set(exchange.getRequestBody().readAllBytes());
            respond(exchange, "application/json", METADATA);
          }
        });
    server.createContext(
        "/storage/v1/b/bucket/o/key",
        exchange -> {
          try (exchange) {
            respond(exchange, "application/json", METADATA);
          }
        });
    server.createContext(
        "/download/storage/v1/b/bucket/o/key",
        exchange -> {
          try (exchange) {
            respond(exchange, "application/octet-stream", OBJECT);
          }
        });

    server.start();
    try (FileIO fileIO =
        (FileIO)
            Class.forName("org.apache.iceberg.gcp.gcs.GCSFileIO").getConstructor().newInstance()) {
      fileIO.initialize(
          Map.of(
              "gcs.service.host",
              endpoint,
              "gcs.project-id",
              "test-project",
              "gcs.no-auth",
              "true"));
      try (var output = fileIO.newOutputFile("gs://bucket/key").createOrOverwrite()) {
        output.write(OBJECT);
      }
      assertArrayEquals(OBJECT, uploaded.get());

      InputFile input = fileIO.newInputFile("gs://bucket/key");
      assertEquals(OBJECT.length, input.getLength());
      try (var stream = input.newStream()) {
        assertArrayEquals(OBJECT, stream.readAllBytes());
      }
    } finally {
      server.stop(0);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testCabValidationOnTheServerClasspath(boolean icebergBundleFirst) throws Exception {
    URL icebergBundle =
        Class.forName("com.google.api.services.storage.Storage", false, getClass().getClassLoader())
            .getProtectionDomain()
            .getCodeSource()
            .getLocation();
    List<URL> classpath = new ArrayList<>();
    for (String entry :
        System.getProperty("icebergRestServerClasspath").split(Pattern.quote(File.pathSeparator))) {
      classpath.add(Path.of(entry).toUri().toURL());
    }
    classpath.add(icebergBundleFirst ? 0 : classpath.size(), icebergBundle);

    Thread thread = Thread.currentThread();
    ClassLoader previous = thread.getContextClassLoader();
    try (URLClassLoader loader =
        new URLClassLoader(classpath.toArray(URL[]::new), ClassLoader.getPlatformClassLoader())) {
      thread.setContextClassLoader(loader);
      Class<?> credentialsType = loader.loadClass("com.google.auth.oauth2.GoogleCredentials");
      Object credentialsBuilder = credentialsType.getMethod("newBuilder").invoke(null);
      Object credentials =
          credentialsBuilder.getClass().getMethod("build").invoke(credentialsBuilder);
      Class<?> factoryType =
          loader.loadClass(
              "com.google.auth.credentialaccessboundary.ClientSideCredentialAccessBoundaryFactory");
      Object builder = factoryType.getMethod("newBuilder").invoke(null);
      builder
          .getClass()
          .getMethod("setSourceCredential", credentialsType)
          .invoke(builder, credentials);
      Object factory = builder.getClass().getMethod("build").invoke(builder);
      preloadIntermediateCredentials(factory, loader);

      Class<?> generatorType =
          loader.loadClass("org.apache.gravitino.gcs.credential.GCSTokenGenerator");
      Object generator = generatorType.getConstructor().newInstance();
      Field tokenFactory = generatorType.getDeclaredField("tokenFactory");
      tokenFactory.setAccessible(true);
      tokenFactory.set(generator, factory);
      Class<?> contextType = loader.loadClass("org.apache.gravitino.credential.CredentialContext");
      Object context =
          loader
              .loadClass("org.apache.gravitino.credential.PathBasedCredentialContext")
              .getConstructor(String.class, Set.class, Set.class)
              .newInstance("test-user", Set.of("gs://bucket/invalid'path"), Set.of());

      InvocationTargetException failure =
          assertThrows(
              InvocationTargetException.class,
              () -> generatorType.getMethod("generate", contextType).invoke(generator, context));
      IOException ioFailure = assertInstanceOf(IOException.class, failure.getCause());
      assertEquals("Failed to generate downscoped GCS token", ioFailure.getMessage());
      assertEquals(
          "org.apache.gravitino.gcp.cab.shaded.dev.cel.common.CelValidationException",
          ioFailure.getCause().getClass().getName());
    } finally {
      thread.setContextClassLoader(previous);
    }
  }

  private static void preloadIntermediateCredentials(Object factory, ClassLoader loader)
      throws ReflectiveOperationException {
    // Skip the HTTP exchange so that the real CAB factory reaches CEL validation offline.
    Class<?> accessTokenType = loader.loadClass("com.google.auth.oauth2.AccessToken");
    Object token =
        accessTokenType.getConstructor(String.class, Date.class).newInstance("test-token", null);
    Field intermediateCredentials = factory.getClass().getDeclaredField("intermediateCredentials");
    Constructor<?> constructor =
        intermediateCredentials.getType().getDeclaredConstructor(accessTokenType, String.class);
    constructor.setAccessible(true);
    intermediateCredentials.setAccessible(true);
    intermediateCredentials.set(factory, constructor.newInstance(token, "unused-session-key"));
  }

  private static void assertSingleClass(String resource) throws IOException {
    List<URL> copies =
        Collections.list(TestGcsClasspath.class.getClassLoader().getResources(resource));
    assertEquals(1, copies.size(), () -> resource + " classpath entries: " + copies);
  }

  private static void respond(HttpExchange exchange, String contentType, byte[] body)
      throws IOException {
    exchange.getResponseHeaders().set("Content-Type", contentType);
    exchange.sendResponseHeaders(200, body.length);
    exchange.getResponseBody().write(body);
  }
}
