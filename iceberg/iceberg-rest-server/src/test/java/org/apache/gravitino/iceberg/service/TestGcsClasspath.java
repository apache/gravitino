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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.junit.jupiter.api.Test;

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
