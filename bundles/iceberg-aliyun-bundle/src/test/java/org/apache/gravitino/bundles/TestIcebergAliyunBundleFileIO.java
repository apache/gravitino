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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLClassLoader;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

/**
 * Checks that the Iceberg Aliyun file IO of Iceberg 1.12.0 works with the Aliyun OSS SDK in the
 * bundle. The bundle does not contain the file IO, which comes from iceberg-aliyun, so a method
 * that the SDK of the bundle lacks fails with a NoSuchMethodError only when it is called, for
 * example OSS#deleteObject, which has to return VoidResult. The OSS endpoint is a local server.
 */
class TestIcebergAliyunBundleFileIO {

  @Test
  void testClassFilesAreJava8Compatible() throws Exception {
    assertEquals(new TreeMap<String, Integer>(), IcebergBundleTestSupport.classesAbove(52));
  }

  @Test
  void testFileIOHeadsAndDeletesObjectsOnLocalEndpoint() throws Exception {
    Recorder recorder = new Recorder();
    HttpServer server = HttpServer.create(new InetSocketAddress(LOOPBACK, 0), 0);
    server.createContext("/", recorder);
    server.start();
    ClassLoader previous = Thread.currentThread().getContextClassLoader();
    try (URLClassLoader loader =
        IcebergBundleTestSupport.newLoader(
            org.apache.iceberg.io.FileIO.class,
            org.apache.iceberg.common.DynMethods.class,
            org.apache.iceberg.aliyun.oss.OSSFileIO.class,
            org.apache.iceberg.CatalogUtil.class,
            org.apache.iceberg.relocated.com.google.common.collect.Lists.class)) {
      Thread.currentThread().setContextClassLoader(loader);
      Class<?> fileIO = loader.loadClass("org.apache.iceberg.aliyun.oss.OSSFileIO");
      Object io = fileIO.getConstructor().newInstance();
      Map<String, String> properties = new HashMap<>();
      properties.put("oss.endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
      properties.put("client.access-key-id", "test-access-key");
      properties.put("client.access-key-secret", "test-secret-key");
      fileIO.getMethod("initialize", Map.class).invoke(io, properties);
      try {
        Object input =
            fileIO.getMethod("newInputFile", String.class).invoke(io, "oss://bucket/key");
        assertEquals(
            5L,
            loader
                .loadClass("org.apache.iceberg.io.InputFile")
                .getMethod("getLength")
                .invoke(input));
        fileIO.getMethod("deleteFile", String.class).invoke(io, "oss://bucket/key");
      } finally {
        fileIO.getMethod("close").invoke(io);
      }
    } finally {
      Thread.currentThread().setContextClassLoader(previous);
      server.stop(0);
    }
    assertTrue(
        recorder.requests.stream().anyMatch(r -> r.startsWith("HEAD ") && r.contains("key")),
        recorder.requests.toString());
    assertTrue(
        recorder.requests.stream().anyMatch(r -> r.startsWith("DELETE ") && r.contains("key")),
        recorder.requests.toString());
  }

  /** Answers HEAD of oss://bucket/key with five bytes and DELETE with 204. */
  private static final class Recorder implements HttpHandler {
    final List<String> requests = new CopyOnWriteArrayList<>();

    @Override
    public void handle(HttpExchange exchange) throws IOException {
      requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
      exchange.getResponseHeaders().add("ETag", "\"5D41402ABC4B2A76B9719D911017C592\"");
      exchange.getResponseHeaders().add("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
      if ("DELETE".equals(exchange.getRequestMethod())) {
        exchange.sendResponseHeaders(204, -1);
      } else {
        exchange.getResponseHeaders().set("Content-Length", "5");
        exchange.sendResponseHeaders(200, -1);
      }
      exchange.close();
    }
  }
}
