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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.jar.JarFile;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * Checks the Azure SDK libraries in the Azure bundle: Jackson and Netty are relocated and are not
 * outdated, and the SDK HTTP client and JSON serializer work from the bundle jar alone.
 */
class TestAzureBundleSdk {

  private static final File BUNDLE = new File(System.getProperty("shadowJarPath"));
  private static final String SHADED = "org.apache.gravitino.azure.shaded.";

  @Test
  void testJacksonAndNettyAreRelocated() throws Exception {
    try (JarFile jar = new JarFile(BUNDLE)) {
      assertFalse(
          jar.stream()
              .anyMatch(
                  e ->
                      e.getName().startsWith("com/fasterxml/")
                          || e.getName().startsWith("io/netty/")
                          || e.getName().startsWith("reactor/")),
          "Jackson, Netty and Reactor classes must be relocated");
      assertTrue(
          jar.stream()
              .anyMatch(
                  e -> e.getName().startsWith(SHADED.replace('.', '/') + "io/netty/handler/ssl/")),
          "Relocated Netty is missing");
    }
  }

  @Test
  void testJacksonUsedByAzureSdkIsNotOutdated() throws Exception {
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
      int[] minimum = {2, 18, 11};
      int result = 0;
      for (int i = 0; i < minimum.length && result == 0; i++) {
        result = Integer.compare(actual[i], minimum[i]);
      }
      assertTrue(result >= 0, "Outdated Jackson in the Azure SDK: " + version);
    }
  }

  @Test
  void testAzureSdkSerializesJson() throws Exception {
    try (URLClassLoader loader = newLoader()) {
      Class<?> jacksonAdapter = loader.loadClass("com.azure.core.util.serializer.JacksonAdapter");
      Class<?> encoding = loader.loadClass("com.azure.core.util.serializer.SerializerEncoding");
      Object adapter = jacksonAdapter.getMethod("createDefaultSerializerAdapter").invoke(null);
      Object json = encoding.getField("JSON").get(null);
      Class<?> serializer = loader.loadClass("com.azure.core.util.serializer.SerializerAdapter");
      Method serialize = serializer.getMethod("serialize", Object.class, encoding);
      Method deserialize = serializer.getMethod("deserialize", String.class, Type.class, encoding);

      Map<String, String> value = Collections.singletonMap("key", "value");
      String text = (String) serialize.invoke(adapter, value, json);
      assertEquals("{\"key\":\"value\"}", text);
      assertEquals(value, deserialize.invoke(adapter, text, Map.class, json));
    }
  }

  @Test
  void testAzureSdkHttpClientSendsRequest() throws Exception {
    byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
    HttpServer server =
        HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(
        "/ping",
        exchange -> {
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
          }
        });
    server.start();
    try (URLClassLoader loader = newLoader()) {
      Class<?> builderClass =
          loader.loadClass("com.azure.core.http.netty.NettyAsyncHttpClientBuilder");
      Class<?> httpClient = loader.loadClass("com.azure.core.http.HttpClient");
      Class<?> httpMethod = loader.loadClass("com.azure.core.http.HttpMethod");
      Class<?> httpRequest = loader.loadClass("com.azure.core.http.HttpRequest");
      Class<?> httpResponse = loader.loadClass("com.azure.core.http.HttpResponse");
      Class<?> context = loader.loadClass("com.azure.core.util.Context");

      Object client =
          builderClass.getMethod("build").invoke(builderClass.getConstructor().newInstance());
      URL url = new URL("http://127.0.0.1:" + server.getAddress().getPort() + "/ping");
      Object request =
          httpRequest
              .getConstructor(httpMethod, URL.class)
              .newInstance(httpMethod.getField("GET").get(null), url);
      Object response =
          httpClient
              .getMethod("sendSync", httpRequest, context)
              .invoke(client, request, context.getField("NONE").get(null));
      assertNotNull(response);
      assertEquals(200, httpResponse.getMethod("getStatusCode").invoke(response));
      Object binary = httpResponse.getMethod("getBodyAsBinaryData").invoke(response);
      assertEquals("hello", binary.toString());
    } finally {
      server.stop(0);
    }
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
