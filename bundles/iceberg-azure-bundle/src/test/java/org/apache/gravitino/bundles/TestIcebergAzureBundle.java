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

import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.jar.JarFile;
import org.junit.jupiter.api.Test;

/**
 * Checks the Azure SDK libraries in the Azure bundle: Jackson and Netty are relocated and are not
 * outdated, and the SDK HTTP client and JSON serializer work from the bundle jar alone.
 */
class TestIcebergAzureBundle {

  private static final String SHADED = "org.apache.iceberg.azure.shaded.";

  // The versions of Jackson and Netty in the Iceberg 1.12.0 Azure bundle. A new Iceberg release
  // changes them: audit the new versions (legal files and exemptions) before updating the test.
  private static final String JACKSON_VERSION = "2.22.2";
  private static final String NETTY_VERSION = "4.2.18.Final";

  // Optional Netty libraries that the bundle does not package. reactor-netty only uses them for
  // the HAProxy protocol, io_uring and HTTP/3 (and the Azure SDK client does not).
  private static final String[] NETTY_OPTIONAL = {
    "org/apache/iceberg/azure/shaded/io/netty/pkitesting/",
    "org/apache/iceberg/azure/shaded/io/netty/handler/codec/haproxy/",
    "org/apache/iceberg/azure/shaded/io/netty/incubator/"
  };

  @Test
  void testJacksonAndNettyAreRelocated() throws Exception {
    try (JarFile jar = new JarFile(BUNDLE)) {
      assertFalse(
          jar.stream()
              .anyMatch(
                  e ->
                      e.getName().startsWith("com/fasterxml/")
                          || e.getName().startsWith("io/netty/")),
          "Jackson and Netty classes must be relocated");
      assertTrue(
          jar.stream()
              .anyMatch(
                  e -> e.getName().startsWith(SHADED.replace('.', '/') + "io/netty/handler/ssl/")),
          "Relocated Netty is missing");
      assertTrue(
          jar.stream()
              .anyMatch(
                  e ->
                      e.getName()
                          .startsWith(SHADED.replace('.', '/') + "com/fasterxml/jackson/core/")),
          "Relocated Jackson is missing");
    }
  }

  @Test
  void testJacksonUsedByAzureSdkIsNotOutdated() throws Exception {
    try (URLClassLoader loader = IcebergBundleTestSupport.newLoader()) {
      Class<?> packageVersion =
          loader.loadClass(SHADED + "com.fasterxml.jackson.core.json.PackageVersion");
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
      assertEquals(Collections.singleton(actual), new java.util.HashSet<>(declared.values()));
      assertEquals(JACKSON_VERSION, actual);
    }
  }

  @Test
  void testNettyVersion() throws Exception {
    assertEquals(
        Collections.singletonMap(
            "META-INF/maven/io.netty/netty-common/pom.properties", NETTY_VERSION),
        IcebergBundleTestSupport.versionsOf("io.netty", "netty-common"));
  }

  @Test
  void testAzureSdkSerializesJson() throws Exception {
    try (URLClassLoader loader = IcebergBundleTestSupport.newLoader()) {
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
    HttpServer server = HttpServer.create(new InetSocketAddress(LOOPBACK, 0), 0);
    server.createContext(
        "/ping",
        exchange -> {
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
          }
        });
    server.start();
    try (URLClassLoader loader = IcebergBundleTestSupport.newLoader()) {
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

  @Test
  void testClassFilesAreJava8CompatibleExceptNettyVarHandle() throws Exception {
    // Netty ships JCTools classes for JDK 9+ (VarHandle) and only loads them there.
    String optional =
        SHADED.replace('.', '/') + "io/netty/util/internal/shaded/org/jctools/queues/varhandle/";
    assertEquals(
        new java.util.TreeMap<String, Integer>(),
        IcebergBundleTestSupport.classesAbove(52, optional));
  }

  @Test
  void testNoMultiReleaseClassesAndOnlyKnownNativeLibraries() throws Exception {
    IcebergBundleTestSupport.assertNotMultiRelease();
    // JNA (MSAL) and the Netty transport and DNS resolver libraries; there are no QUIC libraries.
    for (String library : IcebergBundleTestSupport.nativeLibraries()) {
      assertTrue(
          library.startsWith("com/sun/jna/") || library.startsWith("META-INF/native/libnetty_"),
          "Unexpected native library " + library);
    }
  }

  @Test
  void testRelocatedReferencesAreBundled() throws Exception {
    assertEquals(
        new java.util.TreeMap<String, java.util.Set<String>>(),
        IcebergBundleTestSupport.missingRelocatedReferences(
            SHADED.replace('.', '/'), NETTY_OPTIONAL));
  }

  @Test
  void testDataLakeClientSendsRequestThroughSdkPipeline() throws Exception {
    HttpServer server = HttpServer.create(new InetSocketAddress(LOOPBACK, 0), 0);
    AtomicReference<String> request = new AtomicReference<>();
    server.createContext(
        "/",
        exchange -> {
          request.set(exchange.getRequestMethod() + " " + exchange.getRequestURI());
          exchange.getResponseHeaders().add("ETag", "\"0x1\"");
          exchange.getResponseHeaders().add("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });
    server.start();
    try (URLClassLoader loader = IcebergBundleTestSupport.newLoader()) {
      Class<?> builderClass =
          loader.loadClass("com.azure.storage.file.datalake.DataLakeServiceClientBuilder");
      Object builder = builderClass.getConstructor().newInstance();
      String endpoint = "http://127.0.0.1:" + server.getAddress().getPort() + "/devstoreaccount1";
      builderClass.getMethod("endpoint", String.class).invoke(builder, endpoint);
      builderClass
          .getMethod("sasToken", String.class)
          .invoke(builder, "sv=2022-11-02&sig=c2ln&se=2099-01-01T00%3A00%3A00Z&sp=rwdl");
      Object service = builderClass.getMethod("buildClient").invoke(builder);
      Object fileSystem =
          service.getClass().getMethod("getFileSystemClient", String.class).invoke(service, "fs");
      // exists() sends a properties request and maps a 200 response to true.
      assertEquals(true, fileSystem.getClass().getMethod("exists").invoke(fileSystem));
      assertNotNull(request.get());
      assertTrue(request.get().contains("/fs"), request.get());
      assertTrue(request.get().contains("sig="), "The SAS token must be sent: " + request.get());
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testClientSecretCredentialIsBuilt() throws Exception {
    try (URLClassLoader loader = IcebergBundleTestSupport.newLoader()) {
      Class<?> builderClass = loader.loadClass("com.azure.identity.ClientSecretCredentialBuilder");
      Object builder = builderClass.getConstructor().newInstance();
      builderClass.getMethod("tenantId", String.class).invoke(builder, "tenant");
      builderClass.getMethod("clientId", String.class).invoke(builder, "client");
      builderClass.getMethod("clientSecret", String.class).invoke(builder, "secret");
      assertNotNull(builderClass.getMethod("build").invoke(builder));
      // The MSAL classes that the credential uses are loadable from the bundle.
      assertNotNull(loader.loadClass("com.microsoft.aad.msal4j.ConfidentialClientApplication"));
    }
  }

  @Test
  void testAzureSdkHttpClientSendsTlsRequest() throws Exception {
    byte[] body = "secure".getBytes(StandardCharsets.UTF_8);
    try (TlsServer server = new TlsServer();
        URLClassLoader loader = IcebergBundleTestSupport.newLoader()) {
      server.handle(
          "/ping",
          exchange -> {
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
              out.write(body);
            }
          });
      Class<?> builderClass =
          loader.loadClass("com.azure.core.http.netty.NettyAsyncHttpClientBuilder");
      Class<?> httpClient = loader.loadClass("com.azure.core.http.HttpClient");
      Class<?> httpMethod = loader.loadClass("com.azure.core.http.HttpMethod");
      Class<?> httpRequest = loader.loadClass("com.azure.core.http.HttpRequest");
      Class<?> httpResponse = loader.loadClass("com.azure.core.http.HttpResponse");
      Class<?> context = loader.loadClass("com.azure.core.util.Context");
      Object client =
          builderClass.getMethod("build").invoke(builderClass.getConstructor().newInstance());
      Object request =
          httpRequest
              .getConstructor(httpMethod, URL.class)
              .newInstance(httpMethod.getField("GET").get(null), new URL(server.url("/ping")));
      Object response =
          httpClient
              .getMethod("sendSync", httpRequest, context)
              .invoke(client, request, context.getField("NONE").get(null));
      assertEquals(200, httpResponse.getMethod("getStatusCode").invoke(response));
      assertEquals(
          "secure", httpResponse.getMethod("getBodyAsBinaryData").invoke(response).toString());
    }
  }

  /**
   * Gets a token from a client secret credential and uses it to ask the storage service for a user
   * delegation key, which is what the ADLS credential vending does. Both services are local TLS
   * servers.
   */
  @Test
  void testClientSecretCredentialGetsTokenAndUserDelegationKey() throws Exception {
    AtomicReference<String> tokenRequest = new AtomicReference<>();
    AtomicReference<String> keyAuthorization = new AtomicReference<>();
    try (TlsServer server = new TlsServer();
        URLClassLoader loader = IcebergBundleTestSupport.newLoader()) {
      server.handle(
          "/",
          exchange -> {
            String path = exchange.getRequestURI().getPath();
            byte[] response;
            if (path.endsWith("/oauth2/v2.0/token")) {
              tokenRequest.set(
                  exchange.getRequestMethod()
                      + " "
                      + path
                      + " "
                      + new String(
                          IcebergBundleTestSupport.readAll(exchange.getRequestBody()),
                          StandardCharsets.UTF_8));
              response =
                  ("{\"token_type\":\"Bearer\",\"expires_in\":3600,"
                          + "\"access_token\":\"fake-token\"}")
                      .getBytes(StandardCharsets.UTF_8);
              exchange.getResponseHeaders().add("Content-Type", "application/json");
            } else {
              keyAuthorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
              response =
                  ("<?xml version=\"1.0\" encoding=\"utf-8\"?><UserDelegationKey>"
                          + "<SignedOid>object-id</SignedOid><SignedTid>tenant-id</SignedTid>"
                          + "<SignedStart>2024-01-01T00:00:00Z</SignedStart>"
                          + "<SignedExpiry>2024-01-02T00:00:00Z</SignedExpiry>"
                          + "<SignedService>b</SignedService>"
                          + "<SignedVersion>2020-02-10</SignedVersion>"
                          + "<Value>AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=</Value>"
                          + "</UserDelegationKey>")
                      .getBytes(StandardCharsets.UTF_8);
              exchange.getResponseHeaders().add("Content-Type", "application/xml");
            }
            exchange.sendResponseHeaders(200, response.length);
            try (OutputStream out = exchange.getResponseBody()) {
              out.write(response);
            }
          });
      String base = server.url("");

      Class<?> credentialBuilder =
          loader.loadClass("com.azure.identity.ClientSecretCredentialBuilder");
      Object builder = credentialBuilder.getConstructor().newInstance();
      credentialBuilder.getMethod("tenantId", String.class).invoke(builder, "tenant-id");
      credentialBuilder.getMethod("clientId", String.class).invoke(builder, "client-id");
      credentialBuilder.getMethod("clientSecret", String.class).invoke(builder, "client-secret");
      credentialBuilder.getMethod("authorityHost", String.class).invoke(builder, base);
      credentialBuilder.getMethod("disableInstanceDiscovery").invoke(builder);
      Object credential = credentialBuilder.getMethod("build").invoke(builder);

      Class<?> tokenCredential = loader.loadClass("com.azure.core.credential.TokenCredential");
      Class<?> tokenContext = loader.loadClass("com.azure.core.credential.TokenRequestContext");
      Object scopes = tokenContext.getConstructor().newInstance();
      tokenContext
          .getMethod("addScopes", String[].class)
          .invoke(scopes, (Object) new String[] {"https://storage.azure.com/.default"});
      Object accessToken =
          tokenCredential.getMethod("getTokenSync", tokenContext).invoke(credential, scopes);
      assertEquals("fake-token", accessToken.getClass().getMethod("getToken").invoke(accessToken));
      assertTrue(tokenRequest.get().contains("/tenant-id/oauth2/v2.0/token"), tokenRequest.get());
      assertTrue(tokenRequest.get().contains("client_id=client-id"), tokenRequest.get());
      assertTrue(tokenRequest.get().contains("client_secret=client-secret"), tokenRequest.get());

      Class<?> serviceBuilder =
          loader.loadClass("com.azure.storage.file.datalake.DataLakeServiceClientBuilder");
      Object service = serviceBuilder.getConstructor().newInstance();
      serviceBuilder.getMethod("endpoint", String.class).invoke(service, base);
      serviceBuilder.getMethod("credential", tokenCredential).invoke(service, credential);
      Object client = serviceBuilder.getMethod("buildClient").invoke(service);
      Object key =
          client
              .getClass()
              .getMethod("getUserDelegationKey", OffsetDateTime.class, OffsetDateTime.class)
              .invoke(
                  client,
                  OffsetDateTime.parse("2024-01-01T00:00:00Z"),
                  OffsetDateTime.parse("2024-01-02T00:00:00Z"));
      assertEquals("object-id", key.getClass().getMethod("getSignedObjectId").invoke(key));
      assertEquals("tenant-id", key.getClass().getMethod("getSignedTenantId").invoke(key));
      assertEquals(
          "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
          key.getClass().getMethod("getValue").invoke(key));
      assertEquals("Bearer fake-token", keyAuthorization.get());
    }
  }
}
