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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

/**
 * Runs the GCS connector of the gcp bundle against a local GCS JSON API over TLS. The Hadoop API,
 * the GCS connector, the Google API client, Jackson and the HTTP clients all come from the bundle.
 *
 * <p>The GCS connector release in the bundle has no option to change the GCS or OAuth endpoints, so
 * the test sets {@code fs.gs.proxy.address} to a local proxy. The proxy accepts the {@code CONNECT}
 * requests for the real Google host names, terminates TLS with a test certificate for those names
 * and forwards the requests to {@link FakeGcsServer}. The connector only trusts the certificates in
 * the {@code google.jks} resource of the Google API client, so the test class loader finds a {@code
 * google.jks} that holds the test certificate before the one in the bundle.
 */
class TestGcpBundleConnector {

  private static final File BUNDLE = new File(System.getProperty("shadowJarPath"));
  private static final String FILE = "gs://" + FakeGcsServer.BUCKET + "/dir/file.txt";

  private static File dir;
  private static SSLContext serverTls;
  // Not closed: Hadoop registers a JVM shutdown hook whose class comes from this loader.
  private static URLClassLoader loader;

  @BeforeAll
  static void setUp() throws Exception {
    dir = Files.createTempDirectory("gcp-bundle-tls").toFile();
    File keystore = new File(dir, "keystore.p12");
    Process keytool =
        new ProcessBuilder(
                new File(System.getProperty("java.home"), "bin/keytool").getPath(),
                "-genkeypair",
                "-alias",
                "server",
                "-keyalg",
                "RSA",
                "-keysize",
                "2048",
                "-validity",
                "2",
                "-dname",
                "CN=www.googleapis.com",
                "-ext",
                "san=dns:www.googleapis.com,dns:storage.googleapis.com,dns:oauth2.googleapis.com",
                "-storetype",
                "PKCS12",
                "-storepass",
                "changeit",
                "-keystore",
                keystore.getPath())
            .redirectErrorStream(true)
            .start();
    assertTrue(keytool.waitFor(60, TimeUnit.SECONDS));
    assertEquals(0, keytool.exitValue());

    KeyStore store = KeyStore.getInstance("PKCS12");
    try (InputStream in = new FileInputStream(keystore)) {
      store.load(in, "changeit".toCharArray());
    }
    KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keys.init(store, "changeit".toCharArray());
    serverTls = SSLContext.getInstance("TLS");
    serverTls.init(keys.getKeyManagers(), null, null);

    // GoogleUtils.getCertificateTrustStore() loads this resource with the password "notasecret".
    KeyStore trust = KeyStore.getInstance("JKS");
    trust.load(null, null);
    trust.setCertificateEntry("test", store.getCertificate("server"));
    File trustDir = new File(dir, "trust");
    File jks = new File(trustDir, "com/google/api/client/googleapis/google.jks");
    assertTrue(jks.getParentFile().mkdirs());
    try (OutputStream out = new FileOutputStream(jks)) {
      trust.store(out, "notasecret".toCharArray());
    }

    URL[] urls = {
      // Found before the bundle, so the connector trusts the test certificate.
      trustDir.toURI().toURL(),
      BUNDLE.toURI().toURL(),
      // Only GcsConnectorDriver is loaded from here; it needs nothing but the Hadoop API.
      GcsConnectorDriver.class.getProtectionDomain().getCodeSource().getLocation(),
      LoggerFactory.class.getProtectionDomain().getCodeSource().getLocation()
    };
    // The ordinary test classpath also contains the unshaded libraries, so the bundle is loaded
    // in isolation from the platform class loader.
    loader = new URLClassLoader(urls, ClassLoader.getPlatformClassLoader());
  }

  @AfterAll
  static void tearDown() throws IOException {
    if (dir != null) {
      try (Stream<Path> paths = Files.walk(dir.toPath())) {
        paths.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
      }
    }
  }

  /**
   * Authenticates with a service account key file, which is what the {@code
   * gcs-service-account-file} property of a fileset catalog sets, then creates, stats, reads and
   * lists a file. Both HTTP transports of the connector are used.
   */
  @ParameterizedTest
  @ValueSource(strings = {"JAVA_NET", "APACHE"})
  void testServiceAccountFileOverTls(String transport) throws Exception {
    try (FakeGcsServer gcs = new FakeGcsServer();
        TlsConnectProxy proxy = new TlsConnectProxy(serverTls, gcs.port())) {
      Map<String, String> config = new HashMap<>();
      config.put("fs.gs.project.id", "test-project");
      config.put("fs.gs.auth.service.account.enable", "true");
      config.put("fs.gs.auth.service.account.json.keyfile", serviceAccountFile().getPath());
      config.put("fs.gs.proxy.address", "127.0.0.1:" + proxy.port());
      config.put("fs.gs.http.transport.type", transport);
      config.put("fs.gs.http.max.retry", "1");

      List<String> result = runDriver(config, FILE, "hello");

      assertEquals("com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem", result.get(0));
      assertEquals("5", result.get(1), "file length");
      assertEquals("hello", result.get(2), "content read back");
      assertEquals(Collections.singletonList(FILE), result.subList(3, result.size()));
      assertEquals("hello", new String(gcs.objects.get("dir/file.txt"), StandardCharsets.UTF_8));
      assertTrue(gcs.unexpected.isEmpty(), "Unexpected requests: " + gcs.unexpected);

      // The token request goes to the Google OAuth endpoint over TLS. The connector parses the
      // JSON response with Jackson and uses the token for every storage request.
      assertTrue(proxy.hosts.contains("oauth2.googleapis.com:443"), proxy.hosts.toString());
      assertTrue(proxy.hosts.contains("www.googleapis.com:443"), proxy.hosts.toString());
      assertTrue(
          proxy.protocols.stream().allMatch(p -> p.startsWith("TLSv1.")),
          proxy.protocols.toString());
      assertTrue(gcs.tokenRequests.get() > 0, "No token request");
      assertTrue(
          gcs.tokenRequestBody.contains(
              "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer"),
          gcs.tokenRequestBody);
      assertTrue(gcs.tokenRequestBody.contains("assertion="), gcs.tokenRequestBody);
      assertTrue(gcs.batchRequests.get() > 0, "The batch API was not used");
      assertEquals(
          Collections.singleton("Bearer " + FakeGcsServer.TOKEN),
          new TreeSet<>(gcs.authorizations),
          gcs.storageRequests.toString());
    }
  }

  private static List<String> runDriver(Map<String, String> config, String file, String content)
      throws Exception {
    Class<?> driver = loader.loadClass(GcsConnectorDriver.class.getName());
    assertEquals(loader, driver.getClassLoader(), "The driver must be loaded in isolation");
    Method run = driver.getMethod("run", Map.class, String.class, String.class);
    ClassLoader previous = Thread.currentThread().getContextClassLoader();
    Thread.currentThread().setContextClassLoader(loader);
    try {
      @SuppressWarnings("unchecked")
      List<String> result = (List<String>) run.invoke(null, config, file, content);
      return result;
    } catch (InvocationTargetException e) {
      throw e.getCause() instanceof Exception ? (Exception) e.getCause() : e;
    } finally {
      Thread.currentThread().setContextClassLoader(previous);
    }
  }

  private static File serviceAccountFile() throws Exception {
    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    // One Base64 line between JSON-escaped line breaks.
    String pem =
        "-----BEGIN PRIVATE KEY-----\\n"
            + Base64.getEncoder()
                .encodeToString(generator.generateKeyPair().getPrivate().getEncoded())
            + "\\n-----END PRIVATE KEY-----\\n";
    String json =
        "{\"type\":\"service_account\",\"project_id\":\"test-project\","
            + "\"private_key_id\":\"key-id\",\"private_key\":\""
            + pem
            + "\",\"client_email\":\"test@test-project.iam.gserviceaccount.com\","
            + "\"client_id\":\"1234\",\"token_uri\":\"https://oauth2.googleapis.com/token\"}";
    File file = new File(dir, "service-account.json");
    Files.write(file.toPath(), json.getBytes(StandardCharsets.UTF_8));
    return file;
  }
}
