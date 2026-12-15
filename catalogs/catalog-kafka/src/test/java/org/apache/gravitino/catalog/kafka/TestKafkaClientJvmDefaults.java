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
package org.apache.gravitino.catalog.kafka;

import static org.apache.gravitino.Catalog.Type.MESSAGING;
import static org.apache.gravitino.StringIdentifier.DUMMY_ID;
import static org.apache.gravitino.StringIdentifier.ID_KEY;
import static org.apache.gravitino.catalog.kafka.KafkaCatalogOperations.OAUTHBEARER_ALLOWED_URLS_PROPERTY;
import static org.apache.gravitino.catalog.kafka.KafkaCatalogPropertiesMetadata.BOOTSTRAP_SERVERS;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.connector.CatalogInfo;
import org.apache.gravitino.integration.test.util.JwksMockServerHelper;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigData;
import org.apache.kafka.common.config.provider.ConfigProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies the Kafka client JVM defaults that {@link KafkaCatalogOperations} sets. An operator sets
 * these properties with {@code -D} in {@code JAVA_OPTS}, {@code JAVA_TOOL_OPTIONS} or {@code
 * JDK_JAVA_OPTIONS} (including {@code @argfiles}). The JVM has merged them into system properties
 * before the server starts, so the catalog only has to leave a property that is already set alone.
 */
public class TestKafkaClientJvmDefaults {

  private static final String[] PROPERTIES = {
    AbstractConfig.AUTOMATIC_CONFIG_PROVIDERS_PROPERTY, OAUTHBEARER_ALLOWED_URLS_PROPERTY
  };
  private static final String PACKAGE = "org.apache.kafka.common.security.oauthbearer.";
  private static final String HANDLER = PACKAGE + "OAuthBearerLoginCallbackHandler";
  private static final String LEGACY_HANDLER = PACKAGE + "secured.OAuthBearerLoginCallbackHandler";
  private static final String[] HANDLERS = {HANDLER, LEGACY_HANDLER};

  @TempDir Path dir;

  private final Map<String, String> saved = new HashMap<>();

  @BeforeEach
  public void saveAndClearProperties() {
    for (String property : PROPERTIES) {
      saved.put(property, System.getProperty(property));
      System.clearProperty(property);
    }
  }

  @AfterEach
  public void restoreProperties() {
    for (String property : PROPERTIES) {
      String value = saved.get(property);
      if (value == null) {
        System.clearProperty(property);
      } else {
        System.setProperty(property, value);
      }
    }
  }

  @Test
  public void testDefaultsAreSetWhenAbsent() {
    KafkaCatalogOperations.applyClientJvmDefaults();

    Assertions.assertEquals(
        "none", System.getProperty(AbstractConfig.AUTOMATIC_CONFIG_PROVIDERS_PROPERTY));
    Assertions.assertEquals("", System.getProperty(OAUTHBEARER_ALLOWED_URLS_PROPERTY));
  }

  @Test
  public void testConfiguredValuesAreKept() {
    System.setProperty(AbstractConfig.AUTOMATIC_CONFIG_PROVIDERS_PROPERTY, "file");
    System.setProperty(OAUTHBEARER_ALLOWED_URLS_PROPERTY, "https://idp.example.com/token");

    KafkaCatalogOperations.applyClientJvmDefaults();

    Assertions.assertEquals(
        "file", System.getProperty(AbstractConfig.AUTOMATIC_CONFIG_PROVIDERS_PROPERTY));
    Assertions.assertEquals(
        "https://idp.example.com/token", System.getProperty(OAUTHBEARER_ALLOWED_URLS_PROPERTY));
  }

  @Test
  public void testEmptyConfiguredValueIsKept() {
    // The default of this property is "none", so overwriting the empty value would be visible.
    System.setProperty(AbstractConfig.AUTOMATIC_CONFIG_PROVIDERS_PROPERTY, "");

    KafkaCatalogOperations.applyClientJvmDefaults();

    Assertions.assertEquals(
        "", System.getProperty(AbstractConfig.AUTOMATIC_CONFIG_PROVIDERS_PROPERTY));
    Assertions.assertEquals("", System.getProperty(OAUTHBEARER_ALLOWED_URLS_PROPERTY));
  }

  @Test
  public void testExplicitConfigProviderIsRejectedByDefault() {
    // Kafka rejects every provider class that is not listed in the property, even one that the
    // client config names in config.providers.
    KafkaCatalogOperations.applyClientJvmDefaults();
    Map<String, Object> clientConfig =
        ImmutableMap.of(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            "127.0.0.1:1",
            "config.providers",
            "env",
            "config.providers.env.class",
            "org.apache.kafka.common.config.provider.EnvVarConfigProvider",
            "client.id",
            "${env:PATH}");

    Throwable thrown =
        Assertions.assertThrows(RuntimeException.class, () -> new AdminClientConfig(clientConfig));

    Assertions.assertTrue(
        messages(thrown).contains(AbstractConfig.AUTOMATIC_CONFIG_PROVIDERS_PROPERTY),
        "The provider must be rejected, got: " + messages(thrown));
  }

  @Test
  public void testExplicitConfigProviderIsLoadedWhenListed() {
    // The provider is test-owned and returns a fixed value, so the test does not depend on the
    // environment variables of the test worker.
    System.setProperty(
        AbstractConfig.AUTOMATIC_CONFIG_PROVIDERS_PROPERTY,
        FixedValueConfigProvider.class.getName());
    KafkaCatalogOperations.applyClientJvmDefaults();
    Map<String, Object> clientConfig =
        ImmutableMap.of(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            "127.0.0.1:1",
            "config.providers",
            "fixed",
            "config.providers.fixed.class",
            FixedValueConfigProvider.class.getName(),
            "client.id",
            "${fixed:" + FixedValueConfigProvider.KEY + "}");

    Assertions.assertEquals(
        FixedValueConfigProvider.VALUE, new AdminClientConfig(clientConfig).getString("client.id"));
  }

  /** A config provider that resolves one fixed key to a fixed value. */
  public static class FixedValueConfigProvider implements ConfigProvider {
    static final String KEY = "key";
    static final String VALUE = "resolved-by-test-provider";

    @Override
    public void configure(Map<String, ?> configs) {}

    @Override
    public ConfigData get(String path) {
      return new ConfigData(ImmutableMap.of(KEY, VALUE));
    }

    @Override
    public ConfigData get(String path, Set<String> keys) {
      return new ConfigData(ImmutableMap.of(KEY, VALUE));
    }

    @Override
    public void close() {}
  }

  @Test
  public void testInitializeRejectsFileTokenEndpointByDefault() throws IOException {
    String tokenUrl = writeToken().toUri().toString();

    for (String handler : HANDLERS) {
      Throwable thrown =
          Assertions.assertThrows(
              RuntimeException.class, () -> initialize(oauthBearerConfig(handler, tokenUrl)));

      Assertions.assertTrue(
          messages(thrown).contains(OAUTHBEARER_ALLOWED_URLS_PROPERTY),
          handler + " must reject the token endpoint by default, got: " + messages(thrown));
    }
  }

  @Test
  public void testInitializeDoesNotCallUnlistedHttpTokenEndpointByDefault() throws Exception {
    try (JwksMockServerHelper idp = JwksMockServerHelper.create("kafka-test-key")) {
      AtomicInteger tokenRequests = countTokenRequests(idp);
      String tokenUrl = idp.baseUri() + "/token";

      for (String handler : HANDLERS) {
        Throwable thrown =
            Assertions.assertThrows(
                RuntimeException.class, () -> initialize(oauthBearerConfig(handler, tokenUrl)));

        Assertions.assertTrue(
            messages(thrown).contains(OAUTHBEARER_ALLOWED_URLS_PROPERTY),
            handler + " must reject the token endpoint by default, got: " + messages(thrown));
      }
      Assertions.assertEquals(0, tokenRequests.get(), "No token request may reach the endpoint");
    }
  }

  @Test
  public void testInitializeReadsConfiguredTokenEndpoint() throws Exception {
    try (JwksMockServerHelper idp = JwksMockServerHelper.create("kafka-test-key")) {
      AtomicInteger tokenRequests = countTokenRequests(idp);
      String tokenUrl = idp.baseUri() + "/token";
      System.setProperty(OAUTHBEARER_ALLOWED_URLS_PROPERTY, tokenUrl);

      for (String handler : HANDLERS) {
        int before = tokenRequests.get();
        // The client fetches and validates the token while it is created, so success means that
        // the allowed endpoint was called. The mock server does not depend on java.io.tmpdir.
        Assertions.assertDoesNotThrow(
            () -> initialize(oauthBearerConfig(handler, tokenUrl)),
            handler + " must read the configured token endpoint");
        Assertions.assertTrue(
            tokenRequests.get() > before, handler + " must call the configured token endpoint");
      }
    }
  }

  @Test
  public void testInitializeRequiresExactTokenEndpointInAllowList() throws Exception {
    try (JwksMockServerHelper idp = JwksMockServerHelper.create("kafka-test-key")) {
      AtomicInteger tokenRequests = countTokenRequests(idp);
      String tokenUrl = idp.baseUri() + "/token";
      // Kafka compares the whole URL, so a prefix or a trailing slash does not match.
      String[] nearMisses = {idp.baseUri(), idp.baseUri() + "/", tokenUrl + "/"};

      for (String nearMiss : nearMisses) {
        System.setProperty(OAUTHBEARER_ALLOWED_URLS_PROPERTY, nearMiss);
        Throwable thrown =
            Assertions.assertThrows(
                RuntimeException.class, () -> initialize(oauthBearerConfig(HANDLER, tokenUrl)));

        Assertions.assertTrue(
            messages(thrown).contains(OAUTHBEARER_ALLOWED_URLS_PROPERTY),
            nearMiss + " must not allow " + tokenUrl + ", got: " + messages(thrown));
      }
      Assertions.assertEquals(0, tokenRequests.get(), "No token request may reach the endpoint");
    }
  }

  @Test
  public void testInitializeReadsTokenEndpointFromCommaSeparatedList() throws Exception {
    try (JwksMockServerHelper idp = JwksMockServerHelper.create("kafka-test-key")) {
      AtomicInteger tokenRequests = countTokenRequests(idp);
      String tokenUrl = idp.baseUri() + "/token";
      String otherUrl = "https://other.example.com/token";
      // A catalog must keep access to its endpoint wherever it sits in the list.
      String[] allowLists = {tokenUrl + "," + otherUrl, otherUrl + "," + tokenUrl};

      for (String allowList : allowLists) {
        System.setProperty(OAUTHBEARER_ALLOWED_URLS_PROPERTY, allowList);
        for (String handler : HANDLERS) {
          int before = tokenRequests.get();
          Assertions.assertDoesNotThrow(
              () -> initialize(oauthBearerConfig(handler, tokenUrl)),
              handler + " must read the endpoint from the list " + allowList);
          Assertions.assertTrue(
              tokenRequests.get() > before,
              handler + " must call the endpoint from the list " + allowList);
        }
      }
    }
  }

  /** Makes the mock token endpoint return a valid signed JWT and count the requests it gets. */
  private static AtomicInteger countTokenRequests(JwksMockServerHelper idp) {
    AtomicInteger requests = new AtomicInteger();
    idp.setTokenSupplier(
        () -> {
          requests.incrementAndGet();
          try {
            return idp.mintToken("gravitino-test", "kafka", Instant.now().plusSeconds(3600));
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
    return requests;
  }

  /** Writes an unsigned JWT in the form that Kafka's login validator accepts. */
  private Path writeToken() throws IOException {
    Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
    long expiresAt = Instant.now().plusSeconds(3600).getEpochSecond();
    String header = "{\"alg\":\"none\"}";
    String payload =
        "{\"sub\":\"gravitino-test\",\"iat\":" + (expiresAt - 3600) + ",\"exp\":" + expiresAt + "}";
    String token =
        encoder.encodeToString(header.getBytes(StandardCharsets.UTF_8))
            + "."
            + encoder.encodeToString(payload.getBytes(StandardCharsets.UTF_8))
            + "."
            + encoder.encodeToString("signature".getBytes(StandardCharsets.UTF_8));
    Path tokenFile = dir.resolve("token.jwt");
    Files.write(tokenFile, token.getBytes(StandardCharsets.UTF_8));
    return tokenFile;
  }

  private static Map<String, String> oauthBearerConfig(String handler, String tokenUrl) {
    return ImmutableMap.<String, String>builder()
        .put(BOOTSTRAP_SERVERS, "127.0.0.1:1")
        // The test connection id makes initialize skip the default schema, so no entity store is
        // needed.
        .put(ID_KEY, DUMMY_ID.toString())
        .put("gravitino.bypass.security.protocol", "SASL_PLAINTEXT")
        .put("gravitino.bypass.sasl.mechanism", "OAUTHBEARER")
        .put("gravitino.bypass.sasl.login.callback.handler.class", handler)
        .put(
            "gravitino.bypass.sasl.jaas.config",
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required"
                + " clientId=\"test-client\" clientSecret=\"test-secret\";")
        .put("gravitino.bypass.sasl.oauthbearer.token.endpoint.url", tokenUrl)
        .build();
  }

  private static void initialize(Map<String, String> config) {
    CatalogEntity entity =
        CatalogEntity.builder()
            .withId(new RandomIdGenerator().nextId())
            .withName("test_kafka_catalog_jvm_defaults")
            .withNamespace(Namespace.of("metalake"))
            .withType(MESSAGING)
            .withProvider("kafka")
            .withAuditInfo(
                AuditInfo.builder()
                    .withCreator("testKafkaUser")
                    .withCreateTime(Instant.now())
                    .build())
            .withProperties(config)
            .build();
    CatalogInfo info = entity.toCatalogInfo();
    try (KafkaCatalogOperations ops = new KafkaCatalogOperations(null, new RandomIdGenerator())) {
      ops.initialize(config, info, null);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String messages(Throwable thrown) {
    StringBuilder builder = new StringBuilder();
    for (Throwable t = thrown; t != null; t = t.getCause()) {
      builder.append(t.getClass().getSimpleName()).append(": ").append(t.getMessage()).append("; ");
    }
    return builder.toString();
  }
}
