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
package org.apache.gravitino.spark.connector.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.auth.AuthProperties;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.spark.SparkConf;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.stubbing.Answer;

/**
 * Verifies that GravitinoCatalogManager partitions its client and catalog caches by the identity
 * carried in the bearer token, and that no other auth type changes behaviour.
 */
public class TestGravitinoCatalogManager {

  private static final String CATALOG_NAME = "test_catalog";

  private ClientFactory clientFactory;

  @AfterEach
  void closeManager() {
    try {
      GravitinoCatalogManager.get().close();
    } catch (IllegalStateException e) {
      // The test closed the manager itself.
    }
  }

  @Test
  void testDifferentSubjectsDoNotShareCatalogCache() {
    SparkConf sparkConf = tokenConf();
    GravitinoCatalogManager manager = createManager(sparkConf);

    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, jwt("alice"));
    Catalog aliceCatalog = manager.getGravitinoCatalogInfo(CATALOG_NAME);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, jwt("bob"));
    Catalog bobCatalog = manager.getGravitinoCatalogInfo(CATALOG_NAME);

    assertEquals(2, clientFactory.clientCount());
    assertEquals(2, clientFactory.loadCount());
    assertNotSame(aliceCatalog, bobCatalog);
  }

  @Test
  void testSameSubjectSharesClientAndCatalogCache() {
    SparkConf sparkConf = tokenConf();
    GravitinoCatalogManager manager = createManager(sparkConf);

    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, jwt("alice", "first"));
    Catalog first = manager.getGravitinoCatalogInfo(CATALOG_NAME);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, jwt("alice", "second"));
    Catalog second = manager.getGravitinoCatalogInfo(CATALOG_NAME);

    assertEquals(1, clientFactory.clientCount());
    assertEquals(1, clientFactory.loadCount());
    assertSame(first, second);
  }

  @Test
  void testOpaqueTokensArePartitionedByTokenValue() {
    SparkConf sparkConf = tokenConf();
    GravitinoCatalogManager manager = createManager(sparkConf);

    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "opaque-token-one");
    manager.getGravitinoCatalogInfo(CATALOG_NAME);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "opaque-token-one");
    manager.getGravitinoCatalogInfo(CATALOG_NAME);

    assertEquals(1, clientFactory.clientCount());
    assertEquals(1, clientFactory.loadCount());

    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, "opaque-token-two");
    manager.getGravitinoCatalogInfo(CATALOG_NAME);

    assertEquals(2, clientFactory.clientCount());
    assertEquals(2, clientFactory.loadCount());
  }

  @Test
  void testSimpleAuthKeepsOneApplicationIdentity() {
    SparkConf sparkConf = new SparkConf(false);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, AuthProperties.SIMPLE_AUTH_TYPE);
    GravitinoCatalogManager manager = createManager(sparkConf);

    // Tokens are irrelevant outside token mode: both sessions must resolve to one identity.
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, jwt("alice"));
    Catalog first = manager.getGravitinoCatalogInfo(CATALOG_NAME);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, jwt("bob"));
    Catalog second = manager.getGravitinoCatalogInfo(CATALOG_NAME);

    assertEquals(1, clientFactory.clientCount());
    assertEquals(1, clientFactory.loadCount());
    assertSame(first, second);
  }

  @Test
  void testCatalogLoadFailureIncludesNameAndPreservesCause() {
    GravitinoCatalogManager manager = createManager(new SparkConf(false));
    GravitinoClient client = manager.getClient(manager.currentIdentity());
    RuntimeException cause = new RuntimeException("Gravitino server unreachable");
    when(client.loadCatalog(CATALOG_NAME)).thenThrow(cause);

    RuntimeException failure =
        assertThrows(RuntimeException.class, () -> manager.getGravitinoCatalogInfo(CATALOG_NAME));

    assertEquals("Failed to load catalog " + CATALOG_NAME, failure.getMessage());
    assertSame(cause, failure.getCause());
  }

  @Test
  void testCatalogDescriptorsAreNotStoredInCompleteCatalogCache() {
    SparkConf sparkConf = new SparkConf(false);
    GravitinoCatalogManager manager = createManager(sparkConf);
    Catalog relationalDescriptor = mock(Catalog.class);
    when(relationalDescriptor.name()).thenReturn(CATALOG_NAME);
    when(relationalDescriptor.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(relationalDescriptor.provider()).thenReturn("hive");
    when(relationalDescriptor.properties()).thenReturn(Map.of(Catalog.PROPERTY_IN_USE, "false"));
    Catalog filesetDescriptor = mock(Catalog.class);
    when(filesetDescriptor.name()).thenReturn("fileset_catalog");
    when(filesetDescriptor.type()).thenReturn(Catalog.Type.FILESET);
    clientFactory.catalogDescriptors = new Catalog[] {relationalDescriptor, filesetDescriptor};

    manager.loadRelationalCatalogs();

    verify(clientFactory.lastClient()).listCatalogsInfo(false);
    verify(clientFactory.lastClient(), never()).listCatalogsInfo();
    verify(clientFactory.lastClient(), never()).listCatalogsInfo(true);
    assertEquals(1, clientFactory.listCount());
    assertEquals(0, clientFactory.loadCount());
    assertEquals(1, manager.getCatalogs().size());
    assertSame(relationalDescriptor, manager.getCatalogs().get(CATALOG_NAME));
    assertEquals(
        Map.of(Catalog.PROPERTY_IN_USE, "false"),
        manager.getCatalogs().get(CATALOG_NAME).properties());

    Catalog loaded = manager.getGravitinoCatalogInfo(CATALOG_NAME);
    Catalog cached = manager.getGravitinoCatalogInfo(CATALOG_NAME);

    assertNotSame(relationalDescriptor, loaded);
    assertSame(loaded, cached);
    assertEquals(1, clientFactory.loadCount());
  }

  @Test
  void testRuntimeDiscoveryUsesEnabledRelationalDescriptors() {
    GravitinoCatalogManager manager = createManager(new SparkConf(false));
    Catalog enabled = catalogInfo("enabled", Catalog.Type.RELATIONAL, Map.of());
    Catalog disabled =
        catalogInfo("disabled", Catalog.Type.RELATIONAL, Map.of(Catalog.PROPERTY_IN_USE, "false"));
    Catalog fileset = catalogInfo("fileset", Catalog.Type.FILESET, Map.of());
    clientFactory.catalogDescriptors = new Catalog[] {enabled, disabled, fileset};
    manager.loadRelationalCatalogs();
    assertEquals(Map.of("enabled", enabled), manager.listEnabledCatalogs());
    manager.getGravitinoCatalogInfo("enabled");
    clientFactory.catalogDescriptors = new Catalog[] {disabled};
    assertTrue(manager.listEnabledCatalogs().isEmpty());
    clientFactory.catalogDescriptors = new Catalog[] {enabled};
    assertEquals(Map.of("enabled", enabled), manager.listEnabledCatalogs());
    manager.getGravitinoCatalogInfo("enabled");
    assertEquals(2, clientFactory.loadCount());
  }

  @Test
  void testCloseClosesEveryCachedClient() {
    SparkConf sparkConf = tokenConf();
    // With the removal listener run inline, the drain and the listener both try to close every
    // client before close() returns.
    GravitinoCatalogManager manager = createManager(sparkConf, Runnable::run);

    for (String user : new String[] {"alice", "bob", "carol"}) {
      sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, jwt(user));
      manager.getGravitinoCatalogInfo(CATALOG_NAME);
    }
    assertEquals(3, clientFactory.clientCount());

    manager.close();

    assertEquals(
        List.of(1, 1, 1),
        clientFactory.closeCounts(),
        "each cached client must be closed exactly once");
  }

  @Test
  void testClientCacheEvictsAndClosesEvictedClient() {
    SparkConf sparkConf = tokenConf();
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_CLIENT_CACHE_MAX_SIZE, "2");
    GravitinoCatalogManager manager = createManager(sparkConf);

    for (String user : new String[] {"alice", "bob", "carol"}) {
      sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, jwt(user));
      manager.getGravitinoCatalogInfo(CATALOG_NAME);
    }

    assertEquals(3, clientFactory.clientCount());
    // Caffeine evicts and dispatches the removal listener asynchronously, and a read keeps the
    // cache draining its buffers while we wait.
    assertTrue(
        await(
            () -> {
              manager.getGravitinoCatalogInfo(CATALOG_NAME);
              return clientFactory.closedCount() >= 1;
            }),
        "Exceeding the client cache size should evict and close a client");
  }

  @Test
  void testCatalogCacheEntryExpires() throws InterruptedException {
    SparkConf sparkConf = tokenConf();
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_CATALOG_CACHE_TTL_SEC, "1");
    GravitinoCatalogManager manager = createManager(sparkConf);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE, jwt("alice"));

    manager.getGravitinoCatalogInfo(CATALOG_NAME);
    assertEquals(1, clientFactory.loadCount());

    Thread.sleep(1500);
    manager.getGravitinoCatalogInfo(CATALOG_NAME);

    assertEquals(2, clientFactory.loadCount(), "A stale catalog entry must be reloaded");
    // The client is cached independently of the catalog entry.
    assertEquals(1, clientFactory.clientCount());
  }

  @Test
  void testRefreshCatalogBypassesCacheAndReplacesCachedValue() {
    GravitinoCatalogManager manager = createManager(new SparkConf(false));

    Catalog cached = manager.getGravitinoCatalogInfo(CATALOG_NAME);
    Catalog refreshed =
        manager.refreshGravitinoCatalogInfo(manager.currentIdentity(), CATALOG_NAME);

    assertNotSame(cached, refreshed);
    assertSame(refreshed, manager.getGravitinoCatalogInfo(CATALOG_NAME));
    assertEquals(2, clientFactory.loadCount());
  }

  @Test
  void testIcebergRestUriIsCachedAfterSuccessfulDiscovery() {
    AtomicInteger discoveryCalls = new AtomicInteger();
    GravitinoCatalogManager manager =
        createManagerWithIcebergRestUri(
            invocation -> {
              discoveryCalls.incrementAndGet();
              return Optional.of("http://irc:9001/iceberg");
            });

    Optional<String> first = manager.getIcebergRestUri();
    Optional<String> second = manager.getIcebergRestUri();

    assertEquals(Optional.of("http://irc:9001/iceberg"), first);
    assertSame(first, second, "A cached discovery result must not be recomputed");
    assertEquals(1, discoveryCalls.get());
  }

  @Test
  void testNoIcebergRestUriDiscoveredIsAlsoCached() {
    AtomicInteger discoveryCalls = new AtomicInteger();
    GravitinoCatalogManager manager =
        createManagerWithIcebergRestUri(
            invocation -> {
              discoveryCalls.incrementAndGet();
              return Optional.empty();
            });

    manager.getIcebergRestUri();
    manager.getIcebergRestUri();

    assertEquals(1, discoveryCalls.get(), "A negative discovery result must be cached too");
  }

  @Test
  void testIcebergRestUriDiscoveryFailurePropagatesAndIsNotCached() {
    AtomicInteger discoveryCalls = new AtomicInteger();
    GravitinoCatalogManager manager =
        createManagerWithIcebergRestUri(
            invocation -> {
              if (discoveryCalls.incrementAndGet() == 1) {
                throw new RuntimeException("Gravitino server unreachable");
              }
              return Optional.of("http://irc:9001/iceberg");
            });

    assertThrows(RuntimeException.class, manager::getIcebergRestUri);
    Optional<String> second = manager.getIcebergRestUri();

    assertEquals(Optional.of("http://irc:9001/iceberg"), second);
    assertEquals(2, discoveryCalls.get(), "A failed discovery must be retried on the next call");
  }

  private static Catalog catalogInfo(
      String name, Catalog.Type type, Map<String, String> properties) {
    Catalog catalog = mock(Catalog.class);
    when(catalog.name()).thenReturn(name);
    when(catalog.type()).thenReturn(type);
    when(catalog.properties()).thenReturn(properties);
    return catalog;
  }

  private GravitinoCatalogManager createManagerWithIcebergRestUri(Answer<Optional<String>> answer) {
    SparkConf sparkConf = new SparkConf(false);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_METALAKE, "test_metalake");
    GravitinoClient client = mock(GravitinoClient.class);
    when(client.icebergRestServiceUri(anyString())).thenAnswer(answer);
    return GravitinoCatalogManager.create(sparkConf, "spark-user", identity -> client);
  }

  private GravitinoCatalogManager createManager(SparkConf sparkConf) {
    clientFactory = new ClientFactory();
    return GravitinoCatalogManager.create(sparkConf, "spark-user", clientFactory);
  }

  private GravitinoCatalogManager createManager(SparkConf sparkConf, Executor cacheExecutor) {
    clientFactory = new ClientFactory();
    return GravitinoCatalogManager.create(sparkConf, "spark-user", clientFactory, cacheExecutor);
  }

  private static SparkConf tokenConf() {
    SparkConf sparkConf = new SparkConf(false);
    sparkConf.set(GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, AuthProperties.TOKEN_AUTH_TYPE);
    return sparkConf;
  }

  /** Builds an unsigned three part JWT. Nothing verifies it, so no signing key is needed. */
  private static String jwt(String subject) {
    return jwt(subject, "unused");
  }

  private static String jwt(String subject, String jwtId) {
    return base64Url("{\"alg\":\"none\",\"typ\":\"JWT\"}")
        + "."
        + base64Url(String.format("{\"sub\":\"%s\",\"jti\":\"%s\"}", subject, jwtId))
        + ".signature";
  }

  private static String base64Url(String value) {
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(value.getBytes(StandardCharsets.UTF_8));
  }

  private static boolean await(BooleanSupplier condition) {
    for (int i = 0; i < 100; i++) {
      if (condition.getAsBoolean()) {
        return true;
      }
      try {
        Thread.sleep(50);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }
    }
    return condition.getAsBoolean();
  }

  /** Hands out a distinct mock client per identity and counts what the manager asks of it. */
  private static class ClientFactory implements Function<GravitinoIdentity, GravitinoClient> {

    private final List<AtomicInteger> closeCounts = new ArrayList<>();
    private final AtomicInteger clients = new AtomicInteger();
    private final AtomicInteger loads = new AtomicInteger();
    private final AtomicInteger lists = new AtomicInteger();
    private Catalog[] catalogDescriptors = new Catalog[0];
    private GravitinoClient lastClient;

    @Override
    public GravitinoClient apply(GravitinoIdentity identity) {
      clients.incrementAndGet();
      GravitinoClient client = mock(GravitinoClient.class);
      lastClient = client;
      when(client.listCatalogsInfo(false))
          .thenAnswer(
              invocation -> {
                lists.incrementAndGet();
                return catalogDescriptors;
              });
      when(client.loadCatalog(anyString()))
          .thenAnswer(
              invocation -> {
                loads.incrementAndGet();
                Catalog catalog = mock(Catalog.class);
                when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
                when(catalog.name()).thenReturn(invocation.getArgument(0));
                return catalog;
              });
      AtomicInteger closes = new AtomicInteger();
      synchronized (closeCounts) {
        closeCounts.add(closes);
      }
      doAnswer(
              invocation -> {
                closes.incrementAndGet();
                return null;
              })
          .when(client)
          .close();
      return client;
    }

    int clientCount() {
      return clients.get();
    }

    int loadCount() {
      return loads.get();
    }

    int listCount() {
      return lists.get();
    }

    GravitinoClient lastClient() {
      return lastClient;
    }

    int closedCount() {
      synchronized (closeCounts) {
        return (int) closeCounts.stream().filter(closes -> closes.get() > 0).count();
      }
    }

    List<Integer> closeCounts() {
      synchronized (closeCounts) {
        return closeCounts.stream().map(AtomicInteger::get).collect(Collectors.toList());
      }
    }
  }
}
