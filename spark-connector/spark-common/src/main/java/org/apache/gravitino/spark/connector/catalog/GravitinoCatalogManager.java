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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.auth.AuthProperties;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.spark.connector.ConnectorConstants;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.gravitino.spark.connector.plugin.GravitinoDriverPlugin;
import org.apache.spark.SparkConf;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * GravitinoCatalogManager is used to retrieve catalogs from Apache Gravitino server.
 *
 * <p>The manager itself stays a JVM-wide singleton, but the clients inside it are cached per {@link
 * GravitinoIdentity} so that a shared Spark driver does not serve one user's catalog metadata to
 * another. Every auth type other than {@code token} resolves to a single application-wide identity,
 * which keeps those deployments behaving exactly as before.
 */
public class GravitinoCatalogManager {
  private static final Logger LOG = LoggerFactory.getLogger(GravitinoCatalogManager.class);
  private static GravitinoCatalogManager gravitinoCatalogManager;

  private volatile boolean isClosed = false;
  private final SparkConf sparkConf;
  private final String authType;
  private final List<String> principalFields;
  private final Function<GravitinoIdentity, GravitinoClient> clientBuilder;
  private final Cache<GravitinoIdentity, CachedClient> clients;
  private final Cache<String, CachedCatalog> gravitinoCatalogs;
  private volatile Map<String, Catalog> applicationCatalogs = ImmutableMap.of();

  // Resolved lazily on first access and cached for the life of this manager; Spark catalogs are
  // initialized once, so there is no refresh path if the Iceberg REST endpoint changes later.
  private volatile Optional<String> icebergRestUri;

  private GravitinoCatalogManager(
      SparkConf sparkConf,
      Function<GravitinoIdentity, GravitinoClient> clientBuilder,
      Ticker ticker,
      Executor cacheExecutor) {
    this.sparkConf = sparkConf;
    this.clientBuilder = clientBuilder;
    this.authType =
        sparkConf.get(GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, AuthProperties.SIMPLE_AUTH_TYPE);
    this.principalFields =
        Arrays.stream(
                sparkConf
                    .get(
                        GravitinoSparkConfig.GRAVITINO_TOKEN_PRINCIPAL_FIELDS,
                        GravitinoSparkConfig.GRAVITINO_TOKEN_PRINCIPAL_FIELDS_DEFAULT)
                    .split(ConnectorConstants.COMMA))
            .map(String::trim)
            .filter(field -> !field.isEmpty())
            .collect(ImmutableList.toImmutableList());
    this.clients =
        Caffeine.newBuilder()
            .ticker(ticker)
            .maximumSize(
                sparkConf.getInt(
                    GravitinoSparkConfig.GRAVITINO_CLIENT_CACHE_MAX_SIZE,
                    GravitinoSparkConfig.GRAVITINO_CLIENT_CACHE_MAX_SIZE_DEFAULT))
            .expireAfterAccess(
                Duration.ofSeconds(
                    sparkConf.getLong(
                        GravitinoSparkConfig.GRAVITINO_CLIENT_CACHE_TTL_SEC,
                        GravitinoSparkConfig.GRAVITINO_CLIENT_CACHE_TTL_SEC_DEFAULT)))
            .executor(cacheExecutor)
            // A removed client still owns an HTTP connection pool, so every removal closes it.
            // CachedClient#close is a no-op if the drain in close() got there first.
            .<GravitinoIdentity, CachedClient>removalListener(
                (identity, client, cause) -> closeClient(identity, client))
            .build();
    this.gravitinoCatalogs =
        Caffeine.newBuilder()
            .ticker(ticker)
            // A permission revoked in Gravitino must eventually stop being served from cache.
            .expireAfterWrite(
                Duration.ofSeconds(
                    sparkConf.getLong(
                        GravitinoSparkConfig.GRAVITINO_CATALOG_CACHE_TTL_SEC,
                        GravitinoSparkConfig.GRAVITINO_CATALOG_CACHE_TTL_SEC_DEFAULT)))
            .build();
  }

  /**
   * Creates the singleton GravitinoCatalogManager.
   *
   * @param sparkConf the application Spark configuration, used to read the cache settings and, in
   *     {@code token} mode, to resolve the bearer token of the current request
   * @param applicationUser the user the Spark application runs as, recorded for diagnostics only
   *     and never used to derive an identity
   * @param clientBuilder builds a Gravitino client for a given identity
   * @return the created GravitinoCatalogManager
   */
  public static GravitinoCatalogManager create(
      SparkConf sparkConf,
      String applicationUser,
      Function<GravitinoIdentity, GravitinoClient> clientBuilder) {
    return create(sparkConf, applicationUser, clientBuilder, Ticker.systemTicker());
  }

  @VisibleForTesting
  static GravitinoCatalogManager create(
      SparkConf sparkConf,
      String applicationUser,
      Function<GravitinoIdentity, GravitinoClient> clientBuilder,
      Ticker ticker) {
    return create(sparkConf, applicationUser, clientBuilder, ticker, ForkJoinPool.commonPool());
  }

  /**
   * Creates the singleton GravitinoCatalogManager with an explicit executor for the client cache's
   * removal listener, so a test can observe the close-once contract without a background pool.
   *
   * @param sparkConf the application Spark configuration
   * @param applicationUser the user the Spark application runs as, recorded for diagnostics only
   * @param clientBuilder builds a Gravitino client for a given identity
   * @param cacheExecutor the executor for the client cache's asynchronous work
   * @return the created GravitinoCatalogManager
   */
  @VisibleForTesting
  static GravitinoCatalogManager create(
      SparkConf sparkConf,
      String applicationUser,
      Function<GravitinoIdentity, GravitinoClient> clientBuilder,
      Executor cacheExecutor) {
    return create(sparkConf, applicationUser, clientBuilder, Ticker.systemTicker(), cacheExecutor);
  }

  private static GravitinoCatalogManager create(
      SparkConf sparkConf,
      String applicationUser,
      Function<GravitinoIdentity, GravitinoClient> clientBuilder,
      Ticker ticker,
      Executor cacheExecutor) {
    Preconditions.checkState(
        gravitinoCatalogManager == null, "Should not create duplicate GravitinoCatalogManager");
    gravitinoCatalogManager =
        new GravitinoCatalogManager(sparkConf, clientBuilder, ticker, cacheExecutor);
    LOG.info(
        "Created GravitinoCatalogManager for Spark user {} with auth type {}.",
        applicationUser,
        gravitinoCatalogManager.authType);
    return gravitinoCatalogManager;
  }

  public static GravitinoCatalogManager get() {
    Preconditions.checkState(
        gravitinoCatalogManager != null, "GravitinoCatalogManager has not created yet");
    Preconditions.checkState(
        !gravitinoCatalogManager.isClosed, "GravitinoCatalogManager is already closed");
    return gravitinoCatalogManager;
  }

  public void close() {
    Preconditions.checkState(!isClosed, "Gravitino Catalog is already closed");
    isClosed = true;
    // The removal listener runs on cacheExecutor and may finish after close() returns, so close
    // clients here. asMap() skips expired entries not yet evicted; the listener closes those.
    clients.asMap().forEach(GravitinoCatalogManager::closeClient);
    clients.invalidateAll();
    gravitinoCatalogs.invalidateAll();
    applicationCatalogs = ImmutableMap.of();
    gravitinoCatalogManager = null;
  }

  public Catalog getGravitinoCatalogInfo(String name) {
    try {
      return getGravitinoCatalogInfo(currentIdentity(), name);
    } catch (Exception e) {
      LOG.error(String.format("Load catalog %s failed", name), e);
      throw new RuntimeException(String.format("Failed to load catalog %s", name), e);
    }
  }

  /**
   * Returns the catalog for the given identity, loaded through that identity's current client.
   *
   * <p>Spark catalogs call this before every Gravitino request instead of keeping the returned
   * catalog: the lookup resets the idle timer of the client's cache entry, and a catalog loaded
   * through a client that has since been evicted and closed is loaded again through the current
   * one.
   *
   * <p>Gravitino exceptions are thrown as is, so callers can still tell them apart.
   *
   * @param identity the identity the catalog is loaded for
   * @param name the catalog name
   * @return the catalog, bound to the identity's current client
   */
  Catalog getGravitinoCatalogInfo(GravitinoIdentity identity, String name) {
    // Spark catalogs keep a reference to this manager, so fail instead of building a new client.
    Preconditions.checkState(!isClosed, "GravitinoCatalogManager is already closed");
    GravitinoClient client = getClient(identity);
    String key = cacheKey(identity, name);
    CachedCatalog cached =
        gravitinoCatalogs.get(
            key, k -> new CachedCatalog(client, loadCatalog(client, identity, name)));
    if (cached.client != client) {
      // Reload once per key: a caller that waited for another one's reload reuses its result.
      cached =
          gravitinoCatalogs
              .asMap()
              .compute(
                  key,
                  (k, current) ->
                      current != null && current.client == client
                          ? current
                          : new CachedCatalog(client, loadCatalog(client, identity, name)));
    }
    return cached.catalog;
  }

  /**
   * Loads the current catalog metadata from Gravitino and replaces the cached value.
   *
   * <p>Connectors whose source clients keep connection settings after initialization use this
   * method to detect an unsafe catalog change before accessing the source.
   *
   * @param identity the identity used to load the catalog
   * @param name the catalog name
   * @return the freshly loaded catalog
   */
  Catalog refreshGravitinoCatalogInfo(GravitinoIdentity identity, String name) {
    Preconditions.checkState(!isClosed, "GravitinoCatalogManager is already closed");
    GravitinoClient client = getClient(identity);
    Catalog catalog = loadCatalog(client, identity, name);
    gravitinoCatalogs.put(cacheKey(identity, name), new CachedCatalog(client, catalog));
    return catalog;
  }

  /**
   * Loads the relational catalogs visible to the application identity. This runs at driver init,
   * before any Spark session exists, so it never consults session state.
   */
  public void loadRelationalCatalogs() {
    GravitinoIdentity identity = applicationIdentity();
    GravitinoClient client = getClient(identity);
    Catalog[] catalogs = client.listCatalogsInfo(false);
    Map<String, Catalog> relationalCatalogs =
        Arrays.stream(catalogs)
            .filter(catalog -> Catalog.Type.RELATIONAL.equals(catalog.type()))
            .collect(
                Collectors.toMap(Catalog::name, catalog -> catalog, (first, second) -> second));
    this.applicationCatalogs = ImmutableMap.copyOf(relationalCatalogs);
  }

  /**
   * Returns lightweight descriptors loaded by {@link #loadRelationalCatalogs()} for the catalogs
   * the application identity can see. These descriptors retain only the {@code in-use} property;
   * complete catalog information is loaded through {@link #getGravitinoCatalogInfo(String)} on
   * first use.
   *
   * @return the lightweight catalog descriptors registered at driver startup, keyed by catalog name
   */
  public Map<String, Catalog> getCatalogs() {
    return applicationCatalogs;
  }

  /**
   * Loads enabled relational catalogs using the current caller's credentials.
   *
   * <p>Discovery deliberately bypasses the metadata cache so disabling a catalog or revoking a
   * privilege takes effect on the next discovery operation.
   *
   * @return enabled catalogs visible to the caller, keyed by name
   */
  public Map<String, Catalog> listEnabledCatalogs() {
    return listEnabledCatalogs(applicationCatalogs.keySet());
  }

  Map<String, Catalog> listEnabledCatalogs(Set<String> managedNames) {
    GravitinoIdentity identity = currentIdentity();
    Map<String, Catalog> visible =
        Arrays.stream(getClient(identity).listCatalogsInfo(false))
            .filter(catalog -> Catalog.Type.RELATIONAL.equals(catalog.type()))
            .filter(GravitinoCatalogManager::isEnabled)
            .collect(Collectors.toMap(Catalog::name, Function.identity()));
    // A session may change tokens between initialization and eviction. Discard stale handles
    // for the missing catalogs regardless of which identity observed their disappearance.
    if (!visible.keySet().containsAll(managedNames)) {
      gravitinoCatalogs
          .asMap()
          .values()
          .removeIf(
              cached -> {
                String name = cached.catalog.name();
                return managedNames.contains(name) && !visible.containsKey(name);
              });
    }
    return visible;
  }

  /**
   * Resolves the identity of the caller. Outside {@code token} mode this is the application
   * identity and no session state is consulted at all. In {@code token} mode the bearer token is
   * read exactly as the request-time provider reads it, active session configuration first and
   * application configuration second, and the identity is derived from that token alone.
   *
   * @return the identity of the current caller
   */
  GravitinoIdentity currentIdentity() {
    if (!AuthProperties.isToken(authType)) {
      return applicationIdentity();
    }
    return GravitinoIdentity.fromToken(
        GravitinoDriverPlugin.resolveToken(sparkConf), principalFields);
  }

  @VisibleForTesting
  GravitinoClient getClient(GravitinoIdentity identity) {
    return clients.get(identity, id -> new CachedClient(clientBuilder.apply(id))).client();
  }

  private GravitinoIdentity applicationIdentity() {
    return GravitinoIdentity.application(authType);
  }

  /**
   * Resolves the Gravitino Iceberg REST server endpoint for this manager's metalake, if the server
   * exposes one. The lookup is performed once and a successful response, including a response with
   * no endpoint, is cached for the lifetime of this manager. Request failures are propagated.
   *
   * @return the discovered Iceberg REST endpoint, or empty if none is available
   */
  public Optional<String> getIcebergRestUri() {
    if (icebergRestUri == null) {
      synchronized (this) {
        if (icebergRestUri == null) {
          icebergRestUri = resolveIcebergRestUri();
        }
      }
    }
    return icebergRestUri;
  }

  private Optional<String> resolveIcebergRestUri() {
    String metalakeName = sparkConf.get(GravitinoSparkConfig.GRAVITINO_METALAKE);
    return getClient(applicationIdentity()).icebergRestServiceUri(metalakeName);
  }

  private static Catalog loadCatalog(
      GravitinoClient client, GravitinoIdentity identity, String catalogName) {
    Catalog catalog = client.loadCatalog(catalogName);
    Preconditions.checkArgument(
        Catalog.Type.RELATIONAL.equals(catalog.type()), "Only support relational catalog");
    Preconditions.checkState(isEnabled(catalog), "Catalog is disabled: %s", catalogName);
    LOG.debug("Load catalog {} from Gravitino successfully for {}.", catalogName, identity);
    return catalog;
  }

  private static boolean isEnabled(Catalog catalog) {
    Map<String, String> properties = catalog.properties();
    return properties == null || !"false".equalsIgnoreCase(properties.get(Catalog.PROPERTY_IN_USE));
  }

  private static String cacheKey(GravitinoIdentity identity, String catalogName) {
    return identity.key() + ":" + catalogName;
  }

  private static void closeClient(GravitinoIdentity identity, CachedClient client) {
    if (client == null) {
      return;
    }
    try {
      client.close();
    } catch (Exception e) {
      LOG.warn("Failed to close the Gravitino client of {}.", identity, e);
    }
  }

  /**
   * Holds a cached client so that the shutdown drain and the removal listener can both try to close
   * it while the underlying client is closed at most once.
   */
  private static class CachedClient {
    private final GravitinoClient client;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private CachedClient(GravitinoClient client) {
      this.client = client;
    }

    private GravitinoClient client() {
      return client;
    }

    private void close() {
      if (closed.compareAndSet(false, true)) {
        client.close();
      }
    }
  }

  /** A catalog together with the client it was loaded through, which serves its requests. */
  private static final class CachedCatalog {
    private final GravitinoClient client;
    private final Catalog catalog;

    private CachedCatalog(GravitinoClient client, Catalog catalog) {
      this.client = client;
      this.catalog = catalog;
    }
  }
}
