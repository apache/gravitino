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
package org.apache.gravitino.paimon.service;

import java.io.Closeable;
import java.io.IOException;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import javax.annotation.Nullable;
import javax.ws.rs.ClientErrorException;
import javax.ws.rs.core.Response;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NotInUseException;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.paimon.PaimonConfig;
import org.apache.gravitino.paimon.common.PaimonCatalogOptions;
import org.apache.gravitino.paimon.common.PaimonCatalogWrapper;
import org.apache.gravitino.paimon.service.provider.PaimonConfigProvider;
import org.apache.gravitino.paimon.service.provider.PaimonConfigProvider.CatalogConfig;
import org.apache.gravitino.paimon.service.provider.PaimonConfigProviderFactory;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.RESTApi;
import org.apache.paimon.rest.exceptions.NoSuchResourceException;
import org.apache.paimon.rest.exceptions.ServiceUnavailableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves catalog configurations and shares backend catalogs across requests. Active requests
 * retain their backend until they finish, including during service shutdown.
 */
public class PaimonCatalogWrapperManager implements Closeable {

  private static final Logger LOG = LoggerFactory.getLogger(PaimonCatalogWrapperManager.class);

  /** Name of the catalog served when the client omits the prefix or warehouse. */
  public static final String DEFAULT_CATALOG_NAME = "default_catalog";

  private final PaimonConfigProvider configProvider;
  private final Clock clock;
  private final long cacheTtlMillis;
  @Nullable private final ScheduledExecutorService cleaner;
  private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
  private boolean closed;
  // The future identifies one generation, including the interval before the backend is ready.
  private final ConcurrentMap<CatalogKey, CompletableFuture<ManagedCatalog>> catalogs =
      new ConcurrentHashMap<>();

  /**
   * Creates the manager with the provider selected by the service configuration.
   *
   * @param config the service configuration
   */
  public PaimonCatalogWrapperManager(PaimonConfig config) {
    this(config, false);
  }

  /**
   * Creates a manager for the deployment mode.
   *
   * @param config service options
   * @param auxiliary whether the service runs inside Gravitino
   */
  public PaimonCatalogWrapperManager(PaimonConfig config, boolean auxiliary) {
    this(
        PaimonConfigProviderFactory.create(config.getAllConfig(), auxiliary),
        Clock.systemUTC(),
        Long.parseLong(config.getAllConfig().getOrDefault("catalog-cache-ttl-ms", "30000")));
  }

  PaimonCatalogWrapperManager(PaimonConfigProvider configProvider) {
    this(configProvider, Clock.systemUTC(), 30000);
  }

  PaimonCatalogWrapperManager(
      PaimonConfigProvider configProvider, Clock clock, long cacheTtlMillis) {
    if (cacheTtlMillis <= 0) {
      throw new IllegalArgumentException("catalog-cache-ttl-ms must be positive");
    }
    this.configProvider = configProvider;
    this.clock = clock;
    this.cacheTtlMillis = cacheTtlMillis;
    configProvider.addInvalidationListener(this::invalidate);
    if (configProvider.getMetalakeName().isPresent()) {
      cleaner =
          Executors.newSingleThreadScheduledExecutor(
              task -> {
                Thread thread = new Thread(task, "paimon-rest-catalog-cleaner");
                thread.setDaemon(true);
                return thread;
              });
      long interval = Math.min(cacheTtlMillis, TimeUnit.MINUTES.toMillis(1));
      cleaner.scheduleWithFixedDelay(
          this::cleanUpExpiredCatalogs, interval, interval, TimeUnit.MILLISECONDS);
    } else {
      cleaner = null;
    }
  }

  /**
   * Acquires the exact requested catalog. The caller must release it after using the backend.
   *
   * @param catalogName the catalog name from the request prefix or warehouse
   * @return the catalog lease
   */
  public CatalogLease acquire(String catalogName) {
    lifecycle.readLock().lock();
    try {
      if (closed) {
        throw new IllegalStateException("Paimon catalog manager is closed");
      }
      CatalogKey key =
          new CatalogKey(
              catalogName,
              configProvider.getMetalakeName().isPresent()
                  ? PrincipalUtils.getCurrentUserName()
                  : "");
      while (true) {
        boolean loadedHere = false;
        CompletableFuture<ManagedCatalog> entry = catalogs.get(key);
        if (entry == null) {
          CompletableFuture<ManagedCatalog> loading = new CompletableFuture<>();
          entry = catalogs.putIfAbsent(key, loading);
          if (entry == null) {
            entry = loading;
            // Publish the placeholder before calling Gravitino or STS. No map lock is held
            // during IO, and invalidation can detach an in-flight load immediately.
            try {
              ManagedCatalog loaded = loadCatalog(catalogName);
              if (!loading.complete(loaded)) {
                loaded.retire();
                continue;
              }
              loadedHere = true;
            } catch (RuntimeException | Error failure) {
              if (!catalogs.remove(key, loading) && failure instanceof RuntimeException) {
                // The failed lookup belonged to a catalog that was invalidated during IO.
                continue;
              }
              loading.completeExceptionally(failure);
              throw failure;
            }
          }
        }
        ManagedCatalog current = awaitCatalog(entry);
        if (current == null) {
          continue;
        }
        // The loading request checked availability before resolving credentials. Cache hits
        // and waiters must not rely on a previous request's check for the duration of the TTL.
        if (!loadedHere) {
          try {
            configProvider.checkCatalogInUse(catalogName);
          } catch (NoSuchResourceException | NotInUseException e) {
            retire(key, entry);
            throw e;
          }
        }
        if (clock.millis() >= current.refreshAtMillis) {
          retire(key, entry);
        } else if (current.tryRetain()) {
          CompletableFuture<ManagedCatalog> retained = entry;
          if (catalogs.get(key) == retained) {
            return new CatalogLease(current, () -> retire(key, retained));
          }
          current.release();
        }
      }
    } finally {
      lifecycle.readLock().unlock();
    }
  }

  /**
   * Invalidates every caller's cached configuration for a changed or deleted catalog.
   *
   * @param catalogName the registered catalog name
   */
  public void invalidate(String catalogName) {
    lifecycle.readLock().lock();
    try {
      catalogs.forEach(
          (key, entry) -> {
            if (key.name.equals(catalogName)) {
              retire(key, entry);
            }
          });
    } finally {
      lifecycle.readLock().unlock();
    }
  }

  /**
   * Retires the cached catalogs and closes the configuration provider.
   *
   * @throws IOException if the configuration provider fails to close
   */
  @Override
  public void close() throws IOException {
    lifecycle.writeLock().lock();
    try {
      if (closed) {
        return;
      }
      closed = true;
      if (cleaner != null) {
        cleaner.shutdownNow();
      }
      catalogs.forEach(this::retire);
    } finally {
      lifecycle.writeLock().unlock();
    }
    configProvider.close();
  }

  /** Retires idle dynamic backends as their fixed lifetime or credential refresh time elapses. */
  void cleanUpExpiredCatalogs() {
    lifecycle.readLock().lock();
    try {
      if (closed) {
        return;
      }
      long now = clock.millis();
      catalogs.forEach(
          (key, entry) -> {
            if (!entry.isDone() || entry.isCompletedExceptionally()) {
              return;
            }
            ManagedCatalog current = entry.join();
            if (current != null && now >= current.refreshAtMillis) {
              retire(key, entry);
            }
          });
    } finally {
      lifecycle.readLock().unlock();
    }
  }

  private void retire(CatalogKey key, CompletableFuture<ManagedCatalog> entry) {
    // A null result wakes waiters immediately so they can retry the current registration.
    // A loader that loses this race closes its own backend when it finishes.
    if (catalogs.remove(key, entry) && !entry.complete(null)) {
      entry.thenAccept(ManagedCatalog::retire);
    }
  }

  @Nullable
  private static ManagedCatalog awaitCatalog(CompletableFuture<ManagedCatalog> entry) {
    try {
      return entry.join();
    } catch (CompletionException failure) {
      // Waiters must observe the same REST exception (including 404/403) as the loader.
      Throwable cause = failure.getCause();
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw failure;
    }
  }

  private ManagedCatalog loadCatalog(String name) {
    CatalogConfig config =
        configProvider
            .getCatalogConfig(name)
            .orElseThrow(
                () -> new NoSuchResourceException("catalog", name, "Catalog does not exist."));
    Options options = PaimonCatalogOptions.fromProperties(config.properties());
    boolean dataTokens = options.getBoolean("data-token.enabled", false);
    if (dataTokens
        && config.expiresAtMillis() == 0
        && (options.containsKey("s3.session-token")
            || options.containsKey("fs.oss.securityToken"))) {
      throw new IllegalArgumentException(
          "Static data-token catalogs require long-lived storage keys. Temporary S3/OSS session "
              + "credentials require a provider that supplies their actual expiry and refreshes them.");
    }
    long now = clock.millis();
    long expiry = config.expiresAtMillis();
    long safetyWindow =
        TimeUnit.MINUTES.toMillis(1) + (dataTokens ? RESTApi.TOKEN_EXPIRATION_SAFE_TIME_MILLIS : 0);
    if (expiry != 0 && expiry - now <= safetyWindow) {
      throw insufficientCredentialLifetime();
    }
    boolean dynamic = configProvider.getMetalakeName().isPresent();
    PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper(name, options);
    // A slow open may consume the remaining credential lifetime. Reject this load before
    // publishing an immediately expired entry that would force acquire() to retry.
    long openedAt = clock.millis();
    if (expiry != 0 && expiry - openedAt <= safetyWindow) {
      try {
        wrapper.close();
      } catch (Exception e) {
        LOG.warn("Failed to close Paimon catalog {} with expired credentials", name, e);
      }
      throw insufficientCredentialLifetime();
    }
    long refreshAt = dynamic ? openedAt + cacheTtlMillis : Long.MAX_VALUE;
    if (expiry != 0) {
      refreshAt = Math.min(refreshAt, expiry - safetyWindow);
    }
    return new ManagedCatalog(wrapper, expiry, refreshAt, config.registration());
  }

  private static ServiceUnavailableException insufficientCredentialLifetime() {
    return new ServiceUnavailableException(
        "Paimon catalog credentials have insufficient remaining lifetime. Configure "
            + "s3-token-expire-in-secs / oss-token-expire-in-secs well above 3600 seconds "
            + "and allow headroom for the Gravitino credential cache.");
  }

  /** Keeps the resolved backend available during a request. */
  public static final class CatalogLease implements Closeable {
    private final ManagedCatalog catalog;
    private final Runnable retireEntry;
    private final AtomicBoolean closed = new AtomicBoolean();

    private CatalogLease(ManagedCatalog catalog, Runnable retireEntry) {
      this.retireEntry = retireEntry;
      this.catalog = catalog;
    }

    /**
     * @return the resolved backend catalog
     */
    public PaimonCatalogWrapper wrapper() {
      return catalog.wrapper;
    }

    /**
     * @return the actual storage credential expiry, or zero for long-lived keys
     */
    public long expiresAtMillis() {
      return catalog.expiresAtMillis;
    }

    // Called under the Gravitino tree lock, before native writes or metadata imports. Cache
    // removal notifications are asynchronous, so a live lease alone cannot establish freshness.
    void requireCurrentRegistration() {
      CatalogEntity expected = Objects.requireNonNull(catalog.registration);
      try {
        boolean current =
            GravitinoEnv.getInstance()
                .catalogManager()
                .doWithCatalog(
                    expected.nameIdentifier(),
                    actual -> {
                      actual.checkMetalakeAndCatalogInUse();
                      return expected.equals(actual.entity());
                    });
        if (!current) {
          retireEntry.run();
          throw new ClientErrorException(
              "Catalog changed during the request. Reload the catalog before writing.",
              Response.Status.CONFLICT);
        }
      } catch (NotInUseException e) {
        retireEntry.run();
        throw e;
      } catch (NoSuchCatalogException e) {
        retireEntry.run();
        throw new NoSuchResourceException("catalog", expected.name(), "Catalog does not exist.");
      }
    }

    /** Releases the request's reference to the backend. */
    @Override
    public void close() {
      if (closed.compareAndSet(false, true)) {
        catalog.release();
      }
    }
  }

  private static final class CatalogKey {
    private final String name;
    private final String principal;

    private CatalogKey(String name, String principal) {
      this.name = name;
      this.principal = principal;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof CatalogKey)) {
        return false;
      }
      CatalogKey key = (CatalogKey) other;
      return name.equals(key.name) && principal.equals(key.principal);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name, principal);
    }
  }

  private static final class ManagedCatalog {
    private final PaimonCatalogWrapper wrapper;
    private final long expiresAtMillis;
    private final long refreshAtMillis;
    @Nullable private final CatalogEntity registration;
    private int references;
    private boolean backendClosed;
    private boolean retired;

    private ManagedCatalog(
        PaimonCatalogWrapper wrapper,
        long expiresAtMillis,
        long refreshAtMillis,
        @Nullable CatalogEntity registration) {
      this.registration = registration;
      this.wrapper = wrapper;
      this.expiresAtMillis = expiresAtMillis;
      this.refreshAtMillis = refreshAtMillis;
    }

    private synchronized boolean tryRetain() {
      if (retired) {
        return false;
      }
      references++;
      return true;
    }

    private synchronized void release() {
      references--;
      closeIfRetired();
    }

    private synchronized void retire() {
      retired = true;
      closeIfRetired();
    }

    private void closeIfRetired() {
      if (retired && references == 0 && !backendClosed) {
        backendClosed = true;
        try {
          wrapper.close();
        } catch (Exception e) {
          LOG.warn("Failed to close Paimon catalog {}", wrapper.name(), e);
        }
      }
    }
  }
}
