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
package org.apache.gravitino.catalog;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.lock.TreeLockUtils;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Loads authorization plugins without running connector initialization on the change-log poller.
 */
final class AuthorizationCatalogLoader implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(AuthorizationCatalogLoader.class);
  private static final long RETRY_SECONDS = 30;

  private final long retrySeconds;
  private final EntityStore store;
  private final CatalogManager manager;
  private final Set<Namespace> pending = ConcurrentHashMap.newKeySet();
  private final Set<Namespace> retries = ConcurrentHashMap.newKeySet();
  private final ScheduledExecutorService executor =
      Executors.newSingleThreadScheduledExecutor(
          new ThreadFactoryBuilder()
              .setDaemon(true)
              .setNameFormat("catalog-authorization-loader-%d")
              .build());
  private boolean running;

  AuthorizationCatalogLoader(EntityStore store, CatalogManager manager) {
    this(store, manager, RETRY_SECONDS);
  }

  AuthorizationCatalogLoader(EntityStore store, CatalogManager manager, long retrySeconds) {
    this.retrySeconds = retrySeconds;
    this.store = store;
    this.manager = manager;
  }

  synchronized void start() {
    if (!running) {
      running = true;
      refresh(Namespace.empty());
    }
  }

  synchronized void refresh(Namespace namespace) {
    if (running && pending.add(namespace)) {
      executor.execute(() -> load(namespace));
    }
  }

  /** Stops pending loads and retries when the manager shuts down. */
  @Override
  public synchronized void close() {
    running = false;
    executor.shutdownNow();
    pending.clear();
    retries.clear();
  }

  private void load(Namespace namespace) {
    // A change during this scan must enqueue one more pass, even for the same namespace.
    pending.remove(namespace);
    try {
      if (namespace.length() == 0) {
        for (BaseMetalake lake :
            store.list(Namespace.empty(), BaseMetalake.class, EntityType.METALAKE)) {
          refresh(Namespace.of(lake.name()));
        }
        return;
      }

      // A rename is logged under its old name. Read the affected metalake to discover the new one.
      boolean failed = false;
      for (CatalogEntity entity : store.list(namespace, CatalogEntity.class, EntityType.CATALOG)) {
        if (!entity.hasAuthorizationProvider()
            || manager.getCatalogCache().getIfPresent(entity.nameIdentifier()) != null) {
          continue;
        }
        // Wait for a local alter to publish its new wrapper. On a miss the lease re-reads the
        // current entity rather than publishing the snapshot from list().
        try {
          TreeLockUtils.doWithTreeLock(
              entity.nameIdentifier(),
              LockType.READ,
              () -> {
                try (CatalogLease lease = manager.acquireCatalogLease(entity.nameIdentifier())) {
                  lease.catalog().getAuthorizationPlugin();
                  return null;
                }
              });
        } catch (NoSuchCatalogException | NoSuchEntityException ignored) {
          // Concurrent drop or rename.
        } catch (Exception | LinkageError e) {
          LOG.warn(
              "Failed to load authorization plugin for {}, will retry", entity.nameIdentifier(), e);
          failed = true;
        }
      }
      if (failed) {
        retry(namespace);
      }
    } catch (NoSuchEntityException ignored) {
      // The metalake has been removed.
    } catch (Exception e) {
      LOG.warn(
          "Failed to discover catalogs with authorization providers in {}, will retry",
          namespace,
          e);
      retry(namespace);
    }
  }

  private synchronized void retry(Namespace namespace) {
    if (running && retries.add(namespace)) {
      executor.schedule(
          () -> {
            retries.remove(namespace);
            refresh(namespace);
          },
          retrySeconds,
          TimeUnit.SECONDS);
    }
  }
}
