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

package org.apache.gravitino.flink.connector.catalog;

import com.google.common.base.FinalizablePhantomReference;
import com.google.common.base.FinalizableReferenceQueue;
import java.util.HashSet;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.flink.annotation.Internal;
import org.apache.flink.util.TemporaryClassLoaderContext;

/** An owned hold on a catalog manager, released on close or when its owner is collected. */
@Internal
public final class CatalogManagerHold extends FinalizablePhantomReference<Object>
    implements AutoCloseable {
  // Keeps each reference reachable and guards the queue and pending registrations.
  private static final Set<CatalogManagerHold> HOLDS = new HashSet<>();

  @Nullable private static FinalizableReferenceQueue abandonedOwners;
  private static int pendingRegistrations;

  @SuppressWarnings("UnusedVariable") // A write-only reachability fence for Java 8.
  @Nullable
  private static volatile Object reachableOwner;

  private final GravitinoCatalogManager manager;

  private CatalogManagerHold(
      Object owner, GravitinoCatalogManager manager, FinalizableReferenceQueue queue) {
    super(owner, queue);
    this.manager = manager;
  }

  /**
   * Acquires a hold on the manager for the settings and the caller's Hadoop identity, building the
   * manager if none is registered for them.
   *
   * @param owner object that needs the manager while reachable
   * @param settings the Gravitino settings
   * @return the hold, released by its first close or when the owner is collected
   */
  public static CatalogManagerHold acquire(Object owner, CatalogManagerSettings settings) {
    return track(owner, GravitinoCatalogManager.acquire(settings));
  }

  /**
   * Keeps an owner reachable through the end of an operation that uses its manager.
   *
   * @param owner object that holds the manager
   */
  public static void keepAlive(Object owner) {
    // The Java 8 target cannot use Reference.reachabilityFence.
    reachableOwner = owner;
    reachableOwner = null;
  }

  /** Releases this hold exactly once. */
  @Override
  public void close() {
    synchronized (HOLDS) {
      if (!HOLDS.remove(this)) {
        return;
      }
    }
    clear();
    try {
      closeIdleQueue();
    } finally {
      manager.release();
    }
  }

  /** Releases the hold when the owner is collected. */
  @Override
  public void finalizeReferent() {
    close();
  }

  /**
   * Returns the manager that this hold keeps open.
   *
   * @return the manager
   */
  public GravitinoCatalogManager manager() {
    return manager;
  }

  /**
   * Tracks a hold already acquired on the manager. Releases the hold if registration fails.
   *
   * @param owner object that needs the manager while reachable
   * @param manager manager on which the caller already acquired a hold
   * @return the hold that the caller can close explicitly
   */
  static CatalogManagerHold track(Object owner, GravitinoCatalogManager manager) {
    try {
      return register(owner, manager);
    } catch (RuntimeException | Error failure) {
      try {
        manager.release();
      } catch (RuntimeException | Error cleanupFailure) {
        if (cleanupFailure != failure) {
          failure.addSuppressed(cleanupFailure);
        }
      }
      throw failure;
    }
  }

  private static FinalizableReferenceQueue createQueue() {
    // The queue's daemon thread must not retain a Flink user classloader.
    try (TemporaryClassLoaderContext ignored = TemporaryClassLoaderContext.of(null)) {
      return new FinalizableReferenceQueue();
    }
  }

  private static CatalogManagerHold register(Object owner, GravitinoCatalogManager manager) {
    FinalizableReferenceQueue queue;
    synchronized (HOLDS) {
      if (abandonedOwners == null) {
        abandonedOwners = createQueue();
      }
      queue = abandonedOwners;
      pendingRegistrations++;
    }
    try {
      // Guava can run cleanup callbacks inline if its background thread did not start.
      CatalogManagerHold hold = new CatalogManagerHold(owner, manager, queue);
      synchronized (HOLDS) {
        HOLDS.add(hold);
      }
      return hold;
    } finally {
      keepAlive(owner);
      synchronized (HOLDS) {
        pendingRegistrations--;
      }
      closeIdleQueue();
    }
  }

  private static void closeIdleQueue() {
    FinalizableReferenceQueue idleQueue;
    synchronized (HOLDS) {
      if (!HOLDS.isEmpty() || pendingRegistrations != 0) {
        return;
      }
      idleQueue = abandonedOwners;
      abandonedOwners = null;
    }
    if (idleQueue != null) {
      idleQueue.close();
    }
  }
}
