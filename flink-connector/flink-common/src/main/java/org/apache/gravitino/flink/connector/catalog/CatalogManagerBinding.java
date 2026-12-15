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

import com.google.common.base.Preconditions;
import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import org.apache.flink.annotation.Internal;
import org.apache.flink.table.catalog.CommonCatalogOptions;
import org.apache.flink.table.factories.CatalogFactory;

/**
 * Immutable catalog-manager binding handed from a Gravitino catalog store to the catalog factory
 * that instantiates a catalog for that store, including its Hadoop identity where applicable.
 */
@Internal
public final class CatalogManagerBinding {

  private static final ThreadLocal<PendingStoreBinding> PENDING_STORE_BINDING = new ThreadLocal<>();

  private final CatalogManagerSettings settings;
  @Nullable private final GravitinoCatalogManager.ConfigurationBinding configurationBinding;
  @Nullable private final WeakReference<GravitinoCatalogManager> preferredManager;

  private CatalogManagerBinding(
      CatalogManagerSettings settings,
      @Nullable GravitinoCatalogManager.ConfigurationBinding configurationBinding,
      @Nullable WeakReference<GravitinoCatalogManager> preferredManager) {
    this.settings = Preconditions.checkNotNull(settings, "CatalogManagerSettings cannot be null");
    this.configurationBinding = configurationBinding;
    this.preferredManager = preferredManager;
  }

  /**
   * Returns an immutable binding for the given catalog manager, or null if it has none.
   *
   * @param manager the catalog manager of a store, or null
   * @return the binding, or null
   */
  @Nullable
  public static CatalogManagerBinding forManager(@Nullable GravitinoCatalogManager manager) {
    if (manager == null) {
      return null;
    }
    GravitinoCatalogManager.ConfigurationBinding binding = manager.configurationBinding();
    if (binding == null) {
      return null;
    }
    return new CatalogManagerBinding(binding.settings(), binding, new WeakReference<>(manager));
  }

  /**
   * Creates a binding from settings without a pinned Hadoop identity.
   *
   * @param settings the Gravitino catalog manager settings
   * @return the binding
   */
  public static CatalogManagerBinding fromSettings(CatalogManagerSettings settings) {
    return new CatalogManagerBinding(settings, null, null);
  }

  /**
   * Records a store's binding on the current thread for the next catalog factory call.
   *
   * @param store the catalog store that supplied or checked the catalog
   * @param released flag set to {@code true} once the store releases its manager
   * @param sessionClassLoader the class loader of the session that opened the store, or null
   * @param catalogName the catalog name
   * @param binding the immutable manager binding of the store
   * @param descriptorOptions descriptor options (may include {@code type}), or null if unavailable
   */
  public static void recordPendingStoreBinding(
      Object store,
      AtomicBoolean released,
      @Nullable ClassLoader sessionClassLoader,
      String catalogName,
      CatalogManagerBinding binding,
      @Nullable Map<String, String> descriptorOptions) {
    Preconditions.checkNotNull(store, "Store cannot be null");
    Preconditions.checkNotNull(released, "Released flag cannot be null");
    Preconditions.checkNotNull(catalogName, "Catalog name cannot be null");
    Preconditions.checkNotNull(binding, "CatalogManagerBinding cannot be null");
    byte[] expectedOptionsDigest =
        descriptorOptions == null ? null : digestOptions(descriptorOptions);
    PENDING_STORE_BINDING.set(
        new PendingStoreBinding(
            store, released, sessionClassLoader, catalogName, binding, expectedOptionsDigest));
  }

  /**
   * Returns whether the current thread already holds an active pending binding for the given store
   * and catalog name.
   *
   * @param store the catalog store
   * @param catalogName the catalog name
   * @return true if an active pending binding matches the store and catalog name
   */
  public static boolean hasPendingStoreBinding(Object store, String catalogName) {
    PendingStoreBinding pending = PENDING_STORE_BINDING.get();
    return pending != null
        && pending.store.get() == store
        && !pending.released.get()
        && pending.catalogName.equals(catalogName);
  }

  /** Clears any pending store binding recorded on the current thread. */
  public static void clearPendingStoreBinding() {
    PENDING_STORE_BINDING.remove();
  }

  /**
   * Clears the pending store binding on the current thread if it belongs to the given store.
   *
   * @param store the catalog store being closed
   */
  public static void clearPendingStoreBinding(Object store) {
    PendingStoreBinding pending = PENDING_STORE_BINDING.get();
    if (pending != null && pending.store.get() == store) {
      PENDING_STORE_BINDING.remove();
    }
  }

  /**
   * Resolves the manager binding for a catalog factory call, preferring a matching pending store
   * binding over the mutable session configuration in the context.
   *
   * @param context the catalog factory context, before factory-specific option mutations
   * @return the binding, or null if the catalog is not created for a Gravitino catalog store
   */
  @Nullable
  public static CatalogManagerBinding fromCatalogContext(CatalogFactory.Context context) {
    PendingStoreBinding pending = PENDING_STORE_BINDING.get();
    PENDING_STORE_BINDING.remove();
    if (pending != null && pending.matches(context)) {
      return pending.binding;
    }
    CatalogManagerSettings settings = CatalogManagerSettings.fromCatalogContext(context);
    return settings == null ? null : fromSettings(settings);
  }

  /**
   * Returns the Gravitino server, metalake, and client configuration of this binding.
   *
   * @return the immutable catalog manager settings
   */
  public CatalogManagerSettings settings() {
    return settings;
  }

  @Nullable
  GravitinoCatalogManager.ConfigurationBinding configurationBinding() {
    return configurationBinding;
  }

  @Nullable
  GravitinoCatalogManager preferredManager() {
    return preferredManager == null ? null : preferredManager.get();
  }

  @Override
  public String toString() {
    return "CatalogManagerBinding{settings=" + settings + "}";
  }

  private static byte[] digestOptions(Map<String, String> options) {
    MessageDigest digest;
    try {
      digest = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 MessageDigest is unavailable", e);
    }
    TreeMap<String, String> sorted = new TreeMap<>();
    for (Map.Entry<String, String> entry : options.entrySet()) {
      String key = entry.getKey();
      if (key != null && !CommonCatalogOptions.CATALOG_TYPE.key().equals(key)) {
        sorted.put(key, entry.getValue());
      }
    }
    for (Map.Entry<String, String> entry : sorted.entrySet()) {
      updateField(digest, entry.getKey());
      updateField(digest, entry.getValue());
    }
    return digest.digest();
  }

  private static void updateField(MessageDigest digest, @Nullable String value) {
    if (value == null) {
      digest.update((byte) 0);
      return;
    }
    digest.update((byte) 1);
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    int len = bytes.length;
    digest.update((byte) (len >>> 24));
    digest.update((byte) (len >>> 16));
    digest.update((byte) (len >>> 8));
    digest.update((byte) len);
    digest.update(bytes);
  }

  private static final class PendingStoreBinding {
    private final WeakReference<Object> store;
    private final AtomicBoolean released;
    @Nullable private final WeakReference<ClassLoader> sessionClassLoader;
    private final String catalogName;
    private final CatalogManagerBinding binding;
    @Nullable private final byte[] expectedOptionsDigest;

    private PendingStoreBinding(
        Object store,
        AtomicBoolean released,
        @Nullable ClassLoader sessionClassLoader,
        String catalogName,
        CatalogManagerBinding binding,
        @Nullable byte[] expectedOptionsDigest) {
      this.store = new WeakReference<>(store);
      this.released = released;
      this.sessionClassLoader =
          sessionClassLoader == null ? null : new WeakReference<>(sessionClassLoader);
      this.catalogName = catalogName;
      this.binding = binding;
      this.expectedOptionsDigest = expectedOptionsDigest;
    }

    private boolean matches(CatalogFactory.Context context) {
      if (store.get() == null || released.get()) {
        return false;
      }
      GravitinoCatalogManager preferred = binding.preferredManager();
      if (preferred != null && preferred.isClosed()) {
        return false;
      }
      if (!catalogName.equals(context.getName())) {
        return false;
      }
      if (sessionClassLoader != null) {
        ClassLoader expectedClassLoader = sessionClassLoader.get();
        if (expectedClassLoader == null || expectedClassLoader != context.getClassLoader()) {
          return false;
        }
      }
      if (expectedOptionsDigest != null) {
        return MessageDigest.isEqual(expectedOptionsDigest, digestOptions(context.getOptions()));
      }
      return true;
    }
  }
}
