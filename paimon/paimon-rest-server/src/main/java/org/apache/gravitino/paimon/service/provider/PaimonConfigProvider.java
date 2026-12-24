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
package org.apache.gravitino.paimon.service.provider;

import java.io.Closeable;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import org.apache.gravitino.Audit;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.meta.CatalogEntity;

/** Resolves backend configuration for a REST-visible catalog name. */
public interface PaimonConfigProvider extends Closeable {

  /**
   * Initializes the provider with the service configuration (the {@code gravitino.paimon-rest.}
   * prefix is stripped by the caller).
   *
   * @param properties the service configuration
   */
  void initialize(Map<String, String> properties);

  /**
   * Returns the backend catalog configuration for a catalog name.
   *
   * @param catalogName the REST-visible catalog name
   * @return the configuration, or empty when the catalog is unknown to this provider
   */
  Optional<CatalogConfig> getCatalogConfig(String catalogName);

  /**
   * Checks whether a catalog remains available without resolving its credentials.
   *
   * @param catalogName the REST-visible catalog name
   */
  default void checkCatalogInUse(String catalogName) {}

  /**
   * Checks whether a cached catalog can still be used without resolving storage credentials again.
   * Disabled and missing catalogs raise the same exception as during initial resolution.
   *
   * @param catalogName the REST-visible catalog name
   * @param cached the configuration of the cached backend
   * @return true if the registration changed and the backend must be reopened
   */
  default boolean isCatalogStale(String catalogName, CatalogConfig cached) {
    checkCatalogInUse(catalogName);
    return false;
  }

  /**
   * Returns the names of all catalogs known to this provider.
   *
   * @return the catalog names
   */
  Set<String> catalogNames();

  /**
   * @return the Gravitino metalake for a dynamic provider, or empty for static configuration
   */
  default Optional<String> getMetalakeName() {
    return Optional.empty();
  }

  /**
   * Registers invalidation of a changed or deleted catalog in auxiliary mode.
   *
   * @param listener callback receiving the REST catalog name
   */
  default void addInvalidationListener(Consumer<String> listener) {}

  /** Backend options and the registration that supplied them, if dynamically resolved. */
  final class CatalogConfig {
    private final Map<String, String> properties;
    private final long expiresAtMillis;
    @Nullable private final CatalogEntity registration;
    @Nullable private final Instant createdAt;
    @Nullable private final Map<String, String> registeredProperties;

    /**
     * Creates the resolved catalog configuration.
     *
     * @param properties backend catalog options
     */
    public CatalogConfig(Map<String, String> properties) {
      this(properties, 0);
    }

    /**
     * Creates configuration with the real storage credential expiry.
     *
     * @param properties backend options
     * @param expiresAtMillis earliest expiry in epoch milliseconds, or zero for static keys
     */
    public CatalogConfig(Map<String, String> properties, long expiresAtMillis) {
      this(properties, expiresAtMillis, null, null);
    }

    CatalogConfig(
        Map<String, String> properties,
        long expiresAtMillis,
        @Nullable CatalogEntity registration,
        @Nullable Catalog remote) {
      this.registration = registration;
      Audit audit = remote == null ? null : remote.auditInfo();
      this.createdAt = audit == null ? null : audit.createTime();
      this.registeredProperties = remote == null ? null : Map.copyOf(remote.properties());
      this.properties = Map.copyOf(properties);
      this.expiresAtMillis = expiresAtMillis;
    }

    boolean matchesRemote(Catalog catalog) {
      Audit audit = catalog.auditInfo();
      return Objects.equals(createdAt, audit == null ? null : audit.createTime())
          && Objects.equals(registeredProperties, catalog.properties());
    }

    /**
     * @return whether another request can reuse this backend. Remote catalog DTOs without a
     *     creation time have no stable identity, even when their properties match.
     */
    public boolean canReuse() {
      return registeredProperties == null || createdAt != null;
    }

    /**
     * @return the registered catalog metadata in auxiliary dynamic mode, otherwise null
     */
    @Nullable
    public CatalogEntity registration() {
      return registration;
    }

    /**
     * @return earliest credential expiry in epoch milliseconds, or zero for static keys
     */
    public long expiresAtMillis() {
      return expiresAtMillis;
    }

    /**
     * @return the backend catalog options
     */
    public Map<String, String> properties() {
      return properties;
    }
  }
}
