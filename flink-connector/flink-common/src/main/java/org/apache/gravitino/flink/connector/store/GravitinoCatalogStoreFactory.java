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

package org.apache.gravitino.flink.connector.store;

import static org.apache.flink.table.api.config.TableConfigOptions.TABLE_CATALOG_MODIFICATION_LISTENERS;
import static org.apache.flink.table.factories.FactoryUtil.createCatalogStoreFactoryHelper;
import static org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions.GRAVITINO;
import static org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions.GRAVITINO_CLIENT_CONFIG;
import static org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions.GRAVITINO_ENABLE_SESSION_CATALOG_SHADOWING;
import static org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions.GRAVITINO_ENABLE_SESSION_CATALOG_SUPPORT;
import static org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions.GRAVITINO_EXCLUDED_CATALOGS;
import static org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions.GRAVITINO_METALAKE;
import static org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions.GRAVITINO_URI;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.catalog.CatalogStore;
import org.apache.flink.table.catalog.GenericInMemoryCatalogStore;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.listener.CatalogModificationListenerFactory;
import org.apache.flink.table.factories.CatalogStoreFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.gravitino.client.GravitinoClientConfiguration;
import org.apache.gravitino.flink.connector.catalog.CatalogManagerHold;
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The Factory for creating {@link GravitinoCatalogStore}. */
public class GravitinoCatalogStoreFactory implements CatalogStoreFactory {
  private static final Logger LOG = LoggerFactory.getLogger(GravitinoCatalogStoreFactory.class);

  @Nullable private CatalogManagerHold managerHold;
  private boolean enableSessionCatalogSupport;
  private GravitinoCatalogStore gravitinoCatalogStore;
  private GenericInMemoryCatalogStore memoryCatalogStore;
  private CatalogStore catalogStore;

  @Override
  public CatalogStore createCatalogStore() {
    return catalogStore;
  }

  @Override
  public void open(Context context) throws CatalogException {
    FactoryUtil.FactoryHelper<CatalogStoreFactory> factoryHelper =
        createCatalogStoreFactoryHelper(this, context);
    factoryHelper.validate();

    ReadableConfig options = factoryHelper.getOptions();

    String gravitinoUri = options.get(GRAVITINO_URI);
    String gravitinoName = options.get(GRAVITINO_METALAKE);
    Preconditions.checkArgument(
        gravitinoUri != null && gravitinoName != null,
        "Both %s and %s must be set",
        GRAVITINO_URI.key(),
        GRAVITINO_METALAKE.key());

    boolean sessionCatalogSupport = options.get(GRAVITINO_ENABLE_SESSION_CATALOG_SUPPORT);
    // Validate before creating the Gravitino client so that a misconfiguration does not leave an
    // unused client behind.
    Set<String> excludedCatalogs =
        parseExcludedCatalogs(options.get(GRAVITINO_EXCLUDED_CATALOGS), sessionCatalogSupport);
    boolean sessionCatalogShadowing =
        parseSessionCatalogShadowing(
            options.get(GRAVITINO_ENABLE_SESSION_CATALOG_SHADOWING), sessionCatalogSupport);

    // Flink can abandon the factory without closing it if listener discovery fails. Check that
    // the factories are discoverable before taking a hold. Flink creates the listeners itself.
    List<String> listenerIdentifiers =
        context
            .getConfiguration()
            .getOptional(TABLE_CATALOG_MODIFICATION_LISTENERS)
            .orElse(Collections.emptyList());
    for (String identifier : listenerIdentifiers) {
      FactoryUtil.discoverFactory(
          context.getClassLoader(), CatalogModificationListenerFactory.class, identifier);
    }

    GravitinoCatalogManager catalogManager =
        GravitinoCatalogManager.create(gravitinoUri, gravitinoName, extractClientConfig(options));
    this.enableSessionCatalogSupport = sessionCatalogSupport;
    GravitinoCatalogStore store = new GravitinoCatalogStore(catalogManager);
    // Flink can discard a factory after open() without calling close(). Keep the hold while the
    // store is reachable and release it if the store is abandoned.
    this.managerHold = CatalogManagerHold.track(store, catalogManager);
    this.gravitinoCatalogStore = store;
    if (enableSessionCatalogSupport) {
      this.memoryCatalogStore = new GenericInMemoryCatalogStore();
      this.memoryCatalogStore.open();
      if (!excludedCatalogs.isEmpty()) {
        LOG.info(
            "Catalogs {} are excluded from Gravitino in this session; only session catalogs "
                + "can use these names.",
            excludedCatalogs);
      }
      if (sessionCatalogShadowing) {
        LOG.info(
            "Session catalog shadowing is enabled; session catalogs can use the names of "
                + "Gravitino catalogs that this session has not accessed.");
      }
      this.catalogStore =
          new GravitinoSessionCatalogStore(
              gravitinoCatalogStore, memoryCatalogStore, excludedCatalogs, sessionCatalogShadowing);
    } else {
      this.catalogStore = gravitinoCatalogStore;
    }
  }

  @Override
  public synchronized void close() throws CatalogException {
    CatalogManagerHold hold = managerHold;
    if (hold != null) {
      managerHold = null;
      hold.close();
    }
    if (memoryCatalogStore != null) {
      memoryCatalogStore.close();
    }
  }

  @Override
  public String factoryIdentifier() {
    return GRAVITINO;
  }

  @Override
  public Set<ConfigOption<?>> requiredOptions() {
    return ImmutableSet.of(GRAVITINO_METALAKE, GRAVITINO_URI);
  }

  @Override
  public Set<ConfigOption<?>> optionalOptions() {
    return ImmutableSet.of(
        GRAVITINO_CLIENT_CONFIG,
        GRAVITINO_ENABLE_SESSION_CATALOG_SUPPORT,
        GRAVITINO_EXCLUDED_CATALOGS,
        GRAVITINO_ENABLE_SESSION_CATALOG_SHADOWING);
  }

  /**
   * Validates the session catalog shadowing option.
   *
   * @param sessionCatalogShadowing the configured session catalog shadowing option
   * @param sessionCatalogSupport whether session catalog support is enabled
   * @return the session catalog shadowing option
   * @throws IllegalArgumentException if shadowing is enabled while session catalog support is
   *     disabled
   */
  @VisibleForTesting
  static boolean parseSessionCatalogShadowing(
      boolean sessionCatalogShadowing, boolean sessionCatalogSupport) {
    Preconditions.checkArgument(
        !sessionCatalogShadowing || sessionCatalogSupport,
        "%s can only be enabled when %s is true",
        GRAVITINO_ENABLE_SESSION_CATALOG_SHADOWING.key(),
        GRAVITINO_ENABLE_SESSION_CATALOG_SUPPORT.key());
    return sessionCatalogShadowing;
  }

  /**
   * Validates and normalizes the configured excluded catalog names.
   *
   * @param catalogNames the configured catalog names
   * @param sessionCatalogSupport whether session catalog support is enabled
   * @return the trimmed, de-duplicated catalog names
   * @throws IllegalArgumentException if a name is blank, or names are configured while session
   *     catalog support is disabled
   */
  @VisibleForTesting
  static Set<String> parseExcludedCatalogs(
      List<String> catalogNames, boolean sessionCatalogSupport) {
    if (catalogNames == null || catalogNames.isEmpty()) {
      return ImmutableSet.of();
    }
    Preconditions.checkArgument(
        sessionCatalogSupport,
        "%s can only be set when %s is true",
        GRAVITINO_EXCLUDED_CATALOGS.key(),
        GRAVITINO_ENABLE_SESSION_CATALOG_SUPPORT.key());
    ImmutableSet.Builder<String> builder = ImmutableSet.builder();
    for (String catalogName : catalogNames) {
      Preconditions.checkArgument(
          StringUtils.isNotBlank(catalogName),
          "%s must not contain blank catalog names, but got %s",
          GRAVITINO_EXCLUDED_CATALOGS.key(),
          catalogNames);
      builder.add(catalogName.trim());
    }
    return builder.build();
  }

  @VisibleForTesting
  static Map<String, String> extractClientConfig(ReadableConfig options) {
    return options.get(GRAVITINO_CLIENT_CONFIG).entrySet().stream()
        .collect(
            Collectors.toMap(
                entry ->
                    GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + entry.getKey(),
                Map.Entry::getValue,
                (oldVal, newVal) -> newVal));
  }
}
