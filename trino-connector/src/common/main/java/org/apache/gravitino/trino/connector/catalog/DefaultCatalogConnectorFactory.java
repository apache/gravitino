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
package org.apache.gravitino.trino.connector.catalog;

import io.airlift.log.Logger;
import io.trino.spi.TrinoException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import org.apache.gravitino.trino.connector.GravitinoConfig;
import org.apache.gravitino.trino.connector.GravitinoErrorCode;
import org.apache.gravitino.trino.connector.catalog.glue.GlueConnectorAdapter;
import org.apache.gravitino.trino.connector.catalog.hive.HiveConnectorAdapter;
import org.apache.gravitino.trino.connector.catalog.iceberg.IcebergConnectorAdapter;
import org.apache.gravitino.trino.connector.catalog.jdbc.mysql.MySQLConnectorAdapter;
import org.apache.gravitino.trino.connector.catalog.jdbc.postgresql.PostgreSQLConnectorAdapter;
import org.apache.gravitino.trino.connector.catalog.jdbc.trino.TrinoClusterConnectorAdapter;
import org.apache.gravitino.trino.connector.catalog.memory.MemoryConnectorAdapter;
import org.apache.gravitino.trino.connector.metadata.GravitinoCatalog;

/** This class use to create CatalogConnectorContext instance by given catalog. */
public class DefaultCatalogConnectorFactory implements CatalogConnectorFactory {
  private static final Logger LOG = Logger.get(DefaultCatalogConnectorFactory.class);

  private static final String GLUE_CONNECTOR_PROVIDER_NAME = "glue";
  private static final String HIVE_CONNECTOR_PROVIDER_NAME = "hive";
  private static final String ICEBERG_CONNECTOR_PROVIDER_NAME = "lakehouse-iceberg";
  private static final String MEMORY_CONNECTOR_PROVIDER_NAME = "memory";
  private static final String MYSQL_CONNECTOR_PROVIDER_NAME = "jdbc-mysql";
  private static final String POSTGRESQL_CONNECTOR_PROVIDER_NAME = "jdbc-postgresql";
  private static final String TRINO_CLUSTER_CONNECTOR_PROVIDER_NAME = "trino-cluster";

  /** Map of catalog provider names to their corresponding connector context builders */
  protected final HashMap<String, CatalogConnectorContext.Builder> catalogBuilders =
      new HashMap<>();

  /** The region code indicates the location of this Trino instance */
  protected final String region;

  /**
   * Constructs a new DefaultCatalogConnectorFactory.
   *
   * @param config the Gravitino configuration
   */
  public DefaultCatalogConnectorFactory(GravitinoConfig config) {
    this.region = config.getRegion();

    catalogBuilders.put(
        GLUE_CONNECTOR_PROVIDER_NAME,
        new CatalogConnectorContext.Builder(new GlueConnectorAdapter()));
    catalogBuilders.put(
        HIVE_CONNECTOR_PROVIDER_NAME,
        new CatalogConnectorContext.Builder(new HiveConnectorAdapter()));
    catalogBuilders.put(
        MEMORY_CONNECTOR_PROVIDER_NAME,
        new CatalogConnectorContext.Builder(new MemoryConnectorAdapter()));
    catalogBuilders.put(
        ICEBERG_CONNECTOR_PROVIDER_NAME,
        new CatalogConnectorContext.Builder(new IcebergConnectorAdapter(config)));
    catalogBuilders.put(
        MYSQL_CONNECTOR_PROVIDER_NAME,
        new CatalogConnectorContext.Builder(new MySQLConnectorAdapter()));
    catalogBuilders.put(
        POSTGRESQL_CONNECTOR_PROVIDER_NAME,
        new CatalogConnectorContext.Builder(new PostgreSQLConnectorAdapter()));
    catalogBuilders.put(
        TRINO_CLUSTER_CONNECTOR_PROVIDER_NAME,
        new CatalogConnectorContext.Builder(new TrinoClusterConnectorAdapter()));
    registerAdapterProviders(config);
    LOG.info("Start the DefaultCatalogConnectorFactory");
  }

  /**
   * Adds the adapters contributed through {@link CatalogConnectorAdapterProvider}. A provider for a
   * catalog provider name that is already registered is ignored.
   */
  private void registerAdapterProviders(GravitinoConfig config) {
    Iterator<CatalogConnectorAdapterProvider> iterator =
        ServiceLoader.load(
                CatalogConnectorAdapterProvider.class,
                DefaultCatalogConnectorFactory.class.getClassLoader())
            .iterator();
    while (true) {
      try {
        if (!iterator.hasNext()) {
          return;
        }
        CatalogConnectorAdapterProvider provider = iterator.next();
        String providerName = provider.provider();
        if (catalogBuilders.containsKey(providerName)) {
          LOG.warn(
              "Ignore catalog connector adapter provider %s for %s: already registered.",
              provider.getClass().getName(), providerName);
          continue;
        }
        catalogBuilders.put(
            providerName, new CatalogConnectorContext.Builder(provider.createAdapter(config)));
        LOG.info("Registered catalog connector adapter for %s", providerName);
      } catch (ServiceConfigurationError | LinkageError | RuntimeException e) {
        // ServiceLoader reports a missing class or a failing constructor as
        // ServiceConfigurationError; a provider built against another Trino version fails with a
        // LinkageError once its methods run, and a misconfigured one may throw from provider() or
        // createAdapter(). Skip that entry and keep the rest.
        LOG.warn(e, "Skip a catalog connector adapter provider that cannot be loaded.");
      }
    }
  }

  /**
   * Get supported catalog providers
   *
   * @return catalog providers
   */
  @Override
  public void updateConfig(GravitinoConfig config) {
    // The adapter is bound to the config of the first connector that created this factory.
    // Rebuild the Iceberg adapter with the authoritative config so connector-level settings
    // (e.g. Iceberg REST routing) are honored regardless of catalog load order.
    catalogBuilders.put(
        ICEBERG_CONNECTOR_PROVIDER_NAME,
        new CatalogConnectorContext.Builder(new IcebergConnectorAdapter(config)));
  }

  public Set<String> getSupportedCatalogProviders() {
    return catalogBuilders.keySet();
  }

  /**
   * Creates a new catalog connector context builder for the specified Gravitino catalog.
   *
   * @param catalog the Gravitino catalog for which to create the connector context
   * @return a new catalog connector context builder
   */
  public CatalogConnectorContext.Builder createCatalogConnectorContextBuilder(
      GravitinoCatalog catalog) {
    String catalogProvider = catalog.getProvider();

    if (!catalog.isSameRegion(region)) {
      catalogProvider = TRINO_CLUSTER_CONNECTOR_PROVIDER_NAME;
    }

    CatalogConnectorContext.Builder builder = catalogBuilders.get(catalogProvider);
    if (builder == null) {
      String message =
          String.format(
              "Unsupported catalog provider %s. It may be served by a separate extension jar.",
              catalogProvider);
      LOG.error(message);
      throw new TrinoException(GravitinoErrorCode.GRAVITINO_UNSUPPORTED_CATALOG_PROVIDER, message);
    }

    // Avoid using the same builder object to prevent catalog creation errors.
    return builder.clone(catalog);
  }
}
