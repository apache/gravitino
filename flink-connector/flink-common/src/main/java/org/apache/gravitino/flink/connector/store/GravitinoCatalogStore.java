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

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import javax.annotation.Nullable;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.catalog.AbstractCatalogStore;
import org.apache.flink.table.catalog.CatalogDescriptor;
import org.apache.flink.table.catalog.CommonCatalogOptions;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.factories.Factory;
import org.apache.flink.util.Preconditions;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.catalog.BaseCatalogFactory;
import org.apache.gravitino.flink.connector.catalog.CatalogManagerBinding;
import org.apache.gravitino.flink.connector.catalog.CatalogManagerHold;
import org.apache.gravitino.flink.connector.catalog.CatalogManagerSettings;
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.apache.gravitino.flink.connector.utils.PropertyUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** GravitinoCatalogStore is used to store catalog information to Apache Gravitino server. */
public class GravitinoCatalogStore extends AbstractCatalogStore {
  private static final Logger LOG = LoggerFactory.getLogger(GravitinoCatalogStore.class);

  private final GravitinoCatalogManager gravitinoCatalogManager;
  @Nullable private final CatalogManagerHold managerHold;
  @Nullable private final CatalogManagerBinding managerBinding;
  @Nullable private final WeakReference<ClassLoader> sessionClassLoader;
  private final AtomicBoolean released = new AtomicBoolean(false);

  /**
   * Creates a store backed by the given manager. Such a store does not know the session that uses
   * it, so it does not pass its manager to the catalogs it supplies. They select a manager from the
   * Gravitino catalog store options of the session configuration, or use the only registered
   * manager if the session configuration has none.
   *
   * @param catalogManager the catalog manager that serves the store
   */
  public GravitinoCatalogStore(GravitinoCatalogManager catalogManager) {
    this.gravitinoCatalogManager = catalogManager;
    this.managerHold = null;
    this.managerBinding = null;
    this.sessionClassLoader = null;
  }

  /**
   * Creates a store that holds the manager for the settings while the store is reachable, until
   * {@link #releaseManager()} is called. Flink can discard a store without closing its factory.
   */
  GravitinoCatalogStore(CatalogManagerSettings settings, @Nullable ClassLoader sessionClassLoader) {
    this.managerHold = CatalogManagerHold.acquire(this, settings);
    this.gravitinoCatalogManager = managerHold.manager();
    this.managerBinding = CatalogManagerBinding.forManager(gravitinoCatalogManager);
    this.sessionClassLoader =
        sessionClassLoader == null ? null : new WeakReference<>(sessionClassLoader);
  }

  @Override
  public void close() throws CatalogException {
    try {
      super.close();
    } finally {
      releaseManager();
    }
  }

  @Override
  public void storeCatalog(String catalogName, CatalogDescriptor descriptor)
      throws CatalogException {
    // Flink 1.20 stores the descriptor between contains() and creating the catalog, so the
    // binding that contains() recorded is handed on to that catalog factory call.
    boolean fromPriorContains = CatalogManagerBinding.hasPendingStoreBinding(this, catalogName);
    CatalogManagerBinding.clearPendingStoreBinding();
    Configuration configuration = descriptor.getConfiguration();
    Map<String, String> gravitino = configuration.toMap();
    BaseCatalogFactory catalogFactory = getCatalogFactory(gravitino);
    Map<String, String> gravitinoProperties =
        catalogFactory.catalogPropertiesConverter().toGravitinoCatalogProperties(configuration);
    try {
      gravitinoCatalogManager.createCatalog(
          catalogName,
          catalogFactory.gravitinoCatalogType(),
          null,
          catalogFactory.gravitinoCatalogProvider(),
          gravitinoProperties);
      if (fromPriorContains) {
        recordPendingBinding(catalogName, configuration.toMap());
      }
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  /**
   * Removes the specified catalog.
   *
   * @param catalogName name of the catalog to remove
   * @param ignoreIfNotExists if true, ignore when the catalog does not exist
   * @throws CatalogException if the catalog cannot be removed
   */
  @Override
  public void removeCatalog(String catalogName, boolean ignoreIfNotExists) throws CatalogException {
    CatalogManagerBinding.clearPendingStoreBinding();
    try {
      boolean isDropped = gravitinoCatalogManager.dropCatalog(catalogName);
      if (!ignoreIfNotExists && !isDropped) {
        throw new CatalogException(String.format("Failed to remove the catalog: %s", catalogName));
      }
    } catch (Exception e) {
      throw new CatalogException(String.format("Failed to remove the catalog: %s", catalogName), e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  /**
   * Get a catalog by name.
   *
   * @param catalogName name of the catalog to retrieve
   * @return the requested catalog or empty if the catalog does not exist
   * @throws CatalogException throw a CatalogException when the Catalog cannot be created.
   */
  @Override
  public Optional<CatalogDescriptor> getCatalog(String catalogName) throws CatalogException {
    CatalogManagerBinding.clearPendingStoreBinding();
    try {
      Catalog catalog = gravitinoCatalogManager.getGravitinoCatalogInfo(catalogName);
      BaseCatalogFactory catalogFactory = catalogFactoryForProvider(catalog.provider());
      CatalogPropertiesConverter catalogPropertiesConverter =
          catalogFactory.catalogPropertiesConverter();
      Map<String, String> catalogProperties = propsWithSecrets(catalog);
      Map<String, String> flinkCatalogProperties =
          catalogPropertiesConverter.toFlinkCatalogProperties(catalogProperties);
      CatalogDescriptor descriptor =
          newCatalogDescriptor(catalogName, Configuration.fromMap(flinkCatalogProperties));
      recordPendingBinding(catalogName, descriptor.getConfiguration().toMap());
      return Optional.of(descriptor);
    } catch (NoSuchCatalogException noSuchCatalogException) {
      return Optional.empty();
    } catch (Exception e) {
      throw new CatalogException(String.format("Failed to get the catalog: %s", catalogName), e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public Set<String> listCatalogs() throws CatalogException {
    CatalogManagerBinding.clearPendingStoreBinding();
    try {
      return gravitinoCatalogManager.listCatalogs();
    } catch (Exception e) {
      throw new CatalogException("Failed to list catalog.", e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public boolean contains(String catalogName) throws CatalogException {
    boolean fromPriorGetCatalog = CatalogManagerBinding.hasPendingStoreBinding(this, catalogName);
    CatalogManagerBinding.clearPendingStoreBinding();
    try {
      boolean exists = gravitinoCatalogManager.contains(catalogName);
      if (!exists || fromPriorGetCatalog) {
        recordPendingBinding(catalogName, null);
      }
      return exists;
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  /**
   * Build a Flink {@link CatalogDescriptor} for the loaded Gravitino catalog.
   *
   * @param catalogName catalog name
   * @param configuration translated Flink catalog configuration
   * @return descriptor used by the active Flink minor
   */
  protected CatalogDescriptor newCatalogDescriptor(
      String catalogName, Configuration configuration) {
    return CatalogDescriptor.of(catalogName, configuration);
  }

  /** Releases the manager hold that this store acquired, if any. Later calls do nothing. */
  void releaseManager() {
    released.set(true);
    CatalogManagerBinding.clearPendingStoreBinding(this);
    if (managerHold != null) {
      managerHold.close();
    }
  }

  /**
   * Records a pending store binding for the given catalog name without expected descriptor options.
   * Used by {@link GravitinoSessionCatalogStore} when {@code ALTER CATALOG} converts a session
   * catalog into a Gravitino-managed catalog.
   */
  void recordPendingBindingForCatalog(String catalogName) {
    recordPendingBinding(catalogName, null);
  }

  private BaseCatalogFactory getCatalogFactory(Map<String, String> configuration) {
    String catalogType = configuration.get(CommonCatalogOptions.CATALOG_TYPE.key());
    Preconditions.checkArgument(
        catalogType != null, "%s should not be null.", CommonCatalogOptions.CATALOG_TYPE.key());

    return discoverFactories(
        catalogFactory -> (catalogFactory.factoryIdentifier().equalsIgnoreCase(catalogType)),
        String.format(
            "Failed to correctly match the Flink catalog factory for catalog type [%s].",
            catalogType),
        String.format(
            "Flink catalog type [%s] matched multiple flink catalog factories, it should only match one.",
            catalogType));
  }

  /**
   * Resolve the Flink catalog factory for a Gravitino provider. Package-visible for unit tests.
   *
   * @param provider Gravitino catalog provider name
   * @return matching {@link BaseCatalogFactory}
   */
  BaseCatalogFactory catalogFactoryForProvider(String provider) {
    return discoverFactories(
        catalogFactory ->
            ((BaseCatalogFactory) catalogFactory)
                .gravitinoCatalogProvider()
                .equalsIgnoreCase(provider),
        String.format(
            "Failed to correctly match the Flink catalog factory for provider %s. It may be served by a separate extension jar.",
            provider),
        String.format(
            "Gravitino catalog provider [%s] matched multiple flink catalog factories, it should only match one.",
            provider));
  }

  private BaseCatalogFactory discoverFactories(
      Predicate<Factory> predicate, String notFoundMessage, String multipleMatchMessage) {
    return discoverFactories(
        ServiceLoader.load(Factory.class).iterator(),
        predicate,
        notFoundMessage,
        multipleMatchMessage);
  }

  /**
   * Discover a single {@link BaseCatalogFactory} from the provided iterator.
   *
   * @param serviceLoaderIterator service loader iterator for Flink factories
   * @param predicate predicate used to match the expected factory
   * @param notFoundMessage error message used when no match is found
   * @param multipleMatchMessage error message used when multiple matches are found
   * @return the matched catalog factory
   */
  BaseCatalogFactory discoverFactories(
      Iterator<Factory> serviceLoaderIterator,
      Predicate<Factory> predicate,
      String notFoundMessage,
      String multipleMatchMessage) {
    final List<Factory> factories = new ArrayList<>();
    while (true) {
      try {
        if (!serviceLoaderIterator.hasNext()) {
          break;
        }
        Factory catalogFactory = serviceLoaderIterator.next();
        if (catalogFactory instanceof BaseCatalogFactory && predicate.test(catalogFactory)) {
          factories.add(catalogFactory);
        }
      } catch (ServiceConfigurationError e) {
        LOG.debug(
            "Skip a {} entry that cannot be initialized.", Factory.class.getCanonicalName(), e);
      } catch (NoClassDefFoundError e) {
        // Optional provider factories may miss their native dependencies on the current Flink
        // classpath. Keep scanning so another matching factory can still be discovered.
        LOG.debug("NoClassDefFoundError when loading a {}.", Factory.class.getCanonicalName(), e);
      } catch (LinkageError e) {
        // A provider compiled against another Flink/provider minor can fail linkage during
        // ServiceLoader iteration. Treat it like an unavailable optional provider.
        LOG.debug("LinkageError when loading a {}.", Factory.class.getCanonicalName(), e);
      } catch (Exception e) {
        throw new RuntimeException("Unexpected error when trying to load service provider.", e);
      }
    }

    if (factories.isEmpty()) {
      throw new RuntimeException(notFoundMessage);
    }
    // It should only match one.
    if (factories.size() > 1) {
      throw new RuntimeException(multipleMatchMessage);
    }
    return (BaseCatalogFactory) factories.get(0);
  }

  BaseCatalogFactory discoverFactories(
      Iterator<Factory> serviceLoaderIterator, Predicate<Factory> predicate, String errorMessage) {
    return discoverFactories(
        serviceLoaderIterator,
        predicate,
        "Failed to correctly match the Flink catalog factory.",
        errorMessage);
  }

  private void recordPendingBinding(
      String catalogName, @Nullable Map<String, String> descriptorOptions) {
    // Without the session class loader, a catalog factory call of another session could take the
    // binding, so a store built with the public constructor hands none off.
    ClassLoader classLoader = sessionClassLoader == null ? null : sessionClassLoader.get();
    if (managerBinding != null && classLoader != null && !released.get()) {
      CatalogManagerBinding.recordPendingStoreBinding(
          this, released, classLoader, catalogName, managerBinding, descriptorOptions);
    }
  }

  private static Map<String, String> propsWithSecrets(Catalog catalog) {
    return PropertyUtils.propertiesWithSecretsAndCredentials(
        catalog.properties(), catalog::supportsSecrets, catalog::supportsCredentials);
  }
}
