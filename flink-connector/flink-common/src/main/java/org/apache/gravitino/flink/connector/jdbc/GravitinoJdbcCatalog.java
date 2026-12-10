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

package org.apache.gravitino.flink.connector.jdbc;

import com.google.common.annotations.VisibleForTesting;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.catalog.stats.CatalogColumnStatistics;
import org.apache.flink.table.catalog.stats.CatalogTableStatistics;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.factories.Factory;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.catalog.BaseCatalog;

/**
 * The GravitinoJdbcCatalog class is an implementation of the BaseCatalog class that is used to
 * proxy the JdbcCatalog class.
 */
public abstract class GravitinoJdbcCatalog extends BaseCatalog {

  private static final String NO_DEFAULT_DATABASE = "__gravitino_no_default_database__";

  private final CatalogFactory.Context context;
  @Nullable private final String configuredDefaultDatabase;
  private AbstractCatalog jdbcCatalog;
  // Mutable copy shared with BaseCatalog.catalogOptions so credential injection in open() is
  // visible to toFlinkTable(). The inner JdbcCatalogFactory context gets a filtered copy taken
  // after the injection.
  private final Map<String, String> mutableOptions;

  protected GravitinoJdbcCatalog(
      CatalogFactory.Context context,
      @Nullable String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter) {
    this(context, defaultDatabase, schemaAndTablePropertiesConverter, partitionConverter, null);
  }

  protected GravitinoJdbcCatalog(
      CatalogFactory.Context context,
      @Nullable String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter,
      AbstractCatalog jdbcCatalog) {
    this(
        context,
        defaultDatabase,
        schemaAndTablePropertiesConverter,
        partitionConverter,
        jdbcCatalog,
        new HashMap<>(context.getOptions()));
  }

  private GravitinoJdbcCatalog(
      CatalogFactory.Context context,
      @Nullable String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter,
      AbstractCatalog jdbcCatalog,
      Map<String, String> mutableOptions) {
    super(
        context.getName(),
        mutableOptions,
        defaultDatabase == null ? NO_DEFAULT_DATABASE : defaultDatabase,
        schemaAndTablePropertiesConverter,
        partitionConverter);
    this.context = context;
    this.configuredDefaultDatabase = defaultDatabase;
    this.jdbcCatalog = jdbcCatalog;
    this.mutableOptions = mutableOptions;
  }

  /** Initializes JDBC credentials and opens a native catalog when a database is configured. */
  @Override
  protected void openCatalog() throws CatalogException {
    if (jdbcCatalog != null) {
      super.openCatalog();
      return;
    }
    try {
      applyJdbcCredential(catalog(), mutableOptions);
    } catch (NoSuchCatalogException ignored) {
      // During CREATE CATALOG, open() is called before the catalog is stored in Gravitino.
      // In this case credentials are already present in the user-provided options.
    }
    if (configuredDefaultDatabase == null) {
      return;
    }
    // The inner Flink JDBC catalog connects to its 'default-database' and rejects unknown options,
    // so pass it the connection database instead when the converter tracks one separately.
    Map<String, String> innerCatalogOptions = new HashMap<>(mutableOptions);
    String connectionDatabase =
        innerCatalogOptions.remove(JdbcPropertiesConstants.GRAVITINO_CONNECTION_DATABASE);
    if (connectionDatabase != null) {
      innerCatalogOptions.put(
          JdbcPropertiesConstants.FLINK_JDBC_DEFAULT_DATABASE, connectionDatabase);
    }
    // Flink JDBC 4.x takes "jdbc:dialect://host:port/" as a URL that already names a database and
    // connects to it as is, so drop the trailing slash to have 'default-database' appended.
    String baseUrl = innerCatalogOptions.get(JdbcPropertiesConstants.FLINK_JDBC_URL);
    if (baseUrl != null && baseUrl.indexOf('?') < 0) {
      innerCatalogOptions.put(
          JdbcPropertiesConstants.FLINK_JDBC_URL, StringUtils.stripEnd(baseUrl.trim(), "/"));
    }
    CatalogFactory.Context contextWithCredentials =
        new CatalogFactory.Context() {
          @Override
          public String getName() {
            return context.getName();
          }

          @Override
          public Map<String, String> getOptions() {
            return innerCatalogOptions;
          }

          @Override
          public ReadableConfig getConfiguration() {
            return context.getConfiguration();
          }

          @Override
          public ClassLoader getClassLoader() {
            return context.getClassLoader();
          }
        };
    this.jdbcCatalog = createInnerCatalog(contextWithCredentials);
    super.openCatalog();
  }

  /** Closes the native JDBC catalog when one was created for a configured default database. */
  @Override
  protected void closeCatalog() throws CatalogException {
    if (jdbcCatalog != null) {
      super.closeCatalog();
    }
  }

  @Override
  @Nullable
  public String getDefaultDatabase() {
    return configuredDefaultDatabase;
  }

  /**
   * Creates the inner Flink JDBC catalog from the given context. Subclasses for different Flink
   * versions implement this because {@code JdbcCatalogFactory}'s package moved (and, starting with
   * the 4.x line, the artifact itself was split by database) across Flink connector releases.
   *
   * @param context the catalog factory context with credentials already injected
   * @return the created inner catalog
   */
  protected abstract AbstractCatalog createInnerCatalog(CatalogFactory.Context context);

  @Override
  protected AbstractCatalog realCatalog() {
    if (jdbcCatalog == null) {
      throw new CatalogException(
          "No default database is configured for catalog '"
              + getName()
              + "'. Select a database before using operations that require a default database.");
    }
    return jdbcCatalog;
  }

  @Override
  public CatalogTableStatistics getTableStatistics(ObjectPath tablePath)
      throws TableNotExistException, CatalogException {
    if (configuredDefaultDatabase == null) {
      return CatalogTableStatistics.UNKNOWN;
    }
    return super.getTableStatistics(tablePath);
  }

  @Override
  public CatalogColumnStatistics getTableColumnStatistics(ObjectPath tablePath)
      throws TableNotExistException, CatalogException {
    if (configuredDefaultDatabase == null) {
      return CatalogColumnStatistics.UNKNOWN;
    }
    return super.getTableColumnStatistics(tablePath);
  }

  @Override
  public Optional<Factory> getFactory() {
    return Optional.of(catalogCompat().jdbcDynamicTableFactory());
  }

  /**
   * Returns the mutable options map shared with {@link BaseCatalog}, allowing subclasses to inject
   * credentials into catalog options after construction.
   *
   * @return the mutable catalog options map
   */
  protected Map<String, String> getMutableOptions() {
    return mutableOptions;
  }

  /**
   * Overwrites the Flink JDBC user and password in {@code options} with credentials obtained from
   * the server via credential vending, if available. Falls back to the existing options if the
   * catalog does not support credential vending or no JDBC credential is returned.
   *
   * @param catalog the Gravitino catalog client
   * @param options the mutable Flink catalog options map to update
   */
  @VisibleForTesting
  protected static void applyJdbcCredential(Catalog catalog, Map<String, String> options) {
    Credential[] credentials;
    try {
      credentials = catalog.supportsCredentials().getCredentials();
    } catch (UnsupportedOperationException e) {
      return;
    }
    for (Credential credential : credentials) {
      if (credential instanceof JdbcCredential) {
        JdbcCredential jdbcCredential = (JdbcCredential) credential;
        options.put(JdbcPropertiesConstants.FLINK_JDBC_USER, jdbcCredential.jdbcUser());
        options.put(JdbcPropertiesConstants.FLINK_JDBC_PASSWORD, jdbcCredential.jdbcPassword());
        return;
      }
    }
  }
}
