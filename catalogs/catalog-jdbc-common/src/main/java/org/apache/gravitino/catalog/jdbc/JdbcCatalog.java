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
package org.apache.gravitino.catalog.jdbc;

import com.google.common.base.Preconditions;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.catalog.jdbc.config.JdbcConfig;
import org.apache.gravitino.catalog.jdbc.converter.JdbcColumnDefaultValueConverter;
import org.apache.gravitino.catalog.jdbc.converter.JdbcExceptionConverter;
import org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter;
import org.apache.gravitino.catalog.jdbc.operation.JdbcDatabaseOperations;
import org.apache.gravitino.catalog.jdbc.operation.JdbcTableOperations;
import org.apache.gravitino.catalog.jdbc.utils.DataSourceUtils;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;

/** Implementation of an Jdbc catalog in Gravitino. */
public abstract class JdbcCatalog extends BaseCatalog<JdbcCatalog> {

  private static final JdbcCatalogPropertiesMetadata CATALOG_PROPERTIES_META =
      new JdbcCatalogPropertiesMetadata();

  private static final JdbcSchemaPropertiesMetadata SCHEMA_PROPERTIES_META =
      new JdbcSchemaPropertiesMetadata();

  private static final JdbcTablePropertiesMetadata TABLE_PROPERTIES_META =
      new JdbcTablePropertiesMetadata() {
        @Override
        protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
          return Collections.emptyMap();
        }
      };

  /**
   * Creates a new instance of {@link JdbcCatalogOperations} with the provided configuration.
   *
   * @param config The configuration map for the Jdbc catalog operations.
   * @return A new instance of {@link JdbcCatalogOperations}.
   */
  @Override
  protected CatalogOperations newOps(Map<String, String> config) {
    JdbcTypeConverter jdbcTypeConverter = createJdbcTypeConverter();
    JdbcCatalogOperations ops =
        new JdbcCatalogOperations(
            createExceptionConverter(),
            jdbcTypeConverter,
            createJdbcDatabaseOperations(),
            createJdbcTableOperations(),
            createJdbcColumnDefaultValueConverter());
    return ops;
  }

  @Override
  public Capability newCapability() {
    return new JdbcCatalogCapability();
  }

  @Override
  public boolean supportsPathBasedCredentials() {
    return false;
  }

  private Map<String, String> preparedConf;

  /** {@inheritDoc} */
  @Override
  public JdbcCatalog withCatalogConf(Map<String, String> configuration) {
    Map<String, String> prepared = prepareConfiguration(configuration);
    this.preparedConf = prepared;
    return super.withCatalogConf(prepared);
  }

  /**
   * Normalizes and validates provider-specific settings for initialization and proposed changes.
   *
   * @param configuration the complete proposed configuration, which must not be mutated
   * @return the normalized settings; the default returns the original map
   * @throws IllegalArgumentException if provider-specific settings are inconsistent
   */
  protected Map<String, String> prepareConfiguration(Map<String, String> configuration) {
    return configuration;
  }

  /** {@inheritDoc} */
  @Override
  public void validateConfiguration(Map<String, String> configuration) {
    JdbcCatalogPropertiesMetadata metadata =
        (JdbcCatalogPropertiesMetadata) catalogPropertiesMetadata();
    DataSourceUtils.validateConfiguration(
        new JdbcConfig(metadata.jdbcProperties(prepareConfiguration(configuration))));
  }

  /**
   * Returns the effective {@link JdbcConfig#VERIFY_ON_CREATE verify-on-create} setting for this
   * catalog. A relational JDBC catalog verifies its backend at create time by default; an
   * administrator opts out by setting {@code verify-on-create=false} to register a catalog whose
   * backend is temporarily unavailable.
   *
   * @return {@code true} to verify the backend at create (default); {@code false} to skip the check
   */
  @Override
  public boolean shouldValidateOnCreate() {
    Map<String, String> properties = preparedConf != null ? preparedConf : entity().getProperties();
    if (properties == null) {
      return true;
    }
    JdbcCatalogPropertiesMetadata metadata =
        (JdbcCatalogPropertiesMetadata) catalogPropertiesMetadata();
    Map<String, String> effectiveProperties =
        preparedConf != null ? properties : prepareConfiguration(properties);
    return new JdbcConfig(metadata.jdbcProperties(effectiveProperties)).getVerifyOnCreate();
  }

  /**
   * Verifies the backend is reachable at create time with a dedicated, time-bounded one-off probe
   * connection (see {@link JdbcCatalogOperations#probeConnection}). On failure the probe raises a
   * {@link ConnectionFailedException}, which propagates so {@code CatalogManager} rolls back the
   * just-persisted catalog entity.
   *
   * <p>The probe does not borrow from the lazy pool: it opens its own connection bounded by both
   * the connect and the read/login timeout, so a backend that accepts the socket but never speaks
   * the protocol fails fast instead of blocking the metalake write lock. The probe connection is
   * opened, validated and closed within the call, so there is no pool or connection leak.
   */
  @Override
  public void validateOnCreate() {
    try {
      ((JdbcCatalogOperations) ops()).probeConnection(entity().nameIdentifier());
    } catch (RuntimeException e) {
      // Includes ConnectionFailedException; rethrow unchanged so CatalogManager rolls back and the
      // connection-failed taxonomy the caller relies on is preserved.
      throw e;
    } catch (Exception e) {
      // Defensive: the probe only throws runtime exceptions, so wrap any unexpected checked
      // exception without changing the connection-failed taxonomy the caller relies on.
      throw new GravitinoRuntimeException(
          e, "Failed to verify JDBC catalog backend at create: %s", e.getMessage());
    }
  }

  /**
   * @return The {@link JdbcExceptionConverter} to be used by the catalog.
   */
  protected JdbcExceptionConverter createExceptionConverter() {
    return new JdbcExceptionConverter() {};
  }

  /**
   * @return The {@link JdbcTypeConverter} to be used by the catalog.
   */
  protected abstract JdbcTypeConverter createJdbcTypeConverter();

  /**
   * @return The {@link JdbcDatabaseOperations} to be used by the catalog to manage databases in the
   */
  protected abstract JdbcDatabaseOperations createJdbcDatabaseOperations();

  /**
   * @return The {@link JdbcTableOperations} to be used by the catalog to manage tables in the
   */
  protected abstract JdbcTableOperations createJdbcTableOperations();

  /**
   * @return The {@link JdbcColumnDefaultValueConverter} to be used by the catalog
   */
  protected abstract JdbcColumnDefaultValueConverter createJdbcColumnDefaultValueConverter();

  @Override
  public PropertiesMetadata catalogPropertiesMetadata() throws UnsupportedOperationException {
    return CATALOG_PROPERTIES_META;
  }

  @Override
  public PropertiesMetadata schemaPropertiesMetadata() throws UnsupportedOperationException {
    return SCHEMA_PROPERTIES_META;
  }

  @Override
  public PropertiesMetadata tablePropertiesMetadata() throws UnsupportedOperationException {
    return TABLE_PROPERTIES_META;
  }

  /**
   * Resolves the database required by a JDBC provider before accepting its configuration.
   *
   * @param config The catalog configuration.
   * @param databaseFromUrl A driver-backed parser returning the database, or null if absent, and
   *     rejecting invalid URLs.
   * @return A copy of the configuration containing a nonblank database.
   * @throws IllegalArgumentException if the URL is invalid, no database is configured, or the
   *     database names conflict.
   */
  protected static Map<String, String> resolveJdbcDatabase(
      Map<String, String> config, Function<String, String> databaseFromUrl) {
    String database = config.get(JdbcConfig.JDBC_DATABASE.getKey());
    Preconditions.checkArgument(
        !config.containsKey(JdbcConfig.JDBC_DATABASE.getKey()) || StringUtils.isNotBlank(database),
        "jdbc-database must be nonblank when explicitly configured");
    String urlDatabase = databaseFromUrl.apply(new JdbcConfig(config).getJdbcUrl());
    if (!config.containsKey(JdbcConfig.JDBC_DATABASE.getKey())) {
      database = urlDatabase;
    }
    Preconditions.checkArgument(
        StringUtils.isNotBlank(database),
        "jdbc-database must be nonblank; specify it explicitly or include the database in jdbc-url");
    Preconditions.checkArgument(
        StringUtils.isBlank(urlDatabase) || database.equals(urlDatabase),
        "jdbc-database must match the database specified in jdbc-url");
    Map<String, String> resolved = new HashMap<>(config);
    resolved.put(JdbcConfig.JDBC_DATABASE.getKey(), database);
    return resolved;
  }

  /**
   * Ensures the JDBC provider stays listed even when {@code credential-providers} was set
   * explicitly. {@code super} skips {@link #addCatalogSpecificCredentialProviders} in that case.
   * JDBC does not conflict with path-based storage providers, so it remains recoverable via {@code
   * getCredentials} alongside an explicit list.
   *
   * @return catalog properties with credential providers
   */
  @Override
  public Map<String, String> propertiesWithCredentialProviders() {
    Map<String, String> props = super.propertiesWithCredentialProviders();
    String jdbcUser = props.get(JdbcConfig.USERNAME.getKey());
    String jdbcPassword = props.get(JdbcConfig.PASSWORD.getKey());
    if (StringUtils.isNotBlank(jdbcUser) && jdbcPassword != null) {
      ensureCredentialProviderListed(props, JdbcCredential.JDBC_CREDENTIAL_TYPE);
    }
    return props;
  }

  @Override
  protected void addCatalogSpecificCredentialProviders(
      Map<String, String> properties, List<String> credentialProviders) {
    String jdbcUser = properties.get(JdbcConfig.USERNAME.getKey());
    String jdbcPassword = properties.get(JdbcConfig.PASSWORD.getKey());
    if (StringUtils.isNotBlank(jdbcUser) && jdbcPassword != null) {
      credentialProviders.add(JdbcCredential.JDBC_CREDENTIAL_TYPE);
    }
  }
}
