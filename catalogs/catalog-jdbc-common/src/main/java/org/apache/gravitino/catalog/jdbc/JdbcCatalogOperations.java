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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.catalog.jdbc.config.JdbcConfig;
import org.apache.gravitino.catalog.jdbc.converter.JdbcColumnDefaultValueConverter;
import org.apache.gravitino.catalog.jdbc.converter.JdbcExceptionConverter;
import org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter;
import org.apache.gravitino.catalog.jdbc.operation.DatabaseOperation;
import org.apache.gravitino.catalog.jdbc.operation.JdbcDatabaseOperations;
import org.apache.gravitino.catalog.jdbc.operation.JdbcTableOperations;
import org.apache.gravitino.catalog.jdbc.operation.RequireDatabaseOperation;
import org.apache.gravitino.catalog.jdbc.operation.TableOperation;
import org.apache.gravitino.catalog.jdbc.utils.DataSourceUtils;
import org.apache.gravitino.catalog.jdbc.utils.JdbcConnectionTimeouts;
import org.apache.gravitino.connector.CatalogInfo;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.SupportsSchemas;
import org.apache.gravitino.connector.SupportsTableNameResolution;
import org.apache.gravitino.connector.SupportsTableSourceIdentity;
import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.metrics.MetricsSystem;
import org.apache.gravitino.metrics.source.JdbcCatalogMetricsSource;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.utils.PrincipalUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Operations for interacting with the Jdbc catalog in Apache Gravitino. */
public class JdbcCatalogOperations
    implements CatalogOperations,
        SupportsSchemas,
        TableCatalog,
        SupportsTableNameResolution,
        SupportsTableSourceIdentity {

  private static final String GRAVITINO_ATTRIBUTE_DOES_NOT_EXIST_MSG =
      "The Gravitino id attribute does not exist in properties";

  public static final Logger LOG = LoggerFactory.getLogger(JdbcCatalogOperations.class);

  private JdbcCatalogPropertiesMetadata jdbcCatalogPropertiesMetadata;

  private JdbcTablePropertiesMetadata jdbcTablePropertiesMetadata;

  private final JdbcExceptionConverter exceptionConverter;

  private final JdbcTypeConverter jdbcTypeConverter;

  private final DatabaseOperation databaseOperation;

  private final TableOperation tableOperation;

  private DataSource dataSource;
  private DataSource connections;
  private String jdbcUrl;
  private JdbcConfig jdbcConfig;

  private final JdbcColumnDefaultValueConverter columnDefaultValueConverter;

  private JdbcCatalogMetricsSource catalogMetricsSource;

  public static class JDBCDriverInfo {
    public String name;
    public String version;
    public int majorVersion;
    public int minorVersion;

    public JDBCDriverInfo(String driverName, String version, int majorVersion, int minorVersion) {
      this.name = driverName;
      this.version = version;
      this.majorVersion = majorVersion;
      this.minorVersion = minorVersion;
    }
  }

  /**
   * Constructs a new instance of JdbcCatalogOperations.
   *
   * @param exceptionConverter The exception converter to be used by the operations.
   * @param jdbcTypeConverter The type converter to be used by the operations.
   * @param databaseOperation The database operations to be used by the operations.
   * @param tableOperation The table operations to be used by the operations.
   * @param columnDefaultValueConverter The column default value converter to be used by the
   *     operations.
   */
  public JdbcCatalogOperations(
      JdbcExceptionConverter exceptionConverter,
      JdbcTypeConverter jdbcTypeConverter,
      JdbcDatabaseOperations databaseOperation,
      JdbcTableOperations tableOperation,
      JdbcColumnDefaultValueConverter columnDefaultValueConverter) {
    this.exceptionConverter = exceptionConverter;
    this.jdbcTypeConverter = jdbcTypeConverter;
    this.databaseOperation = databaseOperation;
    this.tableOperation = tableOperation;
    this.columnDefaultValueConverter = columnDefaultValueConverter;
  }

  /**
   * Initializes the Jdbc catalog operations with the provided configuration.
   *
   * @param conf The configuration map for the Jdbc catalog operations.
   * @param info The catalog info associated with this operations instance.
   * @throws RuntimeException if initialization fails.
   */
  @Override
  public void initialize(
      Map<String, String> conf, CatalogInfo info, HasPropertyMetadata propertiesMetadata)
      throws RuntimeException {
    this.jdbcCatalogPropertiesMetadata =
        (JdbcCatalogPropertiesMetadata) propertiesMetadata.catalogPropertiesMetadata();
    this.jdbcTablePropertiesMetadata =
        (JdbcTablePropertiesMetadata) propertiesMetadata.tablePropertiesMetadata();

    Map<String, String> resultConf = this.jdbcCatalogPropertiesMetadata.jdbcProperties(conf);

    this.jdbcConfig = new JdbcConfig(resultConf);
    this.jdbcUrl = jdbcConfig.getJdbcUrl();
    this.dataSource = DataSourceUtils.createDataSource(jdbcConfig);
    try {
      configureDataSource(dataSource, jdbcConfig);
    } catch (RuntimeException e) {
      DataSourceUtils.closeDataSource(dataSource);
      throw e;
    }

    this.connections = new JdbcStartupDataSource(dataSource);
    checkJDBCDriverVersion();
    this.databaseOperation.initialize(connections, exceptionConverter, resultConf);
    this.tableOperation.initialize(
        connections,
        exceptionConverter,
        jdbcTypeConverter,
        columnDefaultValueConverter,
        resultConf);
    if (tableOperation instanceof RequireDatabaseOperation) {
      ((RequireDatabaseOperation) tableOperation).setDatabaseOperation(databaseOperation);
    }

    MetricsSystem metricsSystem = GravitinoEnv.getInstance().metricsSystem();
    // Metrics System could be null in UT.
    if (metricsSystem != null) {
      this.catalogMetricsSource =
          new JdbcCatalogMetricsSource(info.namespace().toString(), info.name());
      catalogMetricsSource.registerDatasourceMetrics(dataSource);
      metricsSystem.register(catalogMetricsSource);
    }
  }

  /**
   * Configures the validated, lazy DBCP data source before any connection is borrowed.
   *
   * <p>The default makes no changes. A connector whose driver does not enforce a login timeout can
   * bound physical connection creation with {@link
   * org.apache.gravitino.utils.BoundedConnectionDriver}:
   *
   * <pre>{@code
   * ((BasicDataSource) dataSource)
   *     .setDriver(
   *         new BoundedConnectionDriver(
   *             DataSourceUtils.configuredDriver(config), config.getConnectTimeoutMs()));
   * }</pre>
   *
   * <p>Implementations must keep the URL, credentials and pool settings that the common JDBC
   * factory applied. They must not borrow connections or start the pool in this hook, and must not
   * retain or close the data source; these operations own its lifecycle. A runtime exception closes
   * the data source and fails initialization.
   *
   * @param dataSource the DBCP data source created by the common JDBC factory
   * @param config validated JDBC configuration
   */
  protected void configureDataSource(DataSource dataSource, JdbcConfig config) {}

  /** Closes the Jdbc catalog and releases the associated client pool. */
  @Override
  public void close() {
    // Metrics System could be null in UT.
    MetricsSystem metricsSystem = GravitinoEnv.getInstance().metricsSystem();
    if (metricsSystem != null && catalogMetricsSource != null) {
      metricsSystem.unregister(catalogMetricsSource);
    }
    DataSourceUtils.closeDataSource(dataSource);
  }

  /**
   * Gets the JDBC driver for the provided JDBC URL.
   *
   * @return The JDBC driver instance if the JDBC URL is not blank; null if the JDBC URL is blank.
   * @throws SQLException if failing to get driver from JDBC URL.
   */
  protected Driver getDriver() throws SQLException {
    if (StringUtils.isBlank(jdbcUrl)) {
      return null;
    }

    return DataSourceUtils.configuredDriver(jdbcConfig);
  }

  /**
   * Initializes the configured driver for provider overrides that still use {@link DriverManager}.
   *
   * <p>The default {@link #getDriver()} instantiates the configured driver directly. Legacy
   * overrides, such as {@link MySQLProtocolCompatibleCatalogOperations#getDriver()}, instead use
   * DriverManager lookup, which requires drivers in catalog-specific libs to register first.
   */
  private void ensureDriverRegistered() {
    String driverClassName = jdbcConfig.getJdbcDriver();
    if (StringUtils.isBlank(driverClassName)) {
      return;
    }
    try {
      Class.forName(driverClassName, true, getClass().getClassLoader());
    } catch (ClassNotFoundException e) {
      // The data source already rejects a missing driver class when the catalog is initialized;
      // leave the lookup to getDriver(), which reports its own error.
    }
  }

  /**
   * Lists the schemas under the given namespace.
   *
   * @param namespace The namespace to list the schemas for.
   * @return An array of {@link NameIdentifier} representing the schemas.
   * @throws NoSuchCatalogException If the provided namespace is invalid or does not exist.
   */
  @Override
  public NameIdentifier[] listSchemas(Namespace namespace) throws NoSuchCatalogException {
    List<String> schemaNames = databaseOperation.listDatabases();
    return schemaNames.stream()
        .map(db -> NameIdentifier.of(namespace, db))
        .toArray(NameIdentifier[]::new);
  }

  /**
   * Performs `show databases` operation to check if the JDBC connection is valid.
   *
   * @param catalogIdent the name of the catalog.
   */
  /**
   * Verifies the backend is reachable using a dedicated, time-bounded one-off connection rather
   * than a pooled one. Unlike {@link #testConnection(NameIdentifier)} (which borrows from the lazy
   * pool, whose connections carry only a connect timeout so normal operations stay unbounded), this
   * probe applies both the connect timeout and the socket-read (and, for PostgreSQL, login) timeout
   * from {@link JdbcConnectionTimeouts#probeConnectionProperties}. That matters because the probe
   * runs under the metalake write lock during catalog creation: a backend that accepts the TCP
   * connection but never speaks the database protocol would otherwise block forever and starve the
   * whole metalake. The connection is opened, validated and closed within this call.
   *
   * @param catalogIdent the identifier of the catalog being verified
   * @throws ConnectionFailedException if the backend cannot be reached within the bounded timeout
   */
  /**
   * Sets just the configuration the backend probe needs ({@link #jdbcConfig} and {@link #jdbcUrl}),
   * without building the connection pool. For tests that exercise {@link #probeConnection} with a
   * fake driver and no real database.
   *
   * @param config the resolved JDBC configuration
   */
  @VisibleForTesting
  void setProbeConfigForTest(JdbcConfig config) {
    this.jdbcConfig = config;
    this.jdbcUrl = config.getJdbcUrl();
  }

  public void probeConnection(NameIdentifier catalogIdent) {
    Driver driver;
    try {
      ensureDriverRegistered();
      driver = getDriver();
    } catch (SQLException e) {
      throw new ConnectionFailedException(
          e,
          "Failed to connect to JDBC catalog at %s: %s",
          hostPortFromJdbcUrl(jdbcUrl),
          e.getMessage());
    }

    Properties properties = new Properties();
    String user = jdbcConfig.getUsername();
    if (user != null) {
      properties.setProperty("user", user);
    }
    String password = jdbcConfig.getPassword();
    if (password != null) {
      properties.setProperty("password", password);
    }
    // Bound both the connect and the read/login timeout for this probe so an accept-but-silent
    // backend fails fast instead of hanging under the metalake write lock.
    JdbcConnectionTimeouts.probeConnectionProperties(jdbcConfig, jdbcUrl)
        .forEach(properties::setProperty);

    try (Connection connection = driver.connect(jdbcUrl, properties)) {
      if (connection == null) {
        throw new ConnectionFailedException(
            "Failed to connect to JDBC catalog at %s: the driver did not accept the URL",
            hostPortFromJdbcUrl(jdbcUrl));
      }
      // A lightweight round trip that confirms the connection is actually usable. isValid() is
      // bounded by the same read timeout applied above.
      connection.getMetaData().getDatabaseProductName();
    } catch (ConnectionFailedException e) {
      throw e;
    } catch (SQLException e) {
      throw new ConnectionFailedException(
          e,
          "Failed to connect to JDBC catalog at %s: %s",
          hostPortFromJdbcUrl(jdbcUrl),
          e.getMessage());
    }
  }

  @Override
  public void testConnection(NameIdentifier catalogIdent) {
    try {
      databaseOperation.listDatabases();
    } catch (ConnectionFailedException e) {
      // Already classified as a connection failure (for example a MySQL access-denied or a
      // PostgreSQL SQLSTATE 08 error). Re-wrap it with the host context so every connection failure
      // satisfies the documented "names the host" contract, preserving the original cause.
      throw new ConnectionFailedException(
          e.getCause() != null ? e.getCause() : e,
          "Failed to connect to JDBC catalog at %s: %s",
          hostPortFromJdbcUrl(jdbcUrl),
          e.getMessage());
    } catch (GravitinoRuntimeException e) {
      if (e.getClass() == GravitinoRuntimeException.class && e.getCause() instanceof SQLException) {
        throw new ConnectionFailedException(
            e.getCause(),
            "Failed to connect to JDBC catalog at %s: %s",
            hostPortFromJdbcUrl(jdbcUrl),
            e.getMessage());
      }
      throw e;
    }
  }

  /**
   * A plain authority: an optional {@code user-info@}, then either a bracketed IPv6 literal or a
   * host of letters/digits/dots/hyphens, then an optional {@code :port}. Deliberately strict so
   * that credential-bearing forms the driver also accepts — MySQL's key-value authority {@code
   * (host=..,password=..)} and its {@code address=(host=..)(password=..)} form — do NOT match and
   * are reported as {@code "unknown"} instead of leaking the password.
   */
  private static final Pattern HOST_PORT_AUTHORITY =
      Pattern.compile("^(?:[^@/]*@)?(\\[[0-9A-Fa-f:]+\\]|[A-Za-z0-9.\\-]+)(?::\\d+)?$");

  /**
   * Extracts {@code host:port} from a {@code jdbc:subprotocol://host:port/...} URL for use in a
   * connection-failure message. Returns {@code "unknown"} whenever the authority is not a plain
   * {@code host[:port]} (including a URL with no {@code ://} authority, or MySQL key-value / {@code
   * address=(...)} host syntaxes) rather than the raw URL, because the raw URL and those
   * alternative syntaxes can carry credentials (for example {@code jdbc:postgresql:db?password=...}
   * or {@code jdbc:mysql://(host=h,password=s)/db}) that must not leak into the exception, the REST
   * response, or the server logs. Any user-info is stripped. Never throws, so message formatting
   * cannot mask the original connection failure.
   *
   * @param url the JDBC URL stored for this catalog
   * @return a {@code host:port} (or {@code host}) description, or {@code "unknown"} when it is not
   *     a plain host authority
   */
  static String hostPortFromJdbcUrl(String url) {
    if (StringUtils.isBlank(url)) {
      return "unknown";
    }
    int schemeEnd = url.indexOf("://");
    if (schemeEnd < 0) {
      return "unknown";
    }
    int authorityStart = schemeEnd + "://".length();
    // The authority ends at the first '/', '?', or ';' following it.
    int authorityEnd = url.length();
    for (int i = authorityStart; i < url.length(); i++) {
      char c = url.charAt(i);
      if (c == '/' || c == '?' || c == ';') {
        authorityEnd = i;
        break;
      }
    }
    String authority = url.substring(authorityStart, authorityEnd);
    // Only accept a plain host[:port] authority; anything else (blank, or a credential-bearing
    // key-value / address=(...) form) is reported as unknown rather than risking a leak.
    if (!HOST_PORT_AUTHORITY.matcher(authority).matches()) {
      return "unknown";
    }
    // Strip any user-info ("user@host:port"); keep only the host:port part.
    int at = authority.lastIndexOf('@');
    if (at >= 0) {
      authority = authority.substring(at + 1);
    }
    return StringUtils.isBlank(authority) ? "unknown" : authority;
  }

  /**
   * Creates a new schema with the provided identifier, comment and metadata.
   *
   * @param ident The identifier of the schema to create.
   * @param comment The comment for the schema.
   * @param properties The properties for the schema.
   * @return The created {@link JdbcSchema}.
   * @throws NoSuchCatalogException If the provided namespace is invalid or does not exist.
   * @throws SchemaAlreadyExistsException If a schema with the same name already exists.
   */
  @Override
  public JdbcSchema createSchema(
      NameIdentifier ident, String comment, Map<String, String> properties)
      throws NoSuchCatalogException, SchemaAlreadyExistsException {

    StringIdentifier identifier = StringIdentifier.fromProperties(properties);
    Preconditions.checkArgument(identifier != null, GRAVITINO_ATTRIBUTE_DOES_NOT_EXIST_MSG);
    String notAllowedKey =
        properties.keySet().stream()
            .filter(s -> !StringUtils.equals(s, StringIdentifier.ID_KEY))
            .collect(Collectors.joining(","));
    if (StringUtils.isNotEmpty(notAllowedKey)) {
      LOG.warn("The properties [{}] are not allowed to be set in the jdbc schema", notAllowedKey);
    }
    HashMap<String, String> resultProperties = Maps.newHashMap(properties);
    resultProperties.remove(StringIdentifier.ID_KEY);
    databaseOperation.create(
        ident.name(), StringIdentifier.addToComment(identifier, comment), resultProperties);
    return JdbcSchema.builder()
        .withName(ident.name())
        .withProperties(resultProperties)
        .withComment(comment)
        .withAuditInfo(
            AuditInfo.builder().withCreator(currentUser()).withCreateTime(Instant.now()).build())
        .build();
  }

  /**
   * Loads the schema with the provided identifier.
   *
   * @param ident The identifier of the schema to load.
   * @return The loaded {@link JdbcSchema}.
   * @throws NoSuchSchemaException If the schema with the provided identifier does not exist.
   */
  @Override
  public JdbcSchema loadSchema(NameIdentifier ident) throws NoSuchSchemaException {
    JdbcSchema load = databaseOperation.load(ident.name());
    String comment = load.comment();
    StringIdentifier id = StringIdentifier.fromComment(comment);
    if (id == null) {
      LOG.debug("The schema {} does not contain Gravitino id attribute in the comment", ident);
      return load;
    }
    Map<String, String> properties =
        load.properties() == null ? Maps.newHashMap() : Maps.newHashMap(load.properties());
    return JdbcSchema.builder()
        .withAuditInfo(load.auditInfo())
        .withName(load.name())
        .withComment(StringIdentifier.removeIdFromComment(load.comment()))
        .withProperties(StringIdentifier.newPropertiesWithId(id, properties))
        .build();
  }

  /**
   * Alters the schema with the provided identifier according to the specified changes.
   *
   * @param ident The identifier of the schema to alter.
   * @param changes The changes to apply to the schema.
   * @return The altered {@link JdbcSchema}.
   * @throws NoSuchSchemaException If the schema with the provided identifier does not exist.
   */
  @Override
  public JdbcSchema alterSchema(NameIdentifier ident, SchemaChange... changes)
      throws NoSuchSchemaException {
    throw new UnsupportedOperationException("jdbc-catalog does not support alter the schema");
  }

  /**
   * Drops the schema with the provided identifier.
   *
   * @param ident The identifier of the schema to drop.
   * @param cascade If set to true, drops all the tables in the schema as well.
   * @return true if the schema is successfully dropped; false if the schema does not exist.
   * @throws NonEmptySchemaException If the schema is not empty and 'cascade' is set to false.
   */
  @Override
  public boolean dropSchema(NameIdentifier ident, boolean cascade) throws NonEmptySchemaException {
    return databaseOperation.delete(ident.name(), cascade);
  }

  /**
   * Lists all the tables under the specified namespace.
   *
   * @param namespace The namespace to list tables for.
   * @return An array of {@link NameIdentifier} representing the tables in the namespace.
   * @throws NoSuchSchemaException If the schema with the provided namespace does not exist.
   */
  @Override
  public NameIdentifier[] listTables(Namespace namespace) throws NoSuchSchemaException {
    String databaseName = NameIdentifier.of(namespace.levels()).name();
    return tableOperation.listTables(databaseName).stream()
        .map(table -> NameIdentifier.of(namespace, table))
        .toArray(NameIdentifier[]::new);
  }

  /**
   * Loads a table from the Jdbc.
   *
   * @param tableIdent The identifier of the table to load.
   * @return The loaded JdbcTable instance representing the table.
   * @throws NoSuchTableException If the specified table does not exist in the Jdbc.
   */
  @Override
  public Table loadTable(NameIdentifier tableIdent) throws NoSuchTableException {
    String databaseName = NameIdentifier.of(tableIdent.namespace().levels()).name();
    String tableName = tableIdent.name();
    JdbcTable load = tableOperation.load(databaseName, tableName);
    Map<String, String> properties =
        load.properties() == null
            ? Maps.newHashMap()
            : jdbcTablePropertiesMetadata.convertFromJdbcProperties(load.properties());
    String comment = load.comment();
    StringIdentifier id = StringIdentifier.fromComment(comment);
    if (id == null) {
      LOG.warn(
          "The table {} comment {} does not contain Gravitino id attribute", tableName, comment);
    } else {
      properties = StringIdentifier.newPropertiesWithId(id, properties);
      // Remove id from comment
      comment = StringIdentifier.removeIdFromComment(comment);
    }
    return JdbcTable.builder()
        .withAuditInfo(load.auditInfo())
        .withName(tableName)
        .withColumns(load.columns())
        .withAuditInfo(load.auditInfo())
        .withSortOrders(load.sortOrder())
        .withComment(comment)
        .withProperties(properties)
        .withDistribution(load.distribution())
        .withIndexes(load.index())
        .withPartitioning(load.partitioning())
        .withDatabaseName(databaseName)
        .withTableOperation(tableOperation)
        .build();
  }

  /**
   * {@inheritDoc}
   *
   * <p>Delegates to {@link TableOperation#resolveTableName(String, String)}; the default backend
   * implementation returns the normalized name unchanged, so this is a no-op unless a backend
   * overrides it.
   */
  @Override
  public NameIdentifier resolveTableName(NameIdentifier normalizedIdent) {
    String databaseName = NameIdentifier.of(normalizedIdent.namespace().levels()).name();
    String resolved = tableOperation.resolveTableName(databaseName, normalizedIdent.name());
    return resolved.equals(normalizedIdent.name())
        ? normalizedIdent
        : NameIdentifier.of(normalizedIdent.namespace(), resolved);
  }

  /**
   * {@inheritDoc}
   *
   * <p>Delegates to {@link TableOperation#loadTableSourceIdentity(String, String)}; the default
   * backend implementation reports no identity, so this is a no-op unless a backend overrides it.
   */
  @Override
  public String loadTableSourceIdentity(NameIdentifier ident) throws NoSuchTableException {
    String databaseName = NameIdentifier.of(ident.namespace().levels()).name();
    return tableOperation.loadTableSourceIdentity(databaseName, ident.name());
  }

  /**
   * Apply the {@link TableChange change} to an existing Jdbc table.
   *
   * @param tableIdent The identifier of the table to alter.
   * @param changes The changes to apply to the table.
   * @return The altered JdbcTable instance representing the table.
   * @throws NoSuchTableException This exception will not be thrown in this method.
   * @throws IllegalArgumentException This exception will not be thrown in this method.
   */
  @Override
  public Table alterTable(NameIdentifier tableIdent, TableChange... changes)
      throws NoSuchTableException, IllegalArgumentException {
    Optional<TableChange> renameTableOptional =
        Arrays.stream(changes)
            .filter(tableChange -> tableChange instanceof TableChange.RenameTable)
            .reduce((a, b) -> b);
    if (renameTableOptional.isPresent()) {
      String otherChange =
          Arrays.stream(changes)
              .filter(tableChange -> !(tableChange instanceof TableChange.RenameTable))
              .map(String::valueOf)
              .collect(Collectors.joining(", "));
      Preconditions.checkArgument(
          StringUtils.isEmpty(otherChange),
          String.format("A table rename cannot be combined with other changes: %s", otherChange));
      return renameTable(tableIdent, (TableChange.RenameTable) renameTableOptional.get());
    }
    return internalAlterTable(tableIdent, changes);
  }

  /**
   * Drops a table from the Jdbc.
   *
   * @param tableIdent The identifier of the table to drop.
   * @return true if the table is successfully dropped; false if the table does not exist.
   */
  @Override
  public boolean dropTable(NameIdentifier tableIdent) {
    String databaseName = NameIdentifier.of(tableIdent.namespace().levels()).name();
    return tableOperation.drop(databaseName, tableIdent.name());
  }

  /**
   * Creates a new table in the Jdbc.
   *
   * @param tableIdent The identifier of the table to create.
   * @param columns The array of columns for the new table.
   * @param comment The comment for the new table.
   * @param properties The properties for the new table.
   * @param partitioning The partitioning for the new table.
   * @param indexes The indexes for the new table.
   * @return The newly created JdbcTable instance.
   * @throws NoSuchSchemaException If the schema for the table does not exist.
   * @throws TableAlreadyExistsException If the table with the same name already exists.
   */
  @Override
  public Table createTable(
      NameIdentifier tableIdent,
      Column[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitioning,
      Distribution distribution,
      SortOrder[] sortOrders,
      Index[] indexes)
      throws NoSuchSchemaException, TableAlreadyExistsException {
    JdbcTableOperations jdbcTableOperations = (JdbcTableOperations) tableOperation;
    if (!jdbcTableOperations.supportsTableSortOrder()
        && sortOrders != null
        && sortOrders.length > 0) {
      throw new IllegalArgumentException(
          String.format(
              "Cannot create table %s: %s",
              tableIdent, jdbcTableOperations.unsupportedTableSortOrderMessage()));
    }

    StringIdentifier identifier = StringIdentifier.fromProperties(properties);
    Preconditions.checkArgument(identifier != null, GRAVITINO_ATTRIBUTE_DOES_NOT_EXIST_MSG);
    // The properties we write to the database do not require the id field, so it needs to be
    // removed.
    HashMap<String, String> resultProperties =
        Maps.newHashMap(jdbcTablePropertiesMetadata.transformToJdbcProperties(properties));
    JdbcColumn[] jdbcColumns =
        Arrays.stream(columns)
            .map(
                column ->
                    JdbcColumn.builder()
                        .withName(column.name())
                        .withType(column.dataType())
                        .withComment(column.comment())
                        .withNullable(column.nullable())
                        .withAutoIncrement(column.autoIncrement())
                        .withDefaultValue(column.defaultValue())
                        .build())
            .toArray(JdbcColumn[]::new);
    String databaseName = NameIdentifier.of(tableIdent.namespace().levels()).name();
    String tableName = tableIdent.name();

    tableOperation.create(
        databaseName,
        tableName,
        jdbcColumns,
        StringIdentifier.addToComment(identifier, comment),
        resultProperties,
        partitioning,
        distribution,
        indexes,
        sortOrders);

    return JdbcTable.builder()
        .withAuditInfo(
            AuditInfo.builder().withCreator(currentUser()).withCreateTime(Instant.now()).build())
        .withName(tableName)
        .withColumns(columns)
        .withComment(comment)
        .withProperties(jdbcTablePropertiesMetadata.convertFromJdbcProperties(resultProperties))
        .withPartitioning(partitioning)
        .withSortOrders(sortOrders)
        .withDistribution(distribution)
        .withIndexes(indexes)
        .withDatabaseName(databaseName)
        .withTableOperation(tableOperation)
        .build();
  }

  /**
   * Purges a table from the Jdbc.
   *
   * @param tableIdent The identifier of the table to purge.
   * @return true if the table is successfully purged; false if the table does not exist.
   * @throws UnsupportedOperationException If the table type is EXTERNAL_TABLE, it cannot be purged.
   */
  @Override
  public boolean purgeTable(NameIdentifier tableIdent) throws UnsupportedOperationException {
    String databaseName = NameIdentifier.of(tableIdent.namespace().levels()).name();
    return tableOperation.purge(databaseName, tableIdent.name());
  }

  /**
   * Perform name change operations on the Jdbc.
   *
   * @param tableIdent tableIdent of this table.
   * @param renameTable Table Change to modify the table name.
   * @return Returns the table for Iceberg.
   * @throws NoSuchTableException
   * @throws IllegalArgumentException
   */
  private Table renameTable(NameIdentifier tableIdent, TableChange.RenameTable renameTable)
      throws NoSuchTableException, IllegalArgumentException {
    Preconditions.checkArgument(
        !renameTable.getNewSchemaName().isPresent(), "Does not support rename schema yet");
    String databaseName = NameIdentifier.of(tableIdent.namespace().levels()).name();
    tableOperation.rename(databaseName, tableIdent.name(), renameTable.getNewName());
    return loadTable(NameIdentifier.of(tableIdent.namespace(), renameTable.getNewName()));
  }

  /**
   * Get the JDBC driver name and version
   *
   * @return Returns the JDBC driver info
   */
  public JDBCDriverInfo getDiverInfo() {
    try (Connection conn = connections.getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();
      return new JDBCDriverInfo(
          metaData.getDriverName(),
          metaData.getDriverVersion(),
          metaData.getDriverMajorVersion(),
          metaData.getDriverMinorVersion());
    } catch (final SQLException se) {
      throw new ConnectionFailedException(
          se, "Failed to connect to JDBC catalog: %s", se.getMessage());
    }
  }

  /** Check if the JDBC driver version is supported. If not, throw an exception. */
  public void checkJDBCDriverVersion() {}

  private Table internalAlterTable(NameIdentifier tableIdent, TableChange... changes)
      throws NoSuchTableException, IllegalArgumentException {
    String databaseName = NameIdentifier.of(tableIdent.namespace().levels()).name();
    TableChange[] resultChanges = replaceJdbcProperties(changes);
    tableOperation.alterTable(databaseName, tableIdent.name(), resultChanges);
    return loadTable(tableIdent);
  }

  private TableChange[] replaceJdbcProperties(TableChange[] changes) {
    // Replace jdbc properties
    return Arrays.stream(changes)
        .flatMap(
            tableChange -> {
              if (tableChange instanceof TableChange.SetProperty) {
                TableChange.SetProperty setProperty = (TableChange.SetProperty) tableChange;
                Map<String, String> jdbcProperties =
                    jdbcTablePropertiesMetadata.transformToJdbcProperties(
                        Collections.singletonMap(
                            setProperty.getProperty(), setProperty.getValue()));
                return jdbcProperties.entrySet().stream()
                    .map(entry -> TableChange.setProperty(entry.getKey(), entry.getValue()));
              } else if (tableChange instanceof TableChange.RemoveProperty) {
                TableChange.RemoveProperty removeProperty =
                    (TableChange.RemoveProperty) tableChange;
                Map<String, String> jdbcProperties =
                    jdbcTablePropertiesMetadata.transformToJdbcProperties(
                        Collections.singletonMap(removeProperty.getProperty(), null));
                return jdbcProperties.keySet().stream().map(TableChange::removeProperty);
              } else {
                return Stream.of(tableChange);
              }
            })
        .toArray(TableChange[]::new);
  }

  private static String currentUser() {
    return PrincipalUtils.getCurrentUserName();
  }
}
