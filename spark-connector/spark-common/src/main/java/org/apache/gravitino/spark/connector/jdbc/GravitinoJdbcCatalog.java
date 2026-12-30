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

package org.apache.gravitino.spark.connector.jdbc;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.MapMaker;
import com.google.common.collect.Maps;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.commons.collections4.MapUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.CredentialInfos;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.spark.connector.PropertiesConverter;
import org.apache.gravitino.spark.connector.SparkTransformConverter;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.gravitino.spark.connector.catalog.BaseCatalog;
import org.apache.spark.sql.catalyst.analysis.NamespaceAlreadyExistsException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.SupportsNamespaces;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.errors.QueryCompilationErrors;
import org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions;
import org.apache.spark.sql.execution.datasources.jdbc.JDBCRDD;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTable;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog;
import org.apache.spark.sql.jdbc.JdbcDialect;
import org.apache.spark.sql.jdbc.JdbcDialects;
import org.apache.spark.sql.jdbc.NoopDialect$;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Function1;
import scala.Tuple2;

public class GravitinoJdbcCatalog extends BaseCatalog {

  private static final Logger LOG = LoggerFactory.getLogger(GravitinoJdbcCatalog.class);

  private static final String PREFER_TIMESTAMP_NTZ = "preferTimestampNTZ";

  private static final List<String> CONNECTION_KEYS =
      Arrays.asList(
          JdbcPropertiesConstants.SPARK_JDBC_URL,
          JdbcPropertiesConstants.SPARK_JDBC_USER,
          JdbcPropertiesConstants.SPARK_JDBC_PASSWORD);

  private boolean useTimestampNtz;

  // The Spark JDBC options the catalog was initialized with, used to read a table's schema again.
  private Map<String, String> jdbcOptions = Collections.emptyMap();

  // The Spark catalog options supplied at initialization, retained when comparing refreshed
  // Gravitino catalog properties because they take precedence over catalog properties.
  private Map<String, String> sparkCatalogOptions = Collections.emptyMap();

  // The connection settings that initialized Spark's JDBC catalog. Spark cannot safely change
  // these settings on an already initialized JDBCTableCatalog.
  private Map<String, String> jdbcConnectionOptions = Collections.emptyMap();

  @Nullable private Instant catalogCreateTime;

  @Override
  protected TableCatalog createAndInitSparkCatalog(
      String name, CaseInsensitiveStringMap options, Map<String, String> properties) {
    Catalog source = gravitinoCatalog();
    Map<String, String> all = jdbcOptions(source, options, properties);
    String url = all.get(JdbcPropertiesConstants.SPARK_JDBC_URL);
    if ("jdbc-oceanbase".equalsIgnoreCase(source.provider())
        && url != null
        && url.regionMatches(true, 0, "jdbc:oceanbase:", 0, "jdbc:oceanbase:".length())
        && JdbcDialects.get(url) == NoopDialect$.MODULE$) {
      all.put(JdbcPropertiesConstants.SPARK_JDBC_URL, OceanBaseDialect.bind(url));
    }
    useTimestampNtz = false;
    if (supportsPreferTimestampNtz()) {
      String value = preferTimestampNtz(options, properties);
      Preconditions.checkArgument(
          "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value),
          "Invalid value '%s' for %s (or %s%s) in catalog %s; use true or false",
          value,
          PREFER_TIMESTAMP_NTZ,
          PropertiesConverter.SPARK_PROPERTY_PREFIX,
          PREFER_TIMESTAMP_NTZ,
          name);
      useTimestampNtz = Boolean.parseBoolean(value);
    }
    // One value drives both the reader and converter for every provider. Explicitly disable NTZ
    // for catalogs that do not support the option, including when Spark's session timestamp type
    // defaults to NTZ.
    setPreferTimestampNtz(all, useTimestampNtz);
    return initializeJdbcTableCatalog(name, options, all);
  }

  /** Initializes the physical catalog and records the exact connection settings it receives. */
  protected final TableCatalog initializeJdbcTableCatalog(
      String name, CaseInsensitiveStringMap options, Map<String, String> all) {
    JDBCTableCatalog jdbcTableCatalog = new JDBCTableCatalog();
    jdbcTableCatalog.initialize(name, new CaseInsensitiveStringMap(all));
    sparkCatalogOptions = new HashMap<>(options.asCaseSensitiveMap());
    jdbcOptions = new HashMap<>(all);
    jdbcConnectionOptions = jdbcConnectionOptions(all);
    return jdbcTableCatalog;
  }

  /**
   * Loads the table from Spark's JDBC catalog. Spark reports any failure to read the table schema,
   * such as a permission the catalog user lacks, as a missing table. Gravitino has already found
   * the table, so read the schema again and report the source's own error instead.
   *
   * @param ident the Spark table identifier
   * @param gravitinoTable the Gravitino table the caller already obtained for this identifier
   * @return the Spark JDBC table
   */
  @Override
  protected Table loadSparkTable(Identifier ident, org.apache.gravitino.rel.Table gravitinoTable) {
    verifyJdbcConnectionUnchanged();
    if ("jdbc-postgresql".equalsIgnoreCase(gravitinoCatalog().provider())) {
      Column[] columns = gravitinoTable.columns();
      if (Arrays.stream(columns).anyMatch(GravitinoJdbcCatalog::isExternalNumeric)) {
        return loadPostgresNumericTable(jdbcOptions, ident, columns);
      }
    }
    return loadJdbcTable(ident);
  }

  /**
   * Loads the physical table after connection validation, preserving provider-specific diagnostics.
   */
  protected Table loadJdbcTable(Identifier ident) {
    try {
      return sparkCatalog.loadTable(readerIdentifier(jdbcOptions, ident));
    } catch (NoSuchTableException e) {
      String table = String.join(".", getDatabase(ident), ident.name());
      Exception sourceError = sourceError(jdbcOptions, ident);
      if (sourceError != null) {
        throw new RuntimeException(
            String.format(
                "Failed to read table %s from the JDBC source: %s",
                table, sourceError.getMessage()),
            sourceError);
      }
      throw new RuntimeException(String.format("Failed to load the real sparkTable: %s", table), e);
    }
  }

  @Override
  protected Catalog initialGravitinoCatalog(String name) {
    // A new session must not inherit the previous session's cached connection settings.
    return refreshGravitinoCatalog();
  }

  @Override
  protected Map<String, String> initializationProperties(Catalog catalog) {
    // Bind the creation time to the same metadata snapshot that supplied the JDBC URL.
    catalogCreateTime = catalogCreateTime(catalog);
    return propertiesWithSecrets(catalog);
  }

  @Override
  protected void validateBeforeTableMutation() {
    verifyJdbcConnectionUnchanged();
  }

  /**
   * Checks that the JDBC settings still match the ones resolved when this catalog was initialized.
   *
   * @throws IllegalStateException if the connection settings changed or the catalog was recreated
   */
  protected final void verifyJdbcConnectionUnchanged() {
    Catalog currentCatalog = refreshGravitinoCatalog();
    Map<String, String> currentOptions =
        jdbcOptions(
            currentCatalog,
            new CaseInsensitiveStringMap(sparkCatalogOptions),
            propertiesWithSecrets(currentCatalog));
    boolean connectionChanged =
        !jdbcConnectionOptions.equals(jdbcConnectionOptions(currentOptions));
    Instant currentCreateTime = catalogCreateTime(currentCatalog);
    boolean catalogRecreated =
        catalogCreateTime != null
            && currentCreateTime != null
            && !catalogCreateTime.equals(currentCreateTime);
    if (connectionChanged || catalogRecreated) {
      throw new IllegalStateException(
          String.format(
              "JDBC catalog %s changed after this Spark session initialized it. "
                  + "Restart the Spark session before accessing the catalog.",
              name()));
    }
  }

  private static Map<String, String> jdbcConnectionOptions(Map<String, String> options) {
    Map<String, String> connectionOptions = new HashMap<>();
    for (String key : CONNECTION_KEYS) {
      if (options.containsKey(key)) {
        connectionOptions.put(key, options.get(key));
      }
    }
    return connectionOptions;
  }

  @Nullable
  private static Instant catalogCreateTime(Catalog catalog) {
    return catalog.auditInfo() == null ? null : catalog.auditInfo().createTime();
  }

  private static boolean isExternalNumeric(Column column) {
    if (!(column.dataType() instanceof Types.ExternalType)) {
      return false;
    }
    String declaration = ((Types.ExternalType) column.dataType()).catalogString();
    return declaration.equals("numeric") || declaration.startsWith("numeric(");
  }

  // Spark inspects every column before projection, even for SELECT id. Infer the JDBC reader
  // schema with text in place of external NUMERIC so it matches SparkJdbcTypeConverter. Keep
  // the original table for scans and DML. Spark's string reader uses ResultSet.getString.
  @VisibleForTesting
  static JDBCTable loadPostgresNumericTable(
      Map<String, String> options, Identifier ident, Column[] columns) {
    JdbcDialect dialect = JdbcDialects.get(options.get(JDBCOptions.JDBC_URL()));
    String table = quotedTable(options, ident, dialect);
    String projection =
        Arrays.stream(columns)
            .map(
                column -> {
                  String name =
                      dialect.quoteIdentifier(
                          needsQuoteEscaping(dialect)
                              ? escapeQuotes(column.name())
                              : column.name());
                  return isExternalNumeric(column) ? "CAST(" + name + " AS TEXT) AS " + name : name;
                })
            .collect(Collectors.joining(", "));
    Map<String, String> tableOptions = new HashMap<>(options);
    tableOptions.put(JDBCOptions.JDBC_TABLE_NAME(), table);
    JDBCOptions physical = new JDBCOptions(toScalaMap(tableOptions));
    tableOptions.put(
        JDBCOptions.JDBC_TABLE_NAME(),
        "(SELECT " + projection + " FROM " + table + ") AS gravitino_schema");
    return SparkJdbcTableBase.withReaderSchema(
        ident, new JDBCOptions(toScalaMap(tableOptions)), physical);
  }

  private static String quotedTable(
      Map<String, String> options, Identifier ident, JdbcDialect dialect) {
    Identifier reader = readerIdentifier(options, ident);
    return Stream.concat(Arrays.stream(reader.namespace()), Stream.of(reader.name()))
        .map(dialect::quoteIdentifier)
        .collect(Collectors.joining("."));
  }

  // Older Spark dialects wrap names in double quotes without escaping embedded quotes.
  // Check the dialect to avoid double escaping when Spark already handles them.
  static boolean needsQuoteEscaping(JdbcDialect dialect) {
    return "\"\"\"".equals(dialect.quoteIdentifier("\""));
  }

  static Identifier readerIdentifier(Map<String, String> options, Identifier ident) {
    String url = options.get(JDBCOptions.JDBC_URL());
    if (url == null || !needsQuoteEscaping(JdbcDialects.get(url))) {
      return ident;
    }
    String[] namespace =
        Arrays.stream(ident.namespace())
            .map(GravitinoJdbcCatalog::escapeQuotes)
            .toArray(String[]::new);
    return Identifier.of(namespace, escapeQuotes(ident.name()));
  }

  static String escapeQuotes(String name) {
    return name.replace("\"", "\"\"");
  }

  /**
   * Reads a table's schema the way Spark's JDBC catalog does and returns the source's error.
   *
   * @param options the catalog's Spark JDBC options
   * @param ident the Spark table identifier
   * @return the source's error, or null if the schema can be read or the URL is unavailable
   */
  @VisibleForTesting
  @Nullable
  static Exception sourceError(Map<String, String> options, Identifier ident) {
    String url = options.get(JDBCOptions.JDBC_URL());
    if (url == null) {
      return null;
    }
    JdbcDialect dialect = JdbcDialects.get(url);
    String table = quotedTable(options, ident, dialect);
    Map<String, String> tableOptions = new HashMap<>(options);
    tableOptions.put(JDBCOptions.JDBC_TABLE_NAME(), table);
    try {
      JDBCRDD.resolveTable(new JDBCOptions(toScalaMap(tableOptions)));
      return null;
    } catch (Exception e) {
      // Scala does not declare checked exceptions, so the SQLException arrives as Exception and
      // can be wrapped. Track visited causes by identity so a cause cycle ends the walk.
      Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
      for (Throwable t = e; t != null && visited.add(t); t = t.getCause()) {
        if (t instanceof SQLException) {
          return (SQLException) t;
        }
      }
      // Spark schema conversion can also fail before a JDBC exception is produced.
      return e;
    }
  }

  // The cast is redundant on Scala 2.12 and required on Scala 2.13.
  @SuppressWarnings({"unchecked", "cast"})
  private static scala.collection.immutable.Map<String, String> toScalaMap(
      Map<String, String> map) {
    // Built entry by entry because the Java-to-Scala map converters differ between Scala 2.12
    // and 2.13.
    scala.collection.immutable.Map<String, String> result =
        scala.collection.immutable.Map$.MODULE$.empty();
    for (Map.Entry<String, String> entry : map.entrySet()) {
      result =
          (scala.collection.immutable.Map<String, String>)
              result.$plus(new Tuple2<>(entry.getKey(), entry.getValue()));
    }
    return result;
  }

  /** Resolves the effective Spark JDBC options for initialization and subsequent validation. */
  protected Map<String, String> jdbcOptions(
      Catalog catalog, CaseInsensitiveStringMap options, Map<String, String> properties) {
    Credential[] credentials;
    try {
      credentials = catalog.supportsCredentials().getCredentials();
    } catch (UnsupportedOperationException e) {
      LOG.debug("Catalog {} does not support credential vending", catalog.name(), e);
      credentials = new Credential[0];
    }
    Map<String, String> enriched = new HashMap<>(properties);
    enriched.putAll(CredentialInfos.nonExpiringCredentialInfo(credentials));
    // Spark treats option names case-insensitively. Fold JDBC bypass aliases before the
    // converter applies catalog properties, session options, and finally vended credentials.
    for (String key : CONNECTION_KEYS) {
      String canonical = PropertiesConverter.SPARK_PROPERTY_PREFIX + key;
      for (String property : properties.keySet()) {
        if (property.startsWith(PropertiesConverter.SPARK_PROPERTY_PREFIX)
            && property.equalsIgnoreCase(canonical)
            && !property.equals(canonical)) {
          enriched.putIfAbsent(canonical, enriched.remove(property));
        }
      }
    }
    Map<String, String> result =
        getPropertiesConverter().toSparkCatalogProperties(options, enriched);
    applyJdbcCredential(credentials, result);
    return result;
  }

  @VisibleForTesting
  static void applyJdbcCredential(Credential[] credentials, Map<String, String> sparkProperties) {
    for (Credential credential : credentials) {
      if (credential instanceof JdbcCredential) {
        JdbcCredential jdbcCredential = (JdbcCredential) credential;
        sparkProperties.put(JdbcPropertiesConstants.SPARK_JDBC_USER, jdbcCredential.jdbcUser());
        sparkProperties.put(
            JdbcPropertiesConstants.SPARK_JDBC_PASSWORD, jdbcCredential.jdbcPassword());
        return;
      }
    }
  }

  @Override
  protected Table createSparkTable(
      Identifier identifier,
      org.apache.gravitino.rel.Table gravitinoTable,
      Table sparkTable,
      TableCatalog sparkCatalog,
      PropertiesConverter propertiesConverter,
      SparkTransformConverter sparkTransformConverter,
      SparkTypeConverter sparkTypeConverter) {
    return new SparkJdbcTable(
        identifier,
        gravitinoTable,
        (JDBCTable) sparkTable,
        propertiesConverter,
        sparkTransformConverter,
        sparkTypeConverter,
        this::verifyJdbcConnectionUnchanged);
  }

  @Override
  protected PropertiesConverter getPropertiesConverter() {
    return JdbcPropertiesConverter.getInstance();
  }

  @Override
  protected SparkTransformConverter getSparkTransformConverter() {
    return new SparkTransformConverter(false);
  }

  @Override
  protected SparkTypeConverter getSparkTypeConverter() {
    return new SparkJdbcTypeConverter(useTimestampNtz);
  }

  /**
   * Returns whether this catalog honors the {@code preferTimestampNTZ} option. PostgreSQL catalogs
   * do. A subclass whose source and Spark JDBC dialect keep zone-free timestamps as wall-clock
   * values can opt in; every other catalog reads with the option off.
   *
   * @return true if the catalog reads {@code preferTimestampNTZ} from its options
   */
  protected boolean supportsPreferTimestampNtz() {
    return "jdbc-postgresql".equalsIgnoreCase(gravitinoCatalog().provider());
  }

  /**
   * Returns the timestamp mode selected when the catalog was initialized. A subclass that overrides
   * {@link #getSparkTypeConverter()} must use it so its converter agrees with the JDBC reader.
   *
   * @return whether zone-free timestamps use Spark TimestampNTZType
   */
  protected boolean useTimestampNtz() {
    return useTimestampNtz;
  }

  @Override
  public void createNamespace(String[] namespace, Map<String, String> metadata)
      throws NamespaceAlreadyExistsException {
    Map<String, String> properties = Maps.newHashMap();
    if (MapUtils.isNotEmpty(metadata)) {
      metadata.forEach(
          (k, v) -> {
            switch (k) {
              case SupportsNamespaces.PROP_COMMENT:
                properties.put(k, v);
                break;
              case SupportsNamespaces.PROP_OWNER:
                break;
              case SupportsNamespaces.PROP_LOCATION:
                throw new RuntimeException(
                    QueryCompilationErrors.cannotCreateJDBCNamespaceUsingProviderError());
              default:
                throw new RuntimeException(
                    QueryCompilationErrors.cannotCreateJDBCNamespaceWithPropertyError(k));
            }
          });
    }
    super.createNamespace(namespace, properties);
  }

  @VisibleForTesting
  static void setPreferTimestampNtz(Map<String, String> properties, boolean value) {
    properties.keySet().removeIf(PREFER_TIMESTAMP_NTZ::equalsIgnoreCase);
    properties.put(PREFER_TIMESTAMP_NTZ, String.valueOf(value));
  }

  /**
   * Resolves the opt-in NTZ option. A Spark catalog option wins over a Gravitino catalog property
   * with the {@code spark.bypass.} prefix, as in {@link
   * PropertiesConverter#toSparkCatalogProperties(CaseInsensitiveStringMap, Map)}.
   */
  private static String preferTimestampNtz(
      CaseInsensitiveStringMap options, Map<String, String> properties) {
    if (options != null && options.containsKey(PREFER_TIMESTAMP_NTZ)) {
      return options.get(PREFER_TIMESTAMP_NTZ);
    }
    if (properties != null) {
      for (Map.Entry<String, String> entry : properties.entrySet()) {
        String key = entry.getKey();
        // The prefix is case-sensitive, as in PropertiesConverter; the Spark option name is not.
        if (key.startsWith(PropertiesConverter.SPARK_PROPERTY_PREFIX)
            && PREFER_TIMESTAMP_NTZ.equalsIgnoreCase(
                key.substring(PropertiesConverter.SPARK_PROPERTY_PREFIX.length()))) {
          return entry.getValue();
        }
      }
    }
    return "false";
  }

  // Spark caches the dialect during JDBCTableCatalog initialization and looks it up again
  // when planning scans. Restrict the JVM-wide registry entry to this catalog's URL object.
  private static final class OceanBaseDialect extends JdbcDialect {
    private static final Set<String> URLS =
        Collections.newSetFromMap(new MapMaker().weakKeys().makeMap());

    static {
      JdbcDialects.registerDialect(new OceanBaseDialect());
    }

    private static String bind(String url) {
      // Weak keys use identity, so an unrelated session using the same URL keeps its dialect.
      String scopedUrl = new String(url);
      URLS.add(scopedUrl);
      return scopedUrl;
    }

    /** Matches only URLs owned by Gravitino OceanBase catalogs. */
    @Override
    public boolean canHandle(String url) {
      return url != null && URLS.contains(url);
    }

    /** Restores the task-local URL binding before Spark builds the executor's JDBC query. */
    @Override
    public Function1<Object, Connection> createConnectionFactory(JDBCOptions options) {
      Function1<Object, Connection> factory = super.createConnectionFactory(options);
      String url = options.url();
      // JDBCRDD serializes this factory and its URL together. The executor receives a new
      // String shared by both, and opens the connection before looking up the scan dialect.
      return (Function1<Object, Connection> & Serializable)
          partitionId -> {
            if (JdbcDialects.get(url) == NoopDialect$.MODULE$) {
              URLS.add(url);
            }
            return factory.apply(partitionId);
          };
    }

    /** Quotes a single MySQL-compatible OceanBase identifier. */
    @Override
    public String quoteIdentifier(String name) {
      return "`" + name.replace("`", "``") + "`";
    }
  }
}
