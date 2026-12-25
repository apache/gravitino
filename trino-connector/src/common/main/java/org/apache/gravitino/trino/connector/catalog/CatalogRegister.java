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

import static org.apache.gravitino.trino.connector.GravitinoConfig.GRAVITINO_DYNAMIC_CONNECTOR;
import static org.apache.gravitino.trino.connector.GravitinoConfig.GRAVITINO_DYNAMIC_CONNECTOR_CATALOG_CONFIG;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableSet;
import io.airlift.log.Logger;
import io.trino.jdbc.TrinoDriver;
import io.trino.spi.TrinoException;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.trino.connector.GravitinoConfig;
import org.apache.gravitino.trino.connector.GravitinoErrorCode;
import org.apache.gravitino.trino.connector.catalog.iceberg.IcebergConnectorAdapter;
import org.apache.gravitino.trino.connector.metadata.GravitinoCatalog;
import org.apache.gravitino.trino.connector.security.GravitinoAuthProvider;

/**
 * This class dynamically register the Catalog managed by Apache Gravitino into Trino using Trino
 * CREATE CATALOG statement. It allows the catalog to be used in Trino like a regular Trino catalog.
 */
public class CatalogRegister {

  private static final Logger LOG = Logger.get(CatalogRegister.class);

  private static final int EXECUTE_QUERY_MAX_RETRIES = 6;
  private static final int EXECUTE_QUERY_BACKOFF_TIME_SECOND = 5;
  private static final String REGISTRATION_ID_PROPERTY =
      "__gravitino.dynamic.connector.registration-id";

  private static final String SSL_VERIFICATION_FULL = "FULL";
  private static final String SSL_VERIFICATION_CA = "CA";
  private static final String SSL_VERIFICATION_NONE = "NONE";
  private static final Set<String> SSL_VERIFICATION_MODES =
      ImmutableSet.of(SSL_VERIFICATION_FULL, SSL_VERIFICATION_CA, SSL_VERIFICATION_NONE);
  // Best-effort keyword match on the property key; it cannot catch a sensitive value under a name
  // that doesn't contain one of these words. Kept as a single constant so the SQL and JSON
  // variants below can't drift apart when a keyword is added.
  private static final String SECRET_KEY_NAME_PATTERN =
      "credential|token|secret|password|passphrase|passcode";

  private static final Pattern SECRET_PROPERTY_PATTERN =
      Pattern.compile(
          "\"([^\"]*(?:" + SECRET_KEY_NAME_PATTERN + ")[^\"]*)\"\\s*=\\s*'([^']*)'",
          Pattern.CASE_INSENSITIVE);

  // Matches "key":"value" style secret assignments inside the serialized GravitinoCatalog JSON
  // that GRAVITINO_DYNAMIC_CONNECTOR_CATALOG_CONFIG carries (e.g. "jdbc-password":"..." or
  // "s3-secret-key":"..."), which SECRET_PROPERTY_PATTERN's SQL-assignment shape does not match.
  private static final Pattern SECRET_JSON_PROPERTY_PATTERN =
      Pattern.compile(
          "\"([^\"]*(?:" + SECRET_KEY_NAME_PATTERN + ")[^\"]*)\"\\s*:\\s*\"([^\"]*)\"",
          Pattern.CASE_INSENSITIVE);

  private Connection connection;
  private volatile String lastConnectionError;
  private String catalogStoreDirectory;
  private GravitinoConfig config;

  /**
   * Whether the Trino server currently answers over the connector's own JDBC connection.
   *
   * <p>Probed on every call rather than latched once: this gates a load cycle, and the connection
   * is created lazily, so a coordinator that was reachable when the connector started can be gone
   * by the next cycle. Answering from a past probe would keep the loop issuing statements over a
   * connection that no longer works, and would report each catalog failing separately instead of
   * the one reason they all did.
   *
   * @return true if the Trino server answered
   */
  boolean isTrinoReachable() {
    String command = "SELECT 1";
    try (Statement statement = connection.createStatement()) {
      boolean reachable = statement.execute(command);
      lastConnectionError = null;
      return reachable;
    } catch (Exception e) {
      // Keep the reason: wrong credentials, a wrong port and a coordinator that is still booting
      // are indistinguishable to the caller otherwise, and only the first two are actionable.
      lastConnectionError = e.getMessage() == null ? e.getClass().getName() : e.getMessage();
      LOG.warn("The Trino server is not reachable: %s", lastConnectionError);
      return false;
    }
  }

  /**
   * Retrieves the error from the last failed attempt to reach the Trino server.
   *
   * @return the error message, null if the Trino server was reached
   */
  @Nullable
  String getLastConnectionError() {
    return lastConnectionError;
  }

  /**
   * Initializes the catalog register with the specified Trino connector context and Gravitino
   * configuration.
   *
   * @param config the Gravitino configuration
   * @throws Exception if the catalog register fails to initialize
   */
  public void init(GravitinoConfig config) throws Exception {
    this.config = config;

    TrinoDriver driver = new TrinoDriver();
    Properties properties = buildJdbcProperties(config);
    String jdbcUri = config.getTrinoJdbcURI();
    try {
      connection = driver.connect(jdbcUri, properties);
    } catch (SQLException e) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR,
          String.format(
              "Failed to initialize the Trino connection to %s (TLS %s).",
              jdbcUri, config.isTrinoJdbcSslEnabled() ? "enabled" : "disabled"),
          e);
    }

    catalogStoreDirectory = config.getCatalogConfigDirectory();
    if (!Files.exists(Path.of(catalogStoreDirectory))) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_MISSING_CONFIG,
          String.format(
              "Error config for Trino catalog store directory %s, file not found",
              catalogStoreDirectory));
    }
  }

  /**
   * Builds the JDBC properties used by the internal connection to the Trino coordinator.
   *
   * <p>The properties derived from the dedicated {@code trino.jdbc.*} configurations are applied
   * first, then the raw driver properties configured with the {@code trino.jdbc.properties.} prefix
   * are applied on top of them, so that any driver property can be overridden.
   *
   * @param config the Gravitino configuration
   * @return the JDBC properties
   */
  @VisibleForTesting
  static Properties buildJdbcProperties(GravitinoConfig config) {
    boolean sslEnabled = config.isTrinoJdbcSslEnabled();
    String verification = config.getTrinoJdbcSslVerification();
    String truststorePath = config.getTrinoJdbcSslTruststorePath();
    String truststorePassword = config.getTrinoJdbcSslTruststorePassword();
    String truststoreType = config.getTrinoJdbcSslTruststoreType();
    String keystorePath = config.getTrinoJdbcSslKeystorePath();
    String keystorePassword = config.getTrinoJdbcSslKeystorePassword();
    String keystoreType = config.getTrinoJdbcSslKeystoreType();
    String roles = config.getTrinoJdbcRoles();

    validateSslConfig(
        sslEnabled,
        verification,
        truststorePath,
        truststorePassword,
        truststoreType,
        keystorePath,
        keystorePassword,
        keystoreType);

    Properties properties = new Properties();
    properties.put("user", config.getTrinoUser());
    String password = config.getTrinoPassword();
    if (StringUtils.isNotEmpty(password)) {
      properties.put("password", password);
    }

    if (sslEnabled) {
      properties.put("SSL", "true");
      properties.put("SSLVerification", verification);
      if (StringUtils.isNotBlank(truststorePath)) {
        properties.put("SSLTrustStorePath", truststorePath);
      }
      if (StringUtils.isNotEmpty(truststorePassword)) {
        properties.put("SSLTrustStorePassword", truststorePassword);
      }
      if (StringUtils.isNotBlank(truststoreType)) {
        properties.put("SSLTrustStoreType", truststoreType);
      }
      if (StringUtils.isNotBlank(keystorePath)) {
        properties.put("SSLKeyStorePath", keystorePath);
      }
      if (StringUtils.isNotEmpty(keystorePassword)) {
        properties.put("SSLKeyStorePassword", keystorePassword);
      }
      if (StringUtils.isNotBlank(keystoreType)) {
        properties.put("SSLKeyStoreType", keystoreType);
      }
    }

    if (StringUtils.isNotBlank(roles)) {
      properties.put("roles", roles);
    }

    Map<String, String> extraProperties = config.getTrinoJdbcExtraProperties();
    if (!extraProperties.isEmpty()) {
      // Log the names only, the values may contain credentials.
      LOG.debug("Applying extra Trino JDBC properties: %s", extraProperties.keySet());
      extraProperties.keySet().stream()
          .filter(key -> key.startsWith("SSL") && properties.containsKey(key))
          .forEach(
              key ->
                  LOG.warn(
                      "Extra Trino JDBC property '%s' overrides the TLS setting derived from the "
                          + "dedicated configuration and is applied without validation",
                      key));
      properties.putAll(extraProperties);
    }

    String jdbcPrincipal = properties.getProperty("KerberosPrincipal");
    if (StringUtils.isNotBlank(jdbcPrincipal)) {
      properties.put("KerberosPrincipal", GravitinoAuthProvider.resolveHostPlaceholder(jdbcPrincipal));
    }
    return properties;
  }

  private static void validateSslConfig(
      boolean sslEnabled,
      String verification,
      String truststorePath,
      String truststorePassword,
      String truststoreType,
      String keystorePath,
      String keystorePassword,
      String keystoreType) {
    if (!SSL_VERIFICATION_MODES.contains(verification)) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_ILLEGAL_ARGUMENT,
          String.format(
              "Invalid value for config 'trino.jdbc.ssl.verification': expected one of %s, got: %s",
              SSL_VERIFICATION_MODES, verification));
    }

    if (!sslEnabled) {
      if (!SSL_VERIFICATION_FULL.equals(verification)) {
        throw new TrinoException(
            GravitinoErrorCode.GRAVITINO_ILLEGAL_ARGUMENT,
            "Config 'trino.jdbc.ssl.verification' requires TLS to be enabled either by an HTTPS "
                + "'discovery.uri' or by 'trino.jdbc.ssl.enabled=true'");
      }
      checkRequiresSslEnabled("trino.jdbc.ssl.truststore.path", truststorePath);
      checkRequiresSslEnabled("trino.jdbc.ssl.truststore.password", truststorePassword);
      checkRequiresSslEnabled("trino.jdbc.ssl.truststore.type", truststoreType);
      checkRequiresSslEnabled("trino.jdbc.ssl.keystore.path", keystorePath);
      checkRequiresSslEnabled("trino.jdbc.ssl.keystore.password", keystorePassword);
      checkRequiresSslEnabled("trino.jdbc.ssl.keystore.type", keystoreType);
      return;
    }

    validateKeystoreConfig(verification, keystorePath, keystorePassword, keystoreType);

    if (StringUtils.isBlank(truststorePath)) {
      // The driver falls back to the default JVM truststore, which the password and the type of a
      // truststore that was never configured have nothing to apply to.
      checkRequires(
          "trino.jdbc.ssl.truststore.password",
          truststorePassword,
          "trino.jdbc.ssl.truststore.path");
      checkRequires(
          "trino.jdbc.ssl.truststore.type", truststoreType, "trino.jdbc.ssl.truststore.path");
      return;
    }

    if (SSL_VERIFICATION_NONE.equals(verification)) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_ILLEGAL_ARGUMENT,
          "Config 'trino.jdbc.ssl.truststore.path' cannot be used with "
              + "'trino.jdbc.ssl.verification' = NONE");
    }
    if (!Files.exists(Path.of(truststorePath))) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_MISSING_CONFIG,
          String.format(
              "The truststore file configured by 'trino.jdbc.ssl.truststore.path' does not exist: %s",
              truststorePath));
    }
  }

  private static void validateKeystoreConfig(
      String verification, String keystorePath, String keystorePassword, String keystoreType) {
    if (StringUtils.isBlank(keystorePath)) {
      checkRequires(
          "trino.jdbc.ssl.keystore.password", keystorePassword, "trino.jdbc.ssl.keystore.path");
      checkRequires("trino.jdbc.ssl.keystore.type", keystoreType, "trino.jdbc.ssl.keystore.path");
      return;
    }
    if (SSL_VERIFICATION_NONE.equals(verification)) {
      // The driver rejects the keystore properties in this combination, so fail with a config
      // error here rather than letting it surface as a connection failure.
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_ILLEGAL_ARGUMENT,
          "Config 'trino.jdbc.ssl.keystore.path' cannot be used with "
              + "'trino.jdbc.ssl.verification' = NONE");
    }
    if (!Files.exists(Path.of(keystorePath))) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_MISSING_CONFIG,
          String.format(
              "The keystore file configured by 'trino.jdbc.ssl.keystore.path' does not exist: %s",
              keystorePath));
    }
  }

  private static void checkRequires(String key, String value, String requiredKey) {
    if (StringUtils.isNotEmpty(value)) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_ILLEGAL_ARGUMENT,
          String.format("Config '%s' requires '%s' to be set", key, requiredKey));
    }
  }

  private static void checkRequiresSslEnabled(String key, String value) {
    if (StringUtils.isNotEmpty(value)) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_ILLEGAL_ARGUMENT,
          String.format(
              "Config '%s' requires TLS to be enabled either by an HTTPS 'discovery.uri' or by "
                  + "'trino.jdbc.ssl.enabled=true'",
              key));
    }
  }

  @VisibleForTesting
  void setConfigForTesting(GravitinoConfig config) {
    this.config = config;
  }

  @VisibleForTesting
  String generateCreateCatalogCommand(String name, GravitinoCatalog gravitinoCatalog)
      throws Exception {
    GravitinoCatalog catalogToRegister =
        IcebergConnectorAdapter.embedDiscoveredIcebergRestUri(gravitinoCatalog, config);
    // Trino caches connectors by the catalog properties' version, even after DROP CATALOG.
    // Each registration needs a distinct version so a rapid re-enable builds a fresh connector.
    return String.format(
        "CREATE CATALOG %s USING gravitino WITH ( \"%s\" = 'true', \"%s\" = '%s', \"%s\" = '%s', %s)",
        name,
        GRAVITINO_DYNAMIC_CONNECTOR,
        GRAVITINO_DYNAMIC_CONNECTOR_CATALOG_CONFIG,
        GravitinoCatalog.toJson(catalogToRegister),
        REGISTRATION_ID_PROPERTY,
        UUID.randomUUID(),
        config.toCatalogConfig());
  }

  /**
   * Renders a throwable, stack trace and cause chain included, with every secret it carries masked.
   *
   * <p>Logging a throwable directly would print the driver's own message, which for a failed CREATE
   * CATALOG can hold the credentials the statement embedded. Rendering it here first is what makes
   * that impossible, and it leaves the exception itself untouched. Cause cycles are handled by the
   * JDK's own stack trace printer.
   *
   * @param e the throwable to render
   * @return the rendered throwable with every secret value replaced
   */
  public static String describe(Throwable e) {
    return redactSecrets(Throwables.getStackTraceAsString(e));
  }

  /**
   * Masks the values of the secret bearing properties of a CREATE CATALOG statement, in both its
   * SQL assignments and the catalog JSON it carries.
   *
   * <p>Applied where a message is rendered for a user or a log rather than to the exceptions
   * themselves, so that the original failure keeps its type and its cause chain.
   *
   * @param createCatalogCommand the text to redact
   * @return the text with every secret value replaced
   */
  public static String redactSecrets(String createCatalogCommand) {
    return redactJsonSecrets(redactSqlSecrets(createCatalogCommand));
  }

  private static String redactSqlSecrets(String createCatalogCommand) {
    Matcher matcher = SECRET_PROPERTY_PATTERN.matcher(createCatalogCommand);
    StringBuffer redacted = new StringBuffer();
    while (matcher.find()) {
      matcher.appendReplacement(
          redacted, Matcher.quoteReplacement("\"" + matcher.group(1) + "\"='***'"));
    }
    matcher.appendTail(redacted);
    return redacted.toString();
  }

  private static String redactJsonSecrets(String createCatalogCommand) {
    Matcher matcher = SECRET_JSON_PROPERTY_PATTERN.matcher(createCatalogCommand);
    StringBuffer redacted = new StringBuffer();
    while (matcher.find()) {
      matcher.appendReplacement(
          redacted, Matcher.quoteReplacement("\"" + matcher.group(1) + "\":\"***\""));
    }
    matcher.appendTail(redacted);
    return redacted.toString();
  }

  private String generateDropCatalogCommand(String name) {
    return String.format("DROP CATALOG IF EXISTS %s", name);
  }

  /**
   * Registers a new catalog with the specified name and Gravitino catalog.
   *
   * @param name the name of the catalog
   * @param catalog the Gravitino catalog
   */
  public void registerCatalog(String name, GravitinoCatalog catalog) {
    try {
      String catalogFileName =
          String.format("%s/%s.properties", catalogStoreDirectory, trinoCatalogName(name));
      File catalogFile = new File(catalogFileName);
      if (catalogFile.exists()) {
        String catalogContents = Files.readString(catalogFile.toPath());
        if (!catalogContents.contains(GRAVITINO_DYNAMIC_CONNECTOR + "=true")) {
          throw new TrinoException(
              GravitinoErrorCode.GRAVITINO_DUPLICATED_CATALOGS,
              "Catalog already exists, the catalog is not created by Gravitino");
        } else {
          throw new TrinoException(
              GravitinoErrorCode.GRAVITINO_CATALOG_ALREADY_EXISTS,
              String.format(
                  "Catalog %s in metalake %s already exists",
                  catalog.getName(), catalog.getMetalake()));
        }
      }

      if (checkCatalogExist(name)) {
        throw new TrinoException(
            GravitinoErrorCode.GRAVITINO_DUPLICATED_CATALOGS,
            "Catalog already exists with unknown reason");
      }
      String createCatalogCommand = generateCreateCatalogCommand(name, catalog);
      executeSql(createCatalogCommand);
      LOG.info("Register catalog %s successfully: %s", name, redactSecrets(createCatalogCommand));
    } catch (SQLException e) {
      // Some JDBC drivers echo the failing statement back in their error message; redact it the
      // same way the retry-loop log does, so a syntax or duplicate-catalog error on a CREATE
      // CATALOG statement never surfaces its embedded credentials to the caller.
      String message = e.getMessage() == null ? e.toString() : redactSecrets(e.getMessage());
      throw new TrinoException(GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, message, e);
    } catch (Exception e) {
      String message = String.format("Failed to register catalog %s", name);
      LOG.error("%s%n%s", message, describe(e));
      throw new TrinoException(GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, message, e);
    }
  }

  // SHOW CATALOGS is filtered by the caller's access. A failed startup registration can
  // still occupy the name in Trino's file store even though it has no connector context.
  boolean isPersistedGravitinoCatalog(String name) throws IOException {
    Path file = Path.of(catalogStoreDirectory, trinoCatalogName(name) + ".properties");
    Properties properties = new Properties();
    try (var input = Files.newInputStream(file)) {
      properties.load(input);
    } catch (NoSuchFileException missing) {
      if (!Files.isDirectory(file.getParent())) {
        throw missing;
      }
      return false;
    }
    return "gravitino".equals(properties.getProperty("connector.name"))
        && Boolean.parseBoolean(properties.getProperty(GRAVITINO_DYNAMIC_CONNECTOR));
  }

  private boolean checkCatalogExist(String name) {
    String showCatalogCommand = "SHOW CATALOGS";
    Exception failedException = null;
    try {
      int retries = EXECUTE_QUERY_MAX_RETRIES;
      while (retries-- > 0) {
        try (Statement statement = connection.createStatement()) {
          // check the catalog is already created
          statement.execute(showCatalogCommand);
          ResultSet rs = statement.getResultSet();
          while (rs.next()) {
            // Trino stores catalog names in lower case, and some Trino versions quote them, so
            // the names are compared without quotes and case.
            if (trinoCatalogName(name).equals(trinoCatalogName(rs.getString(1)))) {
              return true;
            }
          }
          return false;
        } catch (SQLException e) {
          throw e;
        } catch (Exception e) {
          failedException = e;
          LOG.warn(e, "Failed to execute command: %s", showCatalogCommand);
          Thread.sleep(EXECUTE_QUERY_BACKOFF_TIME_SECOND * 1000);
        }
      }
      throw failedException;
    } catch (Exception e) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, "Failed to check if catalog exists", e);
    }
  }

  /** Returns a catalog name as Trino stores it: without surrounding quotes, in lower case. */
  @VisibleForTesting
  static String trinoCatalogName(String name) {
    String unquoted =
        name.length() >= 2 && name.startsWith("\"") && name.endsWith("\"")
            ? name.substring(1, name.length() - 1)
            : name;
    return unquoted.toLowerCase(Locale.ROOT);
  }

  private void executeSql(String sql) {
    try {
      int retries = EXECUTE_QUERY_MAX_RETRIES;
      Exception failedException =
          new TrinoException(
              GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, "All retry attempts failed");
      while (retries-- > 0) {
        try (Statement statement = connection.createStatement()) {
          // check the catalog is already created
          statement.execute(sql);
          return;
        } catch (SQLException e) {
          // Fail fast: the statement was rejected, so retrying it would only repeat the same
          // rejection. The exception is passed on untouched, and the redaction happens where its
          // message is rendered.
          throw e;
        } catch (Exception e) {
          failedException = e;
          LOG.warn("Failed to execute command: %s%n%s", redactSecrets(sql), describe(e));
          Thread.sleep(EXECUTE_QUERY_BACKOFF_TIME_SECOND * 1000);
        }
      }
      throw failedException;
    } catch (Exception e) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, "Failed to execute query", e);
    }
  }

  /**
   * Unregisters a catalog with the specified name.
   *
   * @param name the name of the catalog
   */
  public void unregisterCatalog(String name) {
    try {
      // SHOW CATALOGS already hides deleted Gravitino catalogs from the JDBC session.
      String dropCatalogCommand = generateDropCatalogCommand(name);
      executeSql(dropCatalogCommand);
      LOG.info("Unregister catalog %s successfully: %s", name, dropCatalogCommand);
    } catch (Exception e) {
      String message = String.format("Failed to unregister catalog %s", name);
      LOG.error(e, message);
      throw new TrinoException(GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, message, e);
    }
  }

  /** Closes the catalog register. */
  public void close() {
    try {
      if (connection != null) {
        connection.close();
      }
    } catch (SQLException e) {
      LOG.error(e, "Failed to close connection");
    }
  }
}
