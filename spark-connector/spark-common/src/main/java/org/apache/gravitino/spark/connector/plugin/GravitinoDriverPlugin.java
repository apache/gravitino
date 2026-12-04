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

package org.apache.gravitino.spark.connector.plugin;

import static org.apache.gravitino.spark.connector.ConnectorConstants.COMMA;
import static org.apache.gravitino.spark.connector.GravitinoSparkConfig.GRAVITINO_CLIENT_CONFIG_PREFIX;
import static org.apache.gravitino.spark.connector.utils.ConnectorUtil.removeDuplicateSparkExtensions;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.auth.AuthProperties;
import org.apache.gravitino.client.CustomTokenProvider;
import org.apache.gravitino.client.DefaultOAuth2TokenProvider;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.client.GravitinoClient.ClientBuilder;
import org.apache.gravitino.client.GravitinoClientConfiguration;
import org.apache.gravitino.client.KerberosTokenProvider;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.gravitino.spark.connector.catalog.GravitinoCatalogManager;
import org.apache.gravitino.spark.connector.catalog.SparkCatalogKind;
import org.apache.gravitino.spark.connector.iceberg.extensions.GravitinoIcebergSparkSessionExtensions;
import org.apache.gravitino.spark.connector.plugin.restcatalog.lance.LanceRESTCatalogProvider;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.plugin.DriverPlugin;
import org.apache.spark.api.plugin.PluginContext;
import org.apache.spark.sql.RuntimeConfig;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.internal.StaticSQLConf;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Option;
import scala.Tuple2;

/**
 * GravitinoDriverPlugin creates GravitinoCatalogManager to fetch catalogs from Apache Gravitino and
 * register Gravitino catalogs to Apache Spark.
 *
 * <p>The classes it registers differ per Spark version, so it takes them as {@link SparkBindings}
 * from the version module's {@code GravitinoSparkPlugin} rather than naming them itself.
 */
public class GravitinoDriverPlugin implements DriverPlugin {

  private static final Logger LOG = LoggerFactory.getLogger(GravitinoDriverPlugin.class);

  @VisibleForTesting static final String PAIMON_PROVIDER = "lakehouse-paimon";

  @VisibleForTesting
  static final String PAIMON_SPARK_EXTENSIONS =
      "org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions";

  @VisibleForTesting
  static final String ICEBERG_SPARK_EXTENSIONS =
      "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions";

  private final SparkBindings bindings;
  private final List<String> gravitinoIcebergExtensions =
      Arrays.asList(
          GravitinoIcebergSparkSessionExtensions.class.getName(), ICEBERG_SPARK_EXTENSIONS);
  private final List<String> gravitinoPaimonExtensions = Arrays.asList(PAIMON_SPARK_EXTENSIONS);

  private final List<String> gravitinoDriverExtensions;
  private GravitinoCatalogManager catalogManager;
  private boolean enableIcebergSupport = false;
  private boolean enablePaimonSupport = false;
  private boolean enableDorisSupport = false;

  /**
   * Creates the plugin from the classes a connector build supplies.
   *
   * @param bindings the catalog and session extension classes of this build
   */
  public GravitinoDriverPlugin(SparkBindings bindings) {
    this.bindings = bindings;
    this.gravitinoDriverExtensions =
        new ArrayList<>(Collections.singletonList(bindings.authorizationExtension()));
  }

  @Override
  public Map<String, String> init(SparkContext sc, PluginContext pluginContext) {
    SparkConf conf = sc.conf();
    boolean failFast = conf.getBoolean(GravitinoSparkConfig.GRAVITINO_FAIL_FAST, false);
    try {
      configureExplicitLanceAuthentication(conf, sc::sparkUser);
      initializeCatalogManager(sc, conf);
      registerOptInExtensions(conf);
    } catch (RuntimeException e) {
      handleInitializationFailure(e, failFast);
      return Collections.emptyMap();
    }
    try {
      registerGravitinoCatalogs(conf, catalogManager.getCatalogs());
      registerSqlExtensions(conf);
    } catch (RuntimeException e) {
      closeAfterInitializationFailure(e);
      throw e;
    }
    return Collections.emptyMap();
  }

  @Override
  public void shutdown() {
    GravitinoCatalogManager manager = catalogManager;
    catalogManager = null;
    if (manager != null) {
      manager.close();
    }
  }

  @VisibleForTesting
  static void configureExplicitLanceAuthentication(SparkConf conf, Supplier<String> sparkUser) {
    String authType =
        conf.get(GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, AuthProperties.SIMPLE_AUTH_TYPE);
    if (!AuthProperties.isSimple(authType)) {
      return;
    }
    String prefix = "spark.sql.catalog.";
    String suffix = ".gravitino.lance.useSparkUser";
    for (Tuple2<String, String> entry : conf.getAllWithPrefix(prefix)) {
      String key = entry._1();
      if (!key.endsWith(suffix) || !conf.getBoolean(prefix + key, false)) {
        continue;
      }
      String catalogKey = prefix + key.substring(0, key.length() - suffix.length());
      if (!"org.lance.spark.LanceNamespaceSparkCatalog".equals(conf.get(catalogKey, ""))) {
        continue;
      }
      Map<String, String> options = new HashMap<>();
      for (Tuple2<String, String> option : conf.getAllWithPrefix(catalogKey + ".")) {
        options.put(option._1(), option._2());
      }
      if (!"rest".equals(new CaseInsensitiveStringMap(options).get("impl"))) {
        continue;
      }
      LanceRESTCatalogProvider provider = new LanceRESTCatalogProvider();
      provider.normalizeCatalogProperties(options);
      provider.applyCatalogDefaults(options, authType, sparkUser.get());
      for (Tuple2<String, String> option : conf.getAllWithPrefix(catalogKey + ".")) {
        if (option._1().regionMatches(true, 0, "headers.", 0, "headers.".length())) {
          conf.remove(catalogKey + "." + option._1());
        }
      }
      options.forEach((name, value) -> conf.set(catalogKey + "." + name, value));
    }
  }

  @VisibleForTesting
  void registerGravitinoCatalogs(SparkConf sparkConf, Map<String, Catalog> gravitinoCatalogs) {
    gravitinoCatalogs
        .entrySet()
        .forEach(
            entry -> {
              String catalogName = entry.getKey();
              Catalog gravitinoCatalog = entry.getValue();
              String provider = gravitinoCatalog.provider();
              if (StringUtils.isBlank(provider)) {
                LOG.warn("Skip registering {} because catalog provider is empty.", catalogName);
                return;
              }
              String sparkCatalogConfigName = "spark.sql.catalog." + catalogName;
              if (sparkConf.contains(sparkCatalogConfigName)) {
                LOG.info(
                    "Skip registering catalog {} because it is already configured in Spark.",
                    catalogName);
                return;
              }
              String extensionCatalogClassName = bindings.extensionCatalogClassName(provider);
              if (extensionCatalogClassName != null) {
                try {
                  registerCatalogClass(sparkConf, catalogName, extensionCatalogClassName);
                } catch (RuntimeException e) {
                  LOG.warn("Register catalog {} failed.", catalogName, e);
                }
                return;
              }
              // Resolve the default kind from the provider. Opt-in settings below may select a
              // specialized kind for the same provider.
              SparkCatalogKind kind = SparkCatalogKind.fromProvider(provider);
              if (kind == null) {
                Preconditions.checkArgument(
                    !provider.regionMatches(true, 0, "jdbc-", 0, 5),
                    "Catalog %s has unsupported JDBC provider %s. It may be served by a separate extension jar.",
                    catalogName,
                    provider);
                LOG.warn(
                    "Skip registering {} because {} is not supported yet. "
                        + "It may be served by a separate extension jar.",
                    catalogName,
                    provider);
                return;
              }
              if (SparkCatalogKind.LAKEHOUSE_ICEBERG.equals(kind) && !enableIcebergSupport) {
                LOG.warn(
                    "Skip registering catalog {} because {} is not set to true.",
                    catalogName,
                    GravitinoSparkConfig.GRAVITINO_ENABLE_ICEBERG_SUPPORT);
                return;
              }
              if (SparkCatalogKind.LAKEHOUSE_PAIMON.equals(kind) && !enablePaimonSupport) {
                // Naming the flag only helps when this build can register a Paimon catalog.
                if (catalogClassName(kind) == null) {
                  LOG.warn(
                      "Skip registering {} because no {} catalog is available: this build has none,"
                          + " or its runtime jar is not on the classpath.",
                      catalogName,
                      kind);
                } else {
                  LOG.warn(
                      "Skip registering catalog {} because {} is not set to true.",
                      catalogName,
                      GravitinoSparkConfig.GRAVITINO_ENABLE_PAIMON_SUPPORT);
                }
                return;
              }
              if ("jdbc-doris".equalsIgnoreCase(provider) && enableDorisSupport) {
                if (!bindings.catalogClassNames().containsKey(SparkCatalogKind.DORIS)) {
                  throw new IllegalArgumentException(
                      "Specialized Doris Spark support is unavailable in this Spark build");
                }
                kind = SparkCatalogKind.DORIS;
              }
              try {
                registerCatalog(sparkConf, catalogName, kind);
              } catch (Exception e) {
                LOG.warn("Register catalog {} failed.", catalogName, e);
              }
            });
  }

  /**
   * Registers the Spark catalog class bound to {@code kind} under {@code catalogName}, or skips the
   * catalog when this build bound none.
   *
   * @param sparkConf the conf to register into
   * @param catalogName the Gravitino catalog name, which becomes the Spark catalog name
   * @param kind the kind of catalog to register
   * @throws NullPointerException if the kind is null. A provider that maps to no kind is the
   *     caller's to report, since only the caller still has the provider name.
   */
  @VisibleForTesting
  void registerCatalog(SparkConf sparkConf, String catalogName, SparkCatalogKind kind) {
    String catalogClassName = catalogClassName(kind);
    if (catalogClassName == null) {
      LOG.warn(
          "Skip registering {} because no {} catalog is available: this build has none,"
              + " or its runtime jar is not on the classpath.",
          catalogName,
          kind);
      return;
    }

    registerCatalogClass(sparkConf, catalogName, catalogClassName);
  }

  /**
   * Resolves the Spark catalog class bound to a kind, from the bindings this build supplied.
   * Returns null when the build bound no catalog for it, which is how a kind this build cannot
   * serve, such as Paimon on Spark 4, is skipped.
   */
  @Nullable
  @VisibleForTesting
  String catalogClassName(SparkCatalogKind kind) {
    Objects.requireNonNull(kind, "Catalog kind must not be null");
    return bindings.catalogClassNames().get(kind);
  }

  /**
   * Reads the two opt-in flags and queues the session extensions they ask for. Extracted from
   * {@link #init(SparkContext, PluginContext)} so a test can exercise the flags without a live
   * SparkContext, and takes the conf rather than two booleans so the config keys are covered too.
   *
   * @param conf the Spark conf to read the opt-in flags from
   */
  @VisibleForTesting
  void registerOptInExtensions(SparkConf conf) {
    this.enableIcebergSupport =
        conf.getBoolean(GravitinoSparkConfig.GRAVITINO_ENABLE_ICEBERG_SUPPORT, false);
    this.enablePaimonSupport =
        conf.getBoolean(GravitinoSparkConfig.GRAVITINO_ENABLE_PAIMON_SUPPORT, false);
    this.enableDorisSupport =
        conf.getBoolean(GravitinoSparkConfig.GRAVITINO_ENABLE_DORIS_SUPPORT, false);
    if (enablePaimonSupport) {
      registerPaimonExtensionsIfSupported();
    }
    if (enableIcebergSupport) {
      gravitinoDriverExtensions.addAll(gravitinoIcebergExtensions);
    }
  }

  /**
   * Queues the Paimon session extensions, unless this build has no Paimon catalog. Paimon publishes
   * no paimon-spark artifact for every Spark version and Scala version this connector supports, so
   * some builds omit the Paimon classes; registering the extension there would fail SparkSession
   * construction with a ClassNotFoundException. Skip it the way an unsupported catalog provider is
   * skipped, so a config carried over from another build degrades to a warning.
   */
  @VisibleForTesting
  void registerPaimonExtensionsIfSupported() {
    if (!bindings.catalogClassNames().containsKey(SparkCatalogKind.LAKEHOUSE_PAIMON)) {
      LOG.warn(
          "Skip registering Paimon session extensions because {} is not supported yet.",
          PAIMON_PROVIDER);
      return;
    }
    gravitinoDriverExtensions.addAll(gravitinoPaimonExtensions);
  }

  @VisibleForTesting
  void registerSqlExtensions(SparkConf conf) {
    String extensionString = String.join(COMMA, gravitinoDriverExtensions);
    if (conf.contains(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key())) {
      String sparkSessionExtensions = conf.get(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key());
      if (StringUtils.isNotBlank(sparkSessionExtensions)) {
        conf.set(
            StaticSQLConf.SPARK_SESSION_EXTENSIONS().key(),
            removeDuplicateSparkExtensions(
                gravitinoDriverExtensions.toArray(new String[0]),
                sparkSessionExtensions.split(COMMA)));
      } else {
        conf.set(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key(), extensionString);
      }
    } else {
      conf.set(StaticSQLConf.SPARK_SESSION_EXTENSIONS().key(), extensionString);
    }
  }

  /**
   * Creates a Gravitino client using authentication settings and request headers from the Spark
   * configuration.
   *
   * @param uri Gravitino REST server URI
   * @param metalake Gravitino metalake name
   * @param sparkConf Spark configuration containing auth settings and request headers
   * @param sparkUser Spark session user for simple authentication
   * @param clientConfig additional Gravitino client configuration
   * @return configured Gravitino client
   */
  public static GravitinoClient createGravitinoClient(
      String uri,
      String metalake,
      SparkConf sparkConf,
      String sparkUser,
      Map<String, String> clientConfig) {
    ClientBuilder builder = GravitinoClient.builder(uri).withMetalake(metalake);
    builder.withClientConfig(clientConfig);
    Map<String, String> requestHeaders = new HashMap<>();
    String headerPrefix = GravitinoSparkConfig.GRAVITINO_CLIENT_REQUEST_HEADER_PREFIX;
    for (Tuple2<String, String> header : sparkConf.getAllWithPrefix(headerPrefix)) {
      Preconditions.checkArgument(
          !header._1.trim().isEmpty(),
          "Custom HTTP request header name must not be blank: %s",
          headerPrefix + header._1);
      requestHeaders.put(header._1, header._2);
    }
    builder.withHeaders(requestHeaders);
    String authType =
        sparkConf.get(GravitinoSparkConfig.GRAVITINO_AUTH_TYPE, AuthProperties.SIMPLE_AUTH_TYPE);
    if (AuthProperties.isSimple(authType)) {
      Preconditions.checkArgument(
          !UserGroupInformation.isSecurityEnabled(),
          "Spark simple auth mode doesn't support setting kerberos configurations");
      builder.withSimpleAuth(sparkUser);
    } else if (AuthProperties.isBasic(authType)) {
      String username = getRequiredConfig(sparkConf, GravitinoSparkConfig.GRAVITINO_BASIC_USERNAME);
      String password = getRequiredConfig(sparkConf, GravitinoSparkConfig.GRAVITINO_BASIC_PASSWORD);
      builder.withBasicAuth(username, password);
    } else if (AuthProperties.isOAuth2(authType)) {
      String oAuthUri = getRequiredConfig(sparkConf, GravitinoSparkConfig.GRAVITINO_OAUTH2_URI);
      String credential =
          getRequiredConfig(sparkConf, GravitinoSparkConfig.GRAVITINO_OAUTH2_CREDENTIAL);
      String path = getRequiredConfig(sparkConf, GravitinoSparkConfig.GRAVITINO_OAUTH2_PATH);
      String scope = getRequiredConfig(sparkConf, GravitinoSparkConfig.GRAVITINO_OAUTH2_SCOPE);
      DefaultOAuth2TokenProvider oAuth2TokenProvider =
          DefaultOAuth2TokenProvider.builder()
              .withUri(oAuthUri)
              .withCredential(credential)
              .withPath(path)
              .withScope(scope)
              .build();
      builder.withOAuth(oAuth2TokenProvider);
    } else if (AuthProperties.isKerberos(authType)) {
      String principal =
          getRequiredConfig(sparkConf, GravitinoSparkConfig.GRAVITINO_KERBEROS_PRINCIPAL);
      String keyTabFile =
          getRequiredConfig(sparkConf, GravitinoSparkConfig.GRAVITINO_KERBEROS_KEYTAB_FILE_PATH);
      KerberosTokenProvider kerberosTokenProvider =
          KerberosTokenProvider.builder()
              .withClientPrincipal(principal)
              .withKeyTabFile(new File(keyTabFile))
              .build();
      builder.withKerberosAuth(kerberosTokenProvider);
    } else if (AuthProperties.isToken(authType)) {
      builder.withCustomTokenAuth(new DynamicBearerTokenProvider(sparkConf));
    } else {
      throw new UnsupportedOperationException("Unsupported auth type: " + authType);
    }
    return builder.build();
  }

  private void registerCatalogClass(
      SparkConf sparkConf, String catalogName, String catalogClassName) {
    String sparkCatalogConfigName = "spark.sql.catalog." + catalogName;
    Preconditions.checkArgument(
        !sparkConf.contains(sparkCatalogConfigName),
        catalogName + " is already registered to SparkCatalogManager");
    sparkConf.set(sparkCatalogConfigName, catalogClassName);
    LOG.info("Register {} catalog to Spark catalog manager.", catalogName);
  }

  private static String getRequiredConfig(SparkConf sparkConf, String configKey) {
    String configValue = sparkConf.get(configKey, null);
    Preconditions.checkArgument(
        StringUtils.isNotBlank(configValue), configKey + " should not be empty");
    return configValue;
  }

  @Nullable
  private static String getOptionalConfig(SparkConf sparkConf, String configKey) {
    return sparkConf.get(configKey, null);
  }

  /**
   * Resolves the bearer token to present to Gravitino for the operation running on the current
   * thread.
   *
   * <p>The active Spark session's own token, from either property, wins over the application's, so
   * a shared driver can carry a different end user's token per session even when the application
   * configures a token file of its own. Within one scope, {@code token.file} wins over {@code
   * token.value}, so a token refreshed on disk is picked up without touching the configuration.
   * Neither the token nor any prefix of it is ever logged.
   *
   * <p>A session starts with a copy of the application's configuration, so a session value equal to
   * the application's is treated as inherited rather than set by the session.
   *
   * @param sparkConf the application Spark configuration, used when no session sets a token
   * @return the bearer token, never blank
   * @throws IllegalArgumentException if neither token property is set, or the token that applies is
   *     blank
   * @throws UncheckedIOException if the configured token file cannot be read
   */
  public static String resolveToken(SparkConf sparkConf) {
    Option<SparkSession> activeSession = SparkSession.getActiveSession();
    String token =
        activeSession.isDefined() ? tokenFromSession(activeSession.get(), sparkConf) : null;
    if (token == null) {
      token = tokenFromApplication(sparkConf);
    }
    Preconditions.checkArgument(
        StringUtils.isNotBlank(token),
        String.format(
            "Either %s or %s should be set when %s is %s",
            GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE,
            GravitinoSparkConfig.GRAVITINO_TOKEN_FILE,
            GravitinoSparkConfig.GRAVITINO_AUTH_TYPE,
            AuthProperties.TOKEN_AUTH_TYPE));
    return token.trim();
  }

  private static String readTokenFile(String tokenFile) {
    try {
      return new String(Files.readAllBytes(Paths.get(tokenFile)), StandardCharsets.UTF_8).trim();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read the Gravitino token file " + tokenFile, e);
    }
  }

  /**
   * Resolves the token from one configuration scope, applying the within-scope rule that {@code
   * token.file} wins over {@code token.value}.
   *
   * @param tokenFile the token file configured in this scope, nullable
   * @param tokenValue the literal token configured in this scope, nullable
   * @return the token for this scope, or null when the scope configures neither
   */
  @Nullable
  private static String resolveScopedToken(
      @Nullable String tokenFile, @Nullable String tokenValue) {
    return StringUtils.isNotBlank(tokenFile) ? readTokenFile(tokenFile) : tokenValue;
  }

  @Nullable
  private static String tokenFromSession(SparkSession session, SparkConf sparkConf) {
    RuntimeConfig sessionConf = session.conf();
    return resolveScopedToken(
        sessionConfig(sessionConf, sparkConf, GravitinoSparkConfig.GRAVITINO_TOKEN_FILE),
        sessionConfig(sessionConf, sparkConf, GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE));
  }

  @Nullable
  private static String tokenFromApplication(SparkConf sparkConf) {
    return resolveScopedToken(
        getOptionalConfig(sparkConf, GravitinoSparkConfig.GRAVITINO_TOKEN_FILE),
        getOptionalConfig(sparkConf, GravitinoSparkConfig.GRAVITINO_TOKEN_VALUE));
  }

  /**
   * Returns the value the session itself set for the key, or null when the session did not set it.
   *
   * <p>Spark copies the application's configuration into every session's configuration at session
   * creation, and only comparison with the application configuration tells an inherited value from
   * one the session set. A session value equal to the application's is therefore treated as
   * inherited, even when the session set it deliberately.
   *
   * @param sessionConf the active session's configuration
   * @param sparkConf the application Spark configuration
   * @param configKey the configuration key to look up
   * @return the session-set value, or null when blank, unset, or inherited from the application
   */
  @Nullable
  private static String sessionConfig(
      RuntimeConfig sessionConf, SparkConf sparkConf, String configKey) {
    Option<String> value = sessionConf.getOption(configKey);
    if (!value.isDefined() || StringUtils.isBlank(value.get())) {
      return null;
    }
    return value.get().equals(getOptionalConfig(sparkConf, configKey)) ? null : value.get();
  }

  /**
   * Presents a bearer token that is resolved again on every request rather than captured once. See
   * {@link #resolveToken(SparkConf)} for where the token comes from.
   */
  @VisibleForTesting
  static final class DynamicBearerTokenProvider extends CustomTokenProvider {

    private final SparkConf sparkConf;

    DynamicBearerTokenProvider(SparkConf sparkConf) {
      this.sparkConf = sparkConf;
      this.schemeName = "Bearer";
    }

    @Override
    protected String getCustomTokenInfo() {
      return resolveToken(sparkConf);
    }
  }

  @VisibleForTesting
  public static Map<String, String> extractGravitinoClientConfig(SparkConf conf) {
    return Optional.ofNullable(conf.getAllWithPrefix(GRAVITINO_CLIENT_CONFIG_PREFIX))
        .map(
            arr ->
                Stream.of(arr)
                    .filter(
                        t ->
                            !t._1.startsWith(
                                GravitinoSparkConfig.GRAVITINO_CLIENT_REQUEST_HEADER_SUFFIX))
                    .collect(
                        Collectors.toMap(
                            t -> GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + t._1,
                            t -> t._2,
                            (oldVal, newVal) -> newVal)))
        .orElse(ImmutableMap.of());
  }

  private void initializeCatalogManager(SparkContext sc, SparkConf conf) {
    String gravitinoUri = conf.get(GravitinoSparkConfig.GRAVITINO_URI, "");
    String metalake = conf.get(GravitinoSparkConfig.GRAVITINO_METALAKE, "");
    validateConnectionSettings(gravitinoUri, metalake);
    Map<String, String> gravitinoClientConfig = extractGravitinoClientConfig(conf);
    this.catalogManager =
        GravitinoCatalogManager.create(
            conf,
            sc.sparkUser(),
            identity ->
                createGravitinoClient(
                    gravitinoUri, metalake, conf, sc.sparkUser(), gravitinoClientConfig));
    catalogManager.loadRelationalCatalogs();
  }

  private void handleInitializationFailure(RuntimeException failure, boolean failFast) {
    closeAfterInitializationFailure(failure);
    if (failFast) {
      throw failure;
    }
    // Authentication failures can include credentials in exception messages.
    LOG.warn(
        "Failed to initialize the Gravitino Spark connector ({}). "
            + "Gravitino catalogs will not be registered. Check the URI, metalake and authentication "
            + "settings. Set {}=true to fail Spark startup instead.",
        failure.getClass().getSimpleName(),
        GravitinoSparkConfig.GRAVITINO_FAIL_FAST);
  }

  private void closeAfterInitializationFailure(RuntimeException failure) {
    try {
      shutdown();
    } catch (RuntimeException closeFailure) {
      if (closeFailure != failure) {
        failure.addSuppressed(closeFailure);
      }
      LOG.warn(
          "Failed to close the Gravitino catalog manager after initialization failed ({}).",
          closeFailure.getClass().getSimpleName());
    }
  }

  private static void validateConnectionSettings(String gravitinoUri, String metalake) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(gravitinoUri),
        String.format(
            "%s:%s, should not be empty", GravitinoSparkConfig.GRAVITINO_URI, gravitinoUri));
    Preconditions.checkArgument(
        StringUtils.isNotBlank(metalake),
        String.format(
            "%s:%s, should not be empty", GravitinoSparkConfig.GRAVITINO_METALAKE, metalake));
  }
}
