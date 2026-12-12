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
package org.apache.gravitino.flink.connector.catalog;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import java.security.PrivilegedAction;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.client.DefaultOAuth2TokenProvider;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.client.KerberosTokenProvider;
import org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** GravitinoCatalogManager is used to retrieve catalogs from Apache Gravitino server. */
public class GravitinoCatalogManager {

  private static final Logger LOG = LoggerFactory.getLogger(GravitinoCatalogManager.class);
  /**
   * Guards the writes of the static field {@link #gravitinoCatalogManager} and {@link #holders}.
   */
  private static final Object LOCK = new Object();

  private static volatile GravitinoCatalogManager gravitinoCatalogManager;

  private volatile boolean isClosed = false;
  private final GravitinoMetalake metalake;
  private final GravitinoAdminClient gravitinoClient;

  private final ConfigurationBinding configurationBinding;
  @Nullable private final UserGroupInformation kerberosUser;
  /**
   * The number of {@link #create} calls that got this manager and whose {@link #close} has not
   * released it. Read and written with {@link #LOCK} held.
   */
  private int holders;

  private GravitinoCatalogManager(
      ConfigurationBinding configurationBinding, @Nullable UserGroupInformation kerberosUser) {
    this.configurationBinding = configurationBinding;
    this.kerberosUser = kerberosUser;
    String gravitinoUri = configurationBinding.uri;
    Map<String, String> gravitinoClientConfig = configurationBinding.clientConfig;
    Map<String, String> requestHeaders = extractRequestHeaders(gravitinoClientConfig);
    Map<String, String> clientConfig = withoutRequestHeaders(gravitinoClientConfig);

    String authType = gravitinoClientConfig.get(GravitinoCatalogStoreFactoryOptions.AUTH_TYPE);

    // Only OAuth is explicitly configured; otherwise follow Flink security (Kerberos if enabled,
    // simple auth otherwise).
    if (GravitinoCatalogStoreFactoryOptions.OAUTH2.equalsIgnoreCase(authType)) {
      this.gravitinoClient = buildOAuthClient(gravitinoUri, clientConfig, requestHeaders);
    } else if (GravitinoCatalogStoreFactoryOptions.BASIC.equalsIgnoreCase(authType)) {
      this.gravitinoClient = buildBasicClient(gravitinoUri, clientConfig, requestHeaders);
    } else {
      if (authType != null) {
        throw new IllegalArgumentException(
            String.format(
                "Unsupported auth type '%s'. Only OAUTH and BASIC are supported; leave %s unset to"
                    + " use Flink Kerberos settings (or simple auth if security is disabled).",
                authType, GravitinoCatalogStoreFactoryOptions.AUTH_TYPE));
      }

      LOG.info(
          "Flink security enabled: {}, Current user: {}",
          configurationBinding.kerberos,
          configurationBinding.hadoopUserName);

      if (configurationBinding.kerberos) {
        this.gravitinoClient =
            buildKerberosClient(
                gravitinoUri,
                clientConfig,
                requestHeaders,
                Preconditions.checkNotNull(kerberosUser));
      } else {
        this.gravitinoClient =
            buildSimpleClient(
                gravitinoUri, clientConfig, requestHeaders, configurationBinding.hadoopUserName);
      }
    }

    try {
      this.metalake = gravitinoClient.loadMetalake(configurationBinding.metalake);
    } catch (RuntimeException | Error failure) {
      gravitinoClient.close();
      throw failure;
    }
  }

  /**
   * Create GravitinoCatalogManager with Gravitino server uri, metalake name and client properties
   * map.
   *
   * <p>One manager is registered in a JVM for one configuration, and every call of this method with
   * that configuration takes one hold on it. Simple and Kerberos authentication also require the
   * same Hadoop identity. Kerberos clients also require the same login context. See {@link
   * #close()}.
   *
   * @param gravitinoUri Gravitino server uri
   * @param metalakeName Metalake name
   * @param gravitinoClientConfig Gravitino client properties map
   * @return GravitinoCatalogManager
   */
  public static GravitinoCatalogManager create(
      String gravitinoUri, String metalakeName, Map<String, String> gravitinoClientConfig) {
    Preconditions.checkArgument(
        !Strings.isNullOrEmpty(gravitinoUri), "Gravitino uri cannot be null or empty");
    Preconditions.checkArgument(
        !Strings.isNullOrEmpty(metalakeName), "MetalakeName cannot be null or empty");
    Preconditions.checkNotNull(gravitinoClientConfig, "GravitinoClientConfig cannot be null");
    Map<String, String> clientConfig = ImmutableMap.copyOf(gravitinoClientConfig);
    UserGroupInformation hadoopUser =
        clientConfig.get(GravitinoCatalogStoreFactoryOptions.AUTH_TYPE) == null ? getUgi() : null;
    UserGroupInformation kerberosUser =
        hadoopUser != null && UserGroupInformation.isSecurityEnabled() ? hadoopUser : null;
    if (kerberosUser != null
        && kerberosUser.getAuthenticationMethod() != AuthenticationMethod.KERBEROS) {
      throw new IllegalStateException(
          String.format(
              "Flink security is enabled, but current user authentication method is %s rather than KERBEROS",
              kerberosUser.getAuthenticationMethod()));
    }
    ConfigurationBinding requested =
        new ConfigurationBinding(
            gravitinoUri,
            metalakeName,
            clientConfig,
            hadoopUser == null ? null : hadoopUser.getUserName(),
            kerberosUser != null);
    synchronized (LOCK) {
      if (gravitinoCatalogManager != null) {
        return gravitinoCatalogManager.hold(requested, kerberosUser);
      }
    }
    // No manager is registered. This one is built without the lock, so that the requests of the
    // constructor do not hold up create() and close() of other threads. Another thread may
    // register a manager meanwhile.
    GravitinoCatalogManager built = new GravitinoCatalogManager(requested, kerberosUser);
    synchronized (LOCK) {
      if (gravitinoCatalogManager == null) {
        built.holders = 1;
        gravitinoCatalogManager = built;
        return built;
      }
      try {
        return gravitinoCatalogManager.hold(requested, kerberosUser);
      } finally {
        // Nobody uses the client of the manager that was built here.
        built.gravitinoClient.close();
      }
    }
  }

  /**
   * Get GravitinoCatalogManager instance.
   *
   * @return GravitinoCatalogManager
   */
  public static GravitinoCatalogManager get() {
    GravitinoCatalogManager manager = gravitinoCatalogManager;
    Preconditions.checkState(manager != null, "GravitinoCatalogManager has not created yet");
    Preconditions.checkState(!manager.isClosed, "GravitinoCatalogManager is already closed");
    return manager;
  }

  /**
   * Close GravitinoCatalogManager.
   *
   * <p>Each call releases the hold that one {@link #create} call took on the manager. The Gravitino
   * client is closed with the last hold, and from then on the manager can not be used any more. A
   * call on a manager whose client is closed does nothing.
   */
  public void close() {
    synchronized (LOCK) {
      // A manager is unregistered only when its last hold was released. A call on such a manager
      // has nothing left to release, whichever manager is registered now.
      if (gravitinoCatalogManager != this) {
        return;
      }
      if (holders > 1) {
        holders--;
        return;
      }
      isClosed = true;
      gravitinoClient.close();
      gravitinoCatalogManager = null;
    }
  }

  /**
   * Get the Gravitino client config, including the authentication entries. This is used to
   * propagate authentication to the Iceberg REST catalog backend, which connects directly to the
   * Iceberg REST service and therefore needs its own credentials.
   *
   * @return A copy of the Gravitino client config
   */
  public Map<String, String> getGravitinoClientConfig() {
    return Maps.newHashMap(configurationBinding.clientConfig);
  }

  /**
   * Get GravitinoCatalog by name.
   *
   * @param name Catalog name
   * @return The Gravitino Catalog
   */
  public Catalog getGravitinoCatalogInfo(String name) {
    Catalog catalog = metalake.loadCatalog(name);
    Preconditions.checkArgument(
        Catalog.Type.RELATIONAL.equals(catalog.type()), "Only support relational catalog");
    LOG.info("Load catalog {} from Gravitino successfully.", name);
    return catalog;
  }

  /**
   * Create catalog in Gravitino.
   *
   * @param catalogName Catalog name
   * @param type Catalog type
   * @param comment Catalog comment
   * @param provider Catalog provider
   * @param properties Catalog properties
   * @return Catalog
   */
  public Catalog createCatalog(
      String catalogName,
      Catalog.Type type,
      String comment,
      String provider,
      Map<String, String> properties) {
    return metalake.createCatalog(catalogName, type, provider, comment, properties);
  }

  /**
   * Drop catalog in Gravitino.
   *
   * @param catalogName Catalog name
   * @return boolean
   */
  public boolean dropCatalog(String catalogName) {
    return metalake.dropCatalog(catalogName, true);
  }

  /**
   * List catalogs in Gravitino.
   *
   * @return Set of catalog names
   */
  public Set<String> listCatalogs() {
    String[] catalogNames = metalake.listCatalogs();
    LOG.info(
        "Load metalake {}'s catalogs. catalogs: {}.",
        metalake.name(),
        Arrays.toString(catalogNames));
    return Sets.newHashSet(catalogNames);
  }

  /**
   * Check if catalog exists in Gravitino.
   *
   * @param catalogName Catalog name
   * @return boolean
   */
  public boolean contains(String catalogName) {
    return metalake.catalogExists(catalogName);
  }

  @Override
  public String toString() {
    return "GravitinoCatalogManager{metalakeName='" + configurationBinding.metalake + "'}";
  }

  @Nullable
  static CatalogManagerHold retainRegistered(
      Object owner, boolean required, @Nullable ConfigurationBinding previousBinding) {
    GravitinoCatalogManager manager;
    synchronized (LOCK) {
      manager = required || previousBinding != null ? get() : gravitinoCatalogManager;
      if (manager == null || manager.isClosed) {
        return null;
      }
      Preconditions.checkState(
          previousBinding == null || previousBinding.matches(manager.configurationBinding),
          "The catalog is bound to a different Gravitino configuration. "
              + "Create a new catalog for the current configuration.");
      manager.holders++;
    }
    return CatalogManagerHold.track(owner, manager);
  }

  ConfigurationBinding configurationBinding() {
    return configurationBinding;
  }

  /**
   * Takes one hold on this manager for a {@link #create} call with the given configuration. Must be
   * called with {@link #LOCK} held and this manager registered.
   *
   * @param requested the configuration and identity used by the caller
   * @param requestedKerberosUser the caller's Kerberos login, when applicable
   * @return this manager
   * @throws IllegalStateException if the configuration is not the one of this manager
   */
  private GravitinoCatalogManager hold(
      ConfigurationBinding requested, @Nullable UserGroupInformation requestedKerberosUser) {
    // UGI equality compares the JAAS subjects. A live client uses the subject it was built with.
    Preconditions.checkState(
        configurationBinding.matches(requested)
            && Objects.equals(kerberosUser, requestedKerberosUser),
        "Creating GravitinoCatalogManager with different configuration is not supported. "
            + "The Gravitino URI, metalake name, client configuration, and Hadoop authentication "
            + "must match the current manager.");
    holders++;
    return this;
  }

  private static GravitinoAdminClient buildBasicClient(
      String gravitinoUri, Map<String, String> config, Map<String, String> requestHeaders) {
    String username = config.get(GravitinoCatalogStoreFactoryOptions.BASIC_USERNAME);
    String password = config.get(GravitinoCatalogStoreFactoryOptions.BASIC_PASSWORD);
    Preconditions.checkArgument(
        StringUtils.isNotBlank(username),
        "Basic username is required. Please set %s",
        GravitinoCatalogStoreFactoryOptions.BASIC_USERNAME);
    Preconditions.checkArgument(
        StringUtils.isNotBlank(password),
        "Basic password is required. Please set %s",
        GravitinoCatalogStoreFactoryOptions.BASIC_PASSWORD);

    // Strip auth keys from a copy so the original config (kept in gravitinoClientConfig) stays
    // intact for propagating authentication to the Iceberg REST catalog backend.
    Map<String, String> clientConfig = Maps.newHashMap(config);
    Set<String> basicConfigKeys =
        Sets.newHashSet(
            GravitinoCatalogStoreFactoryOptions.AUTH_TYPE,
            GravitinoCatalogStoreFactoryOptions.BASIC_USERNAME,
            GravitinoCatalogStoreFactoryOptions.BASIC_PASSWORD);
    for (String key : basicConfigKeys) {
      clientConfig.remove(key);
    }
    return GravitinoAdminClient.builder(gravitinoUri)
        .withBasicAuth(username, password)
        .withHeaders(requestHeaders)
        .withClientConfig(clientConfig)
        .build();
  }

  private static GravitinoAdminClient buildOAuthClient(
      String gravitinoUri, Map<String, String> config, Map<String, String> requestHeaders) {
    String serverUri = config.get(GravitinoCatalogStoreFactoryOptions.OAUTH2_SERVER_URI);
    String credential = config.get(GravitinoCatalogStoreFactoryOptions.OAUTH2_CREDENTIAL);
    String path = config.get(GravitinoCatalogStoreFactoryOptions.OAUTH2_TOKEN_PATH);
    String scope = config.get(GravitinoCatalogStoreFactoryOptions.OAUTH2_SCOPE);

    // Remove OAuth-specific config entries from a copy of the client config map. These keys are
    // only used to construct the OAuth2 token provider and are not valid GravitinoAdminClient
    // client configuration options; passing them to withClientConfig() could cause validation
    // errors or other unexpected behavior. The original config (kept in gravitinoClientConfig)
    // stays intact for propagating authentication to the Iceberg REST catalog backend.
    Map<String, String> clientConfig = Maps.newHashMap(config);
    Set<String> oauthConfigKeys =
        Sets.newHashSet(
            GravitinoCatalogStoreFactoryOptions.AUTH_TYPE,
            GravitinoCatalogStoreFactoryOptions.OAUTH2_SERVER_URI,
            GravitinoCatalogStoreFactoryOptions.OAUTH2_CREDENTIAL,
            GravitinoCatalogStoreFactoryOptions.OAUTH2_TOKEN_PATH,
            GravitinoCatalogStoreFactoryOptions.OAUTH2_SCOPE);
    for (String key : oauthConfigKeys) {
      clientConfig.remove(key);
    }

    DefaultOAuth2TokenProvider provider =
        DefaultOAuth2TokenProvider.builder()
            .withUri(serverUri)
            .withCredential(credential)
            .withPath(path)
            .withScope(scope)
            .build();

    return GravitinoAdminClient.builder(gravitinoUri)
        .withOAuth(provider)
        .withHeaders(requestHeaders)
        .withClientConfig(clientConfig)
        .build();
  }

  private static GravitinoAdminClient buildKerberosClient(
      String gravitinoUri,
      Map<String, String> config,
      Map<String, String> requestHeaders,
      UserGroupInformation hadoopUser) {
    return hadoopUser.doAs(
        (PrivilegedAction<GravitinoAdminClient>)
            () ->
                GravitinoAdminClient.builder(gravitinoUri)
                    .withKerberosAuth(KerberosTokenProvider.builder().build())
                    .withHeaders(requestHeaders)
                    .withClientConfig(config)
                    .build());
  }

  private static GravitinoAdminClient buildSimpleClient(
      String gravitinoUri,
      Map<String, String> config,
      Map<String, String> requestHeaders,
      String userName) {
    return GravitinoAdminClient.builder(gravitinoUri)
        .withSimpleAuth(userName)
        .withHeaders(requestHeaders)
        .withClientConfig(config)
        .build();
  }

  private static Map<String, String> extractRequestHeaders(Map<String, String> config) {
    String prefix = GravitinoCatalogStoreFactoryOptions.GRAVITINO_CLIENT_REQUEST_HEADER_PREFIX;
    Map<String, String> headers = Maps.newHashMap();
    for (Map.Entry<String, String> entry : config.entrySet()) {
      if (entry.getKey().startsWith(prefix)) {
        String name = entry.getKey().substring(prefix.length());
        Preconditions.checkArgument(
            StringUtils.isNotBlank(name),
            "Custom HTTP request header name must not be blank: %s",
            entry.getKey());
        headers.put(name, entry.getValue());
      }
    }
    return headers;
  }

  private static Map<String, String> withoutRequestHeaders(Map<String, String> config) {
    String prefix = GravitinoCatalogStoreFactoryOptions.GRAVITINO_CLIENT_REQUEST_HEADER_PREFIX;
    return config.entrySet().stream()
        .filter(entry -> !entry.getKey().startsWith(prefix))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  private static UserGroupInformation getUgi() {
    try {
      return UserGroupInformation.getCurrentUser();
    } catch (Exception e) {
      throw new IllegalStateException("Unable to get current user group information", e);
    }
  }

  /** Identifies a manager configuration without retaining its client. */
  static final class ConfigurationBinding {
    private final String uri;
    private final String metalake;
    private final Map<String, String> clientConfig;
    @Nullable private final String hadoopUserName;
    private final boolean kerberos;

    private ConfigurationBinding(
        String uri,
        String metalake,
        Map<String, String> clientConfig,
        @Nullable String hadoopUserName,
        boolean kerberos) {
      this.uri = uri;
      this.metalake = metalake;
      this.clientConfig = clientConfig;
      this.hadoopUserName = hadoopUserName;
      this.kerberos = kerberos;
    }

    private boolean matches(ConfigurationBinding other) {
      return uri.equals(other.uri)
          && metalake.equals(other.metalake)
          && clientConfig.equals(other.clientConfig)
          && Objects.equals(hadoopUserName, other.hadoopUserName)
          && kerberos == other.kerberos;
    }
  }
}
