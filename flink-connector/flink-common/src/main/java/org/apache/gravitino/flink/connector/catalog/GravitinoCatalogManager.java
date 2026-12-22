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
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import java.security.PrivilegedAction;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;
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
  private static final String MULTIPLE_MANAGERS =
      "Multiple GravitinoCatalogManagers are registered. A catalog created outside a Gravitino "
          + "catalog store cannot choose one of them.";

  /** Guards {@link #MANAGERS} and the hold counts of the registered managers. */
  private static final Object LOCK = new Object();

  /** The registered managers, one for each configuration, Hadoop identity, and Kerberos login. */
  private static final Map<ManagerKey, GravitinoCatalogManager> MANAGERS = new HashMap<>();

  private volatile boolean isClosed = false;
  private final GravitinoMetalake metalake;
  private final GravitinoAdminClient gravitinoClient;

  private final ManagerKey key;

  /**
   * The number of holds on this manager that have not been released while it is registered. The
   * last release unregisters the manager and leaves the count at one. Read and written with {@link
   * #LOCK} held.
   */
  private int holders;

  /**
   * The number of {@link #holders} that {@link #create} took and {@link #close} has not released.
   * Read and written with {@link #LOCK} held.
   */
  private int publicHolders;

  private GravitinoCatalogManager(ManagerKey key) {
    this.key = key;
    ConfigurationBinding configurationBinding = key.binding;
    String gravitinoUri = configurationBinding.settings.uri();
    Map<String, String> gravitinoClientConfig = configurationBinding.settings.clientConfig();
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
                Preconditions.checkNotNull(key.kerberosUser));
      } else {
        this.gravitinoClient =
            buildSimpleClient(
                gravitinoUri, clientConfig, requestHeaders, configurationBinding.hadoopUserName);
      }
    }

    try {
      this.metalake = gravitinoClient.loadMetalake(configurationBinding.settings.metalake());
    } catch (RuntimeException | Error failure) {
      try {
        gravitinoClient.close();
      } catch (RuntimeException | Error cleanupFailure) {
        if (cleanupFailure != failure) {
          failure.addSuppressed(cleanupFailure);
        }
      }
      throw failure;
    }
  }

  /**
   * Create GravitinoCatalogManager with Gravitino server uri, metalake name and client properties
   * map.
   *
   * <p>Every call takes one hold on the manager registered for its configuration, building one if
   * none is registered, and must release it with one {@link #close()} call. Simple and Kerberos
   * authentication also select the manager by the Hadoop identity of the caller, and Kerberos
   * authentication by its login context. Calls that differ in any of these get different managers.
   * Internal callers use {@link CatalogManagerHold#acquire} instead, which returns a hold that can
   * only be released once.
   *
   * @param gravitinoUri Gravitino server uri
   * @param metalakeName Metalake name
   * @param gravitinoClientConfig Gravitino client properties map
   * @return GravitinoCatalogManager
   */
  public static GravitinoCatalogManager create(
      String gravitinoUri, String metalakeName, Map<String, String> gravitinoClientConfig) {
    GravitinoCatalogManager manager =
        acquire(CatalogManagerSettings.of(gravitinoUri, metalakeName, gravitinoClientConfig));
    synchronized (LOCK) {
      manager.publicHolders++;
    }
    return manager;
  }

  /**
   * Get the only registered GravitinoCatalogManager instance.
   *
   * @return GravitinoCatalogManager
   * @throws IllegalStateException if no manager or more than one manager is registered
   */
  public static GravitinoCatalogManager get() {
    GravitinoCatalogManager manager;
    synchronized (LOCK) {
      Preconditions.checkState(!MANAGERS.isEmpty(), "GravitinoCatalogManager has not created yet");
      Preconditions.checkState(MANAGERS.size() == 1, MULTIPLE_MANAGERS);
      manager = MANAGERS.values().iterator().next();
    }
    Preconditions.checkState(!manager.isClosed, "GravitinoCatalogManager is already closed");
    return manager;
  }

  /**
   * Close GravitinoCatalogManager.
   *
   * <p>Each call releases one hold that {@link #create} took on the manager, whichever caller took
   * it. The Gravitino client is closed with the last hold, and from then on the manager can not be
   * used any more. When no {@link #create} hold is unreleased, the call does nothing, so it never
   * releases a hold of a catalog store or a catalog.
   */
  public void close() {
    synchronized (LOCK) {
      if (publicHolders == 0) {
        return;
      }
      publicHolders--;
    }
    release();
  }

  /**
   * Get the Gravitino client config, including the authentication entries. This is used to
   * propagate authentication to the Iceberg REST catalog backend, which connects directly to the
   * Iceberg REST service and therefore needs its own credentials.
   *
   * @return A copy of the Gravitino client config
   */
  public Map<String, String> getGravitinoClientConfig() {
    return Maps.newHashMap(key.binding.settings.clientConfig());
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
    return "GravitinoCatalogManager{metalakeName='" + key.binding.settings.metalake() + "'}";
  }

  /**
   * Takes one hold on the manager for the settings and the caller's Hadoop identity, building and
   * registering one if none is registered.
   *
   * @param settings the Gravitino settings
   * @return the manager, on which the caller holds one hold
   */
  static GravitinoCatalogManager acquire(CatalogManagerSettings settings) {
    ManagerKey requested = keyOf(settings);
    synchronized (LOCK) {
      GravitinoCatalogManager registered = MANAGERS.get(requested);
      if (registered != null) {
        registered.holders++;
        return registered;
      }
    }
    // The client is built without the lock, so that its requests do not hold up the acquisitions
    // and releases of other threads. Another thread may register a manager for the key meanwhile.
    GravitinoCatalogManager built = new GravitinoCatalogManager(requested);
    GravitinoCatalogManager registered;
    synchronized (LOCK) {
      registered = MANAGERS.get(requested);
      if (registered == null) {
        built.holders = 1;
        MANAGERS.put(requested, built);
        return built;
      }
      registered.holders++;
    }
    try {
      built.gravitinoClient.close();
    } catch (RuntimeException | Error failure) {
      try {
        registered.release();
      } catch (RuntimeException | Error cleanupFailure) {
        if (cleanupFailure != failure) {
          failure.addSuppressed(cleanupFailure);
        }
      }
      throw failure;
    }
    return registered;
  }

  /** Releases one hold on this manager, closing its client with the last one. */
  void release() {
    synchronized (LOCK) {
      // A manager is unregistered only when its last hold was released. A call on such a manager
      // has nothing left to release, even if another manager is registered for the same key.
      if (MANAGERS.get(key) != this) {
        return;
      }
      if (holders > 1) {
        holders--;
        return;
      }
      isClosed = true;
      MANAGERS.remove(key);
    }
    // Outside the lock, so that a slow close does not hold up the acquisitions of other sessions.
    gravitinoClient.close();
  }

  /**
   * Takes a hold for a catalog on the registered manager that serves it.
   *
   * @param owner the catalog
   * @param required whether the catalog needs a manager now
   * @param storeBinding the binding of the catalog store of the session that created the catalog,
   *     or null if it was created outside a Gravitino catalog store
   * @param previousBinding the configuration the catalog was bound to before it was closed
   * @return the hold, or null if no manager serves the catalog and it is not required
   * @throws IllegalStateException if a manager is required and none or several serve the catalog,
   *     or if the catalog was bound before and no manager is registered for that configuration
   */
  @Nullable
  static CatalogManagerHold retainRegistered(
      Object owner,
      boolean required,
      @Nullable CatalogManagerBinding storeBinding,
      @Nullable ConfigurationBinding previousBinding) {
    GravitinoCatalogManager manager;
    synchronized (LOCK) {
      if (previousBinding != null) {
        manager = preferredIfRegistered(storeBinding, previousBinding);
        if (manager == null) {
          manager = findRegistered(previousBinding::equals, () -> keyOf(previousBinding.settings));
        }
        Preconditions.checkState(
            manager != null,
            "No GravitinoCatalogManager is registered for the Gravitino configuration of the "
                + "catalog. Create a new catalog for the current configuration.");
      } else if (storeBinding != null) {
        manager = registeredForLocked(storeBinding);
        Preconditions.checkState(
            manager != null || !required,
            "No GravitinoCatalogManager is registered for the Gravitino catalog store of the "
                + "catalog.");
      } else {
        manager = required ? get() : soleRegisteredOrNull();
      }
      if (manager == null) {
        return null;
      }
      manager.holders++;
    }
    return CatalogManagerHold.track(owner, manager);
  }

  /**
   * Returns the registered manager that serves a catalog that holds none.
   *
   * @param storeBinding the binding of the catalog store of the session that created the catalog
   * @return the manager
   * @throws IllegalStateException if none or several managers serve the catalog
   */
  static GravitinoCatalogManager registeredFor(CatalogManagerBinding storeBinding) {
    synchronized (LOCK) {
      GravitinoCatalogManager manager = registeredForLocked(storeBinding);
      Preconditions.checkState(
          manager != null,
          "No GravitinoCatalogManager is registered for the Gravitino catalog store of the "
              + "catalog.");
      return manager;
    }
  }

  ConfigurationBinding configurationBinding() {
    return key.binding;
  }

  boolean isClosed() {
    return isClosed;
  }

  /** Must be called with {@link #LOCK} held. */
  @Nullable
  private static GravitinoCatalogManager preferredIfRegistered(
      @Nullable CatalogManagerBinding storeBinding,
      @Nullable ConfigurationBinding expectedConfiguration) {
    if (storeBinding == null) {
      return null;
    }
    GravitinoCatalogManager preferred = storeBinding.preferredManager();
    if (preferred == null || MANAGERS.get(preferred.key) != preferred) {
      return null;
    }
    if (expectedConfiguration != null && !expectedConfiguration.equals(preferred.key.binding)) {
      return null;
    }
    return preferred;
  }

  /** Must be called with {@link #LOCK} held. */
  @Nullable
  private static GravitinoCatalogManager registeredForLocked(CatalogManagerBinding storeBinding) {
    GravitinoCatalogManager preferred = preferredIfRegistered(storeBinding, null);
    if (preferred != null) {
      return preferred;
    }
    ConfigurationBinding pinnedBinding = storeBinding.configurationBinding();
    if (pinnedBinding != null) {
      return findRegistered(pinnedBinding::equals, () -> keyOf(pinnedBinding.settings));
    }
    CatalogManagerSettings settings = storeBinding.settings();
    boolean hasMatchingSettings =
        MANAGERS.values().stream()
            .anyMatch(manager -> manager.key.binding.settings.equals(settings));
    if (!hasMatchingSettings) {
      return null;
    }
    ManagerKey callerKey = keyOf(settings);
    return findRegistered(callerKey.binding::equals, () -> callerKey);
  }

  /**
   * Returns the registered manager whose configuration matches. If several match, which happens
   * when they differ only in the Kerberos login, returns the one of the caller's login. Must be
   * called with {@link #LOCK} held.
   */
  @Nullable
  private static GravitinoCatalogManager findRegistered(
      Predicate<ConfigurationBinding> matches, Supplier<ManagerKey> callerKey) {
    List<GravitinoCatalogManager> candidates =
        MANAGERS.values().stream()
            .filter(manager -> matches.test(manager.key.binding))
            .collect(Collectors.toList());
    if (candidates.size() <= 1) {
      return candidates.isEmpty() ? null : candidates.get(0);
    }
    GravitinoCatalogManager manager = MANAGERS.get(callerKey.get());
    Preconditions.checkState(
        manager != null && candidates.contains(manager),
        "Several GravitinoCatalogManagers match the Gravitino configuration of the catalog, and "
            + "none of them uses the Hadoop identity of the caller.");
    return manager;
  }

  /** Must be called with {@link #LOCK} held. */
  @Nullable
  private static GravitinoCatalogManager soleRegisteredOrNull() {
    Preconditions.checkState(MANAGERS.size() <= 1, MULTIPLE_MANAGERS);
    return MANAGERS.isEmpty() ? null : MANAGERS.values().iterator().next();
  }

  private static ManagerKey keyOf(CatalogManagerSettings settings) {
    UserGroupInformation hadoopUser =
        settings.clientConfig().get(GravitinoCatalogStoreFactoryOptions.AUTH_TYPE) == null
            ? getUgi()
            : null;
    UserGroupInformation kerberosUser =
        hadoopUser != null && UserGroupInformation.isSecurityEnabled() ? hadoopUser : null;
    if (kerberosUser != null
        && kerberosUser.getAuthenticationMethod() != AuthenticationMethod.KERBEROS) {
      throw new IllegalStateException(
          String.format(
              "Flink security is enabled, but current user authentication method is %s rather than KERBEROS",
              kerberosUser.getAuthenticationMethod()));
    }
    ConfigurationBinding binding =
        new ConfigurationBinding(
            settings, hadoopUser == null ? null : hadoopUser.getUserName(), kerberosUser != null);
    return new ManagerKey(binding, kerberosUser);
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

  /** Identifies a manager configuration without retaining its client or Kerberos login. */
  static final class ConfigurationBinding {
    private final CatalogManagerSettings settings;
    @Nullable private final String hadoopUserName;
    private final boolean kerberos;

    private ConfigurationBinding(
        CatalogManagerSettings settings, @Nullable String hadoopUserName, boolean kerberos) {
      this.settings = settings;
      this.hadoopUserName = hadoopUserName;
      this.kerberos = kerberos;
    }

    CatalogManagerSettings settings() {
      return settings;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ConfigurationBinding)) {
        return false;
      }
      ConfigurationBinding that = (ConfigurationBinding) o;
      return settings.equals(that.settings)
          && Objects.equals(hadoopUserName, that.hadoopUserName)
          && kerberos == that.kerberos;
    }

    @Override
    public int hashCode() {
      return Objects.hash(settings, hadoopUserName, kerberos);
    }
  }

  /**
   * Registry key of a manager: its configuration and, for Kerberos, the login it was built with.
   */
  private static final class ManagerKey {
    private final ConfigurationBinding binding;
    // UGI equality compares the JAAS subjects. A live client uses the subject it was built with.
    @Nullable private final UserGroupInformation kerberosUser;

    private ManagerKey(ConfigurationBinding binding, @Nullable UserGroupInformation kerberosUser) {
      this.binding = binding;
      this.kerberosUser = kerberosUser;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ManagerKey)) {
        return false;
      }
      ManagerKey that = (ManagerKey) o;
      return binding.equals(that.binding) && Objects.equals(kerberosUser, that.kerberosUser);
    }

    @Override
    public int hashCode() {
      return Objects.hash(binding, kerberosUser);
    }
  }
}
