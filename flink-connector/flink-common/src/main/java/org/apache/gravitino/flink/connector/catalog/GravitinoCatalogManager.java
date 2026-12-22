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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import java.security.PrivilegedAction;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.client.DefaultOAuth2TokenProvider;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.client.KerberosTokenProvider;
import org.apache.gravitino.client.OAuth2GrantType;
import org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** GravitinoCatalogManager is used to retrieve catalogs from Apache Gravitino server. */
public class GravitinoCatalogManager {

  private static final Logger LOG = LoggerFactory.getLogger(GravitinoCatalogManager.class);
  private static GravitinoCatalogManager gravitinoCatalogManager;

  // Values of these keys are secrets: a client secret, or the resource owner's password for the
  // password grant. They must never reach an exception message or a log line.
  private static final Set<String> SECRET_CONFIG_KEYS =
      ImmutableSet.of(
          GravitinoCatalogStoreFactoryOptions.BASIC_PASSWORD,
          GravitinoCatalogStoreFactoryOptions.OAUTH2_CREDENTIAL,
          GravitinoCatalogStoreFactoryOptions.OAUTH2_PASSWORD);

  private static final String REDACTED = "*****";

  private volatile boolean isClosed = false;
  private final GravitinoMetalake metalake;
  private final GravitinoAdminClient gravitinoClient;

  private final String gravitinoUri;
  private final String metalakeName;
  private final Map<String, String> gravitinoClientConfig;

  private GravitinoCatalogManager(
      String gravitinoUri, String metalakeName, Map<String, String> gravitinoClientConfig) {
    Preconditions.checkArgument(
        !Strings.isNullOrEmpty(gravitinoUri), "Gravitino uri cannot be null or empty");
    Preconditions.checkArgument(
        !Strings.isNullOrEmpty(metalakeName), "MetalakeName cannot be null or empty");
    Preconditions.checkNotNull(gravitinoClientConfig, "GravitinoClientConfig cannot be null");
    this.gravitinoUri = gravitinoUri;
    this.metalakeName = metalakeName;
    this.gravitinoClientConfig = gravitinoClientConfig;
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
          UserGroupInformation.isSecurityEnabled(),
          getUgi().getUserName());

      if (UserGroupInformation.isSecurityEnabled()) {
        if (getUgi().getAuthenticationMethod()
            != UserGroupInformation.AuthenticationMethod.KERBEROS) {
          throw new IllegalStateException(
              String.format(
                  "Flink security is enabled, but current user authentication method is %s rather than KERBEROS",
                  getUgi().getAuthenticationMethod()));
        }
        this.gravitinoClient = buildKerberosClient(gravitinoUri, clientConfig, requestHeaders);
      } else {
        this.gravitinoClient = buildSimpleClient(gravitinoUri, clientConfig, requestHeaders);
      }
    }

    this.metalake = gravitinoClient.loadMetalake(metalakeName);
  }

  /**
   * Create GravitinoCatalogManager with Gravitino server uri, metalake name and client properties
   * map.
   *
   * @param gravitinoUri Gravitino server uri
   * @param metalakeName Metalake name
   * @param gravitinoClientConfig Gravitino client properties map
   * @return GravitinoCatalogManager
   */
  public static GravitinoCatalogManager create(
      String gravitinoUri, String metalakeName, Map<String, String> gravitinoClientConfig) {
    if (gravitinoCatalogManager == null) {
      gravitinoCatalogManager =
          new GravitinoCatalogManager(gravitinoUri, metalakeName, gravitinoClientConfig);
    } else {
      Preconditions.checkState(
          checkEqual(gravitinoUri, metalakeName, gravitinoClientConfig),
          String.format(
              "Creating GravitinoCatalogManager with different configuration is not supported. "
                  + "Current singleton %s. "
                  + "Creating with gravitinoUri=%s, metalakeName=%s, gravitinoClientConfig=%s",
              gravitinoCatalogManager,
              gravitinoUri,
              metalakeName,
              redactSecrets(gravitinoClientConfig)));
    }
    return gravitinoCatalogManager;
  }

  /**
   * Get GravitinoCatalogManager instance.
   *
   * @return GravitinoCatalogManager
   */
  public static GravitinoCatalogManager get() {
    Preconditions.checkState(
        gravitinoCatalogManager != null, "GravitinoCatalogManager has not created yet");
    Preconditions.checkState(
        !gravitinoCatalogManager.isClosed, "GravitinoCatalogManager is already closed");
    return gravitinoCatalogManager;
  }

  /**
   * Close GravitinoCatalogManager.
   *
   * <p>After close, GravitinoCatalogManager can not be used anymore.
   */
  public void close() {
    if (!isClosed) {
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
   * @return The Gravitino client config
   */
  public Map<String, String> getGravitinoClientConfig() {
    return gravitinoClientConfig;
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
    return "GravitinoCatalogManager{"
        + "gravitinoUri='"
        + gravitinoUri
        + '\''
        + ", metalakeName='"
        + metalakeName
        + '\''
        + ", gravitinoClientConfig="
        + redactSecrets(gravitinoClientConfig)
        + '}';
  }

  // Keeps the keys so mismatched configurations can still be told apart, but never the secrets.
  private static Map<String, String> redactSecrets(Map<String, String> config) {
    if (config == null) {
      return null;
    }
    return config.entrySet().stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                entry ->
                    SECRET_CONFIG_KEYS.contains(entry.getKey()) ? REDACTED : entry.getValue()));
  }

  /**
   * Check whether the parameters are the same as the configuration of the GravitinoCatalogManager
   * static variable.
   *
   * @param gravitinoUri Gravitino server uri
   * @param metalakeName Metalake name
   * @param gravitinoClientConfig Gravitino client properties map
   */
  private static boolean checkEqual(
      String gravitinoUri, String metalakeName, Map<String, String> gravitinoClientConfig) {
    return gravitinoCatalogManager.gravitinoUri.equals(gravitinoUri)
        && gravitinoCatalogManager.metalakeName.equals(metalakeName)
        && gravitinoCatalogManager.gravitinoClientConfig.equals(gravitinoClientConfig);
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
    String grantType =
        config.getOrDefault(
            GravitinoCatalogStoreFactoryOptions.OAUTH2_GRANT_TYPE,
            OAuth2GrantType.CLIENT_CREDENTIALS.value());
    String username = config.get(GravitinoCatalogStoreFactoryOptions.OAUTH2_USERNAME);
    String password = config.get(GravitinoCatalogStoreFactoryOptions.OAUTH2_PASSWORD);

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
            GravitinoCatalogStoreFactoryOptions.OAUTH2_GRANT_TYPE,
            GravitinoCatalogStoreFactoryOptions.OAUTH2_USERNAME,
            GravitinoCatalogStoreFactoryOptions.OAUTH2_PASSWORD,
            GravitinoCatalogStoreFactoryOptions.OAUTH2_TOKEN_PATH,
            GravitinoCatalogStoreFactoryOptions.OAUTH2_SCOPE);
    for (String key : oauthConfigKeys) {
      clientConfig.remove(key);
    }

    DefaultOAuth2TokenProvider provider =
        DefaultOAuth2TokenProvider.builder()
            .withUri(serverUri)
            .withCredential(credential)
            .withGrantType(OAuth2GrantType.fromValue(grantType))
            .withUsername(username)
            .withPassword(password)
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
      String gravitinoUri, Map<String, String> config, Map<String, String> requestHeaders) {

    return getUgi()
        .doAs(
            (PrivilegedAction<GravitinoAdminClient>)
                () ->
                    GravitinoAdminClient.builder(gravitinoUri)
                        .withKerberosAuth(KerberosTokenProvider.builder().build())
                        .withHeaders(requestHeaders)
                        .withClientConfig(config)
                        .build());
  }

  private static GravitinoAdminClient buildSimpleClient(
      String gravitinoUri, Map<String, String> config, Map<String, String> requestHeaders) {
    String userName = getUgi().getUserName();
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
}
