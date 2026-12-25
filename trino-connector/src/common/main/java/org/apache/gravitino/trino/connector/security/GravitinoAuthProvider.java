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
package org.apache.gravitino.trino.connector.security;

import com.google.common.base.Preconditions;
import io.airlift.log.Logger;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.ConnectorIdentity;
import java.io.File;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.client.DefaultOAuth2TokenProvider;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.client.GravitinoClientConfiguration;
import org.apache.gravitino.client.KerberosTokenProvider;
import org.apache.gravitino.trino.connector.GravitinoConfig;
import org.apache.gravitino.trino.connector.GravitinoErrorCode;

/**
 * Builds a {@link GravitinoAdminClient} with the appropriate authentication provider based on the
 * Gravitino config, and produces a per-user client for session forwarding via {@link
 * #buildForSession(GravitinoConfig, ConnectorSession)}.
 */
public class GravitinoAuthProvider {

  private static final Logger LOG = Logger.get(GravitinoAuthProvider.class);

  /** Authentication type configuration key. */
  public static final String AUTH_TYPE_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + "authType";

  /** Simple authentication user configuration key. */
  public static final String SIMPLE_AUTH_USER_KEY = "gravitino.user";

  /**
   * When set to {@code true}, the Trino session user/token is forwarded to Gravitino per-request
   * via a per-user {@link GravitinoAdminClient} instead of the shared service client.
   */
  public static final String FORWARD_SESSION_USER_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + "session.forwardUser";

  /**
   * Configuration key naming the Trino session extra-credential that carries the end user's
   * forwarded IdP access token. Defaults to {@value #DEFAULT_USER_TOKEN_CREDENTIAL_KEY}. Query
   * engines differ in how they label the forwarded token, so this is configurable rather than
   * fixed.
   */
  public static final String USER_TOKEN_CREDENTIAL_KEY =
      "gravitino.client.session.userTokenCredentialKey";

  /** Default extra-credential name used when {@link #USER_TOKEN_CREDENTIAL_KEY} is not set. */
  public static final String DEFAULT_USER_TOKEN_CREDENTIAL_KEY = "token";

  /** Built-in IdP username configuration key for Basic authentication. */
  public static final String BASIC_USERNAME_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + "basic.username";

  /** Built-in IdP password configuration key for Basic authentication. */
  public static final String BASIC_PASSWORD_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + "basic.password";

  /** OAuth2 server URI configuration key. */
  public static final String OAUTH_SERVER_URI_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + "oauth2.serverUri";

  /** OAuth2 credential configuration key. */
  public static final String OAUTH_CREDENTIAL_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + "oauth2.credential";

  /** OAuth2 path configuration key. */
  public static final String OAUTH_PATH_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + "oauth2.path";

  /** OAuth2 scope configuration key. */
  public static final String OAUTH_SCOPE_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + "oauth2.scope";

  /** Kerberos principal configuration key. */
  public static final String KERBEROS_PRINCIPAL_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + "kerberos.principal";

  /** Kerberos keytab file path configuration key. */
  public static final String KERBEROS_KEYTAB_FILE_PATH_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + "kerberos.keytabFilePath";

  /** Session cache maximum size configuration key. */
  public static final String SESSION_CACHE_MAX_SIZE_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + "session.cache.maxSize";

  /** Session cache expiry (seconds) configuration key. */
  public static final String SESSION_CACHE_EXPIRE_AFTER_ACCESS_SECONDS_KEY =
      GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX
          + "session.cache.expireAfterAccessSeconds";

  /** Placeholder in a Kerberos principal that is replaced with the local host name. */
  private static final String HOST_PLACEHOLDER = "_HOST";


  /** Authentication types supported by the Trino connector. */
  public enum AuthType {
    SIMPLE,
    BASIC,
    OAUTH2,
    KERBEROS,
    NONE
  }

  private GravitinoAuthProvider() {}

  /**
   * Builds a {@link GravitinoAdminClient} from the given config, applying authentication settings
   * found in the client config.
   *
   * @param config the Gravitino configuration containing server URI and client properties
   * @return a configured {@link GravitinoAdminClient}
   */
  public static GravitinoAdminClient build(GravitinoConfig config) {
    Map<String, String> clientConfig = config.getClientConfig();
    String uri = config.getURI();
    String authTypeStr = clientConfig.get(AUTH_TYPE_KEY);

    GravitinoAdminClient.AdminClientBuilder builder = GravitinoAdminClient.builder(uri);

    if (StringUtils.isNotBlank(authTypeStr)) {
      AuthType authType = parseAuthType(authTypeStr);

      switch (authType) {
        case SIMPLE:
          buildSimpleAuth(builder, config.getUser());
          break;
        case BASIC:
          buildBasicAuth(builder, clientConfig);
          break;
        case OAUTH2:
          builder.withOAuth(buildOAuthProvider(clientConfig));
          break;
        case KERBEROS:
          builder.withKerberosAuth(buildKerberosProvider(clientConfig));
          break;
        case NONE:
        default:
          break;
      }
    }

    removeAuthSpecificKeys(clientConfig);
    builder.withClientConfig(clientConfig);

    return builder.build();
  }

  /**
   * Alias for {@link #build(GravitinoConfig)}, kept for backward compatibility with existing tests.
   *
   * @deprecated Use {@link #build(GravitinoConfig)} directly.
   */
  @Deprecated
  @SuppressWarnings("InlineMeSuggester")
  public static GravitinoAdminClient buildClient(GravitinoConfig config) {
    return build(config);
  }

  /**
   * Builds a per-user {@link GravitinoAdminClient} whose credentials come from the given Trino
   * connector session. This is the entry point for the per-user client cache when {@code
   * forwardUser=true}.
   *
   * <p>For {@code authType=simple} the Trino session username is used as the Gravitino simple-auth
   * identity. For {@code authType=oauth2} the end-user IdP token forwarded into the connector
   * session (extra-credential key {@code token}) is presented to Gravitino as the bearer token, so
   * the server authorizes against the end user rather than a shared service identity.
   *
   * @param config the Gravitino connector configuration
   * @param session the current Trino connector session
   * @return a new {@link GravitinoAdminClient} authenticated for the session user
   * @throws IllegalArgumentException if forwarding is not configured or authType is missing
   * @throws UnsupportedOperationException if the authType does not support session forwarding
   */
  public static GravitinoAdminClient buildForSession(
      GravitinoConfig config, ConnectorSession session) {
    return buildForIdentity(config, session.getIdentity());
  }

  /**
   * Builds a client authenticated with the forwarded identity and its current credentials.
   *
   * @param config the connector configuration
   * @param identity the caller's identity
   * @return a client owned by the caller, which must be closed after use
   */
  public static GravitinoAdminClient buildForIdentity(
      GravitinoConfig config, ConnectorIdentity identity) {
    Map<String, String> clientConfig = config.getClientConfig();
    String uri = config.getURI();
    String authTypeStr = clientConfig.get(AUTH_TYPE_KEY);
    boolean forwardUser =
        Boolean.parseBoolean(clientConfig.getOrDefault(FORWARD_SESSION_USER_KEY, "false"));

    if (!forwardUser) {
      throw new IllegalArgumentException(
          "buildForSession called but forwardUser is not enabled in config");
    }

    if (StringUtils.isBlank(authTypeStr)) {
      throw new IllegalArgumentException(
          "buildForSession requires an authType to be set in config");
    }

    AuthType authType = parseAuthType(authTypeStr);

    GravitinoAdminClient.AdminClientBuilder builder = GravitinoAdminClient.builder(uri);

    switch (authType) {
      case SIMPLE:
        builder.withSimpleAuth(identity.getUser());
        break;
      case OAUTH2:
        {
          String credentialKey =
              clientConfig.getOrDefault(
                  USER_TOKEN_CREDENTIAL_KEY, DEFAULT_USER_TOKEN_CREDENTIAL_KEY);
          String userToken = identity.getExtraCredentials().get(credentialKey);
          if (StringUtils.isBlank(userToken)) {
            throw new TrinoException(
                GravitinoErrorCode.GRAVITINO_ILLEGAL_ARGUMENT,
                "No forwarded user token found in session extra-credentials under key '"
                    + credentialKey
                    + "'. The Trino coordinator must populate this extra-credential with the "
                    + "caller's OAuth2 access token, e.g. Starburst Enterprise's "
                    + "http-server.authentication.type=DELEGATED-OAUTH2; open-source Trino does not "
                    + "support this yet. If the coordinator labels the forwarded token differently, "
                    + "set "
                    + USER_TOKEN_CREDENTIAL_KEY
                    + " to match.");
          }
          builder.withOAuth(new StaticUserTokenProvider(userToken));
        }
        break;
      default:
        throw new UnsupportedOperationException(
            "Auth type "
                + authType
                + " does not support session forwarding. Only simple and oauth2 are supported.");
    }

    removeAuthSpecificKeys(clientConfig);
    builder.withClientConfig(clientConfig);
    return builder.build();
  }

  public static AuthType parseAuthType(String authTypeStr) {
    try {
      return AuthType.valueOf(authTypeStr.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid authentication type: %s. Valid values are: simple, basic, oauth2, kerberos,"
                  + " none",
              authTypeStr),
          e);
    }
  }

  private static void removeAuthSpecificKeys(Map<String, String> clientConfig) {
    clientConfig.remove(AUTH_TYPE_KEY);
    clientConfig.remove(BASIC_USERNAME_KEY);
    clientConfig.remove(BASIC_PASSWORD_KEY);
    clientConfig.remove(OAUTH_SERVER_URI_KEY);
    clientConfig.remove(OAUTH_CREDENTIAL_KEY);
    clientConfig.remove(OAUTH_PATH_KEY);
    clientConfig.remove(OAUTH_SCOPE_KEY);
    clientConfig.remove(KERBEROS_PRINCIPAL_KEY);
    clientConfig.remove(KERBEROS_KEYTAB_FILE_PATH_KEY);
    clientConfig.remove(FORWARD_SESSION_USER_KEY);
    clientConfig.remove(USER_TOKEN_CREDENTIAL_KEY);
    clientConfig.remove(SESSION_CACHE_MAX_SIZE_KEY);
    clientConfig.remove(SESSION_CACHE_EXPIRE_AFTER_ACCESS_SECONDS_KEY);
  }

  private static void buildSimpleAuth(
      GravitinoAdminClient.AdminClientBuilder builder, String simpleUser) {
    if (StringUtils.isNotBlank(simpleUser)) {
      builder.withSimpleAuth(simpleUser);
    } else {
      builder.withSimpleAuth();
    }
  }

  private static void buildBasicAuth(
      GravitinoAdminClient.AdminClientBuilder builder, Map<String, String> config) {
    String username = config.get(BASIC_USERNAME_KEY);
    String password = config.get(BASIC_PASSWORD_KEY);
    Preconditions.checkArgument(
        StringUtils.isNotBlank(username),
        "Basic username is required. Please set %s",
        BASIC_USERNAME_KEY);
    Preconditions.checkArgument(
        StringUtils.isNotBlank(password),
        "Basic password is required. Please set %s",
        BASIC_PASSWORD_KEY);
    builder.withBasicAuth(username, password);
  }

  private static DefaultOAuth2TokenProvider buildOAuthProvider(Map<String, String> config) {
    String serverUri = config.get(OAUTH_SERVER_URI_KEY);
    String credential = config.get(OAUTH_CREDENTIAL_KEY);
    String path = config.get(OAUTH_PATH_KEY);
    String scope = config.get(OAUTH_SCOPE_KEY);

    if (StringUtils.isBlank(serverUri)) {
      throw new IllegalArgumentException(
          String.format("OAuth server URI is required. Please set %s", OAUTH_SERVER_URI_KEY));
    }
    if (StringUtils.isBlank(credential)) {
      throw new IllegalArgumentException(
          String.format("OAuth credential is required. Please set %s", OAUTH_CREDENTIAL_KEY));
    }
    if (StringUtils.isBlank(path)) {
      throw new IllegalArgumentException(
          String.format("OAuth path is required. Please set %s", OAUTH_PATH_KEY));
    }
    if (StringUtils.isBlank(scope)) {
      throw new IllegalArgumentException(
          String.format("OAuth scope is required. Please set %s", OAUTH_SCOPE_KEY));
    }

    // Remove leading slash from path if present
    String normalizedPath = path.startsWith("/") ? path.substring(1) : path;

    LOG.info("Initializing OAuth2 token provider with server URI: %s", serverUri);
    return DefaultOAuth2TokenProvider.builder()
        .withUri(serverUri)
        .withCredential(credential)
        .withPath(normalizedPath)
        .withScope(scope)
        .build();
  }

  /**
   * Replaces the {@code _HOST} placeholder in a Kerberos principal with the current host name.
   *
   * <p>This allows one connector configuration to be distributed to the Trino primary and worker
   * nodes: each node resolves {@code _HOST} to its own host name and therefore authenticates with
   * the principal defined in its own keytab. A principal without the placeholder is returned
   * unchanged.
   *
   * @param principal the configured principal, for example {@code trino/_HOST@CESTC.COM}
   * @return the principal with {@code _HOST} replaced by the local host name
   */
  public static String resolveHostPlaceholder(String principal) {
    if (StringUtils.isBlank(principal) || !principal.contains(HOST_PLACEHOLDER)) {
      return principal;
    }

    String hostName;
    try {
      hostName = InetAddress.getLocalHost().getHostName();
    } catch (UnknownHostException e) {
      throw new IllegalArgumentException(
              String.format(
                      "Failed to resolve the local host name to replace %s in Kerberos principal %s",
                      HOST_PLACEHOLDER, principal),
              e);
    }

    String resolvedPrincipal = principal.replace(HOST_PLACEHOLDER, hostName);
    LOG.info("Resolved Kerberos principal {} to {}", principal, resolvedPrincipal);
    return resolvedPrincipal;
  }


  private static KerberosTokenProvider buildKerberosProvider(Map<String, String> config) {
    String principal = config.get(KERBEROS_PRINCIPAL_KEY);
    String keytabFilePath = config.get(KERBEROS_KEYTAB_FILE_PATH_KEY);

    if (StringUtils.isBlank(principal)) {
      throw new IllegalArgumentException(
          String.format("Kerberos principal is required. Please set %s", KERBEROS_PRINCIPAL_KEY));
    }

    principal = resolveHostPlaceholder(principal);

    KerberosTokenProvider.Builder kerberosBuilder =
        KerberosTokenProvider.builder().withClientPrincipal(principal);

    if (StringUtils.isNotBlank(keytabFilePath)) {
      File keytabFile = new File(keytabFilePath);
      if (!keytabFile.exists()) {
        throw new IllegalArgumentException(
            String.format(
                "Keytab file configured via %s does not exist: %s",
                KERBEROS_KEYTAB_FILE_PATH_KEY, keytabFilePath));
      }
      if (!keytabFile.isFile()) {
        throw new IllegalArgumentException(
            String.format(
                "Keytab path configured via %s is not a file: %s",
                KERBEROS_KEYTAB_FILE_PATH_KEY, keytabFilePath));
      }
      if (!keytabFile.canRead()) {
        throw new IllegalArgumentException(
            String.format(
                "Keytab file configured via %s is not readable: %s",
                KERBEROS_KEYTAB_FILE_PATH_KEY, keytabFilePath));
      }
      kerberosBuilder.withKeyTabFile(keytabFile);
    } else {
      LOG.warn(
          "No keytab file configured for Kerberos authentication (%s). "
              + "Authentication will fail at runtime unless Kerberos credentials are already "
              + "present in the current security context.",
          KERBEROS_KEYTAB_FILE_PATH_KEY);
    }

    return kerberosBuilder.build();
  }
}
