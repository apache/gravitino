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
package org.apache.gravitino.connector;

import static org.apache.gravitino.connector.BaseCatalogPropertiesMetadata.PROPERTY_METALAKE_IN_USE;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Audit;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.CatalogProvider;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.annotation.Evolving;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.connector.authorization.BaseAuthorization;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.connector.credential.SupportsPathBasedCredentials;
import org.apache.gravitino.credential.AzureAccountKeyCredential;
import org.apache.gravitino.credential.COSSecretKeyCredential;
import org.apache.gravitino.credential.CatalogCredentialManager;
import org.apache.gravitino.credential.CredentialConstants;
import org.apache.gravitino.credential.CredentialUtils;
import org.apache.gravitino.credential.GCSTokenCredential;
import org.apache.gravitino.credential.OSSSecretKeyCredential;
import org.apache.gravitino.credential.S3SecretKeyCredential;
import org.apache.gravitino.exceptions.AuthorizationPluginException;
import org.apache.gravitino.exceptions.CatalogNotInUseException;
import org.apache.gravitino.exceptions.MetalakeNotInUseException;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.storage.AzureProperties;
import org.apache.gravitino.storage.COSProperties;
import org.apache.gravitino.storage.GCSProperties;
import org.apache.gravitino.storage.OSSProperties;
import org.apache.gravitino.storage.S3Properties;
import org.apache.gravitino.utils.IsolatedClassLoader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The abstract base class for Catalog implementations.
 *
 * <p>A typical catalog is combined by two objects, one is {@link CatalogEntity} which represents
 * the metadata of the catalog, the other is {@link CatalogOperations} which is used to trigger the
 * specific operations by the catalog.
 *
 * <p>For example, a hive catalog has a {@link CatalogEntity} metadata and a {@link
 * CatalogOperations} which manipulates Hive DBs and tables.
 *
 * @param <T> The type of the concrete subclass of BaseCatalog.
 */
@Evolving
public abstract class BaseCatalog<T extends BaseCatalog>
    implements Catalog, CatalogProvider, HasPropertyMetadata, Closeable {

  private static final Logger LOG = LoggerFactory.getLogger(BaseCatalog.class);

  // This variable is used as a key in properties of catalogs to inject custom operation to
  // Gravitino.
  // You can use your own object to replace the default catalog operation.
  // The object you used is not stable, don't use it unless you know what you are doing.
  public static final String CATALOG_OPERATION_IMPL = "ops-impl";

  // Underlying access control system plugin for this catalog.
  private volatile AuthorizationPlugin authorizationPlugin;

  private CatalogEntity entity;

  private Map<String, String> conf;

  private SecretManager secretManager;

  private volatile CatalogOperations ops;

  private volatile Capability capability;

  private volatile Map<String, String> properties;

  private volatile CatalogCredentialManager catalogCredentialManager;

  private volatile IllegalArgumentException unresolvedSecret;

  private static String ENTITY_IS_NOT_SET = "entity is not set";

  // Any Gravitino configuration that starts with this prefix will be trim and passed to the
  // specific
  // catalog implementation. For example, if the configuration is
  // "gravitino.bypass.hive.metastore.uris",
  // then we will trim the prefix and pass "hive.metastore.uris" to the hive client configurations.
  public static final String CATALOG_BYPASS_PREFIX = "gravitino.bypass.";

  /**
   * Creates a new instance of CatalogOperations. The child class should implement this method to
   * provide a specific CatalogOperations instance regarding that catalog.
   *
   * @param config The configuration parameters for creating CatalogOperations.
   * @return A new instance of CatalogOperations.
   */
  @Evolving
  protected abstract CatalogOperations newOps(Map<String, String> config);

  /**
   * Create a new instance of {@link Capability}, if the child class has special capabilities, it
   * should implement this method to provide a specific {@link Capability} instance regarding that
   * catalog.
   *
   * @return A new instance of {@link Capability}.
   */
  @Evolving
  protected Capability newCapability() {
    return Capability.DEFAULT;
  }

  /**
   * Create a new instance of ProxyPlugin, it is optional. If the child class needs to support the
   * specific proxy logic, it should implement this method to provide a specific ProxyPlugin.
   *
   * @param config The configuration parameters for creating ProxyPlugin.
   * @return A new instance of ProxyPlugin.
   */
  @Evolving
  protected Optional<ProxyPlugin> newProxyPlugin(Map<String, String> config) {
    return Optional.empty();
  }

  @Override
  public PropertiesMetadata tablePropertiesMetadata() throws UnsupportedOperationException {
    throw new UnsupportedOperationException(
        "The catalog does not support table properties metadata");
  }

  @Override
  public PropertiesMetadata catalogPropertiesMetadata() throws UnsupportedOperationException {
    throw new UnsupportedOperationException(
        "The catalog does not support catalog properties metadata");
  }

  @Override
  public PropertiesMetadata schemaPropertiesMetadata() throws UnsupportedOperationException {
    throw new UnsupportedOperationException(
        "The catalog does not support schema properties metadata");
  }

  @Override
  public PropertiesMetadata filesetPropertiesMetadata() throws UnsupportedOperationException {
    throw new UnsupportedOperationException(
        "The catalog does not support fileset properties metadata");
  }

  @Override
  public PropertiesMetadata topicPropertiesMetadata() throws UnsupportedOperationException {
    throw new UnsupportedOperationException(
        "The catalog does not support topic properties metadata");
  }

  @Override
  public PropertiesMetadata modelPropertiesMetadata() throws UnsupportedOperationException {
    throw new UnsupportedOperationException(
        "The catalog does not support model properties metadata");
  }

  @Override
  public PropertiesMetadata modelVersionPropertiesMetadata() throws UnsupportedOperationException {
    throw new UnsupportedOperationException(
        "The catalog does not support model version properties metadata");
  }

  /**
   * Retrieves the CatalogOperations instance associated with this catalog. Lazily initializes the
   * instance if not already created.
   *
   * @return The CatalogOperations instance.
   * @throws IllegalArgumentException If the entity or configuration is not set.
   */
  public CatalogOperations ops() {
    if (ops == null) {
      synchronized (this) {
        if (ops == null) {
          Preconditions.checkArgument(
              entity != null && conf != null, "entity and conf must be set before calling ops()");
          resolveSecretsForUse();
          CatalogOperations newOps = createOps(conf);
          // Check metalake and catalog in use
          checkMetalakeAndCatalogInUse();
          newOps.initialize(conf, entity.toCatalogInfo(), this);
          ops =
              newProxyPlugin(conf)
                  .map(
                      proxyPlugin -> {
                        return asProxyOps(newOps, proxyPlugin);
                      })
                  .orElse(newOps);
        }
      }
    }

    checkSecretsResolved();
    return ops;
  }

  /**
   * Validates the initialized configuration without contacting the catalog backend.
   *
   * @throws IllegalArgumentException if the configuration is invalid
   */
  public final void validateConfiguration() {
    validateConfiguration(conf);
  }

  /**
   * Validates the complete proposed catalog configuration without contacting its backend.
   *
   * <p>Called on explicit create and alter operations, independently of optional backend
   * verification, with the catalog ClassLoader installed. The configuration may differ from the
   * current entity on alter. Implementations must not mutate it, initialize operations, open
   * connections, or retain resources. The default accepts the configuration for compatibility.
   * Existing catalogs are not validated on ordinary reads.
   *
   * @param configuration the complete effective configuration, with secret references resolved
   * @throws IllegalArgumentException if the configuration is invalid
   */
  public void validateConfiguration(Map<String, String> configuration) {}

  /**
   * Whether to validate this catalog against its backend at create time rather than on first use.
   *
   * @return {@code true} to validate at create; {@code false} (default) to defer
   */
  public boolean shouldValidateOnCreate() {
    return false;
  }

  /**
   * Validates this catalog at create time when {@link #shouldValidateOnCreate()} returns true. The
   * default eagerly initializes {@link #ops()}, which preserves the current behavior for every
   * existing opt-in (for example Iceberg REST, which only needs eager initialization). Subclasses
   * that can cheaply probe their backend — such as JDBC — override this to run a real connection
   * check and throw a connection-failed error when the backend is unreachable.
   *
   * <p>This is {@code public} rather than {@code protected} because {@code CatalogManager}, in a
   * different package, invokes it on the create-time validation path (mirroring {@link #ops()} and
   * {@link #shouldValidateOnCreate()}).
   */
  public void validateOnCreate() {
    ops();
  }

  /**
   * Whether this catalog provides path-based credential contexts, which token credential providers
   * such as {@code s3-token} require to vend credentials.
   *
   * <p>A catalog that cannot provide path-based contexts, neither through operations implementing
   * {@link SupportsPathBasedCredentials} nor through another server such as the Iceberg REST
   * server, should override this method to return {@code false}, so that creating or altering it
   * with a token provider fails.
   *
   * @return {@code true} (default) if path-based credentials are supported; {@code false} otherwise
   */
  public boolean supportsPathBasedCredentials() {
    return true;
  }

  /**
   * Validates that the credential providers set in {@code properties} can vend credentials for this
   * catalog. Token providers listed in {@link CredentialUtils#PATH_BASED_CREDENTIAL_TYPES} are
   * rejected when {@link #supportsPathBasedCredentials()} returns {@code false}.
   *
   * @param properties the catalog properties to validate, may be null
   * @throws IllegalArgumentException if a credential provider cannot be vended by this catalog
   */
  public void validateCredentialProviders(@Nullable Map<String, String> properties) {
    if (properties == null) {
      return;
    }
    rejectGcsImpersonation(properties);
    if (supportsPathBasedCredentials()) {
      return;
    }
    List<String> unsupportedProviders =
        CredentialUtils.getCredentialProvidersByOrder(() -> properties).stream()
            // Provider lookup ignores case, so match the type names case-insensitively too.
            .filter(
                p ->
                    CredentialUtils.PATH_BASED_CREDENTIAL_TYPES.contains(
                        p.toLowerCase(Locale.ROOT)))
            .sorted()
            .collect(Collectors.toList());
    Preconditions.checkArgument(
        unsupportedProviders.isEmpty(),
        "Credential providers %s are not supported by catalog provider %s, it cannot vend"
            + " path-based credentials",
        unsupportedProviders,
        provider());
  }

  /**
   * Rejects catalog-controlled impersonation before a provider can use the server's credentials.
   *
   * @param properties the catalog properties, including any expanded bypass properties
   * @throws IllegalArgumentException if a catalog specifies a GCS impersonation target
   */
  public static void rejectGcsImpersonation(Map<String, String> properties) {
    String targetKey = GCSProperties.GRAVITINO_GCS_IMPERSONATE_SERVICE_ACCOUNT;
    // Config.loadFromMap trims keys before the credential generator sees them.
    for (String key : properties.keySet()) {
      String normalized = key.trim();
      Preconditions.checkArgument(
          !targetKey.equals(normalized) && !(CATALOG_BYPASS_PREFIX + targetKey).equals(normalized),
          "%s can only be set in the static Iceberg REST server configuration",
          targetKey);
    }
  }

  public void checkMetalakeAndCatalogInUse() {
    Map<String, String> catalogProperties = entity.getProperties();
    if (catalogProperties == null) {
      return;
    }

    boolean metalakeInuse =
        Boolean.parseBoolean(catalogProperties.getOrDefault(PROPERTY_METALAKE_IN_USE, "true"));
    if (!metalakeInuse) {
      throw new MetalakeNotInUseException(
          "The metalake that holds catalog %s is not in use", entity.name());
    }

    // Check the stack and find whether its within method `dropCatalog` as we don't need to check
    // the catalog in use status when dropping the catalog.
    if (isInvokedBy("dropCatalog")) {
      LOG.info("Skip checking catalog in use status since it's invoked by dropCatalog method.");
      return;
    }

    boolean catalogInuse =
        Boolean.parseBoolean(catalogProperties.getOrDefault(PROPERTY_IN_USE, "true"));
    if (!catalogInuse) {
      throw new CatalogNotInUseException("The catalog %s is not in use", entity.name());
    }
  }

  public void checkMetalakeInUse() {
    Map<String, String> catalogProperties = entity().getProperties();
    String metaLakeInUseStr = catalogProperties.getOrDefault(PROPERTY_METALAKE_IN_USE, "true");
    boolean metalakeInuse = Boolean.parseBoolean(metaLakeInUseStr);
    if (!metalakeInuse) {
      throw new MetalakeNotInUseException(
          "Metalake %s is not in use, please enable it first", entity().namespace());
    }
  }

  public boolean catalogInUse() {
    Map<String, String> catalogProperties = entity().getProperties();
    String catalogInUseStr = catalogProperties.getOrDefault(Catalog.PROPERTY_IN_USE, "true");
    return Boolean.parseBoolean(catalogInUseStr);
  }

  /**
   * Returns the authorization plugin configured for this catalog.
   *
   * <p>A configured provider without a plugin means the catalog's authorization lifecycle is
   * incomplete. Silently treating that state as authorization being disabled could leave stale
   * grants in the external authorization system.
   *
   * @return the authorization plugin, or null if no authorization provider is configured
   * @throws AuthorizationPluginException if a configured authorization plugin is unavailable
   */
  @Nullable
  public AuthorizationPlugin getAuthorizationPlugin() {
    AuthorizationPlugin plugin = authorizationPlugin;
    if (plugin == null && isAuthorizationProviderConfigured()) {
      throw new AuthorizationPluginException(
          "The authorization plugin of catalog %s is unavailable although an authorization "
              + "provider is configured",
          name());
    }
    return plugin;
  }

  /**
   * Initializes the authorization plugin for this catalog.
   *
   * @param classLoader the catalog isolated class loader
   * @param metalakeId the stable entity ID of the metalake containing this catalog
   */
  public void initAuthorizationPluginInstance(IsolatedClassLoader classLoader, long metalakeId) {
    if (authorizationPlugin == null) {
      synchronized (this) {
        if (authorizationPlugin == null) {
          String authorizationProvider =
              (String) catalogPropertiesMetadata().getOrDefault(conf, AUTHORIZATION_PROVIDER);
          if (authorizationProvider == null) {
            LOG.info("Authorization provider is not set!");
            return;
          }
          // use try-with-resources to auto-close authorization object if exit with exception
          try (BaseAuthorization<?> authorization =
              BaseAuthorization.createAuthorization(classLoader, authorizationProvider)) {

            Map<String, String> authorizationConfig = Maps.newHashMap(conf);
            authorizationConfig.put(BaseAuthorization.METALAKE_ID, String.valueOf(metalakeId));
            authorizationConfig.put(BaseAuthorization.CATALOG_ID, String.valueOf(entity().id()));

            authorizationPlugin =
                classLoader.withClassLoader(
                    cl ->
                        authorization.newPlugin(
                            entity.namespace().level(0), provider(), authorizationConfig));

          } catch (Exception e) {
            LOG.error("Failed to load authorization with class loader", e);
            throw new RuntimeException(e);
          }
        }
      }
    }
  }

  @Override
  public void close() throws IOException {
    IOException firstException = null;
    if (ops != null) {
      try {
        ops.close();
      } catch (IOException e) {
        firstException = e;
      }
      ops = null;
    }
    if (authorizationPlugin != null) {
      try {
        authorizationPlugin.close();
      } catch (IOException e) {
        if (firstException != null) {
          firstException.addSuppressed(e);
        } else {
          firstException = e;
        }
      }
      authorizationPlugin = null;
    }
    if (catalogCredentialManager != null) {
      try {
        catalogCredentialManager.close();
      } catch (Exception e) {
        if (firstException != null) {
          firstException.addSuppressed(e);
        } else {
          firstException = new IOException(e);
        }
      }
      catalogCredentialManager = null;
    }
    if (firstException != null) {
      throw firstException;
    }
  }

  public Capability capability() {
    if (capability == null) {
      synchronized (this) {
        if (capability == null) {
          capability = newCapability();
        }
      }
    }

    return capability;
  }

  public CatalogCredentialManager catalogCredentialManager() {
    if (catalogCredentialManager == null) {
      synchronized (this) {
        if (catalogCredentialManager == null) {
          Map<String, String> resolved = resolveSecretsForUse();
          Map<String, String> props =
              resolved == null
                  ? propertiesWithCredentialProviders()
                  : propertiesWithCredentialProviders(resolved);
          // Existing catalogs and Fileset connection probes also reach this path.
          rejectGcsImpersonation(props);
          this.catalogCredentialManager = new CatalogCredentialManager(name(), props);
        }
      }
    }
    checkSecretsResolved();
    return catalogCredentialManager;
  }

  @Nullable
  private Map<String, String> resolveSecretsForUse() {
    if (secretManager == null) {
      return null;
    }
    try {
      Map<String, String> resolved = secretManager.toPlaintextProperties(entity.getProperties());
      conf = resolved;
      return resolved;
    } catch (IllegalArgumentException e) {
      if (!isInvokedBy("dropCatalog")) {
        throw e;
      }
      unresolvedSecret = e;
      return null;
    }
  }

  private void checkSecretsResolved() {
    if (unresolvedSecret != null && !isInvokedBy("dropCatalog")) {
      throw new IllegalArgumentException(unresolvedSecret.getMessage(), unresolvedSecret);
    }
  }

  private boolean isInvokedBy(String methodName) {
    return StackWalker.getInstance()
        .walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals(methodName)));
  }

  private boolean isAuthorizationProviderConfigured() {
    return conf != null
        && catalogPropertiesMetadata().getOrDefault(conf, AUTHORIZATION_PROVIDER) != null;
  }

  private CatalogOperations createOps(Map<String, String> conf) {
    String customCatalogOperationClass = conf.get(CATALOG_OPERATION_IMPL);
    return Optional.ofNullable(customCatalogOperationClass)
        .map(className -> loadCustomOps(className))
        .orElse(newOps(conf));
  }

  private CatalogOperations loadCustomOps(String className) {
    ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
    try {
      // Class.forName use classloader of the caller class (BaseCatalog.class), it's global
      // classloader not the catalog specific classloader, so we must specify the classloader
      // explicitly.
      return (CatalogOperations)
          Class.forName(className, true, classLoader).getDeclaredConstructor().newInstance();
    } catch (Exception e) {
      LOG.error("Failed to load custom catalog operations, {}", className, e);
      throw new RuntimeException(e);
    }
  }

  /**
   * Sets the CatalogEntity for this catalog.
   *
   * @param entity The CatalogEntity representing the metadata of the catalog.
   * @return The instance of the concrete subclass of BaseCatalog.
   */
  public T withCatalogEntity(CatalogEntity entity) {
    this.entity = entity;
    return (T) this;
  }

  /**
   * Sets the configuration for this catalog.
   *
   * @param conf The configuration parameters as a map.
   * @return The instance of the concrete subclass of BaseCatalog.
   */
  public T withCatalogConf(Map<String, String> conf) {
    this.conf = conf;
    return (T) this;
  }

  /**
   * Sets the {@link SecretManager} used to resolve secret URNs for this catalog.
   *
   * @param secretManager The SecretManager instance; may be null when secrets are not configured.
   * @return The instance of the concrete subclass of BaseCatalog.
   */
  public T withSecretManager(SecretManager secretManager) {
    this.secretManager = secretManager;
    return (T) this;
  }

  /**
   * Retrieves the CatalogEntity associated with this catalog.
   *
   * @return The CatalogEntity instance.
   */
  public CatalogEntity entity() {
    return entity;
  }

  @Override
  public String name() {
    Preconditions.checkArgument(entity != null, ENTITY_IS_NOT_SET);
    return entity.name();
  }

  @Override
  public Type type() {
    Preconditions.checkArgument(entity != null, ENTITY_IS_NOT_SET);
    return entity.getType();
  }

  @Override
  public String provider() {
    Preconditions.checkArgument(entity != null, ENTITY_IS_NOT_SET);
    return entity.getProvider();
  }

  @Override
  public String comment() {
    Preconditions.checkArgument(entity != null, ENTITY_IS_NOT_SET);
    return entity.getComment();
  }

  @Override
  public Map<String, String> properties() {
    if (properties == null) {
      synchronized (this) {
        if (properties == null) {
          Map<String, String> tempProperties =
              HiddenPropertyMaskUtils.maskHiddenProperties(
                  entity.getProperties(), catalogPropertiesMetadata());
          tempProperties.putIfAbsent(
              PROPERTY_IN_USE,
              catalogPropertiesMetadata().getDefaultValue(PROPERTY_IN_USE).toString());
          // Expose the inferred provider names (never the credential values) so that clients
          // make routing decisions from the same provider list the server vends credentials
          // with. An explicitly configured list is returned as-is.
          if (StringUtils.isBlank(tempProperties.get(CredentialConstants.CREDENTIAL_PROVIDERS))) {
            String inferredProviders =
                propertiesWithCredentialProviders().get(CredentialConstants.CREDENTIAL_PROVIDERS);
            if (StringUtils.isNotBlank(inferredProviders)) {
              tempProperties.put(CredentialConstants.CREDENTIAL_PROVIDERS, inferredProviders);
            }
          }

          properties = tempProperties;
        }
      }
    }
    if (!shouldBackfillCredential()) {
      return properties;
    }
    // Escape hatch for legacy connectors: intentionally return plaintext credentials when
    // gravitino.catalog.credential.backfillToProperties=true. Do not remask here.
    Map<String, String> result = Maps.newHashMap(properties);
    result.putAll(propertiesWithCredentialProviders());
    return result;
  }

  /**
   * Retrieves the properties of the catalog including credential providers. Detects storage and
   * catalog-specific credential providers from the raw entity properties (including hidden ones)
   * and injects them before {@link CatalogCredentialManager} is initialized. When a {@link
   * SecretManager} is set, secret URN values are resolved to plaintext so credential vending can
   * use them. Subclasses may override {@link #addCatalogSpecificCredentialProviders} to add
   * additional providers.
   *
   * <p>Do not override this method to customize credential providers: {@link
   * CatalogCredentialManager} is initialized from {@link #propertiesWithCredentialProviders(Map)},
   * so an override of this method alone is not applied there. Existing overrides should move to
   * {@link #propertiesWithCredentialProviders(Map)}, which this method delegates to.
   *
   * @return A map of properties with credential providers set.
   */
  public Map<String, String> propertiesWithCredentialProviders() {
    // Entity storage keeps secret URNs; resolve to plaintext when SecretManager is available.
    // toPlaintextOrMasked so a deleted/rotated secret does not block catalog load (disable, drop,
    // list, re-bind). Unresolved secrets become the masked placeholder.
    Map<String, String> props = Maps.newHashMap(entity().getProperties());
    if (secretManager != null) {
      props = Maps.newHashMap(secretManager.toPlaintextOrMasked(props));
    }
    return propertiesWithCredentialProviders(props);
  }

  /**
   * Like {@link #propertiesWithCredentialProviders()}, but builds on already resolved properties
   * and does not read any secret.
   *
   * <p>This is the method to override when a catalog needs to customize the resulting properties.
   * It is used both to initialize {@link CatalogCredentialManager} and by {@link
   * #propertiesWithCredentialProviders()}. Overrides should work only on {@code resolvedProperties}
   * and should not read secrets again.
   *
   * @param resolvedProperties the catalog properties with secret URNs already resolved
   * @return A new map of the properties with credential providers set.
   */
  public Map<String, String> propertiesWithCredentialProviders(
      Map<String, String> resolvedProperties) {
    Map<String, String> props = Maps.newHashMap(resolvedProperties);
    if (StringUtils.isNotBlank(props.get(CredentialConstants.CREDENTIAL_PROVIDERS))) {
      // Explicit credential-providers wins: do not auto-append detected static providers (e.g.
      // s3-secret-key beside s3-token), which breaks path-based credential selection. Catalogs that
      // must keep jdbc/aws/dlf listed call ensureCredentialProviderListed in their overrides.
      return props;
    }
    List<String> credentialProviders = new ArrayList<>();
    addCatalogSpecificCredentialProviders(props, credentialProviders);
    if (!credentialProviders.isEmpty()) {
      props.put(CredentialConstants.CREDENTIAL_PROVIDERS, String.join(",", credentialProviders));
    }
    return props;
  }

  /**
   * Detects credential providers for this catalog type and appends them to {@code
   * credentialProviders}. The default implementation calls {@link
   * #addStorageCredentialProviders(Map, List)} to detect S3/OSS/Azure/GCS/COS credentials.
   * Subclasses override this to add catalog-specific providers (e.g., JDBC).
   *
   * @param properties the raw catalog properties
   * @param credentialProviders the list to append detected provider names to
   */
  protected void addCatalogSpecificCredentialProviders(
      Map<String, String> properties, List<String> credentialProviders) {
    addStorageCredentialProviders(properties, credentialProviders);
  }

  /**
   * Appends {@code credentialType} to {@link CredentialConstants#CREDENTIAL_PROVIDERS} when it is
   * not already listed. Used by subclasses that must keep catalog-specific providers (jdbc / aws /
   * dlf) available even when the property was set explicitly (so {@link
   * #addCatalogSpecificCredentialProviders} was skipped).
   *
   * @param props mutable catalog properties
   * @param credentialType provider type name to ensure
   */
  protected static void ensureCredentialProviderListed(
      Map<String, String> props, String credentialType) {
    String providers = props.get(CredentialConstants.CREDENTIAL_PROVIDERS);
    if (StringUtils.isBlank(providers)) {
      props.put(CredentialConstants.CREDENTIAL_PROVIDERS, credentialType);
      return;
    }
    for (String part : providers.split(",")) {
      if (credentialType.equals(part.trim())) {
        return;
      }
    }
    props.put(CredentialConstants.CREDENTIAL_PROVIDERS, providers + "," + credentialType);
  }

  /**
   * Returns whether hidden credentials should be backfilled into catalog properties for backward
   * compatibility with connectors that do not support credential vending. Controlled by
   * server-level config {@code gravitino.catalog.credential.backfillToProperties}.
   *
   * @return true if backfill is enabled
   */
  protected boolean shouldBackfillCredential() {
    Config serverConfig = GravitinoEnv.getInstance().config();
    return serverConfig != null
        && Boolean.TRUE.equals(serverConfig.get(Configs.CATALOG_CREDENTIAL_BACKFILL_TO_PROPERTIES));
  }

  @Evolving
  protected void addStorageCredentialProviders(
      Map<String, String> properties, List<String> credentialProviders) {
    String s3AccessKeyId = properties.get(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID);
    String s3SecretAccessKey = properties.get(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY);
    if (StringUtils.isNotBlank(s3AccessKeyId) && StringUtils.isNotBlank(s3SecretAccessKey)) {
      credentialProviders.add(S3SecretKeyCredential.S3_SECRET_KEY_CREDENTIAL_TYPE);
    } else if (StringUtils.isNotBlank(s3AccessKeyId) || StringUtils.isNotBlank(s3SecretAccessKey)) {
      LOG.warn(
          "Incomplete S3 static credential pair: both {} and {} are required to recover via"
              + " getCredentials; found accessKeyIdBlank={}, secretAccessKeyBlank={}",
          S3Properties.GRAVITINO_S3_ACCESS_KEY_ID,
          S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY,
          StringUtils.isBlank(s3AccessKeyId),
          StringUtils.isBlank(s3SecretAccessKey));
    }

    String ossAccessKeyId = properties.get(OSSProperties.GRAVITINO_OSS_ACCESS_KEY_ID);
    String ossSecretAccessKey = properties.get(OSSProperties.GRAVITINO_OSS_ACCESS_KEY_SECRET);
    if (StringUtils.isNotBlank(ossAccessKeyId) && StringUtils.isNotBlank(ossSecretAccessKey)) {
      credentialProviders.add(OSSSecretKeyCredential.OSS_SECRET_KEY_CREDENTIAL_TYPE);
    } else if (StringUtils.isNotBlank(ossAccessKeyId)
        || StringUtils.isNotBlank(ossSecretAccessKey)) {
      LOG.warn(
          "Incomplete OSS static credential pair: both {} and {} are required to recover via"
              + " getCredentials; found accessKeyIdBlank={}, secretAccessKeyBlank={}",
          OSSProperties.GRAVITINO_OSS_ACCESS_KEY_ID,
          OSSProperties.GRAVITINO_OSS_ACCESS_KEY_SECRET,
          StringUtils.isBlank(ossAccessKeyId),
          StringUtils.isBlank(ossSecretAccessKey));
    }

    String azureAccountName = properties.get(AzureProperties.GRAVITINO_AZURE_STORAGE_ACCOUNT_NAME);
    String azureAccountKey = properties.get(AzureProperties.GRAVITINO_AZURE_STORAGE_ACCOUNT_KEY);
    if (StringUtils.isNotBlank(azureAccountName) && StringUtils.isNotBlank(azureAccountKey)) {
      credentialProviders.add(AzureAccountKeyCredential.AZURE_ACCOUNT_KEY_CREDENTIAL_TYPE);
    } else if (StringUtils.isNotBlank(azureAccountName)
        || StringUtils.isNotBlank(azureAccountKey)) {
      LOG.warn(
          "Incomplete Azure static credential pair: both {} and {} are required to recover via"
              + " getCredentials; found accountNameBlank={}, accountKeyBlank={}",
          AzureProperties.GRAVITINO_AZURE_STORAGE_ACCOUNT_NAME,
          AzureProperties.GRAVITINO_AZURE_STORAGE_ACCOUNT_KEY,
          StringUtils.isBlank(azureAccountName),
          StringUtils.isBlank(azureAccountKey));
    }

    String gcsServiceAccountFile = properties.get(GCSProperties.GRAVITINO_GCS_SERVICE_ACCOUNT_FILE);
    // gcs-token only vends credentials for path-based contexts.
    if (StringUtils.isNotBlank(gcsServiceAccountFile) && supportsPathBasedCredentials()) {
      credentialProviders.add(GCSTokenCredential.GCS_TOKEN_CREDENTIAL_TYPE);
    }

    String cosAccessKeyId = properties.get(COSProperties.GRAVITINO_COS_ACCESS_KEY_ID);
    String cosSecretAccessKey = properties.get(COSProperties.GRAVITINO_COS_ACCESS_KEY_SECRET);
    if (StringUtils.isNotBlank(cosAccessKeyId) && StringUtils.isNotBlank(cosSecretAccessKey)) {
      credentialProviders.add(COSSecretKeyCredential.COS_SECRET_KEY_CREDENTIAL_TYPE);
    } else if (StringUtils.isNotBlank(cosAccessKeyId)
        || StringUtils.isNotBlank(cosSecretAccessKey)) {
      LOG.warn(
          "Incomplete COS static credential pair: both {} and {} are required to recover via"
              + " getCredentials; found accessKeyIdBlank={}, secretAccessKeyBlank={}",
          COSProperties.GRAVITINO_COS_ACCESS_KEY_ID,
          COSProperties.GRAVITINO_COS_ACCESS_KEY_SECRET,
          StringUtils.isBlank(cosAccessKeyId),
          StringUtils.isBlank(cosSecretAccessKey));
    }
  }

  @Override
  public Audit auditInfo() {
    Preconditions.checkArgument(entity != null, ENTITY_IS_NOT_SET);
    return entity.auditInfo();
  }

  private CatalogOperations asProxyOps(CatalogOperations ops, ProxyPlugin plugin) {
    return OperationsProxy.createProxy(ops, plugin);
  }
}
