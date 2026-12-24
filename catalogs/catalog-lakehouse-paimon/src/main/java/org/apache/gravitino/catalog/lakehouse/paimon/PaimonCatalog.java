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
package org.apache.gravitino.catalog.lakehouse.paimon;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.catalog.lakehouse.paimon.utils.CatalogUtils;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.credential.CredentialConstants;
import org.apache.gravitino.credential.CredentialUtils;
import org.apache.gravitino.credential.DlfSecretKeyCredential;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.credential.OSSTokenCredential;
import org.apache.gravitino.credential.S3TokenCredential;
import org.apache.gravitino.rel.ViewCatalog;

/**
 * Implementation of {@link Catalog} that represents an Apache Paimon catalog in Apache Gravitino.
 */
public class PaimonCatalog extends BaseCatalog<PaimonCatalog> {

  static final PaimonCatalogPropertiesMetadata CATALOG_PROPERTIES_META =
      new PaimonCatalogPropertiesMetadata();

  static final PaimonSchemaPropertiesMetadata SCHEMA_PROPERTIES_META =
      new PaimonSchemaPropertiesMetadata();

  static final PaimonTablePropertiesMetadata TABLE_PROPERTIES_META =
      new PaimonTablePropertiesMetadata();

  /**
   * @return The short name of the catalog.
   */
  @Override
  public String shortName() {
    return "lakehouse-paimon";
  }

  @Override
  public boolean supportsPathBasedCredentials() {
    return false;
  }

  /**
   * Accepts S3/OSS token providers used by the Paimon REST service's warehouse context.
   *
   * @param properties proposed catalog properties
   */
  @Override
  public void validateCredentialProviders(Map<String, String> properties) {
    if (properties == null) {
      return;
    }
    Map<String, String> nativeProviders = new HashMap<>(properties);
    nativeProviders.put(
        CredentialConstants.CREDENTIAL_PROVIDERS,
        CredentialUtils.getCredentialProvidersByOrder(() -> properties).stream()
            .filter(
                type ->
                    !type.equalsIgnoreCase(S3TokenCredential.S3_TOKEN_CREDENTIAL_TYPE)
                        && !type.equalsIgnoreCase(OSSTokenCredential.OSS_TOKEN_CREDENTIAL_TYPE))
            .collect(Collectors.joining(",")));
    super.validateCredentialProviders(nativeProviders);
  }

  /**
   * Creates a new instance of {@link PaimonCatalogOperations} with the provided configuration.
   *
   * @param config The configuration map for the Paimon catalog operations.
   * @return A new instance of {@link PaimonCatalogOperations}.
   */
  @Override
  protected CatalogOperations newOps(Map<String, String> config) {
    return new PaimonCatalogOperations();
  }

  /**
   * Validates the required Paimon backend settings in the proposed catalog configuration.
   *
   * @param configuration the complete proposed catalog configuration
   * @throws IllegalArgumentException if the configuration is invalid
   */
  @Override
  public void validateConfiguration(Map<String, String> configuration) {
    CatalogUtils.checkPaimonConfig(
        PaimonCatalogOperations.toPaimonConfig(configuration, CATALOG_PROPERTIES_META));
  }

  @Override
  public ViewCatalog asViewCatalog() {
    return (ViewCatalog) ops();
  }

  @Override
  public Capability newCapability() {
    Map<String, String> properties = entity().getProperties();
    String backend = properties == null ? null : properties.get(PaimonConstants.CATALOG_BACKEND);
    return new PaimonCatalogCapability(PaimonCatalogBackend.HIVE.name().equalsIgnoreCase(backend));
  }

  @Override
  public PropertiesMetadata tablePropertiesMetadata() throws UnsupportedOperationException {
    return TABLE_PROPERTIES_META;
  }

  @Override
  public PropertiesMetadata catalogPropertiesMetadata() throws UnsupportedOperationException {
    return CATALOG_PROPERTIES_META;
  }

  @Override
  public PropertiesMetadata schemaPropertiesMetadata() throws UnsupportedOperationException {
    return SCHEMA_PROPERTIES_META;
  }

  /**
   * Ensures JDBC / DLF providers stay listed even when {@code credential-providers} was set
   * explicitly. {@code super} skips {@link #addCatalogSpecificCredentialProviders} in that case, so
   * without this override {@code getCredentials} would not vend JDBC/DLF (callers with {@code
   * USE_SECRETS} can still recover those keys via {@code getSecrets}; DLF cloud pairs also need
   * {@code INCLUDE_CREDENTIAL_SECRETS}).
   *
   * @return catalog properties with credential providers
   */
  @Override
  public Map<String, String> propertiesWithCredentialProviders() {
    Map<String, String> props = super.propertiesWithCredentialProviders();
    // Paimon's Hadoop FileIO probes the warehouse root as well as its descendants.
    props.putIfAbsent(CredentialConstants.S3_CREDENTIAL_LIST_LOCATION_PREFIX, "true");
    detectJdbcAndDlfProviders(props, type -> ensureCredentialProviderListed(props, type));
    return props;
  }

  /**
   * Adds JDBC and/or DLF credential providers when those credentials are configured, then delegates
   * to the parent for storage (S3/OSS/Azure/GCS) credential provider detection.
   *
   * @param properties the raw catalog properties
   * @param credentialProviders the list to append detected provider names to
   */
  @Override
  protected void addCatalogSpecificCredentialProviders(
      Map<String, String> properties, List<String> credentialProviders) {
    detectJdbcAndDlfProviders(properties, credentialProviders::add);
    addStorageCredentialProviders(properties, credentialProviders);
  }

  private static void detectJdbcAndDlfProviders(
      Map<String, String> properties, Consumer<String> onProvider) {
    String catalogBackend = properties.get(PaimonConstants.CATALOG_BACKEND);
    if (catalogBackend != null
        && PaimonCatalogBackend.JDBC.name().equalsIgnoreCase(catalogBackend)) {
      String jdbcUser = properties.get(PaimonConstants.GRAVITINO_JDBC_USER);
      String jdbcPassword = properties.get(PaimonConstants.GRAVITINO_JDBC_PASSWORD);
      if (StringUtils.isNotBlank(jdbcUser) && jdbcPassword != null) {
        onProvider.accept(JdbcCredential.JDBC_CREDENTIAL_TYPE);
      }
    }
    String dlfAccessKeyId = properties.get(PaimonConstants.GRAVITINO_DLF_ACCESS_KEY_ID);
    String dlfAccessKeySecret = properties.get(PaimonConstants.GRAVITINO_DLF_ACCESS_KEY_SECRET);
    if (StringUtils.isNotBlank(dlfAccessKeyId) && StringUtils.isNotBlank(dlfAccessKeySecret)) {
      onProvider.accept(DlfSecretKeyCredential.DLF_SECRET_KEY_CREDENTIAL_TYPE);
    }
  }
}
