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
package org.apache.gravitino.maintenance.policy;

import static org.apache.gravitino.connector.PropertyEntry.stringOptionalPropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.stringOptionalPropertyPrefixEntry;

import com.google.common.collect.ImmutableMap;
import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergPropertiesUtils;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;

/**
 * Iceberg / Spark client property definitions used when masking policy option bags.
 *
 * <p>Keys that map from Iceberg catalog properties inherit the catalog {@code hidden} flag. Iceberg
 * client-only keys are declared here with an explicit hidden flag. This metadata is not an allow
 * list for {@code jobOptions}; undeclared keys still fall through to sensitive-name matching.
 */
public class IcebergClientPropertiesMetadata implements PropertiesMetadata {

  /** Shared instance used by policy option masking. */
  public static final IcebergClientPropertiesMetadata INSTANCE =
      new IcebergClientPropertiesMetadata();

  private static final Map<String, PropertyEntry<?>> PROPERTY_ENTRIES = buildPropertyEntries();

  private IcebergClientPropertiesMetadata() {}

  @Override
  public Map<String, PropertyEntry<?>> propertyEntries() {
    return PROPERTY_ENTRIES;
  }

  private static Map<String, PropertyEntry<?>> buildPropertyEntries() {
    Map<String, PropertyEntry<?>> entries = new HashMap<>();
    putClientOnlyEntries(entries);
    putMappedCatalogEntries(entries);
    return ImmutableMap.copyOf(entries);
  }

  private static void putClientOnlyEntries(Map<String, PropertyEntry<?>> entries) {
    put(entries, IcebergConstants.ICEBERG_S3_TOKEN, "Iceberg S3 session token", true /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_S3_TOKEN_EXPIRES_AT_MS,
        "Iceberg S3 session token expiry in epoch milliseconds",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_OSS_SECURITY_TOKEN,
        "Iceberg OSS session token",
        true /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_OSS_SECURITY_TOKEN_EXPIRES_AT_MS,
        "Iceberg OSS session token expiry in epoch milliseconds",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_CLIENT_REFRESH_CREDENTIALS_ENDPOINT,
        "Iceberg REST credential vending refresh endpoint",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_ADLS_SAS_TOKEN,
        "Iceberg ADLS SAS token",
        true /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_ADLS_REFRESH_CREDENTIALS_ENDPOINT,
        "Iceberg ADLS credential vending refresh endpoint",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_ADLS_TOKEN_CREDENTIAL_PROVIDER,
        "Iceberg ADLS token credential provider implementation",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_GCS_OAUTH2_TOKEN,
        "Iceberg GCS OAuth2 access token",
        true /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_GCS_OAUTH2_TOKEN_EXPIRES_AT,
        "Iceberg GCS OAuth2 token expiry in epoch milliseconds",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED,
        "Whether Iceberg GCSFileIO should refresh OAuth2 tokens",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT,
        "Iceberg GCS OAuth2 credential refresh endpoint",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_REST_AUTH_TYPE,
        "Iceberg REST authentication type",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_REST_AUTH_BASIC_USERNAME,
        "Iceberg REST HTTP basic authentication user name",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_REST_AUTH_BASIC_PASSWORD,
        "Iceberg REST HTTP basic authentication password",
        true /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_REST_AUTH_OAUTH2_TOKEN,
        "Iceberg REST OAuth2 bearer token",
        true /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_REST_AUTH_OAUTH2_CREDENTIAL,
        "Iceberg REST OAuth2 client credential",
        true /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_REST_AUTH_OAUTH2_SERVER_URI,
        "Iceberg REST OAuth2 token endpoint",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_REST_TOKEN,
        "Iceberg REST static bearer token",
        true /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_REST_CREDENTIAL,
        "Iceberg REST OAuth2 client credential",
        true /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_REST_OAUTH2_SERVER_URI,
        "Iceberg REST OAuth2 token endpoint",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_REST_SCOPE,
        "Iceberg REST OAuth2 scope",
        false /* hidden */);
    put(
        entries,
        IcebergConstants.ICEBERG_JDBC_STRICT_MODE,
        "Iceberg JDBC catalog strict mode",
        false /* hidden */);
    entries.put(
        IcebergConstants.ICEBERG_ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX,
        stringOptionalPropertyPrefixEntry(
            IcebergConstants.ICEBERG_ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX,
            "Iceberg ADLS SAS token expiry prefix",
            false /* immutable */,
            null /* defaultValue */,
            false /* hidden */,
            false /* reserved */));
  }

  private static void putMappedCatalogEntries(Map<String, PropertyEntry<?>> entries) {
    IcebergCatalogOptionPropertiesMetadata catalogMetadata =
        IcebergCatalogOptionPropertiesMetadata.INSTANCE;
    IcebergPropertiesUtils.GRAVITINO_CONFIG_TO_ICEBERG.forEach(
        (catalogKey, icebergKey) -> {
          if (catalogKey.equals(icebergKey) || !catalogMetadata.containsProperty(catalogKey)) {
            return;
          }
          PropertyEntry<?> catalogEntry = catalogMetadata.getPropertyEntry(catalogKey);
          entries.put(
              icebergKey,
              stringOptionalPropertyEntry(
                  icebergKey,
                  catalogEntry.getDescription(),
                  false /* immutable */,
                  null /* defaultValue */,
                  catalogEntry.isHidden()));
        });
  }

  private static void put(
      Map<String, PropertyEntry<?>> entries, String name, String description, boolean hidden) {
    entries.put(
        name,
        stringOptionalPropertyEntry(
            name, description, false /* immutable */, null /* defaultValue */, hidden));
  }
}
