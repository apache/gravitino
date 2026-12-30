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

import static org.apache.gravitino.connector.PropertyEntry.enumImmutablePropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.integerOptionalPropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.stringOptionalPropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.stringRequiredPropertyEntry;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergCatalogBackend;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.connector.BaseCatalogPropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;

/**
 * Iceberg catalog property definitions shared by catalog metadata and policy option masking.
 *
 * <p>Kerberos and Hadoop authentication entries stay on the catalog implementation because they
 * depend on Iceberg catalog runtime classes. Hidden flags for the entries declared here are the
 * source of truth for both catalog GET and policy {@code jobOptions} / {@code updaterOptions}
 * masking.
 */
public class IcebergCatalogOptionPropertiesMetadata extends BaseCatalogPropertiesMetadata {

  /** Shared instance used by policy option masking. */
  public static final IcebergCatalogOptionPropertiesMetadata INSTANCE =
      new IcebergCatalogOptionPropertiesMetadata();

  /**
   * Default table metadata cache implementation class name. Kept as a string so core does not
   * depend on Iceberg catalog runtime classes.
   */
  public static final String DEFAULT_TABLE_METADATA_CACHE_IMPL =
      "org.apache.gravitino.iceberg.common.cache.LocalTableMetadataCache";

  private static final Map<String, PropertyEntry<?>> SPECIFIC_PROPERTY_ENTRIES;

  static {
    List<PropertyEntry<?>> propertyEntries =
        ImmutableList.of(
            enumImmutablePropertyEntry(
                IcebergConstants.CATALOG_BACKEND,
                "Iceberg catalog type choose properties",
                true /* required */,
                IcebergCatalogBackend.class,
                null /* defaultValue */,
                false /* hidden */,
                false /* reserved */),
            stringRequiredPropertyEntry(
                IcebergConstants.URI,
                "Iceberg catalog uri config",
                false /* immutable */,
                false /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.WAREHOUSE,
                "Iceberg catalog warehouse config",
                false /* immutable */,
                null, /* defaultValue */
                false /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.IO_IMPL,
                "FileIO implement for Iceberg",
                true /* immutable */,
                null /* defaultValue */,
                false /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.GRAVITINO_JDBC_USER,
                "JDBC user for Iceberg JDBC backend",
                false /* immutable */,
                null /* defaultValue */,
                false /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.GRAVITINO_JDBC_PASSWORD,
                "JDBC password for Iceberg JDBC backend",
                false /* immutable */,
                null /* defaultValue */,
                true /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.TABLE_METADATA_CACHE_IMPL,
                "Table metadata cache implementation. Set to empty string(\"\") if "
                    + "catalog-backend is rest catalog, or custom catalog without the "
                    + "SupportsMetadataLocation interface.",
                false /* immutable */,
                DEFAULT_TABLE_METADATA_CACHE_IMPL /* defaultValue */,
                false /* hidden */),
            integerOptionalPropertyEntry(
                IcebergConstants.TABLE_METADATA_CACHE_CAPACITY,
                "Table metadata cache capacity",
                false /* immutable */,
                1000 /* defaultValue */,
                false /* hidden */),
            integerOptionalPropertyEntry(
                IcebergConstants.TABLE_METADATA_CACHE_EXPIRE_MINUTES,
                "Table metadata cache TTL in minutes",
                false /* immutable */,
                60 /* defaultValue */,
                false /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.DATA_ACCESS,
                "Iceberg REST data access mode. Supported values are vended-credentials and"
                    + " remote-signing.",
                false,
                null,
                false),
            integerOptionalPropertyEntry(
                IcebergConstants.REST_CATALOG_BACKEND_CLIENT_CONNECTION_TIMEOUT_MS,
                "HTTP connection timeout in milliseconds for the REST catalog backend",
                false /* immutable */,
                10000 /* defaultValue */,
                false /* hidden */),
            integerOptionalPropertyEntry(
                IcebergConstants.REST_CATALOG_BACKEND_CLIENT_SOCKET_TIMEOUT_MS,
                "HTTP socket timeout in milliseconds for the REST catalog backend",
                false /* immutable */,
                60000 /* defaultValue */,
                false /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.REST_BACKEND_AUTH_TYPE,
                "How the REST catalog backend authenticates to the remote catalog: user-token"
                    + " forwards the calling user's token, service-account connects with a"
                    + " configured credential and authorizes every request in Gravitino",
                false /* immutable */,
                IcebergConstants.REST_BACKEND_AUTH_TYPE_USER_TOKEN /* defaultValue */,
                false /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.REST_BACKEND_TOKEN,
                "Static bearer token the service account presents to the remote REST catalog",
                false /* immutable */,
                null /* defaultValue */,
                true /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.REST_BACKEND_CREDENTIAL,
                "OAuth2 client credential (client_id:client_secret) the service account uses"
                    + " with the remote REST catalog",
                false /* immutable */,
                null /* defaultValue */,
                true /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.REST_BACKEND_OAUTH2_SERVER_URI,
                "OAuth2 token endpoint for the service account's client credential",
                false /* immutable */,
                null /* defaultValue */,
                false /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.REST_BACKEND_SCOPE,
                "OAuth2 scope requested with the service account's client credential",
                false /* immutable */,
                null /* defaultValue */,
                false /* hidden */),
            stringOptionalPropertyEntry(
                IcebergConstants.REST_BACKEND_STORAGE_CREDENTIAL_SOURCE,
                "Who issues storage credentials for a federated REST catalog: remote passes"
                    + " through the remote catalog's credentials, local issues them through"
                    + " this catalog's credential providers. Service-account connections always"
                    + " use local credentials",
                false /* immutable */,
                IcebergConstants.REST_BACKEND_STORAGE_CREDENTIAL_SOURCE_REMOTE /* defaultValue */,
                false /* hidden */));
    SPECIFIC_PROPERTY_ENTRIES =
        ImmutableMap.copyOf(Maps.uniqueIndex(propertyEntries, PropertyEntry::getName));
  }

  /** Creates Iceberg catalog option property metadata. */
  public IcebergCatalogOptionPropertiesMetadata() {}

  /**
   * Returns Iceberg-specific catalog property entries, excluding shared catalog and cloud keys.
   *
   * @return Iceberg-specific property entries
   */
  public Map<String, PropertyEntry<?>> icebergSpecificPropertyEntries() {
    return SPECIFIC_PROPERTY_ENTRIES;
  }

  @Override
  protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
    return SPECIFIC_PROPERTY_ENTRIES;
  }
}
