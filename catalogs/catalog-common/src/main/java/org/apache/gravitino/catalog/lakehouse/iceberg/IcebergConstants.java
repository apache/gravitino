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
package org.apache.gravitino.catalog.lakehouse.iceberg;

public class IcebergConstants {

  // Iceberg catalog properties constants
  public static final String CATALOG_BACKEND = "catalog-backend";
  public static final String CATALOG_BACKEND_IMPL = "catalog-backend-impl";

  /** Internal property containing the unique identifier of a Gravitino catalog. */
  public static final String CATALOG_UUID = "catalog_uuid";

  public static final String GRAVITINO_JDBC_USER = "jdbc-user";
  public static final String ICEBERG_JDBC_USER = "jdbc.user";

  public static final String GRAVITINO_JDBC_PASSWORD = "jdbc-password";
  public static final String ICEBERG_JDBC_PASSWORD = "jdbc.password";
  public static final String ICEBERG_JDBC_INITIALIZE = "jdbc-initialize";

  public static final String DATA_ACCESS = "data-access";

  public static final String ICEBERG_ACCESS_DELEGATION = "header.X-Iceberg-Access-Delegation";

  public static final String GRAVITINO_JDBC_SCHEMA_VERSION = "jdbc-schema-version";
  public static final String ICEBERG_JDBC_SCHEMA_VERSION = "jdbc.schema-version";

  public static final String ICEBERG_JDBC_STRICT_MODE = "jdbc.strict-mode";

  public static final String GRAVITINO_JDBC_DRIVER = "jdbc-driver";
  public static final String WAREHOUSE = "warehouse";
  public static final String URI = "uri";
  public static final String CATALOG_BACKEND_NAME = "catalog-backend-name";

  // IO properties
  public static final String IO_IMPL = "io-impl";
  public static final String ICEBERG_S3_ENDPOINT = "s3.endpoint";
  public static final String ICEBERG_S3_ACCESS_KEY_ID = "s3.access-key-id";
  public static final String ICEBERG_S3_SECRET_ACCESS_KEY = "s3.secret-access-key";
  public static final String ICEBERG_S3_TOKEN = "s3.session-token";

  /** Iceberg S3 session token expiry property (epoch millis). */
  public static final String ICEBERG_S3_TOKEN_EXPIRES_AT_MS = "s3.session-token-expires-at-ms";

  public static final String ICEBERG_S3_PATH_STYLE_ACCESS = "s3.path-style-access";
  public static final String AWS_S3_REGION = "client.region";

  public static final String ICEBERG_OSS_ENDPOINT = "oss.endpoint";
  public static final String ICEBERG_OSS_ACCESS_KEY_ID = "client.access-key-id";
  public static final String ICEBERG_OSS_ACCESS_KEY_SECRET = "client.access-key-secret";

  /** Iceberg OSS session token property. */
  public static final String ICEBERG_OSS_SECURITY_TOKEN = "client.security-token";

  /** Iceberg OSS session token expiry property (epoch millis). */
  public static final String ICEBERG_OSS_SECURITY_TOKEN_EXPIRES_AT_MS =
      "client.security-token-expires-at-ms";

  /** Iceberg REST credential-vending refresh endpoint. */
  public static final String ICEBERG_CLIENT_REFRESH_CREDENTIALS_ENDPOINT =
      "client.refresh-credentials-endpoint";

  public static final String ICEBERG_ADLS_STORAGE_ACCOUNT_NAME =
      "adls.auth.shared-key.account.name";
  public static final String ICEBERG_ADLS_STORAGE_ACCOUNT_KEY = "adls.auth.shared-key.account.key";

  /** Iceberg ADLS SAS token property. */
  public static final String ICEBERG_ADLS_SAS_TOKEN = "adls.sas-token";

  /** Prefix for per-account ADLS SAS token expiry properties. */
  public static final String ICEBERG_ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX =
      "adls.sas-token-expires-at-ms.";

  /** Iceberg ADLS credential-vending refresh endpoint. */
  public static final String ICEBERG_ADLS_REFRESH_CREDENTIALS_ENDPOINT =
      "adls.refresh-credentials-endpoint";

  /** Iceberg property that specifies the ADLS token credential provider implementation. */
  public static final String ICEBERG_ADLS_TOKEN_CREDENTIAL_PROVIDER =
      "adls.token-credential-provider";

  /** Prefix for properties passed to the Iceberg ADLS token credential provider. */
  public static final String ICEBERG_ADLS_TOKEN_CREDENTIAL_PROVIDER_PREFIX =
      ICEBERG_ADLS_TOKEN_CREDENTIAL_PROVIDER + ".";

  /** Gravitino's Azure client-secret token credential provider implementation. */
  public static final String AZURE_CLIENT_SECRET_TOKEN_CREDENTIAL_PROVIDER =
      "org.apache.gravitino.iceberg.common.credential.AzureClientSecretTokenCredentialProvider";

  /** Iceberg GCSFileIO OAuth2 access token property. */
  public static final String ICEBERG_GCS_OAUTH2_TOKEN = "gcs.oauth2.token";

  /** Iceberg GCSFileIO OAuth2 token expiry property (epoch millis). */
  public static final String ICEBERG_GCS_OAUTH2_TOKEN_EXPIRES_AT = "gcs.oauth2.token-expires-at";

  /**
   * Whether Iceberg GCSFileIO should refresh OAuth2 tokens via a credentials endpoint. Defaults to
   * true in Iceberg; Gravitino disables it when minting a token from {@code
   * gcs-service-account-file} because that path has no table credentials refresh endpoint.
   */
  public static final String ICEBERG_GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED =
      "gcs.oauth2.refresh-credentials-enabled";

  /** Iceberg GCSFileIO OAuth2 credential refresh endpoint. */
  public static final String ICEBERG_GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT =
      "gcs.oauth2.refresh-credentials-endpoint";

  // Iceberg Table properties constants

  public static final String COMMENT = "comment";
  public static final String CREATOR = "creator";
  public static final String OWNER = "owner";
  public static final String LOCATION = "location";
  public static final String CURRENT_SNAPSHOT_ID = "current-snapshot-id";

  /** Read-only partition spec ID projected from Iceberg table metadata. */
  public static final String DEFAULT_SPEC_ID = "default-spec-id";

  /** Read-only JSON array of every Iceberg partition spec, including historical specs. */
  public static final String PARTITION_SPECS = "partition-specs";

  public static final String CHERRY_PICK_SNAPSHOT_ID = "cherry-pick-snapshot-id";
  public static final String SORT_ORDER = "sort-order";
  public static final String IDENTIFIER_FIELDS = "identifier-fields";
  public static final String PROVIDER = "provider";
  public static final String FORMAT = "format";
  public static final String FORMAT_VERSION = "format-version";

  public static final String ICEBERG_METRICS_STORE = "metricsStore";
  public static final String ICEBERG_METRICS_STORE_RETAIN_DAYS = "metricsStoreRetainDays";
  public static final String ICEBERG_METRICS_QUEUE_CAPACITY = "metricsQueueCapacity";

  public static final String GRAVITINO_ICEBERG_REST_SERVICE_NAME = "iceberg-rest";

  public static final String ICEBERG_REST_CATALOG_CACHE_EVICTION_INTERVAL =
      "catalog-cache-eviction-interval-ms";

  public static final String ICEBERG_REST_CATALOG_CONFIG_PROVIDER = "catalog-config-provider";
  public static final String STATIC_ICEBERG_CATALOG_CONFIG_PROVIDER_NAME = "static-config-provider";
  public static final String DYNAMIC_ICEBERG_CATALOG_CONFIG_PROVIDER_NAME =
      "dynamic-config-provider";

  private static final String GRAVITINO_PREFIX = "gravitino-";
  public static final String GRAVITINO_URI = GRAVITINO_PREFIX + "uri";
  public static final String GRAVITINO_METALAKE = GRAVITINO_PREFIX + "metalake";
  public static final String GRAVITINO_AUTH_TYPE = GRAVITINO_PREFIX + "auth-type";
  public static final String GRAVITINO_SIMPLE_USERNAME = GRAVITINO_PREFIX + "simple.user-name";
  public static final String GRAVITINO_OAUTH2_SERVER_URI = GRAVITINO_PREFIX + "oauth2.server-uri";
  public static final String GRAVITINO_OAUTH2_CREDENTIAL = GRAVITINO_PREFIX + "oauth2.credential";
  public static final String GRAVITINO_OAUTH2_TOKEN_PATH = GRAVITINO_PREFIX + "oauth2.token-path";
  public static final String GRAVITINO_OAUTH2_SCOPE = GRAVITINO_PREFIX + "oauth2.scope";

  public static final String ICEBERG_REST_DEFAULT_METALAKE = "gravitino";
  public static final String ICEBERG_REST_DEFAULT_CATALOG = "default_catalog";
  public static final String ICEBERG_REST_DEFAULT_DYNAMIC_CATALOG_NAME = "default-catalog-name";
  public static final String ICEBERG_REST_DISABLE_REST_AUTHZ = "disable-rest-authz";

  /**
   * Gravitino config key selecting how a REST catalog backend authenticates to the remote catalog:
   * {@link #REST_BACKEND_AUTH_TYPE_USER_TOKEN} or {@link #REST_BACKEND_AUTH_TYPE_SERVICE_ACCOUNT}.
   */
  public static final String REST_BACKEND_AUTH_TYPE = "rest-backend-auth-type";

  /** Forward the calling user's access token to the remote catalog, which authorizes the user. */
  public static final String REST_BACKEND_AUTH_TYPE_USER_TOKEN = "user-token";

  /**
   * Connect to the remote catalog as a service account with a configured credential. Gravitino
   * authorizes every request locally before proxying it.
   */
  public static final String REST_BACKEND_AUTH_TYPE_SERVICE_ACCOUNT = "service-account";

  /** Gravitino config key for the service account's static bearer token. */
  public static final String REST_BACKEND_TOKEN = "rest-backend-token";

  /** Gravitino config key for the service account's OAuth2 client credential. */
  public static final String REST_BACKEND_CREDENTIAL = "rest-backend-credential";

  /** Gravitino config key for the OAuth2 token endpoint used with the client credential. */
  public static final String REST_BACKEND_OAUTH2_SERVER_URI = "rest-backend-oauth2-server-uri";

  /** Gravitino config key for the OAuth2 scope requested with the client credential. */
  public static final String REST_BACKEND_SCOPE = "rest-backend-scope";

  /**
   * Gravitino config key selecting who issues storage credentials for tables of a federated REST
   * catalog: {@link #REST_BACKEND_STORAGE_CREDENTIAL_SOURCE_REMOTE} or {@link
   * #REST_BACKEND_STORAGE_CREDENTIAL_SOURCE_LOCAL}.
   */
  public static final String REST_BACKEND_STORAGE_CREDENTIAL_SOURCE =
      "rest-backend-storage-credential-source";

  /** Pass through the storage credentials the remote catalog vends. */
  public static final String REST_BACKEND_STORAGE_CREDENTIAL_SOURCE_REMOTE = "remote";

  /**
   * Do not request credentials from the remote catalog; issue them through this catalog's own
   * credential providers, scoped to the table and to the caller's privilege.
   */
  public static final String REST_BACKEND_STORAGE_CREDENTIAL_SOURCE_LOCAL = "local";

  /** Iceberg REST client property for a static bearer token. */
  public static final String ICEBERG_REST_TOKEN = "token";

  /** Iceberg REST client property for an OAuth2 client credential. */
  public static final String ICEBERG_REST_CREDENTIAL = "credential";

  /** Iceberg REST client property for the OAuth2 token endpoint. */
  public static final String ICEBERG_REST_OAUTH2_SERVER_URI = "oauth2-server-uri";

  /** Iceberg REST client property for the OAuth2 scope. */
  public static final String ICEBERG_REST_SCOPE = "scope";

  /** Iceberg REST client property selecting the REST authentication type. */
  public static final String ICEBERG_REST_AUTH_TYPE = "rest.auth.type";

  /** Iceberg REST client property for HTTP basic authentication user name. */
  public static final String ICEBERG_REST_AUTH_BASIC_USERNAME = "rest.auth.basic.username";

  /** Iceberg REST client property for HTTP basic authentication password. */
  public static final String ICEBERG_REST_AUTH_BASIC_PASSWORD = "rest.auth.basic.password";

  /** Iceberg REST client property for a namespaced OAuth2 bearer token. */
  public static final String ICEBERG_REST_AUTH_OAUTH2_TOKEN = "rest.auth.oauth2.token";

  /** Iceberg REST client property for a namespaced OAuth2 client credential. */
  public static final String ICEBERG_REST_AUTH_OAUTH2_CREDENTIAL = "rest.auth.oauth2.credential";

  /** Iceberg REST client property for a namespaced OAuth2 token endpoint. */
  public static final String ICEBERG_REST_AUTH_OAUTH2_SERVER_URI = "rest.auth.oauth2.server-uri";

  /** Gravitino config key for REST catalog backend HTTP connection timeout. */
  public static final String REST_CATALOG_BACKEND_CLIENT_CONNECTION_TIMEOUT_MS =
      "rest-client-connection-timeout-ms";

  /** Gravitino config key for REST catalog backend HTTP socket timeout. */
  public static final String REST_CATALOG_BACKEND_CLIENT_SOCKET_TIMEOUT_MS =
      "rest-client-socket-timeout-ms";

  /** Iceberg REST client property key for HTTP connection timeout. */
  public static final String ICEBERG_REST_CLIENT_CONNECTION_TIMEOUT_MS =
      "rest.client.connection-timeout-ms";

  /** Iceberg REST client property key for HTTP socket timeout. */
  public static final String ICEBERG_REST_CLIENT_SOCKET_TIMEOUT_MS =
      "rest.client.socket-timeout-ms";

  public static final String TABLE_METADATA_CACHE_IMPL = "table-metadata-cache-impl";
  public static final String TABLE_METADATA_CACHE_CAPACITY = "table-metadata-cache-capacity";
  public static final String TABLE_METADATA_CACHE_EXPIRE_MINUTES =
      "table-metadata-cache-expire-minutes";

  public static final String SCAN_PLAN_CACHE_IMPL = "scan-plan-cache-impl";
  public static final String SCAN_PLAN_CACHE_CAPACITY = "scan-plan-cache-capacity";
  public static final String SCAN_PLAN_CACHE_EXPIRE_MINUTES = "scan-plan-cache-expire-minutes";

  /** Whether the Iceberg REST server honors the {@code Idempotency-Key} header. */
  public static final String ICEBERG_IDEMPOTENCY_ENABLED = "idempotency-enabled";

  /** Client reuse window for an idempotency key, as an ISO-8601 duration. */
  public static final String ICEBERG_IDEMPOTENCY_KEY_LIFETIME = "idempotency-key-lifetime";

  /** Storage backend holding idempotency records. */
  public static final String ICEBERG_IDEMPOTENCY_STORE_TYPE = "idempotency-store-type";

  /** Capacity of the in-memory idempotency store. */
  public static final String ICEBERG_IDEMPOTENCY_MAX_ENTRIES = "idempotency-max-entries";

  /** Interval between JDBC idempotency cleanup passes. */
  public static final String ICEBERG_IDEMPOTENCY_CLEANUP_INTERVAL = "idempotency-cleanup-interval";
}
