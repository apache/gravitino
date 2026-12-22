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

package org.apache.gravitino.iceberg.common;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.OverwriteDefaultConfig;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergPropertiesUtils;
import org.apache.gravitino.config.ConfigBuilder;
import org.apache.gravitino.config.ConfigConstants;
import org.apache.gravitino.config.ConfigEntry;
import org.apache.gravitino.credential.CredentialConstants;
import org.apache.gravitino.iceberg.common.cache.LocalTableMetadataCache;
import org.apache.gravitino.storage.OSSProperties;
import org.apache.gravitino.storage.S3Properties;

public class IcebergConfig extends Config implements OverwriteDefaultConfig {

  public static final String ICEBERG_CONFIG_PREFIX = "gravitino.iceberg-rest.";
  @VisibleForTesting public static final String ICEBERG_EXTENSION_PACKAGES = "extension-packages";

  public static final int DEFAULT_ICEBERG_REST_SERVICE_HTTP_PORT = 9001;
  public static final int DEFAULT_ICEBERG_REST_SERVICE_HTTPS_PORT = 9433;

  /** Whether to expose metrics endpoints when the Iceberg REST service runs standalone. */
  public static final ConfigEntry<Boolean> METRICS_ENABLED =
      new ConfigBuilder("metrics.enabled")
          .doc(
              "Whether to expose /metrics and /prometheus/metrics in standalone mode. "
                  + "This setting is ignored when running as an auxiliary service.")
          .version(ConfigConstants.VERSION_2_0_0)
          .booleanConf()
          .createWithDefault(false);

  public static final ConfigEntry<String> CATALOG_BACKEND =
      new ConfigBuilder(IcebergConstants.CATALOG_BACKEND)
          .doc("Catalog backend of Gravitino Iceberg catalog")
          .version(ConfigConstants.VERSION_0_2_0)
          .stringConf()
          .createWithDefault("memory");

  public static final ConfigEntry<String> CATALOG_BACKEND_IMPL =
      new ConfigBuilder(IcebergConstants.CATALOG_BACKEND_IMPL)
          .doc(
              "The fully-qualified class name of a custom catalog implementation, "
                  + "only worked if `catalog-backend` is `custom`")
          .version(ConfigConstants.VERSION_0_7_0)
          .stringConf()
          .create();

  public static final ConfigEntry<String> CATALOG_WAREHOUSE =
      new ConfigBuilder(IcebergConstants.WAREHOUSE)
          .doc("Warehouse directory of catalog")
          .version(ConfigConstants.VERSION_0_2_0)
          .stringConf()
          .create();

  public static final ConfigEntry<String> CATALOG_URI =
      new ConfigBuilder(IcebergConstants.URI)
          .doc("The uri config of the Iceberg catalog")
          .version(ConfigConstants.VERSION_0_2_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .create();

  public static final ConfigEntry<String> JDBC_USER =
      new ConfigBuilder(IcebergConstants.GRAVITINO_JDBC_USER)
          .doc("The username of the Jdbc connection")
          .version(ConfigConstants.VERSION_0_2_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .create();

  public static final ConfigEntry<String> JDBC_PASSWORD =
      new ConfigBuilder(IcebergConstants.GRAVITINO_JDBC_PASSWORD)
          .doc("The password of the Jdbc connection")
          .version(ConfigConstants.VERSION_0_2_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .create();
  public static final ConfigEntry<String> JDBC_DRIVER =
      new ConfigBuilder(IcebergConstants.GRAVITINO_JDBC_DRIVER)
          .doc("The driver of the Jdbc connection")
          .version(ConfigConstants.VERSION_0_3_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .create();

  public static final ConfigEntry<Boolean> JDBC_INIT_TABLES =
      new ConfigBuilder(IcebergConstants.ICEBERG_JDBC_INITIALIZE)
          .doc("Whether to initialize meta tables when create Jdbc catalog")
          .version(ConfigConstants.VERSION_0_2_0)
          .booleanConf()
          .createWithDefault(true);

  public static final ConfigEntry<String> IO_IMPL =
      new ConfigBuilder(IcebergConstants.IO_IMPL)
          .doc("The io implementation for `FileIO` in Iceberg")
          .version(ConfigConstants.VERSION_0_6_0)
          .stringConf()
          .create();

  public static final ConfigEntry<String> S3_ENDPOINT =
      new ConfigBuilder(S3Properties.GRAVITINO_S3_ENDPOINT)
          .doc(
              "An alternative endpoint of the S3 service, This could be used to for S3FileIO with "
                  + "any s3-compatible object storage service that has a different endpoint, or "
                  + "access a private S3 endpoint in a virtual private cloud")
          .version(ConfigConstants.VERSION_0_6_0)
          .stringConf()
          .create();

  public static final ConfigEntry<String> S3_REGION =
      new ConfigBuilder(S3Properties.GRAVITINO_S3_REGION)
          .doc("The region of the S3 service")
          .version(ConfigConstants.VERSION_0_6_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .create();

  public static final ConfigEntry<String> S3_ACCESS_KEY_ID =
      new ConfigBuilder(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID)
          .doc("The static access key ID used to access S3 data")
          .version(ConfigConstants.VERSION_0_6_0)
          .stringConf()
          .create();

  public static final ConfigEntry<String> S3_SECRET_ACCESS_KEY =
      new ConfigBuilder(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY)
          .doc("The static secret access key used to access S3 data")
          .version(ConfigConstants.VERSION_0_6_0)
          .stringConf()
          .create();

  public static final ConfigEntry<Boolean> S3_PATH_STYLE_ACCESS =
      new ConfigBuilder(S3Properties.GRAVITINO_S3_PATH_STYLE_ACCESS)
          .doc("Whether to use path style access for S3")
          .version(ConfigConstants.VERSION_0_9_0)
          .booleanConf()
          .createWithDefault(false);

  public static final ConfigEntry<String> OSS_ENDPOINT =
      new ConfigBuilder(OSSProperties.GRAVITINO_OSS_ENDPOINT)
          .doc("The endpoint of Aliyun OSS service")
          .version(ConfigConstants.VERSION_0_7_0)
          .stringConf()
          .create();

  public static final ConfigEntry<String> OSS_ACCESS_KEY_ID =
      new ConfigBuilder(OSSProperties.GRAVITINO_OSS_ACCESS_KEY_ID)
          .doc("The static access key ID used to access OSS data")
          .version(ConfigConstants.VERSION_0_7_0)
          .stringConf()
          .create();

  public static final ConfigEntry<String> OSS_ACCESS_KEY_SECRET =
      new ConfigBuilder(OSSProperties.GRAVITINO_OSS_ACCESS_KEY_SECRET)
          .doc("The static access key secret used to access OSS data")
          .version(ConfigConstants.VERSION_0_7_0)
          .stringConf()
          .create();

  public static final ConfigEntry<String> ICEBERG_METRICS_STORE =
      new ConfigBuilder(IcebergConstants.ICEBERG_METRICS_STORE)
          .doc("The store to save Iceberg metrics")
          .version(ConfigConstants.VERSION_0_4_0)
          .stringConf()
          .create();

  public static final ConfigEntry<Integer> ICEBERG_METRICS_STORE_RETAIN_DAYS =
      new ConfigBuilder(IcebergConstants.ICEBERG_METRICS_STORE_RETAIN_DAYS)
          .doc(
              "The retain days of Iceberg metrics, the value not greater than 0 means "
                  + "retain forever")
          .version(ConfigConstants.VERSION_0_4_0)
          .intConf()
          .createWithDefault(-1);

  public static final ConfigEntry<Integer> ICEBERG_METRICS_QUEUE_CAPACITY =
      new ConfigBuilder(IcebergConstants.ICEBERG_METRICS_QUEUE_CAPACITY)
          .doc("The capacity for Iceberg metrics queues, should greater than 0")
          .version(ConfigConstants.VERSION_0_4_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(1000);

  public static final ConfigEntry<String> CATALOG_BACKEND_NAME =
      new ConfigBuilder(IcebergConstants.CATALOG_BACKEND_NAME)
          .doc("The catalog name for Iceberg catalog backend")
          .version(ConfigConstants.VERSION_0_5_2)
          .stringConf()
          .create();

  public static final ConfigEntry<Long> ICEBERG_REST_CATALOG_CACHE_EVICTION_INTERVAL =
      new ConfigBuilder(IcebergConstants.ICEBERG_REST_CATALOG_CACHE_EVICTION_INTERVAL)
          .doc("Catalog cache eviction interval.")
          .version(ConfigConstants.VERSION_0_7_0)
          .longConf()
          .createWithDefault(3600000L);

  public static final ConfigEntry<String> ICEBERG_REST_CATALOG_CONFIG_PROVIDER =
      new ConfigBuilder(IcebergConstants.ICEBERG_REST_CATALOG_CONFIG_PROVIDER)
          .doc(
              "Catalog provider class name, you can develop a class that implements "
                  + "`IcebergConfigProvider` and add the corresponding jar file to the Iceberg "
                  + "REST service classpath directory.")
          .version(ConfigConstants.VERSION_0_7_0)
          .stringConf()
          .createWithDefault(IcebergConstants.STATIC_ICEBERG_CATALOG_CONFIG_PROVIDER_NAME);

  public static final ConfigEntry<Boolean> ICEBERG_REST_DISABLE_REST_AUTHZ =
      new ConfigBuilder(IcebergConstants.ICEBERG_REST_DISABLE_REST_AUTHZ)
          .doc(
              "Whether to disable authorization in IRC1 when backend catalog is a REST catalog. "
                  + "Set to false to enforce authorization in IRC1 before proxying to IRC2.")
          .version(ConfigConstants.VERSION_1_3_0)
          .booleanConf()
          .createWithDefault(true);

  /**
   * How a REST catalog backend authenticates to the remote catalog. {@code user-token} forwards the
   * calling user's access token; {@code service-account} connects with the configured service
   * account credential and makes Gravitino authorize every request locally.
   */
  public static final ConfigEntry<String> REST_BACKEND_AUTH_TYPE =
      new ConfigBuilder(IcebergConstants.REST_BACKEND_AUTH_TYPE)
          .doc(
              "How the REST catalog backend authenticates to the remote catalog. `user-token`"
                  + " forwards the calling user's access token, and the remote catalog authorizes"
                  + " the user. `service-account` connects with the credential in"
                  + " `rest-backend-token` or `rest-backend-credential`, and Gravitino authorizes"
                  + " every request before proxying it.")
          .version(ConfigConstants.VERSION_2_0_0)
          .stringConf()
          .checkValue(
              value ->
                  IcebergConstants.REST_BACKEND_AUTH_TYPE_USER_TOKEN.equals(value)
                      || IcebergConstants.REST_BACKEND_AUTH_TYPE_SERVICE_ACCOUNT.equals(value),
              "The value must be `user-token` or `service-account`")
          .createWithDefault(IcebergConstants.REST_BACKEND_AUTH_TYPE_USER_TOKEN);

  /**
   * Who issues storage credentials for tables of a federated REST catalog. {@code remote} passes
   * through what the remote catalog vends; {@code local} issues credentials through this catalog's
   * credential providers, scoped to the table and to the caller's privilege. Service-account
   * connections always use local credentials.
   */
  public static final ConfigEntry<String> REST_BACKEND_STORAGE_CREDENTIAL_SOURCE =
      new ConfigBuilder(IcebergConstants.REST_BACKEND_STORAGE_CREDENTIAL_SOURCE)
          .doc(
              "Who issues storage credentials for tables of a federated REST catalog. `remote`"
                  + " passes through the credentials the remote catalog vends. `local` does not"
                  + " request credentials from the remote catalog and issues them through this"
                  + " catalog's `credential-providers`, scoped to the table location and to the"
                  + " caller's privilege on the table. Service-account connections always use local"
                  + " credentials.")
          .version(ConfigConstants.VERSION_2_0_0)
          .stringConf()
          .checkValue(
              value ->
                  IcebergConstants.REST_BACKEND_STORAGE_CREDENTIAL_SOURCE_REMOTE.equals(value)
                      || IcebergConstants.REST_BACKEND_STORAGE_CREDENTIAL_SOURCE_LOCAL.equals(
                          value),
              "The value must be `local` or `remote`")
          .createWithDefault(IcebergConstants.REST_BACKEND_STORAGE_CREDENTIAL_SOURCE_REMOTE);

  /** HTTP connection timeout in milliseconds for the REST catalog backend. */
  public static final ConfigEntry<Integer> REST_CATALOG_BACKEND_CLIENT_CONNECTION_TIMEOUT_MS =
      new ConfigBuilder(IcebergConstants.REST_CATALOG_BACKEND_CLIENT_CONNECTION_TIMEOUT_MS)
          .alternatives(
              Collections.singletonList(IcebergConstants.ICEBERG_REST_CLIENT_CONNECTION_TIMEOUT_MS))
          .doc("HTTP connection timeout in milliseconds for the REST catalog backend.")
          .version(ConfigConstants.VERSION_1_3_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(10000);

  /** HTTP socket timeout in milliseconds for the REST catalog backend. */
  public static final ConfigEntry<Integer> REST_CATALOG_BACKEND_CLIENT_SOCKET_TIMEOUT_MS =
      new ConfigBuilder(IcebergConstants.REST_CATALOG_BACKEND_CLIENT_SOCKET_TIMEOUT_MS)
          .alternatives(
              Collections.singletonList(IcebergConstants.ICEBERG_REST_CLIENT_SOCKET_TIMEOUT_MS))
          .doc("HTTP socket timeout in milliseconds for the REST catalog backend.")
          .version(ConfigConstants.VERSION_1_3_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(60000);

  public static final ConfigEntry<String> GRAVITINO_URI =
      new ConfigBuilder(IcebergConstants.GRAVITINO_URI)
          .doc(
              "The uri of Gravitino server address, only worked if `catalog-provider` is "
                  + "`gravitino-based-provider`.")
          .version(ConfigConstants.VERSION_0_7_0)
          .stringConf()
          .create();

  public static final ConfigEntry<String> GRAVITINO_METALAKE =
      new ConfigBuilder(IcebergConstants.GRAVITINO_METALAKE)
          .doc(
              "The metalake name that `gravitino-based-provider` used to request to Gravitino, "
                  + "only worked if `catalog-provider` is `gravitino-based-provider`.")
          .version(ConfigConstants.VERSION_0_7_0)
          .stringConf()
          .create();

  public static final ConfigEntry<List<String>> REST_API_EXTENSION_PACKAGES =
      new ConfigBuilder(ICEBERG_EXTENSION_PACKAGES)
          .doc("Comma-separated list of Iceberg REST API packages to expand")
          .version(ConfigConstants.VERSION_0_7_0)
          .stringConf()
          .toSequence()
          .createWithDefault(Collections.emptyList());

  /**
   * Configuration entry for the single credential-provider type for Iceberg.
   *
   * @deprecated use {@link CredentialConstants#CREDENTIAL_PROVIDERS} instead
   */
  @Deprecated
  public static final ConfigEntry<String> CREDENTIAL_PROVIDER_TYPE =
      new ConfigBuilder(CredentialConstants.CREDENTIAL_PROVIDER_TYPE)
          .doc(
              String.format(
                  "Deprecated, please use %s instead, The credential provider type for Iceberg",
                  CredentialConstants.CREDENTIAL_PROVIDERS))
          .version(ConfigConstants.VERSION_0_7_0)
          .stringConf()
          .create();

  public static final ConfigEntry<String> TABLE_METADATA_CACHE_IMPL =
      new ConfigBuilder(IcebergConstants.TABLE_METADATA_CACHE_IMPL)
          .doc(
              "Table metadata cache implementation. Set to empty string(\"\") if catalog-backend "
                  + "is rest catalog, or custom catalog without the SupportsMetadataLocation interface.")
          .version(ConfigConstants.VERSION_1_1_0)
          .stringConf()
          .createWithDefault(LocalTableMetadataCache.class.getName());

  public static final ConfigEntry<Integer> TABLE_METADATA_CACHE_CAPACITY =
      new ConfigBuilder(IcebergConstants.TABLE_METADATA_CACHE_CAPACITY)
          .doc("Table metadata cache capacity")
          .version(ConfigConstants.VERSION_1_1_0)
          .intConf()
          .createWithDefault(1000);

  public static final ConfigEntry<Integer> TABLE_METADATA_CACHE_EXPIRE_MINUTES =
      new ConfigBuilder(IcebergConstants.TABLE_METADATA_CACHE_EXPIRE_MINUTES)
          .doc("Table metadata cache expire minutes")
          .version(ConfigConstants.VERSION_1_1_0)
          .intConf()
          .createWithDefault(60);

  public static final ConfigEntry<String> SCAN_PLAN_CACHE_IMPL =
      new ConfigBuilder(IcebergConstants.SCAN_PLAN_CACHE_IMPL)
          .doc("The implementation of the scan plan cache")
          .version(ConfigConstants.VERSION_1_2_0)
          .stringConf()
          .create();

  public static final ConfigEntry<Integer> SCAN_PLAN_CACHE_CAPACITY =
      new ConfigBuilder(IcebergConstants.SCAN_PLAN_CACHE_CAPACITY)
          .doc("Maximum number of scan plan results to cache.")
          .version(ConfigConstants.VERSION_1_2_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(200);

  public static final ConfigEntry<Integer> SCAN_PLAN_CACHE_EXPIRE_MINUTES =
      new ConfigBuilder(IcebergConstants.SCAN_PLAN_CACHE_EXPIRE_MINUTES)
          .doc(
              "Time in minutes after which cached scan plans expire if not accessed. Cached entries are automatically removed after this period of inactivity.")
          .version(ConfigConstants.VERSION_1_2_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(60);

  /** Maximum number of file scan tasks per response; zero disables batching. */
  public static final ConfigEntry<Integer> SCAN_PLAN_TASK_BATCH_SIZE =
      new ConfigBuilder(IcebergConstants.SCAN_PLAN_TASK_BATCH_SIZE)
          .doc(
              "Maximum number of file scan tasks returned inline by one scan planning response. "
                  + "Tasks beyond this limit are handed out as plan-tasks that clients "
                  + "exchange for the remaining tasks. Set to 0 to disable batching and always "
                  + "return every task inline.")
          .version(ConfigConstants.VERSION_2_0_0)
          .intConf()
          .checkValue(value -> value >= 0, ConfigConstants.NON_NEGATIVE_NUMBER_ERROR_MSG)
          .createWithDefault(100);

  public static final ConfigEntry<Integer> ASYNC_CLEANUP_WORKER_THREADS =
      new ConfigBuilder("async-cleanup.worker-threads")
          .doc("Worker pool size per server (concurrent async cleanup jobs).")
          .version(ConfigConstants.VERSION_1_3_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(2);

  public static final ConfigEntry<Integer> ASYNC_CLEANUP_DELETE_THREADS =
      new ConfigBuilder("async-cleanup.delete-threads")
          .doc("Server-wide file-delete pool size, shared across all cleanup jobs.")
          .version(ConfigConstants.VERSION_1_3_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(4);

  public static final ConfigEntry<Integer> ASYNC_CLEANUP_DELETE_BATCH_SIZE =
      new ConfigBuilder("async-cleanup.delete-batch-size")
          .doc("Files per bulk-delete batch handed to the delete executor.")
          .version(ConfigConstants.VERSION_1_3_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(1000);

  public static final ConfigEntry<Integer> ASYNC_CLEANUP_POLL_INTERVAL_SECS =
      new ConfigBuilder("async-cleanup.poll-interval-secs")
          .doc("Worker poll interval in seconds; also the retry interval.")
          .version(ConfigConstants.VERSION_1_3_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(5);

  public static final ConfigEntry<Integer> ASYNC_CLEANUP_HEARTBEAT_TIMEOUT_SECS =
      new ConfigBuilder("async-cleanup.heartbeat-timeout-secs")
          .doc("Age in seconds after which a stale-heartbeat job can be taken over by a worker.")
          .version(ConfigConstants.VERSION_1_3_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(300);

  public static final ConfigEntry<Integer> ASYNC_CLEANUP_MAX_ATTEMPTS =
      new ConfigBuilder("async-cleanup.max-attempts")
          .doc("Number of attempts before a cleanup job is marked FAILED.")
          .version(ConfigConstants.VERSION_1_3_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(5);

  public static final ConfigEntry<Integer> ASYNC_CLEANUP_RETENTION_HOURS =
      new ConfigBuilder("async-cleanup.retention-hours")
          .doc("How long finished (SUCCEEDED/FAILED) cleanup rows are retained before pruning.")
          .version(ConfigConstants.VERSION_1_3_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(720);

  /**
   * Master switch for {@code Idempotency-Key} support. Disabled by default: when off the header is
   * ignored and no key lifetime is advertised in {@code GET /v1/config}, which per the Iceberg REST
   * spec tells clients the server does not support idempotency.
   */
  public static final ConfigEntry<Boolean> ICEBERG_IDEMPOTENCY_ENABLED =
      new ConfigBuilder(IcebergConstants.ICEBERG_IDEMPOTENCY_ENABLED)
          .doc("Whether to honor the Idempotency-Key header on Iceberg REST mutation endpoints")
          .version(ConfigConstants.VERSION_2_0_0)
          .booleanConf()
          .createWithDefault(false);

  /** Client reuse window for an idempotency key, as an ISO-8601 duration. */
  public static final ConfigEntry<String> ICEBERG_IDEMPOTENCY_KEY_LIFETIME =
      new ConfigBuilder(IcebergConstants.ICEBERG_IDEMPOTENCY_KEY_LIFETIME)
          .doc(
              "The client reuse window for an Idempotency-Key, an ISO-8601 duration such as PT30M. "
                  + "Advertised to clients as `idempotency-key-lifetime` in the config response")
          .version(ConfigConstants.VERSION_2_0_0)
          .stringConf()
          .checkValue(
              IcebergConfig::isPositiveDuration, "The value must be a positive ISO-8601 duration")
          .createWithDefault("PT30M");

  /** Storage backend holding idempotency records. */
  public static final ConfigEntry<String> ICEBERG_IDEMPOTENCY_STORE_TYPE =
      new ConfigBuilder(IcebergConstants.ICEBERG_IDEMPOTENCY_STORE_TYPE)
          .doc(
              "The store holding Iceberg idempotency records, the `in-memory` or `jdbc` short name, or "
                  + "the fully-qualified class name of an `IdempotencyStore` implementation")
          .version(ConfigConstants.VERSION_2_0_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .createWithDefault("in-memory");

  /** Interval between bounded cleanup passes in the JDBC idempotency store. */
  public static final ConfigEntry<String> ICEBERG_IDEMPOTENCY_CLEANUP_INTERVAL =
      new ConfigBuilder(IcebergConstants.ICEBERG_IDEMPOTENCY_CLEANUP_INTERVAL)
          .doc("Interval between JDBC idempotency cleanup passes, as a positive ISO-8601 duration")
          .version(ConfigConstants.VERSION_2_0_0)
          .stringConf()
          .checkValue(
              IcebergConfig::isPositiveDuration, "The value must be a positive ISO-8601 duration")
          .createWithDefault("PT5M");

  /** Capacity of the in-memory idempotency store. */
  public static final ConfigEntry<Integer> ICEBERG_IDEMPOTENCY_MAX_ENTRIES =
      new ConfigBuilder(IcebergConstants.ICEBERG_IDEMPOTENCY_MAX_ENTRIES)
          .doc(
              "The maximum number of idempotency records retained by the in-memory store, records "
                  + "beyond it are evicted before their reuse window elapses. Eviction can include "
                  + "in-flight reservations, allowing retries to execute the mutation concurrently")
          .version(ConfigConstants.VERSION_2_0_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(10000);

  public String getJdbcDriver() {
    return get(JDBC_DRIVER);
  }

  public String getCatalogBackendName() {
    return IcebergPropertiesUtils.getCatalogBackendName(getAllConfig());
  }

  public IcebergConfig(Map<String, String> properties) {
    super(false);
    loadFromMap(properties, k -> true);
  }

  public IcebergConfig() {
    super(false);
  }

  public Map<String, String> getIcebergCatalogProperties() {
    Map<String, String> config = getAllConfig();
    Map<String, String> transformedConfig =
        IcebergPropertiesUtils.toIcebergCatalogProperties(config);
    transformedConfig.putAll(config);
    return transformedConfig;
  }

  /**
   * Returns whether a REST catalog backend connects to the remote catalog as a service account.
   *
   * @return {@code true} if {@code rest-backend-auth-type} is {@code service-account}
   */
  public boolean isRestBackendServiceAccount() {
    return IcebergConstants.REST_BACKEND_AUTH_TYPE_SERVICE_ACCOUNT.equals(
        get(REST_BACKEND_AUTH_TYPE));
  }

  @Override
  public Map<String, String> getOverwriteDefaultConfig() {
    return ImmutableMap.of(
        ConfigConstants.WEBSERVER_HTTP_PORT,
        String.valueOf(DEFAULT_ICEBERG_REST_SERVICE_HTTP_PORT),
        ConfigConstants.WEBSERVER_HTTPS_PORT,
        String.valueOf(DEFAULT_ICEBERG_REST_SERVICE_HTTPS_PORT));
  }

  private static boolean isPositiveDuration(String value) {
    try {
      Duration duration = Duration.parse(value);
      return !duration.isNegative() && !duration.isZero();
    } catch (DateTimeParseException e) {
      return false;
    }
  }
}
