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
package org.apache.gravitino;

import com.google.common.collect.Lists;
import java.io.File;
import java.util.Collections;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.audit.FileAuditWriter;
import org.apache.gravitino.audit.v2.SimpleFormatterV2;
import org.apache.gravitino.config.ConfigBuilder;
import org.apache.gravitino.config.ConfigConstants;
import org.apache.gravitino.config.ConfigEntry;
import org.apache.gravitino.kb.KnowledgeBaseArticle;
import org.apache.gravitino.secret.SensitivePropertyKeyKeywords;
import org.apache.gravitino.stats.storage.JdbcPartitionStatisticStorageFactory;
import org.apache.gravitino.utils.FileFetcher;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;

public class Configs {

  private Configs() {}

  /** Maximum UTF-8 byte length of both submitted and stored Knowledge Base Article bodies. */
  public static final ConfigEntry<Integer> KB_ARTICLE_MAX_BODY_BYTES =
      new ConfigBuilder("gravitino.kb.article.maxBodyBytes")
          .doc("Maximum size in bytes of a submitted or stored Knowledge Base Article body.")
          .version(ConfigConstants.VERSION_2_0_0)
          .intConf()
          .checkValue(
              value -> value >= 1 && value <= KnowledgeBaseArticle.MAX_BODY_BYTES_LIMIT,
              "Must be between 1 and " + KnowledgeBaseArticle.MAX_BODY_BYTES_LIMIT + " bytes")
          .createWithDefault(Math.toIntExact(KnowledgeBaseArticle.DEFAULT_MAX_BODY_BYTES));

  public static final String RELATIONAL_ENTITY_STORE = "relational";
  public static final String ENTITY_STORE_KEY = "gravitino.entity.store";

  public static final String DEFAULT_ENTITY_RELATIONAL_STORE = "JDBCBackend";
  public static final String ENTITY_RELATIONAL_STORE_KEY = "gravitino.entity.store.relational";

  public static final String ENTITY_RELATIONAL_JDBC_BACKEND_URL_KEY =
      "gravitino.entity.store.relational.jdbcUrl";
  public static final String ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER_KEY =
      "gravitino.entity.store.relational.jdbcDriver";
  public static final String ENTITY_RELATIONAL_JDBC_BACKEND_USER_KEY =
      "gravitino.entity.store.relational.jdbcUser";
  public static final String ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD_KEY =
      "gravitino.entity.store.relational.jdbcPassword";

  public static final String ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTION_KEYS =
      "gravitino.entity.store.relational.maxConnections";

  /** Configuration key for the entity-store pool's maximum idle connections. */
  public static final String ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS_KEY =
      "gravitino.entity.store.relational.maxIdleConnections";

  public static final String ENTITY_RELATIONAL_JDBC_BACKEND_MAX_WAIT_MILLIS_CONNECTION_KEY =
      "gravitino.entity.store.relational.maxWaitMillis";

  public static final String ENTITY_RELATIONAL_JDBC_BACKEND_STORAGE_PATH_KEY =
      "gravitino.entity.store.relational.storagePath";

  public static final Long DEFAULT_DELETE_AFTER_TIME = 604800000L; // 7 days

  // Config for data keep time after soft deletion, in milliseconds.
  public static final String STORE_DELETE_AFTER_TIME_KEY =
      "gravitino.entity.store.deleteAfterTimeMs";
  // using the fallback default value
  public static final Long DEFAULT_STORE_DELETE_AFTER_TIME = DEFAULT_DELETE_AFTER_TIME;
  // The maximum allowed keep time for data deletion, in milliseconds. Equivalent to 30 days.
  public static final Long MAX_DELETE_TIME_ALLOW = 1000 * 60 * 60 * 24 * 30L;
  // The minimum allowed keep time for data deletion, in milliseconds. Equivalent to 10 minutes.
  public static final Long MIN_DELETE_TIME_ALLOW = 1000 * 60 * 10L;

  // Count of versions allowed to be retained, including the current version, used to delete old
  // versions data.
  public static final String VERSION_RETENTION_COUNT_KEY =
      "gravitino.entity.store.versionRetentionCount";
  public static final Long DEFAULT_VERSION_RETENTION_COUNT = 1L;
  // The maximum allowed count of versions to be retained
  public static final Long MAX_VERSION_RETENTION_COUNT = 10L;
  // The minimum allowed count of versions to be retained
  public static final Long MIN_VERSION_RETENTION_COUNT = 1L;

  public static final String DEFAULT_RELATIONAL_JDBC_BACKEND_PATH =
      String.join(File.separator, System.getenv("GRAVITINO_HOME"), "data", "jdbc");

  public static final String DEFAULT_RELATIONAL_JDBC_BACKEND_URL = "jdbc:h2";

  public static final String DEFAULT_RELATIONAL_JDBC_BACKEND_DRIVER = "org.h2.Driver";

  public static final String DEFAULT_RELATIONAL_JDBC_BACKEND_USERNAME = "gravitino";

  public static final String DEFAULT_RELATIONAL_JDBC_BACKEND_PASSWORD = "gravitino";

  public static final int DEFAULT_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS = 100;

  /** Default maximum idle connections retained by the entity-store pool on each server. */
  public static final int DEFAULT_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS = 10;

  public static final int DEFAULT_GRAVITINO_AUTHORIZATION_THREAD_POOL_SIZE = 100;

  public static final int DEFAULT_BULK_MAX_ITEMS = 100;

  public static final long DEFAULT_RELATIONAL_JDBC_BACKEND_MAX_WAIT_MILLISECONDS = 1000L;

  public static final int GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT = 100;
  public static final long MAX_NODE_IN_MEMORY = 100000L;

  public static final long MIN_NODE_IN_MEMORY = 1000L;

  public static final long CLEAN_INTERVAL_IN_SECS = 60L;

  public static final ConfigEntry<String> ENTITY_STORE =
      new ConfigBuilder(ENTITY_STORE_KEY)
          .doc("Which storage implementation to use")
          .version(ConfigConstants.VERSION_0_1_0)
          .stringConf()
          .createWithDefault(RELATIONAL_ENTITY_STORE);

  public static final ConfigEntry<String> ENTITY_RELATIONAL_STORE =
      new ConfigBuilder(ENTITY_RELATIONAL_STORE_KEY)
          .doc("Detailed implementation of relational storage")
          .version(ConfigConstants.VERSION_0_5_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .createWithDefault(DEFAULT_ENTITY_RELATIONAL_STORE);

  public static final ConfigEntry<String> ENTITY_RELATIONAL_JDBC_BACKEND_URL =
      new ConfigBuilder(ENTITY_RELATIONAL_JDBC_BACKEND_URL_KEY)
          .doc("Connection URL of `JDBCBackend`")
          .version(ConfigConstants.VERSION_0_5_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .createWithDefault(DEFAULT_RELATIONAL_JDBC_BACKEND_URL);

  public static final ConfigEntry<String> ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER =
      new ConfigBuilder(ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER_KEY)
          .doc("Driver Name of `JDBCBackend`")
          .version(ConfigConstants.VERSION_0_5_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .createWithDefault(DEFAULT_RELATIONAL_JDBC_BACKEND_DRIVER);

  public static final ConfigEntry<String> ENTITY_RELATIONAL_JDBC_BACKEND_USER =
      new ConfigBuilder(ENTITY_RELATIONAL_JDBC_BACKEND_USER_KEY)
          .doc("Username of `JDBCBackend`")
          .version(ConfigConstants.VERSION_0_5_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .createWithDefault(DEFAULT_RELATIONAL_JDBC_BACKEND_USERNAME);

  public static final ConfigEntry<String> ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD =
      new ConfigBuilder(ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD_KEY)
          .doc("Password of `JDBCBackend`")
          .version(ConfigConstants.VERSION_0_5_0)
          .stringConf()
          .createWithDefault(DEFAULT_RELATIONAL_JDBC_BACKEND_PASSWORD);

  public static final ConfigEntry<Integer> ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS =
      new ConfigBuilder(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTION_KEYS)
          .doc("The maximum number of connections for the JDBC Backend connection pool")
          .version(ConfigConstants.VERSION_0_9_0)
          .intConf()
          .createWithDefault(DEFAULT_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS);

  /** Maximum idle connections retained by the entity-store pool, capped by maxConnections. */
  public static final ConfigEntry<Integer> ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS =
      new ConfigBuilder(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS_KEY)
          .doc("The maximum number of idle connections retained by the JDBC Backend pool")
          .version(ConfigConstants.VERSION_2_0_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(DEFAULT_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS);

  public static final ConfigEntry<Long> ENTITY_RELATIONAL_JDBC_BACKEND_WAIT_MILLISECONDS =
      new ConfigBuilder(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_WAIT_MILLIS_CONNECTION_KEY)
          .doc(
              "The maximum wait time in milliseconds for a connection from the JDBC Backend connection pool")
          .version(ConfigConstants.VERSION_0_9_0)
          .longConf()
          .createWithDefault(DEFAULT_RELATIONAL_JDBC_BACKEND_MAX_WAIT_MILLISECONDS);

  public static final ConfigEntry<String> ENTITY_RELATIONAL_JDBC_BACKEND_PATH =
      new ConfigBuilder(ENTITY_RELATIONAL_JDBC_BACKEND_STORAGE_PATH_KEY)
          .doc(
              "The storage path for JDBC storage implementation. It supports both absolute and"
                  + " relative path, if the value is a relative path, the final path is "
                  + "`${GRAVITINO_HOME}/${PATH_YOU_HAVA_SET}`, default value is "
                  + "`${GRAVITINO_HOME}/data/jdbc`")
          .version(ConfigConstants.VERSION_0_6_0)
          .stringConf()
          .createWithDefault(DEFAULT_RELATIONAL_JDBC_BACKEND_PATH);

  public static final ConfigEntry<Long> CATALOG_CACHE_EVICTION_INTERVAL_MS =
      new ConfigBuilder("gravitino.catalog.cache.evictionIntervalMs")
          .doc("The interval in milliseconds to evict the catalog cache")
          .version(ConfigConstants.VERSION_0_1_0)
          .longConf()
          .createWithDefault(60 * 60 * 1000L);

  public static final long DEFAULT_ENTITY_CHANGE_LOG_POLL_INTERVAL_SECS = 3L;

  /** Default maximum number of entity change log records read in one polling cycle. */
  public static final int DEFAULT_ENTITY_CHANGE_LOG_POLL_BATCH_SIZE = 2000;

  public static final long DEFAULT_ENTITY_CHANGE_LOG_RETENTION_SECS = 30 * 24 * 60 * 60L;
  public static final long DEFAULT_ENTITY_CHANGE_LOG_CLEANUP_INTERVAL_SECS = 24 * 60 * 60L;

  public static final ConfigEntry<Long> ENTITY_CHANGE_LOG_POLL_INTERVAL_SECS =
      new ConfigBuilder("gravitino.entityChangeLog.pollIntervalSecs")
          .doc("The interval in seconds for polling entity change logs")
          .version(ConfigConstants.VERSION_1_3_0)
          .longConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(DEFAULT_ENTITY_CHANGE_LOG_POLL_INTERVAL_SECS);

  /**
   * Maximum records read per entity change log poll. A full batch triggers an immediate next poll;
   * empty or partial batches wait for the configured poll interval.
   */
  public static final ConfigEntry<Integer> ENTITY_CHANGE_LOG_POLL_BATCH_SIZE =
      new ConfigBuilder("gravitino.entityChangeLog.pollBatchSize")
          .doc(
              "The maximum number of entity change log records read per poll. A full batch is"
                  + " followed by another poll right away instead of after the poll interval")
          .version(ConfigConstants.VERSION_2_0_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(DEFAULT_ENTITY_CHANGE_LOG_POLL_BATCH_SIZE);

  /** Default recent-history replay window in seconds. */
  public static final long DEFAULT_ENTITY_CHANGE_LOG_REPLAY_WINDOW_SECS = 60L;

  /** Default maximum locally remembered event IDs. */
  public static final int DEFAULT_ENTITY_CHANGE_LOG_REPLAY_MAX_ENTRIES = 100000;

  /** Window for replaying recent change records to catch out-of-order commits. */
  public static final ConfigEntry<Long> ENTITY_CHANGE_LOG_REPLAY_WINDOW_SECS =
      new ConfigBuilder("gravitino.entityChangeLog.replayWindowSecs")
          .doc(
              "Recent change log replay window in seconds; 0 disables replay. This bounds recorded created_at age, not commit age. "
                  + "Replay sweeps start at most once per max(pollIntervalSecs, replayWindowSecs / 4)")
          .version(ConfigConstants.VERSION_2_0_0)
          .longConf()
          .checkValue(value -> value >= 0 && value <= 86400, "Must be between 0 and 86400 seconds")
          .createWithDefault(DEFAULT_ENTITY_CHANGE_LOG_REPLAY_WINDOW_SECS);

  /** Maximum event IDs retained locally to suppress repeated replay invalidations. */
  public static final ConfigEntry<Integer> ENTITY_CHANGE_LOG_REPLAY_MAX_ENTRIES =
      new ConfigBuilder("gravitino.entityChangeLog.replayMaxEntries")
          .doc("Maximum locally remembered event IDs for recent change log replay deduplication")
          .version(ConfigConstants.VERSION_2_0_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(DEFAULT_ENTITY_CHANGE_LOG_REPLAY_MAX_ENTRIES);

  public static final ConfigEntry<Long> ENTITY_CHANGE_LOG_RETENTION_SECS =
      new ConfigBuilder("gravitino.entityChangeLog.retentionSecs")
          .doc("The retention time in seconds for entity change logs. Set 0 to disable cleanup")
          .version(ConfigConstants.VERSION_1_3_0)
          .longConf()
          .checkValue(value -> value >= 0, ConfigConstants.NON_NEGATIVE_NUMBER_ERROR_MSG)
          .createWithDefault(DEFAULT_ENTITY_CHANGE_LOG_RETENTION_SECS);

  public static final ConfigEntry<Long> ENTITY_CHANGE_LOG_CLEANUP_INTERVAL_SECS =
      new ConfigBuilder("gravitino.entityChangeLog.cleanupIntervalSecs")
          .doc(
              "The interval in seconds for independently cleaning expired entity change logs on a"
                  + " dedicated thread")
          .version(ConfigConstants.VERSION_1_3_0)
          .longConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(DEFAULT_ENTITY_CHANGE_LOG_CLEANUP_INTERVAL_SECS);

  public static final ConfigEntry<Boolean> CATALOG_LOAD_ISOLATED =
      new ConfigBuilder("gravitino.catalog.classloader.isolated")
          .doc("Whether to load the catalog in an isolated classloader")
          .version(ConfigConstants.VERSION_0_1_0)
          .booleanConf()
          .createWithDefault(true);

  public static final ConfigEntry<Boolean> CATALOG_CLASSLOADER_SHARING_ENABLED =
      new ConfigBuilder("gravitino.catalog.classloader.sharing.enabled")
          .doc(
              "Whether to share ClassLoaders across catalogs with identical isolation-relevant "
                  + "properties. When true (default), catalogs with the same isolation key reuse "
                  + "a single ClassLoader, significantly reducing Metaspace memory usage. When "
                  + "false, each catalog gets its own dedicated ClassLoader as in previous "
                  + "releases.")
          .version(ConfigConstants.VERSION_2_0_0)
          .booleanConf()
          .createWithDefault(true);

  /** OAuth claims allowed in user_attribute calls. */
  public static final ConfigEntry<List<String>> OAUTH_USER_ATTRIBUTES =
      new ConfigBuilder("gravitino.authenticator.oauth.userAttributes")
          .doc(
              "Comma-separated OAuth claim names allowed in user_attribute, for example country,department.")
          .version(ConfigConstants.VERSION_2_1_0)
          .stringConf()
          .toSequence()
          .createWithDefault(Collections.emptyList());

  /** OAuth claims allowed in request_attribute calls. */
  public static final ConfigEntry<List<String>> OAUTH_REQUEST_ATTRIBUTES =
      new ConfigBuilder("gravitino.authenticator.oauth.requestAttributes")
          .doc("Comma-separated OAuth claim names allowed in request_attribute (client_id or azp).")
          .version(ConfigConstants.VERSION_2_1_0)
          .stringConf()
          .toSequence()
          .createWithDefault(Collections.emptyList());

  public static final ConfigEntry<String> AUTHENTICATOR =
      new ConfigBuilder("gravitino.authenticator")
          .doc(
              "The authenticator which Gravitino uses. Multiple authenticators "
                  + "separated by commas")
          .version(ConfigConstants.VERSION_0_3_0)
          .deprecated()
          .stringConf()
          .createWithDefault("simple");

  public static final ConfigEntry<List<String>> AUTHENTICATORS =
      new ConfigBuilder("gravitino.authenticators")
          .doc(
              "The authenticators which Gravitino uses. Multiple authenticators "
                  + "separated by commas")
          .version(ConfigConstants.VERSION_0_6_0)
          .alternatives(Lists.newArrayList("gravitino.authenticator"))
          .stringConf()
          .toSequence()
          .checkValue(
              valueList ->
                  valueList != null && valueList.stream().allMatch(StringUtils::isNotBlank),
              ConfigConstants.NOT_BLANK_ERROR_MSG)
          .createWithDefault(Lists.newArrayList("simple"));

  public static final ConfigEntry<Long> STORE_TRANSACTION_MAX_SKEW_TIME =
      new ConfigBuilder("gravitino.entity.store.maxTransactionSkewTimeMs")
          .doc("The maximum skew time of transactions in milliseconds")
          .version(ConfigConstants.VERSION_0_3_0)
          .longConf()
          .createWithDefault(2000L);

  public static final ConfigEntry<Long> STORE_DELETE_AFTER_TIME =
      new ConfigBuilder(STORE_DELETE_AFTER_TIME_KEY)
          .doc(
              String.format(
                  "The maximum time in milliseconds that the deleted data and old version data is kept, "
                      + "max delete time allow is %s ms(30 days), "
                      + "min delete time allow is %s ms(10 minutes)",
                  MAX_DELETE_TIME_ALLOW, MIN_DELETE_TIME_ALLOW))
          .version(ConfigConstants.VERSION_0_5_0)
          .longConf()
          .checkValue(
              v -> v >= MIN_DELETE_TIME_ALLOW && v <= MAX_DELETE_TIME_ALLOW,
              String.format(
                  "The value of %s is out of range, which must be between %s and %s",
                  STORE_DELETE_AFTER_TIME_KEY, MIN_DELETE_TIME_ALLOW, MAX_DELETE_TIME_ALLOW))
          .createWithDefault(DEFAULT_STORE_DELETE_AFTER_TIME);

  public static final ConfigEntry<Long> VERSION_RETENTION_COUNT =
      new ConfigBuilder(VERSION_RETENTION_COUNT_KEY)
          .doc(
              String.format(
                  "The count of versions allowed to be retained, including the current version, "
                      + "max version retention count is %s, "
                      + "min version retention count is %s",
                  MAX_VERSION_RETENTION_COUNT, MIN_VERSION_RETENTION_COUNT))
          .version(ConfigConstants.VERSION_0_5_0)
          .longConf()
          .checkValue(
              v -> v >= MIN_VERSION_RETENTION_COUNT && v <= MAX_VERSION_RETENTION_COUNT,
              String.format(
                  "The value of %s is out of range, which must be between %s and %s",
                  VERSION_RETENTION_COUNT_KEY,
                  MIN_VERSION_RETENTION_COUNT,
                  MAX_VERSION_RETENTION_COUNT))
          .createWithDefault(DEFAULT_VERSION_RETENTION_COUNT);

  /** Number of newest revisions retained per Semantic Model. */
  public static final ConfigEntry<Long> SEMANTIC_MODEL_VERSION_RETENTION_COUNT =
      new ConfigBuilder("gravitino.entity.store.semanticModel.versionRetentionCount")
          .doc(
              "Number of newest Semantic Model revisions to retain (1–1000). Active and explicitly "
                  + "published revisions are retained independently of this count.")
          .version(ConfigConstants.VERSION_2_0_0)
          .longConf()
          .checkValue(v -> v >= 1L && v <= 1000L, "Semantic Model retention count must be 1–1000")
          .createWithDefault(100L);

  // The followings are configurations for tree lock

  public static final ConfigEntry<Long> TREE_LOCK_MAX_NODE_IN_MEMORY =
      new ConfigBuilder("gravitino.lock.maxNodes")
          .doc("The maximum number of tree lock nodes to keep in memory")
          .version(ConfigConstants.VERSION_0_4_0)
          .longConf()
          .createWithDefault(MAX_NODE_IN_MEMORY);

  public static final ConfigEntry<Long> TREE_LOCK_MIN_NODE_IN_MEMORY =
      new ConfigBuilder("gravitino.lock.minNodes")
          .doc("The minimum number of tree lock nodes to keep in memory")
          .version(ConfigConstants.VERSION_0_4_0)
          .longConf()
          .createWithDefault(MIN_NODE_IN_MEMORY);

  public static final ConfigEntry<Long> TREE_LOCK_CLEAN_INTERVAL =
      new ConfigBuilder("gravitino.lock.cleanIntervalInSecs")
          .doc("The interval in seconds to clean up the stale tree lock nodes")
          .version(ConfigConstants.VERSION_0_4_0)
          .longConf()
          .createWithDefault(CLEAN_INTERVAL_IN_SECS);

  public static final ConfigEntry<Boolean> ENABLE_AUTHORIZATION =
      new ConfigBuilder("gravitino.authorization.enable")
          .doc("Enable the authorization")
          .version(ConfigConstants.VERSION_0_5_0)
          .booleanConf()
          .createWithDefault(false);

  public static final ConfigEntry<String> AUTHORIZATION_IMPL =
      new ConfigBuilder("gravitino.authorization.impl")
          .doc("Metadata authorization implementation")
          .version(ConfigConstants.VERSION_1_0_0)
          .stringConf()
          .createWithDefault("org.apache.gravitino.server.authorization.jcasbin.JcasbinAuthorizer");

  /** Whether the built-in authorizer evaluates tag access policies; disabled by default. */
  public static final ConfigEntry<Boolean> ENABLE_TAG_BASED_AUTHORIZATION =
      new ConfigBuilder("gravitino.authorization.tagBasedAuthorization.enabled")
          .doc("Enable tag based authorization in the built-in authorizer.")
          .version(ConfigConstants.VERSION_2_0_0)
          .booleanConf()
          .createWithDefault(false);

  public static final ConfigEntry<Integer> GRAVITINO_AUTHORIZATION_THREAD_POOL_SIZE =
      new ConfigBuilder("gravitino.authorization.threadPoolSize")
          .doc("The thread pool size of metadata authorization requests")
          .version(ConfigConstants.VERSION_1_0_0)
          .intConf()
          .createWithDefault(DEFAULT_GRAVITINO_AUTHORIZATION_THREAD_POOL_SIZE);

  public static final ConfigEntry<Integer> BULK_MAX_ITEMS =
      new ConfigBuilder("gravitino.server.bulk.maxItems")
          .doc("The maximum number of items allowed in a single bulk request")
          .version(ConfigConstants.VERSION_2_0_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(DEFAULT_BULK_MAX_ITEMS);

  public static final long DEFAULT_GRAVITINO_AUTHORIZATION_CACHE_EXPIRATION_SECS = 3600L;

  public static final ConfigEntry<Long> GRAVITINO_AUTHORIZATION_CACHE_EXPIRATION_SECS =
      new ConfigBuilder("gravitino.authorization.jcasbin.cacheExpirationSecs")
          .doc("The expiration time in seconds for authorization cache entries")
          .version(ConfigConstants.VERSION_1_1_1)
          .longConf()
          .createWithDefault(DEFAULT_GRAVITINO_AUTHORIZATION_CACHE_EXPIRATION_SECS);

  public static final long DEFAULT_GRAVITINO_AUTHORIZATION_ROLE_CACHE_SIZE = 10000L;

  public static final ConfigEntry<Long> GRAVITINO_AUTHORIZATION_ROLE_CACHE_SIZE =
      new ConfigBuilder("gravitino.authorization.jcasbin.roleCacheSize")
          .doc(
              "The maximum size of the role-related caches used by the JcasbinAuthorizer. "
                  + "Shared by the user-role, group-role, and loaded-role caches, so the "
                  + "effective memory footprint is up to roughly 3x this value.")
          .version(ConfigConstants.VERSION_1_1_1)
          .longConf()
          .createWithDefault(DEFAULT_GRAVITINO_AUTHORIZATION_ROLE_CACHE_SIZE);

  public static final long DEFAULT_GRAVITINO_AUTHORIZATION_OWNER_CACHE_SIZE = 100000L;

  public static final ConfigEntry<Long> GRAVITINO_AUTHORIZATION_OWNER_CACHE_SIZE =
      new ConfigBuilder("gravitino.authorization.jcasbin.ownerCacheSize")
          .doc("The maximum size of the owner cache for authorization")
          .version(ConfigConstants.VERSION_1_1_1)
          .longConf()
          .createWithDefault(DEFAULT_GRAVITINO_AUTHORIZATION_OWNER_CACHE_SIZE);

  public static final long DEFAULT_GRAVITINO_AUTHORIZATION_METADATA_ID_CACHE_SIZE = 100000L;

  public static final ConfigEntry<Long> GRAVITINO_AUTHORIZATION_METADATA_ID_CACHE_SIZE =
      new ConfigBuilder("gravitino.authorization.jcasbin.metadataIdCacheSize")
          .doc("The maximum size of the metadata-id cache for authorization")
          .version(ConfigConstants.VERSION_1_3_0)
          .longConf()
          .createWithDefault(DEFAULT_GRAVITINO_AUTHORIZATION_METADATA_ID_CACHE_SIZE);

  public static final long DEFAULT_GRAVITINO_AUTHORIZATION_CHANGE_POLL_INTERVAL_SECS = 3L;

  public static final ConfigEntry<Long> GRAVITINO_AUTHORIZATION_CHANGE_POLL_INTERVAL_SECS =
      new ConfigBuilder("gravitino.authorization.jcasbin.changePollIntervalSecs")
          .doc("The interval in seconds for polling entity and owner changes")
          .version(ConfigConstants.VERSION_1_3_0)
          .longConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(DEFAULT_GRAVITINO_AUTHORIZATION_CHANGE_POLL_INTERVAL_SECS);

  public static final ConfigEntry<List<String>> SERVICE_ADMINS =
      new ConfigBuilder("gravitino.authorization.serviceAdmins")
          .doc("The admins of Gravitino service")
          .version(ConfigConstants.VERSION_0_5_0)
          .stringConf()
          .toSequence()
          .checkValue(
              valueList ->
                  valueList != null && valueList.stream().allMatch(StringUtils::isNotBlank),
              ConfigConstants.NOT_BLANK_ERROR_MSG)
          .create();

  public static final int DEFAULT_METRICS_TIME_SLIDING_WINDOW_SECONDS = 60;
  public static final ConfigEntry<Integer> METRICS_TIME_SLIDING_WINDOW_SECONDS =
      new ConfigBuilder("gravitino.metrics.timeSlidingWindowSecs")
          .doc(
              "The seconds of Gravitino metrics time sliding window. No longer used: timers and "
                  + "histograms use an ExponentiallyDecayingReservoir, which decays samples "
                  + "instead of expiring them on a fixed window, so infrequently-invoked "
                  + "operations keep reporting a real duration for far longer (on the order of "
                  + "half a day with the default decay rate) instead of reading zero after 60 "
                  + "seconds of inactivity. An operation idle for longer than that will still "
                  + "eventually report a duration of zero.")
          .version(ConfigConstants.VERSION_0_5_1)
          .deprecated()
          .intConf()
          .createWithDefault(DEFAULT_METRICS_TIME_SLIDING_WINDOW_SECONDS);

  public static final ConfigEntry<List<String>> REST_API_EXTENSION_PACKAGES =
      new ConfigBuilder("gravitino.server.rest.extensionPackages")
          .doc("Comma-separated list of REST API packages to expand")
          .version(ConfigConstants.VERSION_0_6_0)
          .stringConf()
          .toSequence()
          .createWithDefault(Collections.emptyList());

  public static final String AUDIT_LOG_WRITER_CONFIG_PREFIX = "gravitino.audit.writer.";

  public static final ConfigEntry<Boolean> AUDIT_LOG_ENABLED_CONF =
      new ConfigBuilder("gravitino.audit.enabled")
          .doc("Gravitino audit log enable flag")
          .version(ConfigConstants.VERSION_0_7_0)
          .booleanConf()
          .createWithDefault(false);

  public static final ConfigEntry<String> AUDIT_LOG_WRITER_CLASS_NAME =
      new ConfigBuilder("gravitino.audit.writer.className")
          .doc("Gravitino audit log writer class name")
          .version(ConfigConstants.VERSION_0_7_0)
          .stringConf()
          .createWithDefault(FileAuditWriter.class.getName());

  public static final ConfigEntry<String> AUDIT_LOG_FORMATTER_CLASS_NAME =
      new ConfigBuilder("gravitino.audit.formatter.className")
          .doc("Gravitino event log formatter class name")
          .version(ConfigConstants.VERSION_0_7_0)
          .stringConf()
          .createWithDefault(SimpleFormatterV2.class.getName());

  public static final ConfigEntry<List<String>> VISIBLE_CONFIGS =
      new ConfigBuilder("gravitino.server.visibleConfigs")
          .doc("List of configs that are visible in the config servlet")
          .version(ConfigConstants.VERSION_0_9_0)
          .stringConf()
          .toSequence()
          .createWithDefault(Collections.emptyList());

  // Whether to enable cache store
  public static final ConfigEntry<Boolean> CACHE_ENABLED =
      new ConfigBuilder("gravitino.cache.enabled")
          .doc("Whether to enable the cached Entity store.")
          .version(ConfigConstants.VERSION_1_0_0)
          .booleanConf()
          .createWithDefault(true);

  // Maximum number of entries in the cache
  public static final ConfigEntry<Integer> CACHE_MAX_ENTRIES =
      new ConfigBuilder("gravitino.cache.maxEntries")
          .doc("Maximum number of entries allowed in the cache.")
          .version(ConfigConstants.VERSION_1_0_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(10_000);

  // Cache entry expiration time
  public static final ConfigEntry<Long> CACHE_EXPIRATION_TIME =
      new ConfigBuilder("gravitino.cache.expireTimeInMs")
          .doc(
              "Time-to-live (TTL) for each cache entry after it is written, in milliseconds. "
                  + "Default is 3,600,000 ms (1 hour).")
          .version(ConfigConstants.VERSION_1_0_0)
          .longConf()
          .checkValue(value -> value >= 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(3_600_000L);

  // Whether to enable cache statistics logging
  public static final ConfigEntry<Boolean> CACHE_STATS_ENABLED =
      new ConfigBuilder("gravitino.cache.enableStats")
          .doc(
              "Whether to enable cache statistics logging such as hit/miss count, load failures, and size.")
          .version(ConfigConstants.VERSION_1_0_0)
          .booleanConf()
          .createWithDefault(false);

  // Whether to enable weighted cache
  public static final ConfigEntry<Boolean> CACHE_WEIGHER_ENABLED =
      new ConfigBuilder("gravitino.cache.enableWeigher")
          .doc(
              "Whether to enable weighted cache eviction. "
                  + "Entries are evicted based on weight instead of count.")
          .version(ConfigConstants.VERSION_1_0_0)
          .booleanConf()
          .createWithDefault(true);

  // Provider name for cache
  public static final ConfigEntry<String> CACHE_IMPLEMENTATION =
      new ConfigBuilder("gravitino.cache.implementation")
          .doc("Which cache implementation to use")
          .version(ConfigConstants.VERSION_1_0_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .createWithDefault("caffeine");

  // Number of lock segments for cache concurrency optimization
  public static final ConfigEntry<Integer> CACHE_LOCK_SEGMENTS =
      new ConfigBuilder("gravitino.cache.lockSegments")
          .doc(
              "Number of lock segments for cache concurrency optimization. "
                  + "This configuration controls the granularity of locking in the cache system. "
                  + "Instead of using a single global lock, Gravitino uses Guava's Striped<Lock> "
                  + "to divide locks into segments, allowing concurrent access to different cache "
                  + "entries while maintaining thread safety. Higher values reduce lock contention "
                  + "but increase memory overhead. The actual number of segments will be rounded "
                  + "up to the nearest power of 2 for optimal performance. "
                  + "See: https://github.com/google/guava/wiki/StripedExplained")
          .version(ConfigConstants.VERSION_1_0_0)
          .intConf()
          .checkValue(value -> value > 0, "Lock segments must be positive.")
          .createWithDefault(16);

  public static final ConfigEntry<String> JOB_STAGING_DIR =
      new ConfigBuilder("gravitino.job.stagingDir")
          .doc(
              "Directory for managing staging files when running jobs. When multiple Gravitino "
                  + "servers share the same metadata store, it must be on storage shared by all "
                  + "servers, otherwise the output of a job run by the local job executor can "
                  + "only be retrieved from the server that ran it.")
          .version(ConfigConstants.VERSION_1_0_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .createWithDefault("/tmp/gravitino/jobs/staging");

  public static final ConfigEntry<String> JOB_EXECUTOR =
      new ConfigBuilder("gravitino.job.executor")
          .doc(
              "The executor to run jobs: one of the built-in executors 'local' (the default) and "
                  + "'k8s', or the name of a custom executor whose class is set by "
                  + "gravitino.jobExecutor.<name>.class.")
          .version(ConfigConstants.VERSION_1_0_0)
          .stringConf()
          .checkValue(StringUtils::isNotBlank, ConfigConstants.NOT_BLANK_ERROR_MSG)
          .createWithDefault("local");

  public static final ConfigEntry<Long> JOB_STAGING_DIR_KEEP_TIME_IN_MS =
      new ConfigBuilder("gravitino.job.stagingDirKeepTimeInMs")
          .doc(
              "The time in milliseconds to keep the staging files of the finished job in the job"
                  + " staging directory. The minimum recommended value is 10 minutes if you're "
                  + "not testing.")
          .version(ConfigConstants.VERSION_1_0_0)
          .longConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(7 * 24 * 3600 * 1000L); // Default is 7 days

  public static final ConfigEntry<Long> JOB_STATUS_PULL_INTERVAL_IN_MS =
      new ConfigBuilder("gravitino.job.statusPullIntervalInMs")
          .doc(
              "The interval in milliseconds to pull the job status from the job executor. The "
                  + "minimum recommended value is 1 minute if you're not testing.")
          .version(ConfigConstants.VERSION_1_0_0)
          .longConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(5 * 60 * 1000L); // Default is 5 minutes

  public static final ConfigEntry<Integer> JOB_OUTPUT_MAX_LINES =
      new ConfigBuilder("gravitino.job.outputMaxLines")
          .doc(
              "The maximum number of lines returned by JobExecutor#getJobStdout and "
                  + "JobExecutor#getJobStderr. This is resolved by JobManager and passed as an "
                  + "argument to those two APIs, so all executors honor the same cap.")
          .version(ConfigConstants.VERSION_2_0_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(1000);

  public static final ConfigEntry<Integer> JOB_OUTPUT_MAX_BYTES =
      new ConfigBuilder("gravitino.job.outputMaxBytes")
          .doc(
              "The maximum number of bytes returned from the tail of a job's captured "
                  + "stdout/stderr when retrieving its output. Bounds the response size regardless "
                  + "of how the content is shaped (e.g. a single very long line). Whether it also "
                  + "bounds the bytes read depends on the job executor. This is resolved by "
                  + "JobManager and passed as an argument to JobExecutor#getJobStdout and "
                  + "JobExecutor#getJobStderr, so all executors honor the same cap.")
          .version(ConfigConstants.VERSION_2_0_0)
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(256 * 1024); // 256KB

  public static final ConfigEntry<Boolean> BLOCK_UNSAFE_REMOTE_URI =
      new ConfigBuilder(FileFetcher.BLOCK_UNSAFE_REMOTE_URI_CONFIG)
          .doc(
              "Whether to block remote file URIs from resolving to unsafe addresses from the "
                  + "Gravitino server side. This applies to job files and catalog files such as "
                  + "Kerberos keytabs. This is enabled by default to prevent SSRF. Set it to false "
                  + "only when the URI is trusted and access is required.")
          .version(ConfigConstants.VERSION_1_3_0)
          .booleanConf()
          .createWithDefault(true);

  public static final ConfigEntry<String> SCHEMA_SEPARATOR =
      new ConfigBuilder("gravitino.schema.separator")
          .doc(
              "The separator used to represent HierarchicalSchema hierarchy in schema names at the "
                  + "API boundary (e.g. ':' for 'A:B:C'). Schema names are stored internally in "
                  + "EntityStore using ASCII-1 (\\u0001) as the physical separator. The "
                  + "configured separator is only used at external API and catalog capability "
                  + "validation layer. The internal physical separator and '.' must not be used "
                  + "as the external separator.")
          .version(ConfigConstants.VERSION_1_3_0)
          .stringConf()
          .checkValue(
              value ->
                  StringUtils.isNotBlank(value)
                      && !value.contains(".")
                      && !value.contains(HierarchicalSchemaUtil.physicalSeparator()),
              ConfigConstants.NOT_BLANK_ERROR_MSG
                  + " and must not contain '.' or the internal physical separator (\\u0001)")
          .createWithDefault(":");

  public static final ConfigEntry<Boolean> CATALOG_CREDENTIAL_BACKFILL_TO_PROPERTIES =
      new ConfigBuilder("gravitino.catalog.credential.backfillToProperties")
          .doc(
              "If true, the server exposes hidden catalog credentials (such as "
                  + "jdbc-password) in the catalog properties response. Enable only during a "
                  + "rolling upgrade while old connectors that do not support credential vending "
                  + "are still in use. Enabling this is a security risk because credentials "
                  + "become visible to anyone who can read catalog properties.")
          .version(ConfigConstants.VERSION_1_3_0)
          .booleanConf()
          .createWithDefault(false);

  public static final ConfigEntry<String> PARTITION_STATS_STORAGE_FACTORY_CLASS =
      new ConfigBuilder("gravitino.stats.partition.storageFactoryClass")
          .doc(
              "The partition stats storage factory class. "
                  + "Default is JDBC-based storage using the same database as entity storage. "
                  + "Set to LancePartitionStatisticStorageFactory for Lance-based storage.")
          .version(ConfigConstants.VERSION_1_0_0)
          .stringConf()
          .createWithDefault(JdbcPartitionStatisticStorageFactory.class.getCanonicalName());

  public static final ConfigEntry<List<String>> SENSITIVE_KEY_KEYWORDS =
      new ConfigBuilder("gravitino.secret.sensitiveKeyKeywords")
          .doc(
              "Comma-separated property key keywords treated as credential-like. Matching is "
                  + "case-insensitive; each entry is a literal substring of the property key, "
                  + "not a regular expression. This list replaces the default "
                  + "(secret, password, token, credential, access, account). Set a shorter list "
                  + "to stop masking keys that only match a default keyword, add words such as "
                  + "private or passwrod, or set an empty value to disable name-based matching.")
          .version(ConfigConstants.VERSION_2_0_0)
          .stringConf()
          .toSequence()
          .checkValue(
              valueList ->
                  valueList != null
                      && valueList.stream().allMatch(SensitivePropertyKeyKeywords::isValidKeyword),
              SensitivePropertyKeyKeywords.invalidKeywordMessage())
          .createWithDefault(SensitivePropertyKeyKeywords.defaultKeywords());

  // The followings are configurations for stale registration reconcile

  public static final String RECONCILE_ENABLED_KEY = "gravitino.reconcile.enabled";

  public static final String RECONCILE_INTERVAL_SECS_KEY = "gravitino.reconcile.intervalSecs";

  public static final String RECONCILE_CATALOG_JITTER_SECS_KEY =
      "gravitino.reconcile.catalogJitterSecs";

  public static final String RECONCILE_POLICY_KEY = "gravitino.reconcile.policy";

  public static final long DEFAULT_RECONCILE_INTERVAL_SECS = 3600L;

  public static final long DEFAULT_RECONCILE_CATALOG_JITTER_SECS = 60L;

  public static final String DEFAULT_RECONCILE_POLICY = "report-only";

  public static final ConfigEntry<Boolean> RECONCILE_ENABLED =
      new ConfigBuilder(RECONCILE_ENABLED_KEY)
          .doc(
              "Whether to enable the periodic stale-registration reconcile task. The task scans "
                  + "non-managed catalogs for registrations whose source object no longer exists "
                  + "and reports them per the reconcile policy. Disabled by default.")
          .version(ConfigConstants.VERSION_2_0_0)
          .booleanConf()
          .createWithDefault(false);

  public static final ConfigEntry<Long> RECONCILE_INTERVAL_SECS =
      new ConfigBuilder(RECONCILE_INTERVAL_SECS_KEY)
          .doc(
              "The delay in seconds between the end of one stale-registration reconcile round "
                  + "and the start of the next. A round enumerates every non-managed catalog of "
                  + "every metalake and probes each registered object for existence in its "
                  + "source. Rounds are scheduled with a fixed delay, so a round that takes "
                  + "longer than this value still leaves a full rest gap before the next round "
                  + "instead of catching up immediately.")
          .version(ConfigConstants.VERSION_2_0_0)
          .longConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(DEFAULT_RECONCILE_INTERVAL_SECS);

  public static final ConfigEntry<Long> RECONCILE_CATALOG_JITTER_SECS =
      new ConfigBuilder(RECONCILE_CATALOG_JITTER_SECS_KEY)
          .doc(
              "The maximum random delay in seconds applied before probing each catalog in a "
                  + "reconcile round, spreading probe load across the round instead of probing "
                  + "every catalog at once at the start. Zero disables the delay.")
          .version(ConfigConstants.VERSION_2_0_0)
          .longConf()
          .checkValue(value -> value >= 0, ConfigConstants.NON_NEGATIVE_NUMBER_ERROR_MSG)
          .createWithDefault(DEFAULT_RECONCILE_CATALOG_JITTER_SECS);

  public static final ConfigEntry<String> RECONCILE_POLICY =
      new ConfigBuilder(RECONCILE_POLICY_KEY)
          .doc(
              "The policy the reconcile applies to detected stale registrations. Only "
                  + "'report-only' is currently supported: stale registrations are reported "
                  + "without removing anything. The 'auto-remove' policy is not implemented yet "
                  + "and will be enabled by a follow-up change.")
          .version(ConfigConstants.VERSION_2_0_0)
          .stringConf()
          .checkValue(
              value -> "report-only".equalsIgnoreCase(value),
              "The value must be 'report-only'; 'auto-remove' is not implemented yet")
          .createWithDefault(DEFAULT_RECONCILE_POLICY);
}
