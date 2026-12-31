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

package org.apache.gravitino.flink.connector.paimon;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogView;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.factories.Factory;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConstants;
import org.apache.gravitino.credential.CredentialPropertyUtils;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.catalog.BaseCatalog;
import org.apache.gravitino.flink.connector.utils.PropertyUtils;
import org.apache.gravitino.rel.Dialects;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.distributions.Strategy;
import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.FlinkCatalog;
import org.apache.paimon.flink.FlinkCatalogFactory;
import org.apache.paimon.flink.FlinkFileIOLoader;
import org.apache.paimon.fs.FileIOLoader;
import org.apache.paimon.options.Options;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The GravitinoPaimonCatalog class is an implementation of the BaseCatalog class that is used to
 * proxy the PaimonCatalog class.
 *
 * <p>DDL operations (CREATE / ALTER / DROP) are routed through the Gravitino REST API, keeping
 * Gravitino as the single source of truth for metadata. The internal {@code paimonCatalog} is used
 * only by {@link #enrichCatalogTable} so that {@code getTable()} returns Paimon's native {@code
 * DataCatalogTable} — which carries a fully-initialised {@code CatalogEnvironment} (non-null {@code
 * catalogLoader}). Without this, the {@code AddPartitionCommitCallback} that syncs new partitions
 * to Hive Metastore is never registered, causing {@code SHOW PARTITIONS} to return empty results
 * even when {@code metastore.partitioned-table=true}.
 *
 * <p>Abstract because {@link #catalogCompat()} differs per Flink version; every concrete,
 * version-specific catalog overrides it.
 */
public abstract class GravitinoPaimonCatalog extends BaseCatalog {

  private static final Logger LOG = LoggerFactory.getLogger(GravitinoPaimonCatalog.class);
  private static final String PAIMON_S3_ACCESS_KEY_ALIAS = "s3.access.key";
  private static final String PAIMON_S3_SECRET_KEY_ALIAS = "s3.secret.key";
  private static final String HADOOP_S3_ENDPOINT = "fs.s3a.endpoint";
  private static final String HADOOP_S3_ACCESS_KEY = "fs.s3a.access.key";
  private static final String HADOOP_S3_SECRET_KEY = "fs.s3a.secret.key";
  private static final String OSS_OPTION_PREFIX = "fs.oss.";
  private static final String OSS_WAREHOUSE_SCHEME = "oss://";

  private final CatalogFactory.Context context;
  // Mutable copy shared with BaseCatalog.catalogOptions. The inner Paimon catalog is created from a
  // copy so Hadoop-prefixed options can be moved to Hadoop configuration before logging. For OSS
  // warehouses that copy keeps the fs.oss.* entries, because Paimon's OSSFileIO only reads options.
  private final Map<String, String> mutableOptions;
  private AbstractCatalog paimonCatalog;

  protected GravitinoPaimonCatalog(
      CatalogFactory.Context context,
      String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter) {
    this(context, defaultDatabase, schemaAndTablePropertiesConverter, partitionConverter, null);
  }

  @VisibleForTesting
  protected GravitinoPaimonCatalog(
      CatalogFactory.Context context,
      String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter,
      AbstractCatalog paimonCatalog) {
    this(
        context,
        defaultDatabase,
        schemaAndTablePropertiesConverter,
        partitionConverter,
        paimonCatalog,
        new HashMap<>(context.getOptions()));
  }

  private GravitinoPaimonCatalog(
      CatalogFactory.Context context,
      String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter,
      AbstractCatalog paimonCatalog,
      Map<String, String> mutableOptions) {
    super(
        context.getName(),
        mutableOptions,
        defaultDatabase,
        schemaAndTablePropertiesConverter,
        partitionConverter);
    this.context = context;
    this.mutableOptions = mutableOptions;
    this.paimonCatalog = paimonCatalog;
  }

  @Override
  public void open() throws CatalogException {
    if (paimonCatalog != null) {
      super.open();
      return;
    }
    Map<String, String> paimonOptions = new HashMap<>(mutableOptions);
    Configuration hadoopConf = PropertyUtils.extractHadoopConfiguration(paimonOptions);
    try {
      CredentialPropertyUtils.applyPaimonCredentials(
          CredentialPropertyUtils.getCredentials(catalog()), paimonOptions);
    } catch (NoSuchCatalogException e) {
      LOG.warn(
          "Catalog '{}' not found in Gravitino during open(); credential injection skipped."
              + " This is expected during CREATE CATALOG.",
          getName(),
          e);
    }
    movePaimonStorageOptionsToConf(paimonOptions, hadoopConf);
    copyOssOptionsBackToPaimonOptions(hadoopConf, paimonOptions);
    this.paimonCatalog = createInnerCatalog(paimonOptions, hadoopConf);
    super.open();
  }

  /**
   * Creates the inner Paimon Flink catalog from Paimon options and Hadoop configuration.
   *
   * @param paimonOptions Paimon catalog options without Hadoop-prefixed properties, except for OSS
   *     warehouses where {@code fs.oss.*} is kept because Paimon's OSSFileIO does not read the
   *     Hadoop configuration.
   * @param hadoopConf Hadoop configuration carrying filesystem credentials and Hadoop options.
   * @return the created inner Paimon catalog.
   */
  @VisibleForTesting
  protected AbstractCatalog createInnerCatalog(
      Map<String, String> paimonOptions, Configuration hadoopConf) {
    FileIOLoader preferIOLoader = null;
    FileIOLoader fallbackIOLoader = new FlinkFileIOLoader();
    CatalogContext catalogContext =
        CatalogContext.create(
            Options.fromMap(paimonOptions), hadoopConf, preferIOLoader, fallbackIOLoader);
    return (AbstractCatalog)
        FlinkCatalogFactory.createCatalog(
            context.getName(), catalogContext, context.getClassLoader());
  }

  private static void movePaimonStorageOptionsToConf(
      Map<String, String> paimonOptions, Configuration hadoopConf) {
    moveOptionToHadoopConf(
        paimonOptions, hadoopConf, PaimonConstants.S3_ENDPOINT, HADOOP_S3_ENDPOINT);
    moveOptionToHadoopConf(
        paimonOptions, hadoopConf, PAIMON_S3_ACCESS_KEY_ALIAS, HADOOP_S3_ACCESS_KEY);
    moveOptionToHadoopConf(
        paimonOptions, hadoopConf, PaimonConstants.S3_ACCESS_KEY, HADOOP_S3_ACCESS_KEY);
    moveOptionToHadoopConf(
        paimonOptions, hadoopConf, PAIMON_S3_SECRET_KEY_ALIAS, HADOOP_S3_SECRET_KEY);
    moveOptionToHadoopConf(
        paimonOptions, hadoopConf, PaimonConstants.S3_SECRET_KEY, HADOOP_S3_SECRET_KEY);
    moveOptionToHadoopConf(
        paimonOptions, hadoopConf, PaimonConstants.OSS_ACCESS_KEY, PaimonConstants.OSS_ACCESS_KEY);
    moveOptionToHadoopConf(
        paimonOptions, hadoopConf, PaimonConstants.OSS_SECRET_KEY, PaimonConstants.OSS_SECRET_KEY);
  }

  /**
   * Paimon's OSSFileIO (paimon-oss 1.x) builds its Hadoop configuration only from the catalog
   * options and never reads the Hadoop configuration, so after the move above the OSS endpoint and
   * keys would be invisible to it ("Aliyun OSS endpoint should not be null or empty"). Hand those
   * entries back to the inner catalog's options; they stay out of this connector's own option map.
   *
   * <p>Only OSS warehouses get the entries back. For HDFS, S3 and local warehouses the entries live
   * in the Hadoop configuration alone, so OSS settings that come from {@code core-site.xml} under
   * {@code HADOOP_CONF_DIR} are not copied into Paimon options that Paimon may log.
   */
  @VisibleForTesting
  static void copyOssOptionsBackToPaimonOptions(
      Configuration hadoopConf, Map<String, String> paimonOptions) {
    String warehouse = paimonOptions.get(PaimonConstants.WAREHOUSE);
    if (warehouse == null
        || !warehouse.regionMatches(
            true, 0, OSS_WAREHOUSE_SCHEME, 0, OSS_WAREHOUSE_SCHEME.length())) {
      return;
    }
    // extractHadoopConfiguration and the move above already removed every fs.* key, so no
    // catalog-level value can be overwritten here.
    for (Map.Entry<String, String> entry : hadoopConf) {
      if (entry.getKey().startsWith(OSS_OPTION_PREFIX)) {
        paimonOptions.put(entry.getKey(), entry.getValue());
      }
    }
  }

  private static void moveOptionToHadoopConf(
      Map<String, String> paimonOptions,
      Configuration hadoopConf,
      String paimonKey,
      String hadoopKey) {
    String value = paimonOptions.remove(paimonKey);
    if (value != null) {
      hadoopConf.set(hadoopKey, value);
    }
  }

  // ---------------------------------------------------------------------------
  // Lifecycle — keep paimonCatalog in sync with the outer catalog
  // ---------------------------------------------------------------------------

  @Override
  public void close() throws CatalogException {
    super.close(); // closes realCatalog() == paimonCatalog
  }

  @Override
  protected AbstractCatalog realCatalog() {
    return paimonCatalog;
  }

  // ---------------------------------------------------------------------------
  // DDL — route through Gravitino (single source of truth)
  // ---------------------------------------------------------------------------

  @Override
  protected List<String> viewDialectFallbackOrder() {
    return Arrays.asList(Dialects.FLINK, Dialects.HIVE, PaimonConstants.VIEW_QUERY_DIALECT);
  }

  @Override
  protected Representation[] buildViewRepresentations(ResolvedCatalogView view) {
    String sql = view.getExpandedQuery();
    return new Representation[] {
      SQLRepresentation.builder().withDialect(Dialects.FLINK).withSql(sql).build(),
      SQLRepresentation.builder()
          .withDialect(PaimonConstants.VIEW_QUERY_DIALECT)
          .withSql(sql)
          .build()
    };
  }

  /**
   * Drops a Paimon table entry by delegating to Gravitino's {@code purgeTable} instead of {@code
   * dropTable}.
   *
   * <p>Paimon's {@code dropTable} removes both table metadata and data while skipping the trash,
   * which matches Gravitino's {@code purgeTable} semantics. Consequently, Gravitino's Paimon
   * catalog rejects {@code dropTable} with {@link UnsupportedOperationException} and requires
   * {@code purgeTable} to remove a table.
   *
   * @param ident the Gravitino name identifier of the table to drop
   * @return {@code true} if the table existed and was purged, {@code false} otherwise
   */
  @Override
  protected boolean dropTableEntry(NameIdentifier ident) {
    return catalog().asTableCatalog().purgeTable(ident);
  }

  @VisibleForTesting
  static Map<String, String> distributionToProperties(Distribution distribution) {
    if (distribution == null || distribution.strategy() == Strategy.NONE) {
      return new HashMap<>();
    }
    Map<String, String> properties = new HashMap<>();
    int number = distribution.number();
    Expression[] expressions = distribution.expressions();
    boolean hasExpressions = expressions != null && expressions.length > 0;

    if (number == Distributions.AUTO && !hasExpressions) {
      return properties;
    }

    String bucketKey =
        Arrays.stream(expressions)
            .map(
                e -> {
                  Preconditions.checkArgument(
                      e instanceof NamedReference,
                      "Paimon bucket-key expressions must be NamedReference, but got: %s",
                      e.getClass().getSimpleName());
                  return ((NamedReference) e).fieldName()[0];
                })
            .collect(Collectors.joining(","));
    if (StringUtils.isNotBlank(bucketKey)) {
      properties.put(PaimonConstants.BUCKET_KEY, bucketKey);
    }
    properties.put(PaimonConstants.BUCKET_NUM, String.valueOf(number));
    return properties;
  }

  // ---------------------------------------------------------------------------
  // getTable enrichment — return Paimon-native DataCatalogTable
  // ---------------------------------------------------------------------------

  @VisibleForTesting
  static Distribution getDistribution(Map<String, String> properties) {
    if (properties == null) {
      return Distributions.NONE;
    }

    String bucketKeyStr = properties.get(PaimonConstants.BUCKET_KEY);
    String bucketNumStr = properties.get(PaimonConstants.BUCKET_NUM);

    boolean hasBucketKey = StringUtils.isNotBlank(bucketKeyStr);
    boolean hasBucket = StringUtils.isNotBlank(bucketNumStr);

    if (!hasBucketKey && !hasBucket) {
      return Distributions.NONE;
    }

    Expression[] expressions = new Expression[0];
    if (hasBucketKey) {
      expressions =
          Arrays.stream(bucketKeyStr.split(","))
              .map(String::trim)
              .filter(StringUtils::isNotBlank)
              .map(NamedReference::field)
              .toArray(Expression[]::new);
    }

    if (!hasBucket) {
      return Distributions.auto(Strategy.HASH, expressions);
    }

    try {
      int parsedBucket = Integer.parseInt(bucketNumStr.trim());
      if (parsedBucket == -1) {
        return Distributions.auto(Strategy.HASH, expressions);
      }
      return Distributions.hash(parsedBucket, expressions);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          String.format(
              "Paimon bucket number must be a valid integer, but was '%s'.", bucketNumStr),
          e);
    }
  }

  @Override
  public Optional<Factory> getFactory() {
    return paimonCatalog.getFactory();
  }

  @Override
  protected Distribution toGravitinoDistribution(Map<String, String> properties) {
    return getDistribution(properties);
  }

  @Override
  protected Map<String, String> fromGravitinoDistribution(Distribution distribution) {
    return distributionToProperties(distribution);
  }

  /**
   * Returns the Paimon-native {@code DataCatalogTable} for {@code tablePath}.
   *
   * <p>{@link BaseCatalog#getTable} has already verified via the Gravitino REST API that (a) the
   * caller is authorised and (b) the table exists before this hook is invoked. Therefore, a {@link
   * TableNotExistException} from {@code paimonCatalog.getTable()} indicates a metadata
   * inconsistency between Gravitino and the underlying Paimon store.
   *
   * <p>The returned {@code DataCatalogTable} wraps a {@code FileStoreTable} whose {@code
   * CatalogEnvironment} holds a valid {@code catalogLoader}. Paimon's write path uses this to
   * register {@code AddPartitionCommitCallback}, which in turn calls the Hive Metastore to record
   * new partitions after each checkpoint commit.
   */
  @Override
  protected CatalogBaseTable enrichCatalogTable(CatalogTable ignoredBaseTable, ObjectPath tablePath)
      throws CatalogException {
    try {
      return realCatalog().getTable(tablePath);
    } catch (TableNotExistException e) {
      throw new CatalogException(
          String.format(
              "Table '%s.%s' was found in Gravitino but is absent from the underlying Paimon "
                  + "catalog '%s'. The two metadata stores may be out of sync.",
              tablePath.getDatabaseName(), tablePath.getObjectName(), catalogName()),
          e);
    }
  }

  /**
   * Invalidates the Paimon native catalog cache for the given table.
   *
   * <p>When Paimon is initialised with a {@code CachingCatalog} (the default in production), table
   * and partition metadata is held in an in-memory cache. After DDL operations routed through
   * Gravitino (drop / rename / alter), the stale cache entry must be evicted so that the next
   * {@code getTable()} call picks up fresh metadata from the Hive Metastore or filesystem.
   *
   * <p>This implementation casts {@link #paimonCatalog} to {@link FlinkCatalog} and delegates to
   * {@code FlinkCatalog.catalog().invalidateTable(Identifier)}, which forwards to {@link
   * org.apache.paimon.catalog.CachingCatalog#invalidateTable} when caching is enabled. The call is
   * a no-op when the underlying catalog does not cache (e.g. in tests or filesystem mode).
   */
  @Override
  protected void invalidateNativeTableCache(ObjectPath tablePath) {
    AbstractCatalog nativeCatalog = realCatalog();
    if (nativeCatalog instanceof FlinkCatalog) {
      Identifier identifier =
          Identifier.create(tablePath.getDatabaseName(), tablePath.getObjectName());
      ((FlinkCatalog) nativeCatalog).catalog().invalidateTable(identifier);
    }
  }
}
