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

package org.apache.gravitino.spark.connector.iceberg;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergPropertiesUtils;
import org.apache.gravitino.credential.ADLSTokenCredential;
import org.apache.gravitino.credential.AwsIrsaCredential;
import org.apache.gravitino.credential.AwsSecretKeyCredential;
import org.apache.gravitino.credential.AzureAccountKeyCredential;
import org.apache.gravitino.credential.COSSecretKeyCredential;
import org.apache.gravitino.credential.COSTokenCredential;
import org.apache.gravitino.credential.CredentialConstants;
import org.apache.gravitino.credential.CredentialPropertyUtils;
import org.apache.gravitino.credential.DlfSecretKeyCredential;
import org.apache.gravitino.credential.GCSTokenCredential;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.credential.OSSSecretKeyCredential;
import org.apache.gravitino.credential.OSSTokenCredential;
import org.apache.gravitino.credential.S3SecretKeyCredential;
import org.apache.gravitino.credential.S3TokenCredential;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.gravitino.spark.connector.PropertiesConverter;
import org.apache.gravitino.spark.connector.SparkTransformConverter;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.gravitino.spark.connector.catalog.BaseCatalog;
import org.apache.gravitino.spark.connector.catalog.GravitinoCatalogManager;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.spark.SparkCatalog;
import org.apache.iceberg.spark.source.HasIcebergCatalog;
import org.apache.iceberg.spark.source.SparkTable;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchFunctionException;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.FunctionCatalog;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * The GravitinoIcebergCatalog class extends the BaseCatalog to integrate with the Apache Iceberg
 * table format, providing specialized support for Iceberg-specific functionalities within Apache
 * Spark's ecosystem. This implementation can further adapt to specific interfaces such as
 * StagingTableCatalog and FunctionCatalog, allowing for advanced operations like table staging and
 * function management tailored to the needs of Iceberg tables.
 *
 * <p>{@code ProcedureCatalog} is not declared here. Spark 4 moved the procedure API out of
 * Iceberg's package into its own and changed the {@code loadProcedure} return type, so each version
 * module declares it against its own Spark API and reuses {@link #isSystemNamespace(String[])} for
 * the shared namespace check.
 */
public class GravitinoIcebergCatalog extends BaseCatalog
    implements FunctionCatalog, HasIcebergCatalog {

  @Override
  protected TableCatalog createAndInitSparkCatalog(
      String name, CaseInsensitiveStringMap options, Map<String, String> properties) {
    String catalogBackendName = IcebergPropertiesUtils.getCatalogBackendName(properties);
    Map<String, String> all =
        buildSparkCatalogProperties(
            name,
            options,
            properties,
            SparkSession.active().sparkContext().conf(),
            () -> GravitinoCatalogManager.get().getIcebergRestUri());
    TableCatalog icebergCatalog = new SparkCatalog();
    icebergCatalog.initialize(catalogBackendName, new CaseInsensitiveStringMap(all));
    return icebergCatalog;
  }

  Map<String, String> buildSparkCatalogProperties(
      String name,
      CaseInsensitiveStringMap options,
      Map<String, String> properties,
      SparkConf sparkConf,
      Supplier<Optional<String>> endpointDiscovery) {
    Optional<String> icebergRestUri =
        resolveIcebergRestUri(properties, key -> sparkConf.get(key, null), endpointDiscovery);
    if (icebergRestUri.isPresent()) {
      // The routed client only talks to the Iceberg REST server, so the backend JDBC driver is
      // not needed on the Spark classpath.
      return buildAutoRoutedIcebergRestProperties(
          name, options, properties, icebergRestUri.get(), sparkConf);
    }

    String jdbcDriver = properties.get(IcebergConstants.GRAVITINO_JDBC_DRIVER);
    if (StringUtils.isNotBlank(jdbcDriver)) {
      // If `spark.sql.hive.metastore.jars` is set, Spark will use an isolated client class loader
      // to load JDBC drivers, which makes Iceberg could not find corresponding JDBC driver.
      try {
        Class.forName(jdbcDriver);
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
    Map<String, String> all =
        getPropertiesConverter().toSparkCatalogProperties(options, properties);
    CredentialPropertyUtils.applyIcebergCredentials(
        CredentialPropertyUtils.getCredentials(gravitinoCatalog()), all);
    return all;
  }

  /**
   * Resolves the Iceberg REST server endpoint to route this catalog through, if any. Only hive/jdbc
   * backed catalogs are eligible; a catalog already configured with {@code catalog-backend=rest} or
   * {@code custom} is left untouched, and so is a catalog with no {@code catalog-backend} property
   * at all.
   *
   * <p>An eligible catalog whose warehouse has a native Iceberg FileIO (s3/gs/abfs-family schemes)
   * requires a provider for the warehouse storage: routing replaces any static storage credentials
   * for that FileIO with vended ones, so such a catalog would silently lose storage access once
   * routed. A warehouse scheme with no native FileIO (e.g. {@code hdfs://}, {@code file://})
   * carries no such risk and is unaffected.
   */
  static Optional<String> resolveIcebergRestUri(
      Map<String, String> properties,
      UnaryOperator<String> sessionConfig,
      Supplier<Optional<String>> endpointDiscovery) {
    String backend = properties.get(IcebergConstants.CATALOG_BACKEND);
    if (backend == null) {
      return Optional.empty();
    }
    String normalizedBackend = backend.toLowerCase(Locale.ROOT);
    boolean eligible =
        IcebergPropertiesConstants.GRAVITINO_ICEBERG_CATALOG_BACKEND_HIVE.equals(normalizedBackend)
            || IcebergPropertiesConstants.GRAVITINO_ICEBERG_CATALOG_BACKEND_JDBC.equals(
                normalizedBackend);
    if (!eligible) {
      return Optional.empty();
    }

    String routingEnabled =
        sessionConfig.apply(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED);
    if (StringUtils.isNotBlank(routingEnabled)
        && !"true".equalsIgnoreCase(routingEnabled)
        && !"false".equalsIgnoreCase(routingEnabled)) {
      throw new IllegalArgumentException(
          GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED
              + " must be true or false, but was: "
              + routingEnabled);
    }
    if ("false".equalsIgnoreCase(routingEnabled)) {
      return Optional.empty();
    }

    String fileIo =
        IcebergPropertiesConverter.deriveFileIoImpl(properties.get(IcebergConstants.WAREHOUSE));
    String providers =
        StringUtils.defaultString(properties.get(CredentialConstants.CREDENTIAL_PROVIDERS));
    if (fileIo != null
        && Stream.of(providers.split(","))
            .map(String::trim)
            .filter(StringUtils::isNotEmpty)
            .noneMatch(provider -> supportsFileIo(provider, fileIo))) {
      throw new IllegalStateException(
          "No credential-providers configured for the warehouse FileIO "
              + fileIo
              + ". Configure a storage credential provider for the warehouse, or set "
              + GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED
              + "=false to use legacy Hive/JDBC backend translation.");
    }

    String manualUri = sessionConfig.apply(GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_URI);
    if (StringUtils.isNotBlank(manualUri)) {
      return Optional.of(manualUri);
    }

    Optional<String> discoveredUri;
    try {
      discoveredUri = endpointDiscovery.get();
    } catch (RuntimeException e) {
      // endpointDiscovery can throw for reasons other than connectivity (e.g. a bug in client
      // bootstrapping), so the exception's own type is included rather than assuming it is
      // always a reachability/config problem.
      throw new IllegalStateException(
          "Failed to discover the Iceberg REST endpoint ("
              + e.getClass().getSimpleName()
              + "). Configure "
              + GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_URI
              + ", use a Gravitino server that supports /api/system/iceberg-rest, or set "
              + GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED
              + "=false to use legacy Hive/JDBC backend translation.",
          e);
    }
    if (!discoveredUri.isPresent()) {
      throw new IllegalStateException(
          "No Iceberg REST endpoint is available. Configure "
              + GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_URI
              + ", use a Gravitino server that supports /api/system/iceberg-rest, or set "
              + GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_ROUTING_ENABLED
              + "=false to use legacy Hive/JDBC backend translation.");
    }
    return discoveredUri;
  }

  private Map<String, String> buildAutoRoutedIcebergRestProperties(
      String gravitinoCatalogName,
      CaseInsensitiveStringMap options,
      Map<String, String> properties,
      String restUri,
      SparkConf sparkConf) {
    IcebergPropertiesConverter converter = (IcebergPropertiesConverter) getPropertiesConverter();
    Map<String, String> all =
        new HashMap<>(
            converter.buildIcebergRestProperties(
                gravitinoCatalogName,
                restUri,
                properties,
                getAutoRoutedIcebergRestClientConfig(sparkConf)));
    if (options != null) {
      all.putAll(options);
      // options can re-introduce a reserved routing key (e.g. a Spark-level `uri`/`prefix`
      // catalog option); re-derive them so options can never redirect a routed catalog.
      converter.reapplyReservedRestProperties(gravitinoCatalogName, restUri, all);
    }
    return all;
  }

  static Map<String, String> getAutoRoutedIcebergRestClientConfig(SparkConf sparkConf) {
    Map<String, String> explicitRestConfig =
        Stream.of(
                sparkConf.getAllWithPrefix(
                    GravitinoSparkConfig.GRAVITINO_ICEBERG_REST_CONFIG_PREFIX))
            .collect(Collectors.toMap(t -> t._1, t -> t._2, (oldVal, newVal) -> newVal));
    return IcebergRestOAuthConfig.resolve(sparkConf, explicitRestConfig);
  }

  @Override
  protected org.apache.spark.sql.connector.catalog.Table createSparkTable(
      Identifier identifier,
      Table gravitinoTable,
      org.apache.spark.sql.connector.catalog.Table sparkTable,
      TableCatalog sparkIcebergCatalog,
      PropertiesConverter propertiesConverter,
      SparkTransformConverter sparkTransformConverter,
      SparkTypeConverter sparkTypeConverter) {
    return new SparkIcebergTable(
        identifier,
        gravitinoTable,
        (SparkTable) sparkTable,
        (SparkCatalog) sparkIcebergCatalog,
        propertiesConverter,
        sparkTransformConverter,
        sparkTypeConverter);
  }

  @Override
  protected PropertiesConverter getPropertiesConverter() {
    return IcebergPropertiesConverter.getInstance();
  }

  @Override
  protected SparkTransformConverter getSparkTransformConverter() {
    return new SparkTransformConverter(true);
  }

  @Override
  public Identifier[] listFunctions(String[] namespace) throws NoSuchNamespaceException {
    return isIcebergFunctionNamespace(namespace)
        ? ((SparkCatalog) sparkCatalog).listFunctions(namespace)
        : super.listFunctions(namespace);
  }

  @Override
  public UnboundFunction loadFunction(Identifier ident) throws NoSuchFunctionException {
    return isIcebergFunctionNamespace(ident.namespace())
        ? ((SparkCatalog) sparkCatalog).loadFunction(ident)
        : super.loadFunction(ident);
  }

  @Override
  public Catalog icebergCatalog() {
    return ((SparkCatalog) sparkCatalog).icebergCatalog();
  }

  @Override
  public org.apache.spark.sql.connector.catalog.Table loadTable(Identifier ident, String version)
      throws NoSuchTableException {
    try {
      org.apache.gravitino.rel.Table gravitinoTable = loadGravitinoTable(ident);
      org.apache.spark.sql.connector.catalog.Table sparkTable = loadSparkTable(ident, version);
      // Will create a catalog specific table
      return createSparkTable(
          ident,
          gravitinoTable,
          sparkTable,
          sparkCatalog,
          propertiesConverter,
          sparkTransformConverter,
          getSparkTypeConverter());
    } catch (org.apache.gravitino.exceptions.NoSuchTableException e) {
      throw new NoSuchTableException(ident);
    }
  }

  @Override
  public org.apache.spark.sql.connector.catalog.Table loadTable(Identifier ident, long timestamp)
      throws NoSuchTableException {
    try {
      org.apache.gravitino.rel.Table gravitinoTable = loadGravitinoTable(ident);
      org.apache.spark.sql.connector.catalog.Table sparkTable = loadSparkTable(ident, timestamp);
      // Will create a catalog specific table
      return createSparkTable(
          ident,
          gravitinoTable,
          sparkTable,
          sparkCatalog,
          propertiesConverter,
          sparkTransformConverter,
          getSparkTypeConverter());
    } catch (org.apache.gravitino.exceptions.NoSuchTableException e) {
      throw new NoSuchTableException(ident);
    }
  }

  private boolean isIcebergFunctionNamespace(String[] namespace) {
    try {
      return namespace.length == 0 || isSystemNamespace(namespace);
    } catch (IllegalAccessException
        | InvocationTargetException
        | NoSuchMethodException
        | ClassNotFoundException e) {
      throw new RuntimeException("Failed to check Iceberg function namespace", e);
    }
  }

  /**
   * Checks whether the namespace is the Iceberg system namespace, reflectively delegating to
   * Iceberg's {@code BaseCatalog#isSystemNamespace}. Exposed to the per-Spark-version subclasses so
   * their {@code loadProcedure} override can reuse it.
   *
   * @param namespace the namespace to check
   * @return true if it is the Iceberg system namespace
   * @throws NoSuchMethodException if the reflective lookup fails
   * @throws InvocationTargetException if the reflective call fails
   * @throws IllegalAccessException if the reflective call is not permitted
   * @throws ClassNotFoundException if Iceberg's BaseCatalog is not on the classpath
   */
  protected boolean isSystemNamespace(String[] namespace)
      throws NoSuchMethodException,
          InvocationTargetException,
          IllegalAccessException,
          ClassNotFoundException {
    Class<?> baseCatalog = Class.forName("org.apache.iceberg.spark.BaseCatalog");
    Method isSystemNamespace = baseCatalog.getDeclaredMethod("isSystemNamespace", String[].class);
    isSystemNamespace.setAccessible(true);
    return (Boolean) isSystemNamespace.invoke(baseCatalog, (Object) namespace);
  }

  private org.apache.spark.sql.connector.catalog.Table loadSparkTable(
      Identifier ident, String version) {
    try {
      return sparkCatalog.loadTable(ident, version);
    } catch (NoSuchTableException e) {
      throw new RuntimeException(
          String.format(
              "Failed to load the real sparkTable: %s",
              String.join(".", getDatabase(ident), ident.name())),
          e);
    }
  }

  private org.apache.spark.sql.connector.catalog.Table loadSparkTable(
      Identifier ident, long timestamp) {
    try {
      return sparkCatalog.loadTable(ident, timestamp);
    } catch (NoSuchTableException e) {
      throw new RuntimeException(
          String.format(
              "Failed to load the real sparkTable: %s",
              String.join(".", getDatabase(ident), ident.name())),
          e);
    }
  }

  private static boolean supportsFileIo(String provider, String fileIo) {
    switch (provider.toLowerCase(Locale.ROOT)) {
      case S3TokenCredential.S3_TOKEN_CREDENTIAL_TYPE:
      case S3SecretKeyCredential.S3_SECRET_KEY_CREDENTIAL_TYPE:
      case AwsIrsaCredential.AWS_IRSA_CREDENTIAL_TYPE:
        return IcebergPropertiesConstants.ICEBERG_S3_FILE_IO_IMPL.equals(fileIo);
      case GCSTokenCredential.GCS_TOKEN_CREDENTIAL_TYPE:
        return IcebergPropertiesConstants.ICEBERG_GCS_FILE_IO_IMPL.equals(fileIo);
      case ADLSTokenCredential.ADLS_TOKEN_CREDENTIAL_TYPE:
      case AzureAccountKeyCredential.AZURE_ACCOUNT_KEY_CREDENTIAL_TYPE:
        return IcebergPropertiesConstants.ICEBERG_ADLS_FILE_IO_IMPL.equals(fileIo);
      case OSSTokenCredential.OSS_TOKEN_CREDENTIAL_TYPE:
      case OSSSecretKeyCredential.OSS_SECRET_KEY_CREDENTIAL_TYPE:
        return IcebergPropertiesConstants.ICEBERG_OSS_FILE_IO_IMPL.equals(fileIo);
      case JdbcCredential.JDBC_CREDENTIAL_TYPE:
      case AwsSecretKeyCredential.AWS_SECRET_KEY_CREDENTIAL_TYPE:
      case DlfSecretKeyCredential.DLF_SECRET_KEY_CREDENTIAL_TYPE:
      case COSTokenCredential.COS_TOKEN_CREDENTIAL_TYPE:
      case COSSecretKeyCredential.COS_SECRET_KEY_CREDENTIAL_TYPE:
        return false;
      default:
        // Custom providers are installed on the REST server. Only it can check their schemes.
        return true;
    }
  }
}
