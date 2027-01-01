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

package org.apache.gravitino.spark.connector.paimon;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConstants;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonPropertiesUtils;
import org.apache.gravitino.credential.CredentialPropertyUtils;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.distributions.Strategy;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.spark.connector.ConnectorConstants;
import org.apache.gravitino.spark.connector.PropertiesConverter;
import org.apache.gravitino.spark.connector.SparkTransformConverter;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.gravitino.spark.connector.catalog.BaseCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.spark.SparkCatalog;
import org.apache.paimon.spark.SparkProcedures;
import org.apache.paimon.spark.SparkTable;
import org.apache.paimon.spark.SparkUtils;
import org.apache.paimon.spark.analysis.NoSuchProcedureException;
import org.apache.paimon.spark.catalog.ProcedureCatalog;
import org.apache.paimon.spark.catalog.WithPaimonCatalog;
import org.apache.paimon.spark.procedure.Procedure;
import org.apache.paimon.spark.procedure.ProcedureBuilder;
import org.apache.paimon.spark.procedure.ProcedureParameter;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.expressions.BucketTransform;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.IdentityTransform;
import org.apache.spark.sql.connector.expressions.SortedBucketTransform;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

public class GravitinoPaimonCatalog extends BaseCatalog
    implements ProcedureCatalog, WithPaimonCatalog {

  private static final String PRIMARY_KEY_INDEX_NAME = "PAIMON_PRIMARY_KEY_INDEX";

  private static final Set<String> SINGLE_TABLE_WRITE_PROCEDURES =
      ImmutableSet.of("compact", "remove_orphan_files");

  // Whether the Paimon catalog uses the Hive backend, the only Paimon backend that can create
  // format tables.
  private boolean hiveBackend;

  /**
   * Creates Paimon table metadata with structured primary keys and bucket distribution.
   *
   * <p>With the Hive backend, a CREATE TABLE with a file format provider (USING csv, parquet, ...)
   * creates a Paimon format table, as it does in Paimon's own SparkCatalog. Other backends cannot
   * create format tables and keep creating Paimon tables.
   *
   * @param ident the Spark table identifier
   * @param schema the Spark table schema
   * @param transforms the requested partition and bucket transforms
   * @param sparkProperties the requested Paimon table properties
   * @return the created Gravitino table
   */
  @Override
  protected org.apache.gravitino.rel.Table createGravitinoTable(
      Identifier ident,
      StructType schema,
      Transform[] transforms,
      Map<String, String> sparkProperties)
      throws NoSuchSchemaException, TableAlreadyExistsException {
    Map<String, String> properties = sparkProperties;
    if (hiveBackend && sparkProperties != null) {
      properties =
          PaimonPropertiesConverter.getInstance().toHiveBackendTableProperties(sparkProperties);
    }
    List<Transform> partitions = new ArrayList<>();
    BucketTransform bucketTransform = null;
    if (transforms != null) {
      for (Transform transform : transforms) {
        if (transform instanceof SortedBucketTransform) {
          throw new UnsupportedOperationException("Paimon does not support SORTED BY.");
        }
        if (transform instanceof BucketTransform) {
          Preconditions.checkArgument(
              bucketTransform == null, "Paimon only supports one bucket transform.");
          bucketTransform = (BucketTransform) transform;
          continue;
        }
        if (!(transform instanceof IdentityTransform)) {
          throw new UnsupportedOperationException(
              "Paimon only supports identity partition transforms.");
        }
        String[] fields = ((IdentityTransform) transform).reference().fieldNames();
        Preconditions.checkArgument(
            fields.length == 1, "Paimon partitions must reference top-level columns.");
        String column = resolveColumns("partition", fields, schema)[0];
        partitions.add(Expressions.identity("`" + column.replace("`", "``") + "`"));
      }
    }

    if (!properties.containsKey(PaimonConstants.PRIMARY_KEY)
        && !properties.containsKey(PaimonConstants.BUCKET_NUM)
        && !properties.containsKey(PaimonConstants.BUCKET_KEY)
        && bucketTransform == null) {
      return super.createGravitinoTable(
          ident, schema, partitions.toArray(new Transform[0]), properties);
    }

    String[] primaryKeys =
        properties.containsKey(PaimonConstants.PRIMARY_KEY)
            ? parseColumns(PaimonConstants.PRIMARY_KEY, properties, schema)
            : new String[0];
    Index[] indexes =
        primaryKeys.length == 0
            ? Indexes.EMPTY_INDEXES
            : new Index[] {
              Indexes.primary(
                  PRIMARY_KEY_INDEX_NAME,
                  Arrays.stream(primaryKeys)
                      .map(key -> new String[] {key})
                      .toArray(String[][]::new))
            };
    Set<String> primaryKeyColumns = new HashSet<>(Arrays.asList(primaryKeys));
    Distribution distribution = toDistribution(properties, schema, bucketTransform);
    Map<String, String> tableProperties =
        propertiesConverter.toGravitinoTableProperties(properties);
    SparkTypeConverter typeConverter = getSparkTypeConverter(tableProperties);
    Column[] columns =
        Arrays.stream(schema.fields())
            .map(
                field ->
                    primaryKeyColumns.contains(field.name())
                        ? new StructField(field.name(), field.dataType(), false, field.metadata())
                        : field)
            .map(field -> createGravitinoColumn(field, typeConverter))
            .toArray(Column[]::new);
    tableProperties.remove(PaimonConstants.PRIMARY_KEY);
    tableProperties.remove(PaimonConstants.BUCKET_NUM);
    tableProperties.remove(PaimonConstants.BUCKET_KEY);
    String comment = tableProperties.remove(ConnectorConstants.COMMENT);

    return gravitinoCatalog()
        .asTableCatalog()
        .createTable(
            NameIdentifier.of(getDatabase(ident), ident.name()),
            columns,
            comment,
            tableProperties,
            sparkTransformConverter.toGravitinoPartitionings(partitions.toArray(new Transform[0])),
            distribution,
            new SortOrder[0],
            indexes);
  }

  @Override
  protected TableCatalog createAndInitSparkCatalog(
      String name, CaseInsensitiveStringMap options, Map<String, String> properties) {
    this.hiveBackend =
        PaimonPropertiesConstants.PAIMON_CATALOG_BACKEND_HIVE.equalsIgnoreCase(
            properties.get(PaimonPropertiesConstants.GRAVITINO_PAIMON_CATALOG_BACKEND));
    String catalogBackendName = PaimonPropertiesUtils.getCatalogBackendName(properties);
    TableCatalog paimonCatalog = new SparkCatalog();
    Map<String, String> all =
        getPropertiesConverter().toSparkCatalogProperties(options, properties);
    CredentialPropertyUtils.applyPaimonCredentials(
        CredentialPropertyUtils.getCredentials(gravitinoCatalog()), all);
    paimonCatalog.initialize(catalogBackendName, new CaseInsensitiveStringMap(all));
    return paimonCatalog;
  }

  @Override
  protected Table createSparkTable(
      Identifier identifier,
      org.apache.gravitino.rel.Table gravitinoTable,
      Table sparkTable,
      TableCatalog sparkCatalog,
      PropertiesConverter propertiesConverter,
      SparkTransformConverter sparkTransformConverter,
      SparkTypeConverter sparkTypeConverter) {
    // Paimon's SparkCatalog returns a SparkTable only for Paimon file store tables. Other table
    // types, such as format tables backed by a metastore (CSV, JSON, ORC, Parquet or text files
    // registered in Hive), come back as a different Spark table (a FileTable or, in newer Paimon
    // versions, a PaimonFormatTable). Their schema and partitions are already resolved by Paimon
    // and they read and write through their own code path, so return them as they are instead of
    // failing with a ClassCastException.
    if (!(sparkTable instanceof SparkTable)) {
      return sparkTable;
    }
    return new SparkPaimonTable(
        identifier,
        gravitinoTable,
        (SparkTable) sparkTable,
        propertiesConverter,
        sparkTransformConverter,
        sparkTypeConverter);
  }

  @Override
  protected PropertiesConverter getPropertiesConverter() {
    return PaimonPropertiesConverter.getInstance();
  }

  @Override
  protected SparkTransformConverter getSparkTransformConverter() {
    return new SparkTransformConverter(true);
  }

  /**
   * Drops a Paimon table by delegating to Gravitino's {@code purgeTable} instead of {@code
   * dropTable}.
   *
   * <p>Paimon's {@code dropTable} removes both table metadata and data while skipping the trash,
   * which matches Gravitino's {@code purgeTable} semantics. Consequently, Gravitino's Paimon
   * catalog rejects {@code dropTable} with {@link UnsupportedOperationException} and requires
   * {@code purgeTable} to remove a table.
   *
   * @param ident the Spark table identifier
   * @return {@code true} if the table existed and was purged, {@code false} otherwise
   */
  @Override
  public boolean dropTable(Identifier ident) {
    sparkCatalog.invalidateTable(ident);
    return gravitinoCatalog()
        .asTableCatalog()
        .purgeTable(NameIdentifier.of(getDatabase(ident), ident.name()));
  }

  /**
   * Exposes the underlying Paimon catalog used by the {@code remove_orphan_files} procedure.
   *
   * @return the underlying Paimon catalog
   */
  @Override
  public Catalog paimonCatalog() {
    return ((WithPaimonCatalog) sparkCatalog).paimonCatalog();
  }

  /**
   * The name of the underlying Paimon catalog. Newer Paimon versions declare this method in {@link
   * WithPaimonCatalog} and use it when building Paimon identifiers; it is the catalog name the
   * underlying Paimon catalog was initialized with.
   */
  public String paimonCatalogName() {
    return sparkCatalog.name();
  }

  /**
   * Loads a Paimon procedure whose table can be checked against Gravitino write permissions.
   *
   * @param identifier the procedure identifier in the system namespace
   * @return a procedure that authorizes the target table before executing
   * @throws NoSuchProcedureException if the procedure does not exist
   */
  @Override
  public Procedure loadProcedure(Identifier identifier) throws NoSuchProcedureException {
    if (identifier.namespace().length != 1
        || !Catalog.SYSTEM_DATABASE_NAME.equals(identifier.namespace()[0])) {
      throw new NoSuchProcedureException(identifier);
    }
    String name = identifier.name().toLowerCase(Locale.ROOT);
    ProcedureBuilder builder = SparkProcedures.newBuilder(name);
    if (builder == null) {
      throw new NoSuchProcedureException(identifier);
    }
    if (!SINGLE_TABLE_WRITE_PROCEDURES.contains(name)) {
      throw new UnsupportedOperationException(
          "Gravitino does not support authorization for Paimon procedure " + name);
    }
    // Paimon validates the catalog's identity when it resolves the procedure's target.
    Procedure procedure = builder.withTableCatalog(this).build();
    ProcedureParameter[] parameters = procedure.parameters();
    Preconditions.checkState(
        parameters.length > 0
            && "table".equals(parameters[0].name())
            && parameters[0].required()
            && DataTypes.StringType.equals(parameters[0].dataType()),
        "Paimon procedure %s must have a required table parameter first",
        name);
    return new Procedure() {
      @Override
      public ProcedureParameter[] parameters() {
        return parameters;
      }

      @Override
      public StructType outputType() {
        return procedure.outputType();
      }

      @Override
      public InternalRow[] call(InternalRow arguments) {
        Preconditions.checkArgument(!arguments.isNullAt(0), "A Paimon procedure requires a table");
        authorizeProcedureTable(name, arguments.getString(0));
        return procedure.call(arguments);
      }

      @Override
      public String description() {
        return procedure.description();
      }
    };
  }

  private void authorizeProcedureTable(String procedure, String table) {
    Preconditions.checkArgument(
        !table.endsWith(".*"), "A Gravitino Paimon procedure requires a single table");
    SparkUtils.CatalogAndIdentifier target =
        SparkUtils.catalogAndIdentifier("table", SparkSession.active(), table, this);
    Identifier ident = target.identifier();
    Preconditions.checkArgument(
        target.catalog() == this && !"*".equals(ident.name()),
        "A Gravitino Paimon procedure requires a single table in catalog %s",
        name());
    String database = getDatabase(ident);
    if ("remove_orphan_files".equals(procedure)) {
      // This procedure also resolves the Spark identifier through Paimon's native catalog.
      org.apache.paimon.catalog.Identifier nativeTable =
          org.apache.paimon.catalog.Identifier.fromString(ident.toString());
      Preconditions.checkArgument(
          database.equals(nativeTable.getDatabaseName())
              && ident.name().equals(nativeTable.getObjectName()),
          "Paimon cleanup must resolve the same table as Gravitino authorization");
    }
    gravitinoCatalog()
        .asTableCatalog()
        .loadTable(
            NameIdentifier.of(database, ident.name()),
            ImmutableSet.of(Privilege.Name.MODIFY_TABLE));
  }

  private static String[] parseColumns(
      String option, Map<String, String> properties, StructType schema) {
    String value = properties.get(option);
    Preconditions.checkArgument(StringUtils.isNotBlank(value), "%s must not be empty.", option);
    String[] columns = Arrays.stream(value.split(",", -1)).map(String::trim).toArray(String[]::new);
    return resolveColumns(option, columns, schema);
  }

  private static String[] resolveColumns(String option, String[] columns, StructType schema) {
    boolean caseSensitive = SQLConf.get().caseSensitiveAnalysis();
    return Arrays.stream(columns)
        .map(
            column -> {
              Preconditions.checkArgument(
                  !column.isEmpty(), "%s must contain non-empty, top-level column names.", option);
              String[] matches =
                  Arrays.stream(schema.fieldNames())
                      .filter(
                          name ->
                              caseSensitive ? name.equals(column) : name.equalsIgnoreCase(column))
                      .toArray(String[]::new);
              Preconditions.checkArgument(
                  matches.length > 0, "Column %s in %s does not exist.", column, option);
              Preconditions.checkArgument(
                  matches.length == 1, "Column %s in %s is ambiguous.", column, option);
              return matches[0];
            })
        .toArray(String[]::new);
  }

  private static Distribution toDistribution(
      Map<String, String> properties,
      StructType schema,
      @Nullable BucketTransform bucketTransform) {
    boolean hasBucket = properties.containsKey(PaimonConstants.BUCKET_NUM);
    boolean hasBucketKey = properties.containsKey(PaimonConstants.BUCKET_KEY);
    if (!hasBucket && !hasBucketKey && bucketTransform == null) {
      return Distributions.NONE;
    }

    String[] bucketKeys =
        hasBucketKey ? parseColumns(PaimonConstants.BUCKET_KEY, properties, schema) : new String[0];
    int buckets = Distributions.AUTO;
    if (hasBucket) {
      String value = properties.get(PaimonConstants.BUCKET_NUM);
      Preconditions.checkArgument(StringUtils.isNotBlank(value), "bucket must not be empty.");
      try {
        buckets = Integer.parseInt(value.trim());
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException("Paimon bucket must be a valid integer: " + value, e);
      }
    }
    if (bucketTransform != null) {
      int clusteredBuckets = (Integer) bucketTransform.numBuckets().value();
      Preconditions.checkArgument(
          clusteredBuckets > 0, "CLUSTERED BY requires a positive bucket number.");
      Preconditions.checkArgument(
          !hasBucket || buckets == clusteredBuckets,
          "CLUSTERED BY conflicts with the Paimon bucket property.");
      String[] clusteredColumns =
          Arrays.stream(bucketTransform.references())
              .map(
                  reference -> {
                    String[] fields = reference.fieldNames();
                    Preconditions.checkArgument(
                        fields.length == 1, "Paimon bucket keys must reference top-level columns.");
                    return fields[0];
                  })
              .toArray(String[]::new);
      Preconditions.checkArgument(
          clusteredColumns.length > 0, "CLUSTERED BY requires bucket keys.");
      String[] clusteredKeys = resolveColumns(PaimonConstants.BUCKET_KEY, clusteredColumns, schema);
      Preconditions.checkArgument(
          !hasBucketKey || Arrays.equals(bucketKeys, clusteredKeys),
          "CLUSTERED BY conflicts with the Paimon bucket-key property.");
      buckets = clusteredBuckets;
      bucketKeys = clusteredKeys;
    }
    Expression[] expressions =
        Arrays.stream(bucketKeys).map(NamedReference::field).toArray(Expression[]::new);
    return buckets == Distributions.AUTO
        ? Distributions.auto(Strategy.HASH, expressions)
        : Distributions.hash(buckets, expressions);
  }
}
