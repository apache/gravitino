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
package org.apache.gravitino.trino.connector.catalog.hive;

import com.google.common.collect.ImmutableSet;
import io.trino.spi.StandardErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.MapType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.gravitino.catalog.hive.StorageFormat;
import org.apache.gravitino.catalog.hive.TableType;
import org.apache.gravitino.catalog.property.PropertyConverter;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.distributions.Strategy;
import org.apache.gravitino.rel.expressions.sorts.SortDirection;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.sorts.SortOrders;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.trino.connector.GravitinoErrorCode;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadataAdapter;
import org.apache.gravitino.trino.connector.catalog.hive.SortingColumn.Order;
import org.apache.gravitino.trino.connector.metadata.GravitinoColumn;
import org.apache.gravitino.trino.connector.metadata.GravitinoTable;
import org.apache.gravitino.trino.connector.util.ColumnComments;
import org.apache.gravitino.trino.connector.util.GeneralDataTypeTransformer;

/** Transforming Apache Gravitino Hive metadata to Trino. */
public class HiveMetadataAdapter extends CatalogConnectorMetadataAdapter {

  private final PropertyConverter tableConverter;
  private final PropertyConverter schemaConverter;

  private static final Set<String> HIVE_PROPERTIES_TO_REMOVE =
      ImmutableSet.of(
          HivePropertyMeta.HIVE_PARTITION_KEY,
          HivePropertyMeta.HIVE_BUCKET_KEY,
          HivePropertyMeta.HIVE_BUCKET_COUNT_KEY,
          HivePropertyMeta.HIVE_SORT_ORDER_KEY);

  /**
   * Constructs a new HiveMetadataAdapter.
   *
   * @param schemaProperties the schema properties metadata
   * @param tableProperties the table properties metadata
   * @param columnProperties the column properties metadata
   */
  public HiveMetadataAdapter(
      List<PropertyMetadata<?>> schemaProperties,
      List<PropertyMetadata<?>> tableProperties,
      List<PropertyMetadata<?>> columnProperties) {
    this(schemaProperties, tableProperties, columnProperties, new HiveDataTypeTransformer());
  }

  /**
   * Constructs a new HiveMetadataAdapter with a custom data type transformer.
   *
   * @param schemaProperties the schema properties metadata
   * @param tableProperties the table properties metadata
   * @param columnProperties the column properties metadata
   * @param dataTypeTransformer the data type transformer to use
   */
  public HiveMetadataAdapter(
      List<PropertyMetadata<?>> schemaProperties,
      List<PropertyMetadata<?>> tableProperties,
      List<PropertyMetadata<?>> columnProperties,
      GeneralDataTypeTransformer dataTypeTransformer) {
    super(schemaProperties, tableProperties, columnProperties, dataTypeTransformer);
    this.tableConverter = new HiveTablePropertyConverter();
    this.schemaConverter = new HiveSchemaPropertyConverter();
  }

  @Override
  public Map<String, Object> toTrinoTableProperties(Map<String, String> properties) {
    Map<String, String> objectMap = tableConverter.gravitinoToEngineProperties(properties);
    return super.toTrinoTableProperties(objectMap);
  }

  @Override
  public Map<String, Object> toTrinoSchemaProperties(Map<String, String> properties) {
    Map<String, String> objectMap = schemaConverter.gravitinoToEngineProperties(properties);
    return super.toTrinoSchemaProperties(objectMap);
  }

  @Override
  public Map<String, String> toGravitinoTableProperties(Map<String, Object> properties) {
    Map<String, Object> stringMap = tableConverter.engineToGravitinoProperties(properties);
    return super.toGravitinoTableProperties(stringMap);
  }

  @Override
  public Map<String, String> toGravitinoSchemaProperties(Map<String, Object> properties) {
    Map<String, Object> stringMap = schemaConverter.engineToGravitinoProperties(properties);
    return super.toGravitinoSchemaProperties(stringMap);
  }

  @Override
  public boolean canDropFailedNewTable(ConnectorTableMetadata tableMetadata) {
    // Dropping a managed table deletes its directory, which HMS reuses if it already exists.
    Object tableType = tableMetadata.getProperties().get(HivePropertyMeta.HIVE_TABLE_TYPE);
    return tableType != null
        && TableType.EXTERNAL_TABLE.name().equalsIgnoreCase(tableType.toString());
  }

  @Override
  public GravitinoTable createTable(ConnectorTableMetadata tableMetadata) {
    String tableName = tableMetadata.getTableSchema().getTable().getTableName();
    String schemaName = tableMetadata.getTableSchema().getTable().getSchemaName();
    String comment = tableMetadata.getComment().orElse("");

    Map<String, Object> propertyMap = tableMetadata.getProperties();
    List<String> partitionColumns =
        propertyMap.containsKey(HivePropertyMeta.HIVE_PARTITION_KEY)
            ? (List<String>) propertyMap.get(HivePropertyMeta.HIVE_PARTITION_KEY)
            : Collections.emptyList();
    List<String> bucketColumns =
        propertyMap.containsKey(HivePropertyMeta.HIVE_BUCKET_KEY)
            ? (List<String>) propertyMap.get(HivePropertyMeta.HIVE_BUCKET_KEY)
            : Collections.emptyList();
    int bucketCount =
        propertyMap.containsKey(HivePropertyMeta.HIVE_BUCKET_COUNT_KEY)
            ? (int) propertyMap.get(HivePropertyMeta.HIVE_BUCKET_COUNT_KEY)
            : 0;
    List<SortingColumn> sortColumns =
        propertyMap.containsKey(HivePropertyMeta.HIVE_SORT_ORDER_KEY)
            ? (List<SortingColumn>) propertyMap.get(HivePropertyMeta.HIVE_SORT_ORDER_KEY)
            : Collections.emptyList();

    if (!sortColumns.isEmpty() && (bucketColumns.isEmpty() || bucketCount == 0)) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_ILLEGAL_ARGUMENT,
          "Sort columns can only be set when bucket columns and bucket count are set");
    }

    // Partition values are not stored in the data files, so any type is fine for them.
    List<ColumnMetadata> dataColumns =
        tableMetadata.getColumns().stream()
            .filter(column -> !partitionColumns.contains(column.getName()))
            .collect(Collectors.toList());
    if (usesHiveFormat(propertyMap, StorageFormat.AVRO)) {
      dataColumns.forEach(column -> checkAvroColumnType(column.getName(), column.getType()));
    } else if (usesHiveFormat(propertyMap, StorageFormat.CSV)) {
      checkCsvColumnTypes(dataColumns);
    }

    Map<String, String> properties =
        toGravitinoTableProperties(
            removeKeys(tableMetadata.getProperties(), HIVE_PROPERTIES_TO_REMOVE));

    List<GravitinoColumn> columns = new ArrayList<>();
    for (int i = 0; i < tableMetadata.getColumns().size(); i++) {
      ColumnMetadata column = tableMetadata.getColumns().get(i);
      columns.add(
          new GravitinoColumn(
              column.getName(),
              dataTypeTransformer.getGravitinoType(column.getType()),
              i,
              ColumnComments.read(column),
              column.isNullable()));
    }
    GravitinoTable gravitinoTable =
        new GravitinoTable(schemaName, tableName, columns, comment, properties);

    if (!partitionColumns.isEmpty()) {
      Transform[] partitioning =
          partitionColumns.stream().map(Transforms::identity).toArray(Transform[]::new);
      gravitinoTable.setPartitioning(partitioning);
    }

    if (!bucketColumns.isEmpty()) {
      Expression[] bucketing =
          bucketColumns.stream().map(NamedReference::field).toArray(Expression[]::new);
      gravitinoTable.setDistribution(Distributions.of(Strategy.HASH, bucketCount, bucketing));
    }

    if (!sortColumns.isEmpty()) {
      SortOrder[] sorting =
          sortColumns.stream()
              .map(
                  sortingColumn -> {
                    Expression expression = NamedReference.field(sortingColumn.getColumnName());
                    SortDirection sortDirection =
                        sortingColumn.getOrder() == Order.ASCENDING
                            ? SortDirection.ASCENDING
                            : SortDirection.DESCENDING;
                    return SortOrders.of(expression, sortDirection);
                  })
              .toArray(SortOrder[]::new);
      gravitinoTable.setSortOrders(sorting);
    }

    return gravitinoTable;
  }

  @Override
  public ConnectorTableMetadata getTableMetadata(GravitinoTable gravitinoTable) {
    SchemaTableName schemaTableName =
        new SchemaTableName(gravitinoTable.getSchemaName(), gravitinoTable.getName());
    List<ColumnMetadata> columnMetadataList = getColumnMetadataList(gravitinoTable);

    Map<String, Object> properties = toTrinoTableProperties(gravitinoTable.getProperties());

    if (ArrayUtils.isNotEmpty(gravitinoTable.getPartitioning())) {
      properties.put(
          HivePropertyMeta.HIVE_PARTITION_KEY,
          toTrinoPartitionKeys(gravitinoTable.getPartitioning()));
    }

    if (gravitinoTable.getDistribution() != null
        && !Distributions.isNone(gravitinoTable.getDistribution())) {
      properties.put(
          HivePropertyMeta.HIVE_BUCKET_KEY,
          Arrays.stream(gravitinoTable.getDistribution().expressions())
              .map(ts -> ((NamedReference) ts).fieldName()[0].toLowerCase(Locale.ENGLISH))
              .collect(Collectors.toList()));

      properties.put(
          HivePropertyMeta.HIVE_BUCKET_COUNT_KEY, gravitinoTable.getDistribution().number());
    }

    if (ArrayUtils.isNotEmpty(gravitinoTable.getSortOrders())) {
      // Only support the simple format
      properties.put(
          HivePropertyMeta.HIVE_SORT_ORDER_KEY,
          Arrays.stream(gravitinoTable.getSortOrders())
              .map(
                  sortOrder -> {
                    Expression expression = sortOrder.expression();
                    SortDirection sortDirection =
                        sortOrder.direction() == SortDirection.ASCENDING
                            ? SortDirection.ASCENDING
                            : SortDirection.DESCENDING;
                    Order order =
                        sortDirection == SortDirection.ASCENDING
                            ? Order.ASCENDING
                            : Order.DESCENDING;
                    return new SortingColumn(
                        ((NamedReference) expression).fieldName()[0].toLowerCase(Locale.ENGLISH),
                        order);
                  })
              .collect(Collectors.toList()));
    }

    return new ConnectorTableMetadata(
        schemaTableName,
        columnMetadataList,
        properties,
        Optional.ofNullable(gravitinoTable.getComment()));
  }

  /**
   * Returns whether a table created with the given Trino table properties stores its data with the
   * SerDe of the given Hive storage format.
   *
   * @param properties the Trino table properties
   * @param storageFormat the Hive storage format
   * @return true if the table uses the SerDe of the storage format
   */
  protected boolean usesHiveFormat(Map<String, Object> properties, StorageFormat storageFormat) {
    // An individually specified SerDe overrides the SerDe of the format.
    Object serde = properties.get(HivePropertyMeta.HIVE_TABLE_SERDE_LIB);
    if (serde != null) {
      return storageFormat.getSerde().equals(serde);
    }
    Object format = properties.get(HivePropertyMeta.HIVE_TABLE_FORMAT);
    return format != null && storageFormat.name().equalsIgnoreCase(format.toString());
  }

  /**
   * Refuses the column types that Trino's Hive connector refuses for a new Avro table. Avro has no
   * tinyint or smallint and only string map keys, so such a table can be created but not used.
   */
  private static void checkAvroColumnType(String column, Type type) {
    if (type instanceof TinyintType || type instanceof SmallintType) {
      throw new TrinoException(
          StandardErrorCode.NOT_SUPPORTED,
          String.format(
              "Column '%s' is %s, which is not supported by Avro. Use integer instead.",
              column, type.getDisplayName()));
    }
    if (type instanceof MapType) {
      Type keyType = ((MapType) type).getKeyType();
      if (!(keyType instanceof VarcharType) || !((VarcharType) keyType).isUnbounded()) {
        throw new TrinoException(
            StandardErrorCode.NOT_SUPPORTED,
            String.format(
                "Column '%s' has a non-varchar map key, which is not supported by Avro", column));
      }
    }
  }

  /**
   * Refuses the column types that Trino's Hive connector refuses for a new CSV table. The Hive CSV
   * SerDe stores every value as a string of any length.
   */
  private static void checkCsvColumnTypes(List<ColumnMetadata> columns) {
    String unsupportedColumns =
        columns.stream()
            .filter(column -> !VarcharType.VARCHAR.equals(column.getType()))
            .map(column -> column.getName() + " " + column.getType().getDisplayName())
            .collect(Collectors.joining(", "));
    if (!unsupportedColumns.isEmpty()) {
      throw new TrinoException(
          StandardErrorCode.NOT_SUPPORTED,
          "Hive CSV storage format only supports VARCHAR (unbounded). Unsupported columns: "
              + unsupportedColumns);
    }
  }

  /**
   * Converts Gravitino partition transforms to Trino partition key names. Subclasses may override
   * this to support transform types beyond {@link Transform.SingleFieldTransform}.
   */
  protected List<String> toTrinoPartitionKeys(Transform[] partitioning) {
    // Only support simple partition now like partition by a, b, c.
    // Format like partition by year(a), b, c is NOT supported now.
    return Arrays.stream(partitioning)
        .map(ts -> ((Transform.SingleFieldTransform) ts).fieldName()[0].toLowerCase(Locale.ENGLISH))
        .collect(Collectors.toList());
  }
}
