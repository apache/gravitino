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

package org.apache.gravitino.spark.connector.jdbc;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.spark.connector.PropertiesConverter;
import org.apache.gravitino.spark.connector.SparkTransformConverter;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.gravitino.spark.connector.utils.GravitinoTableInfoHelper;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.index.TableIndex;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.WriteBuilder;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCScanBuilder;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTable;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog;
import org.apache.spark.sql.jdbc.JdbcDialects;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

public class SparkJdbcTable extends SparkJdbcTableBase {

  private final GravitinoTableInfoHelper gravitinoTableInfoHelper;
  private final Table gravitinoTable;
  private final StructType sparkSchema;
  private final SparkJdbcPushDownPolicy pushDownPolicy;

  private final Runnable validateConnection;

  public SparkJdbcTable(
      Identifier identifier,
      Table gravitinoTable,
      JDBCTable jdbcTable,
      JDBCTableCatalog jdbcTableCatalog,
      PropertiesConverter propertiesConverter,
      SparkTransformConverter sparkTransformConverter,
      SparkTypeConverter sparkTypeConverter) {
    this(
        identifier,
        gravitinoTable,
        jdbcTable,
        propertiesConverter,
        sparkTransformConverter,
        sparkTypeConverter,
        () -> {});
  }

  /**
   * Creates a JDBC table that validates its catalog connection before building scans and writes or
   * accessing indexes.
   *
   * @param identifier the Spark table identifier
   * @param gravitinoTable the Gravitino table metadata
   * @param jdbcTable the physical Spark JDBC table
   * @param propertiesConverter the catalog property mapping
   * @param sparkTransformConverter the partition transform mapping
   * @param sparkTypeConverter the catalog type mapping
   * @param validateConnection the check for stale JDBC catalog settings
   */
  protected SparkJdbcTable(
      Identifier identifier,
      Table gravitinoTable,
      JDBCTable jdbcTable,
      PropertiesConverter propertiesConverter,
      SparkTransformConverter sparkTransformConverter,
      SparkTypeConverter sparkTypeConverter,
      Runnable validateConnection) {
    super(identifier, jdbcTable);
    this.validateConnection = validateConnection;
    this.gravitinoTable = gravitinoTable;
    this.gravitinoTableInfoHelper =
        new GravitinoTableInfoHelper(
            false,
            identifier,
            gravitinoTable,
            propertiesConverter,
            sparkTransformConverter,
            sparkTypeConverter);
    this.sparkSchema =
        alignReaderTypes(
            gravitinoTableInfoHelper.schema(), jdbcTable.schema(), gravitinoTable.columns());
    this.pushDownPolicy =
        new SparkJdbcPushDownPolicy(
            gravitinoTable.columns(),
            jdbcTable.schema(),
            sparkSchema,
            JdbcDialects.get(jdbcTable.jdbcOptions().url()),
            jdbcTable.jdbcOptions().url());
  }

  /**
   * Creates a scan builder that keeps unsafe expressions in Spark.
   *
   * @param options the scan options
   * @return the JDBC scan builder
   */
  @Override
  public JDBCScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
    validateConnection.run();
    // Schema and aggregate typing are fixed by the catalog options, not by individual reads.
    Map<String, String> scanOptions = new HashMap<>(options.asCaseSensitiveMap());
    scanOptions.keySet().removeIf("preferTimestampNTZ"::equalsIgnoreCase);
    return new SparkJdbcScanBuilder(
        super.newScanBuilder(new CaseInsensitiveStringMap(scanOptions)), pushDownPolicy);
  }

  /**
   * Validates column names and PostgreSQL types before Spark creates a JDBC writer.
   *
   * @param info the write information supplied by Spark
   * @return the JDBC write builder for supported column types
   */
  @Override
  public WriteBuilder newWriteBuilder(LogicalWriteInfo info) {
    validateConnection.run();
    String url = jdbcOptions().url();
    boolean postgres = url.toLowerCase(Locale.ROOT).startsWith("jdbc:postgresql:");
    boolean unsafeQuotes = GravitinoJdbcCatalog.needsQuoteEscaping(JdbcDialects.get(url));
    for (Column column : gravitinoTable.columns()) {
      // Spark can truncate the table before it prepares the INSERT for an overwrite.
      if (unsafeQuotes && column.name().contains("\"")) {
        throw new UnsupportedOperationException(
            "Spark JDBC cannot escape the double quote in column '"
                + column.name()
                + "' for writes. Use a native JDBC writer.");
      }
      if (postgres
          && (column.dataType() instanceof Types.UUIDType
              || column.dataType() instanceof Types.ExternalType)) {
        throw new UnsupportedOperationException(
            "Spark JDBC writes to PostgreSQL column '"
                + column.name()
                + "' of type "
                + column.dataType().simpleString()
                + " are not supported because Spark binds this type as VARCHAR; use a native PostgreSQL writer");
      }
    }
    return super.newWriteBuilder(info);
  }

  /** {@inheritDoc} */
  @Override
  public void createIndex(
      String indexName,
      NamedReference[] columns,
      Map<NamedReference, Map<String, String>> columnProperties,
      Map<String, String> properties) {
    validateConnection.run();
    super.createIndex(indexName, columns, columnProperties, properties);
  }

  /** {@inheritDoc} */
  @Override
  public boolean indexExists(String indexName) {
    validateConnection.run();
    return super.indexExists(indexName);
  }

  /** {@inheritDoc} */
  @Override
  public void dropIndex(String indexName) {
    validateConnection.run();
    super.dropIndex(indexName);
  }

  /** {@inheritDoc} */
  @Override
  public TableIndex[] listIndexes() {
    validateConnection.run();
    return super.listIndexes();
  }

  @Override
  public String name() {
    return gravitinoTableInfoHelper.name();
  }

  @Override
  @SuppressWarnings("deprecation")
  public StructType schema() {
    return sparkSchema;
  }

  @Override
  public Map<String, String> properties() {
    return gravitinoTableInfoHelper.properties();
  }

  /**
   * Uses the JDBC representation for TIME and the reader's element type for timestamp arrays. Spark
   * 3.5 reads PostgreSQL timestamp array elements as TIMESTAMP even when top-level columns use
   * TIMESTAMP_NTZ.
   */
  private static StructType alignReaderTypes(
      StructType sparkSchema, StructType readerSchema, Column[] columns) {
    StructField[] fields = sparkSchema.fields().clone();
    for (int i = 0; i < fields.length; i++) {
      DataType sparkType = fields[i].dataType();
      StructField reader = JdbcSchemaUtils.findField(readerSchema, fields[i].name());
      if (reader == null) {
        continue;
      }
      DataType readerType = reader.dataType();
      if (columns[i].dataType() instanceof Types.TimeType) {
        // Spark uses field metadata to distinguish JDBC TIME from ordinary timestamps.
        fields[i] =
            new StructField(
                fields[i].name(),
                readerType,
                fields[i].nullable(),
                new MetadataBuilder()
                    .withMetadata(reader.metadata())
                    .withMetadata(fields[i].metadata())
                    .build());
      } else if (sparkType instanceof ArrayType
          && readerType instanceof ArrayType
          && isTimestamp(((ArrayType) sparkType).elementType())
          && isTimestamp(((ArrayType) readerType).elementType())) {
        fields[i] =
            new StructField(
                fields[i].name(),
                DataTypes.createArrayType(
                    ((ArrayType) readerType).elementType(), ((ArrayType) sparkType).containsNull()),
                fields[i].nullable(),
                fields[i].metadata());
      }
    }
    return new StructType(fields);
  }

  private static boolean isTimestamp(DataType type) {
    return DataTypes.TimestampType.equals(type) || DataTypes.TimestampNTZType.equals(type);
  }
}
