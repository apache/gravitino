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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.StandardErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarcharType;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.catalog.hive.StorageFormat;
import org.apache.gravitino.trino.connector.metadata.GravitinoTable;
import org.junit.jupiter.api.Test;

class TestHiveMetadataAdapter {

  private static final Map<String, Object> AVRO = format("AVRO");

  private final HiveMetadataAdapter adapter =
      new HiveMetadataAdapter(ImmutableList.of(), ImmutableList.of(), ImmutableList.of());

  @Test
  void testCreateAvroTableRejectsTinyint() {
    String message = "Column 'a' is tinyint, which is not supported by Avro. Use integer instead.";
    assertNotSupported(message, AVRO, TinyintType.TINYINT);
    assertNotSupported(message, format("avro"), TinyintType.TINYINT);
  }

  @Test
  void testCreateAvroTableRejectsSmallint() {
    assertNotSupported(
        "Column 'a' is smallint, which is not supported by Avro. Use integer instead.",
        AVRO,
        SmallintType.SMALLINT);
  }

  @Test
  void testCreateAvroTableRejectsNonVarcharMapKey() {
    String message = "Column 'a' has a non-varchar map key, which is not supported by Avro";
    assertNotSupported(message, AVRO, mapWithKey(IntegerType.INTEGER));
    assertNotSupported(message, AVRO, mapWithKey(VarcharType.createVarcharType(10)));
  }

  @Test
  void testCreateAvroTableAcceptsSupportedColumns() {
    assertCreated(AVRO, IntegerType.INTEGER);
    assertCreated(AVRO, mapWithKey(VarcharType.VARCHAR));
  }

  @Test
  void testCreateAvroTableAcceptsTinyintPartitionColumn() {
    // Partition values are not stored in the Avro files.
    Map<String, Object> properties =
        ImmutableMap.of(
            HivePropertyMeta.HIVE_TABLE_FORMAT,
            "AVRO",
            HivePropertyMeta.HIVE_PARTITION_KEY,
            ImmutableList.of("a"));
    assertCreated(properties, TinyintType.TINYINT);
  }

  @Test
  void testSerdeLibOverridesFormat() {
    assertNotSupported(
        "Column 'a' is tinyint, which is not supported by Avro. Use integer instead.",
        formatAndSerde("TEXTFILE", StorageFormat.AVRO),
        TinyintType.TINYINT);
    assertCreated(formatAndSerde("AVRO", StorageFormat.TEXTFILE), TinyintType.TINYINT);
  }

  @Test
  void testCreateCsvTableRejectsColumnsOtherThanUnboundedVarchar() {
    String message =
        "Hive CSV storage format only supports VARCHAR (unbounded). Unsupported columns: ";
    // Column b is an integer, so it is always listed too.
    assertNotSupported(message + "b integer", format("CSV"), VarcharType.VARCHAR);
    assertNotSupported(
        message + "a tinyint, b integer",
        formatAndSerde("TEXTFILE", StorageFormat.CSV),
        TinyintType.TINYINT);
    assertNotSupported(
        message + "a varchar(10), b integer", format("csv"), VarcharType.createVarcharType(10));
  }

  @Test
  void testCreateCsvTableAcceptsSupportedColumns() {
    // Column b is an integer, which a partition column may be.
    Map<String, Object> properties =
        ImmutableMap.of(
            HivePropertyMeta.HIVE_TABLE_FORMAT,
            "CSV",
            HivePropertyMeta.HIVE_PARTITION_KEY,
            ImmutableList.of("b"));
    assertCreated(properties, VarcharType.VARCHAR);
    assertCreated(formatAndSerde("CSV", StorageFormat.TEXTFILE), TinyintType.TINYINT);
  }

  @Test
  void testCreateTableOfOtherFormatsAcceptsTinyintAndSmallint() {
    assertCreated(format("PARQUET"), TinyintType.TINYINT);
    assertCreated(format("PARQUET"), SmallintType.SMALLINT);
    assertCreated(ImmutableMap.of(), TinyintType.TINYINT);
  }

  private void assertNotSupported(String message, Map<String, Object> properties, Type type) {
    TrinoException e = assertThrows(TrinoException.class, () -> createTable(properties, type));
    assertEquals(StandardErrorCode.NOT_SUPPORTED.toErrorCode(), e.getErrorCode());
    assertEquals(message, e.getMessage());
  }

  private void assertCreated(Map<String, Object> properties, Type type) {
    assertEquals(2, createTable(properties, type).getColumns().size());
  }

  /** Creates a table with a column {@code a} of the given type and an integer column {@code b}. */
  private GravitinoTable createTable(Map<String, Object> properties, Type type) {
    List<ColumnMetadata> columns =
        ImmutableList.of(
            new ColumnMetadata("a", type), new ColumnMetadata("b", IntegerType.INTEGER));
    return adapter.createTable(
        new ConnectorTableMetadata(new SchemaTableName("db", "t"), columns, properties));
  }

  private static Map<String, Object> format(String format) {
    return ImmutableMap.of(HivePropertyMeta.HIVE_TABLE_FORMAT, format);
  }

  private static Map<String, Object> formatAndSerde(String format, StorageFormat serde) {
    return ImmutableMap.of(
        HivePropertyMeta.HIVE_TABLE_FORMAT,
        format,
        HivePropertyMeta.HIVE_TABLE_SERDE_LIB,
        serde.getSerde());
  }

  private static MapType mapWithKey(Type keyType) {
    return new MapType(keyType, IntegerType.INTEGER, new TypeOperators());
  }
}
