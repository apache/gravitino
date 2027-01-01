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
package org.apache.gravitino.trino.connector.catalog.glue;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.VarcharType;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Audit;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.expressions.FunctionExpression;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.distributions.Strategy;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.sorts.NullOrdering;
import org.apache.gravitino.rel.expressions.sorts.SortDirection;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.sorts.SortOrders;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.trino.connector.catalog.hive.SortingColumn;
import org.apache.gravitino.trino.connector.metadata.GravitinoColumn;
import org.apache.gravitino.trino.connector.metadata.GravitinoTable;
import org.junit.jupiter.api.Test;

class TestGlueMetadataAdapter {

  private final GlueMetadataAdapter adapter = new GlueMetadataAdapter(ImmutableList.of());

  @Test
  void testCreateTableKeepsPartitionBucketAndSortAsStructuredFields() {
    Map<String, Object> properties = new HashMap<>();
    properties.put("type", "HIVE");
    properties.put("format", "PARQUET");
    properties.put("location", "s3://bucket/table");
    properties.put("partitioned_by", ImmutableList.of("part_col"));
    properties.put("bucketed_by", ImmutableList.of("bucket_col"));
    properties.put("bucket_count", 8);
    properties.put("sorted_by", ImmutableList.of("bucket_col DESC"));

    ConnectorTableMetadata tableMetadata =
        new ConnectorTableMetadata(
            new SchemaTableName("db", "tbl"),
            ImmutableList.of(
                ColumnMetadata.builder().setName("id").setType(BigintType.BIGINT).build(),
                ColumnMetadata.builder().setName("part_col").setType(BigintType.BIGINT).build(),
                ColumnMetadata.builder().setName("bucket_col").setType(BigintType.BIGINT).build()),
            properties);

    GravitinoTable table = adapter.createTable(tableMetadata);

    assertEquals("HIVE", table.getProperties().get("table-format"));
    assertEquals("PARQUET", table.getProperties().get("format"));
    assertEquals("s3://bucket/table", table.getProperties().get("location"));
    assertFalse(table.getProperties().containsKey("partitioned_by"));
    assertFalse(table.getProperties().containsKey("bucketed_by"));
    assertFalse(table.getProperties().containsKey("bucket_count"));
    assertFalse(table.getProperties().containsKey("sorted_by"));

    assertEquals(1, table.getPartitioning().length);
    assertArrayEquals(
        new String[] {"part_col"},
        ((Transform.SingleFieldTransform) table.getPartitioning()[0]).fieldName());
    assertEquals(Strategy.HASH, table.getDistribution().strategy());
    assertEquals(8, table.getDistribution().number());
    assertArrayEquals(
        new String[] {"bucket_col"},
        ((NamedReference) table.getDistribution().expressions()[0]).fieldName());
    assertEquals(1, table.getSortOrders().length);
    assertEquals(SortDirection.DESCENDING, table.getSortOrders()[0].direction());
    assertArrayEquals(
        new String[] {"bucket_col"},
        ((NamedReference) table.getSortOrders()[0].expression()).fieldName());
  }

  @Test
  void testGetTableMetadataRestoresStructuredPartitionBucketAndSortProperties() {
    Map<String, String> properties =
        Map.of("table-format", "HIVE", "format", "PARQUET", "location", "s3://bucket/table");
    Table mockTable =
        mockTable(
            "tbl",
            new Column[] {
              Column.of("id", Types.LongType.get()),
              Column.of("part_col", Types.LongType.get()),
              Column.of("bucket_col", Types.LongType.get())
            },
            properties,
            new Transform[] {Transforms.identity("part_col")},
            new SortOrder[] {SortOrders.descending(NamedReference.field("bucket_col"))},
            Distributions.of(Strategy.HASH, 8, NamedReference.field("bucket_col")));

    ConnectorTableMetadata tableMetadata =
        adapter.getTableMetadata(new GravitinoTable("db", "tbl", mockTable));
    Map<String, Object> trinoProperties = tableMetadata.getProperties();

    assertEquals("HIVE", trinoProperties.get("type"));
    assertEquals("PARQUET", trinoProperties.get("format"));
    assertEquals("s3://bucket/table", trinoProperties.get("location"));
    assertEquals(ImmutableList.of("part_col"), trinoProperties.get("partitioned_by"));
    assertEquals(ImmutableList.of("bucket_col"), trinoProperties.get("bucketed_by"));
    assertEquals(8, trinoProperties.get("bucket_count"));
    assertEquals(
        ImmutableList.of(SortingColumn.sortingColumnFromString("bucket_col DESC")),
        trinoProperties.get("sorted_by"));
  }

  @Test
  void testCreateTableParsesYearPartitionExpression() {
    Map<String, Object> properties = new HashMap<>();
    properties.put("type", "ICEBERG");
    properties.put("format", "PARQUET");
    properties.put("location", "s3://bucket/table");
    properties.put("partitioned_by", ImmutableList.of("year(event_time)"));

    ConnectorTableMetadata tableMetadata =
        new ConnectorTableMetadata(
            new SchemaTableName("db", "tbl"),
            ImmutableList.of(
                ColumnMetadata.builder().setName("id").setType(BigintType.BIGINT).build(),
                ColumnMetadata.builder()
                    .setName("event_time")
                    .setType(TimestampType.TIMESTAMP_MILLIS)
                    .build()),
            properties);

    GravitinoTable table = adapter.createTable(tableMetadata);

    assertEquals(1, table.getPartitioning().length);
    assertEquals("year", table.getPartitioning()[0].name());
    assertArrayEquals(
        new String[] {"event_time"},
        ((Transform.SingleFieldTransform) table.getPartitioning()[0]).fieldName());
  }

  @Test
  void testCreateTableParsesBucketPartitionExpression() {
    Map<String, Object> properties = new HashMap<>();
    properties.put("type", "ICEBERG");
    properties.put("format", "PARQUET");
    properties.put("location", "s3://bucket/table");
    properties.put("partitioned_by", ImmutableList.of("bucket(user_id, 4)"));

    ConnectorTableMetadata tableMetadata =
        new ConnectorTableMetadata(
            new SchemaTableName("db", "tbl"),
            ImmutableList.of(
                ColumnMetadata.builder().setName("id").setType(BigintType.BIGINT).build(),
                ColumnMetadata.builder().setName("user_id").setType(VarcharType.VARCHAR).build()),
            properties);

    GravitinoTable table = adapter.createTable(tableMetadata);

    assertEquals(1, table.getPartitioning().length);
    assertEquals("bucket", table.getPartitioning()[0].name());
    Transforms.BucketTransform bucket = (Transforms.BucketTransform) table.getPartitioning()[0];
    assertEquals(4, bucket.numBuckets());
    assertArrayEquals(new String[] {"user_id"}, bucket.fieldNames()[0]);
  }

  @Test
  void testCreateTableParsesMixedPartitionExpressions() {
    Map<String, Object> properties = new HashMap<>();
    properties.put("type", "ICEBERG");
    properties.put("format", "PARQUET");
    properties.put("location", "s3://bucket/table");
    properties.put(
        "partitioned_by", ImmutableList.of("year(event_time)", "bucket(user_id, 8)", "category"));

    ConnectorTableMetadata tableMetadata =
        new ConnectorTableMetadata(
            new SchemaTableName("db", "tbl"),
            ImmutableList.of(
                ColumnMetadata.builder().setName("id").setType(BigintType.BIGINT).build(),
                ColumnMetadata.builder()
                    .setName("event_time")
                    .setType(TimestampType.TIMESTAMP_MILLIS)
                    .build(),
                ColumnMetadata.builder().setName("user_id").setType(VarcharType.VARCHAR).build(),
                ColumnMetadata.builder().setName("category").setType(VarcharType.VARCHAR).build()),
            properties);

    GravitinoTable table = adapter.createTable(tableMetadata);

    assertEquals(3, table.getPartitioning().length);
    assertEquals("year", table.getPartitioning()[0].name());
    assertEquals("bucket", table.getPartitioning()[1].name());
    assertEquals("identity", table.getPartitioning()[2].name());
  }

  @Test
  void testGetTableMetadataRestoresPartitionExpressions() {
    Table mockTable =
        mockTable(
            "tbl",
            new Column[] {
              Column.of("id", Types.LongType.get()),
              Column.of("event_time", Types.TimestampType.withoutTimeZone()),
              Column.of("user_id", Types.StringType.get())
            },
            Map.of("table-format", "ICEBERG", "format", "PARQUET", "location", "s3://bucket/t"),
            new Transform[] {
              Transforms.year("event_time"), Transforms.bucket(4, new String[] {"user_id"})
            },
            new SortOrder[] {},
            Distributions.of(Strategy.HASH, 0));

    ConnectorTableMetadata tableMetadata =
        adapter.getTableMetadata(new GravitinoTable("db", "tbl", mockTable));
    Map<String, Object> trinoProperties = tableMetadata.getProperties();

    @SuppressWarnings("unchecked")
    List<String> partitionedBy = (List<String>) trinoProperties.get("partitioned_by");
    assertEquals(ImmutableList.of("year(event_time)", "bucket(user_id, 4)"), partitionedBy);
  }

  @Test
  void testGetTableMetadataShowsIcebergTransformSortOrder() {
    Map<String, String> properties = Map.of("table_type", "ICEBERG", "location", "s3://b/t");
    Table mockTable =
        mockTable(
            "tbl",
            new Column[] {
              Column.of("id", Types.LongType.get()),
              Column.of("ts", Types.TimestampType.withoutTimeZone(6))
            },
            properties,
            new Transform[] {Transforms.day("ts")},
            new SortOrder[] {
              SortOrders.of(
                  NamedReference.field("id"), SortDirection.DESCENDING, NullOrdering.NULLS_LAST),
              SortOrders.ascending(FunctionExpression.of("day", NamedReference.field("ts"))),
              SortOrders.ascending(
                  FunctionExpression.of(
                      "bucket", Literals.integerLiteral(4), NamedReference.field("id")))
            },
            Distributions.NONE);

    ConnectorTableMetadata tableMetadata =
        adapter.getTableMetadata(new GravitinoTable("db", "tbl", mockTable));

    assertEquals("ICEBERG", tableMetadata.getProperties().get("type"));
    assertEquals(ImmutableList.of("day(ts)"), tableMetadata.getProperties().get("partitioned_by"));
    assertEquals(ImmutableList.of("id DESC"), tableMetadata.getProperties().get("sorted_by"));
    assertEquals(2, tableMetadata.getColumns().size());
  }

  @Test
  void testGetTableMetadataDerivesHiveStorageFormat() {
    Map<String, String> properties =
        Map.of(
            "input-format", "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
            "output-format", "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat",
            "serde-lib", "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
            "location", "s3://b/t");
    Table mockTable =
        mockTable(
            "tbl",
            new Column[] {Column.of("id", Types.LongType.get())},
            properties,
            new Transform[0],
            new SortOrder[0],
            Distributions.NONE);

    Map<String, Object> trinoProperties =
        adapter.getTableMetadata(new GravitinoTable("db", "tbl", mockTable)).getProperties();

    assertEquals("HIVE", trinoProperties.get("type"));
    assertEquals("ORC", trinoProperties.get("format"));
  }

  @Test
  void testGetTableMetadataLeavesOutColumnsTrinoCannotRepresent() {
    Table mockTable =
        mockTable(
            "tbl",
            new Column[] {
              Column.of("id", Types.LongType.get()),
              Column.of("u", Types.UnionType.of(Types.IntegerType.get(), Types.StringType.get())),
              Column.of("d", Types.IntervalDayType.get())
            },
            Map.of(),
            new Transform[0],
            new SortOrder[0],
            Distributions.NONE);

    ConnectorTableMetadata tableMetadata =
        adapter.getTableMetadata(new GravitinoTable("db", "tbl", mockTable));

    assertEquals(1, tableMetadata.getColumns().size());
    assertEquals("id", tableMetadata.getColumns().get(0).getName());
  }

  @Test
  void testCreateTableTimestampPrecisionFollowsTableFormat() {
    ConnectorTableMetadata iceberg = timestampTable(Map.of("type", "ICEBERG"));
    GravitinoTable table = adapter.createTable(iceberg);
    assertEquals(Types.TimestampType.withoutTimeZone(6), table.getColumns().get(0).getType());

    TrinoException e =
        assertThrows(TrinoException.class, () -> adapter.createTable(timestampTable(Map.of())));
    assertTrue(e.getMessage().contains("Hive-format tables support timestamp(3)"), e.getMessage());

    GlueMetadataAdapter icebergDefault = new GlueMetadataAdapter(ImmutableList.of(), "iceberg");
    assertEquals(
        Types.TimestampType.withoutTimeZone(6),
        icebergDefault.createTable(timestampTable(Map.of())).getColumns().get(0).getType());
  }

  @Test
  void testCreateAvroTableTinyintFollowsTableFormat() {
    TrinoException e =
        assertThrows(
            TrinoException.class,
            () -> adapter.createTable(tinyintTable(Map.of("format", "AVRO"))));
    assertEquals(
        "Column 'a' is tinyint, which is not supported by Avro. Use integer instead.",
        e.getMessage());

    // The Hive check does not apply to Iceberg tables, set by the statement or by the catalog.
    ConnectorTableMetadata iceberg = tinyintTable(Map.of("type", "ICEBERG", "format", "AVRO"));
    assertEquals(1, adapter.createTable(iceberg).getColumns().size());
    GlueMetadataAdapter icebergDefault = new GlueMetadataAdapter(ImmutableList.of(), "iceberg");
    ConnectorTableMetadata defaultType = tinyintTable(Map.of("format", "AVRO"));
    assertEquals(1, icebergDefault.createTable(defaultType).getColumns().size());
  }

  @Test
  void testCreateCsvTableRejectsTinyint() {
    TrinoException e =
        assertThrows(
            TrinoException.class, () -> adapter.createTable(tinyintTable(Map.of("format", "CSV"))));
    assertEquals(
        "Hive CSV storage format only supports VARCHAR (unbounded). Unsupported columns: a tinyint",
        e.getMessage());
  }

  @Test
  void testCheckColumnTypeFollowsTableFormat() {
    GravitinoTable hiveTable = existingTable(Map.of("table_type", "EXTERNAL_TABLE"));
    GravitinoTable icebergTable = existingTable(Map.of("table_type", "ICEBERG"));
    GravitinoColumn micros =
        new GravitinoColumn("ts", Types.TimestampType.withoutTimeZone(6), -1, "", true);
    GravitinoColumn nestedMicros =
        new GravitinoColumn(
            "tss", Types.ListType.nullable(Types.TimestampType.withoutTimeZone(6)), -1, "", true);
    GravitinoColumn millis =
        new GravitinoColumn("ts", Types.TimestampType.withoutTimeZone(), -1, "", true);

    assertThrows(TrinoException.class, () -> adapter.checkColumnType(micros, () -> hiveTable));
    assertThrows(
        TrinoException.class, () -> adapter.checkColumnType(nestedMicros, () -> hiveTable));
    adapter.checkColumnType(millis, () -> hiveTable);
    adapter.checkColumnType(micros, () -> icebergTable);
  }

  private static GravitinoTable existingTable(Map<String, String> properties) {
    return new GravitinoTable(
        "db",
        "tbl",
        mockTable(
            "tbl",
            new Column[] {Column.of("id", Types.LongType.get())},
            properties,
            new Transform[0],
            new SortOrder[0],
            Distributions.NONE));
  }

  @Test
  void testNewTableLayoutIsNotAskedFromLakehouseConnector() {
    assertTrue(adapter.skipsInternalNewTableLayout());
  }

  @Test
  void testCreateIcebergTableKeepsSortOrderWithoutBucketing() {
    Map<String, Object> properties = new HashMap<>();
    properties.put("type", "ICEBERG");
    properties.put("sorted_by", decodeSortedBy("id ASC NULLS LAST", "ts DESC"));

    GravitinoTable table = adapter.createTable(sortedTable(properties));

    assertArrayEquals(
        new SortOrder[] {
          SortOrders.of(
              NamedReference.field("id"), SortDirection.ASCENDING, NullOrdering.NULLS_LAST),
          SortOrders.of(
              NamedReference.field("ts"), SortDirection.DESCENDING, NullOrdering.NULLS_LAST)
        },
        table.getSortOrders());
    assertFalse(table.getProperties().containsKey("sorted_by"));
  }

  @Test
  void testIcebergSortOrderShownByGetTableMetadataCanRecreateTable() {
    SortOrder[] sortOrders = {
      SortOrders.of(NamedReference.field("id"), SortDirection.ASCENDING, NullOrdering.NULLS_LAST),
      SortOrders.of(NamedReference.field("ts"), SortDirection.DESCENDING, NullOrdering.NULLS_FIRST)
    };
    Table mockTable =
        mockTable(
            "tbl",
            new Column[] {
              Column.of("id", Types.LongType.get()),
              Column.of("ts", Types.TimestampType.withoutTimeZone(6))
            },
            Map.of("table_type", "ICEBERG"),
            new Transform[0],
            sortOrders,
            Distributions.NONE);

    Map<String, Object> shown =
        adapter.getTableMetadata(new GravitinoTable("db", "tbl", mockTable)).getProperties();
    Map<String, Object> properties = new HashMap<>();
    properties.put("type", shown.get("type"));
    properties.put(
        "sorted_by", decodeSortedBy(((List<?>) shown.get("sorted_by")).toArray(new String[0])));

    assertArrayEquals(sortOrders, adapter.createTable(sortedTable(properties)).getSortOrders());
  }

  @Test
  void testCreateIcebergTableTakesSortFieldWithoutDirection() {
    Map<String, Object> properties = new HashMap<>();
    properties.put("type", "ICEBERG");
    properties.put("sorted_by", decodeSortedBy("id NULLS LAST"));

    assertArrayEquals(
        new SortOrder[] {
          SortOrders.of(
              NamedReference.field("id"), SortDirection.ASCENDING, NullOrdering.NULLS_LAST)
        },
        adapter.createTable(sortedTable(properties)).getSortOrders());
  }

  @Test
  void testIcebergSortOrderOnQuotedColumnCanRecreateTable() {
    SortOrder[] sortOrders = {SortOrders.descending(NamedReference.field("order-id"))};
    Table mockTable =
        mockTable(
            "tbl",
            new Column[] {Column.of("order-id", Types.LongType.get())},
            Map.of("table_type", "ICEBERG"),
            new Transform[0],
            sortOrders,
            Distributions.NONE);

    Map<String, Object> shown =
        adapter.getTableMetadata(new GravitinoTable("db", "tbl", mockTable)).getProperties();
    assertEquals(ImmutableList.of("\"order-id\" DESC"), shown.get("sorted_by"));
    Map<String, Object> properties = new HashMap<>();
    properties.put("type", shown.get("type"));
    properties.put(
        "sorted_by", decodeSortedBy(((List<?>) shown.get("sorted_by")).toArray(new String[0])));

    assertArrayEquals(sortOrders, adapter.createTable(sortedTable(properties)).getSortOrders());
  }

  @Test
  void testCreateHiveTableRefusesNullOrderingInSortedBy() {
    Map<String, Object> properties = new HashMap<>();
    properties.put("bucketed_by", ImmutableList.of("id"));
    properties.put("bucket_count", 4);
    properties.put("sorted_by", decodeSortedBy("id ASC NULLS LAST"));

    TrinoException e =
        assertThrows(TrinoException.class, () -> adapter.createTable(sortedTable(properties)));
    assertTrue(e.getMessage().contains("id asc nulls last"), e.getMessage());
  }

  @Test
  void testCreateHiveTableStillNeedsBucketingForSortedBy() {
    Map<String, Object> properties = new HashMap<>();
    properties.put("sorted_by", decodeSortedBy("id"));

    TrinoException e =
        assertThrows(TrinoException.class, () -> adapter.createTable(sortedTable(properties)));
    assertTrue(e.getMessage().contains("Sort columns can only be set"), e.getMessage());
  }

  @Test
  void testSortedByEncodesHiveAndIcebergValues() {
    assertEquals(
        ImmutableList.of("a DESC", "b DESC NULLS FIRST"),
        sortedByProperty()
            .encode(
                ImmutableList.of(
                    SortingColumn.sortingColumnFromString("a DESC"), "b DESC NULLS FIRST")));
  }

  private static List<?> decodeSortedBy(String... fields) {
    return sortedByProperty().decode(ImmutableList.copyOf(fields));
  }

  @SuppressWarnings("unchecked")
  private static PropertyMetadata<List<?>> sortedByProperty() {
    return (PropertyMetadata<List<?>>)
        GlueMetadataAdapter.getTablePropertyMetadata().stream()
            .filter(property -> property.getName().equals("sorted_by"))
            .findFirst()
            .orElseThrow();
  }

  private static ConnectorTableMetadata sortedTable(Map<String, Object> properties) {
    return new ConnectorTableMetadata(
        new SchemaTableName("db", "tbl"),
        ImmutableList.of(
            ColumnMetadata.builder().setName("id").setType(BigintType.BIGINT).build(),
            ColumnMetadata.builder().setName("ts").setType(TimestampType.TIMESTAMP_MICROS).build()),
        properties);
  }

  private static ConnectorTableMetadata timestampTable(Map<String, Object> properties) {
    return new ConnectorTableMetadata(
        new SchemaTableName("db", "tbl"),
        ImmutableList.of(
            ColumnMetadata.builder().setName("ts").setType(TimestampType.TIMESTAMP_MICROS).build()),
        new HashMap<>(properties));
  }

  private static ConnectorTableMetadata tinyintTable(Map<String, Object> properties) {
    return new ConnectorTableMetadata(
        new SchemaTableName("db", "tbl"),
        ImmutableList.of(
            ColumnMetadata.builder().setName("a").setType(TinyintType.TINYINT).build()),
        new HashMap<>(properties));
  }

  private static Table mockTable(
      String tableName,
      Column[] columns,
      Map<String, String> properties,
      Transform[] partitioning,
      SortOrder[] sortOrder,
      Distribution distribution) {
    Table table = mock(Table.class);
    when(table.name()).thenReturn(tableName);
    when(table.columns()).thenReturn(columns);
    when(table.comment()).thenReturn("comment");
    when(table.properties()).thenReturn(properties);
    when(table.partitioning()).thenReturn(partitioning);
    when(table.sortOrder()).thenReturn(sortOrder);
    when(table.distribution()).thenReturn(distribution);
    when(table.index()).thenReturn(Indexes.EMPTY_INDEXES);

    Audit audit = mock(Audit.class);
    when(audit.creator()).thenReturn("gravitino");
    when(audit.createTime()).thenReturn(Instant.now());
    when(table.auditInfo()).thenReturn(audit);

    return table;
  }
}
