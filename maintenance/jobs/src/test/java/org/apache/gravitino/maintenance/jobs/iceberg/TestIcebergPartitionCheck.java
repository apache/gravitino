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
package org.apache.gravitino.maintenance.jobs.iceberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Collections;
import java.util.OptionalLong;
import org.apache.gravitino.maintenance.jobs.iceberg.IcebergPartitionCheck.Arrival;
import org.apache.gravitino.maintenance.jobs.iceberg.IcebergPartitionCheck.RowCount;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestIcebergPartitionCheck {
  private static final LocalDate DAY = LocalDate.of(2026, 3, 7);
  private static final ZonedDateTime DEADLINE =
      DAY.plusDays(1).atTime(6, 0).atZone(ZoneId.of("America/New_York"));
  private static final Instant DUE = Instant.parse("2026-03-08T10:00:00Z");
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "dt", Types.DateType.get()),
          Types.NestedField.required(2, "ts", Types.TimestampType.withoutZone()));
  private final InMemoryCatalog catalog = new InMemoryCatalog();
  private Table table;

  @BeforeEach
  void setUp() {
    catalog.initialize("test", Collections.emptyMap());
    catalog.createNamespace(Namespace.of("db"));
    table = createTable("orders", PartitionSpec.builderFor(SCHEMA).identity("dt").build());
  }

  @AfterEach
  void close() throws IOException {
    catalog.close();
  }

  @Test
  void testDeadlineAndLateRecovery() {
    assertEquals(Arrival.PENDING, check(DUE.minusSeconds(1)).arrival());
    assertEquals(Arrival.MISSED_DEADLINE, check(DUE).arrival());
    table.newAppend().appendFile(file("late", DAY, 5)).commit();
    IcebergPartitionCheck.Result recovered = check(DUE.plusSeconds(10));
    assertEquals(Arrival.ARRIVED, recovered.arrival());
    assertEquals(DUE.plusSeconds(10), recovered.observedAt());
    assertEquals(RowCount.NOT_REQUESTED, recovered.rowCount());
  }

  @Test
  void testCompactionOfOtherDayDoesNotCountAsArrival() {
    DataFile before = file("other", DAY.minusDays(1), 8);
    table.newAppend().appendFile(before).commit();
    table.newRewrite().deleteFile(before).addFile(file("compacted", DAY.minusDays(1), 8)).commit();
    assertEquals(Arrival.MISSED_DEADLINE, check(DUE).arrival());
  }

  @Test
  void testRefreshDiscardsStaleEvidence() {
    DataFile data = file("orders", DAY, 8);
    table.newAppend().appendFile(data).commit();
    Table writer = catalog.loadTable(TableIdentifier.of("db", "orders"));
    writer.newDelete().deleteFile(data).commit();

    IcebergPartitionCheck.Result result = checkCount(1);
    assertEquals(Arrival.MISSED_DEADLINE, result.arrival());
    assertEquals(RowCount.UNKNOWN, result.rowCount());
  }

  @Test
  void testCompactionOfExpectedDayPreservesCountAndArrival() {
    DataFile first = file("first", DAY, 2);
    DataFile second = file("second", DAY, 3);
    table.newAppend().appendFile(first).appendFile(second).commit();
    assertEquals(RowCount.BELOW_MINIMUM, checkCount(6).rowCount());

    table
        .newRewrite()
        .deleteFile(first)
        .deleteFile(second)
        .addFile(file("combined", DAY, 5))
        .commit();
    IcebergPartitionCheck.Result result = checkCount(6);
    assertEquals(Arrival.ARRIVED, result.arrival());
    assertEquals(RowCount.BELOW_MINIMUM, result.rowCount());
    assertEquals(DUE, result.observedAt());
  }

  @Test
  void testRemovedFilesAreNotEvidence() {
    DataFile data = file("removed", DAY, 4);
    table.newAppend().appendFile(data).commit();
    table.newDelete().deleteFile(data).commit();
    assertEquals(Arrival.MISSED_DEADLINE, check(DUE).arrival());
  }

  @Test
  void testMinimumRowsOnlyCountsExpectedPartition() {
    table
        .newAppend()
        .appendFile(file("a", DAY, 2))
        .appendFile(file("b", DAY, 3))
        .appendFile(file("other", DAY.minusDays(1), 100))
        .commit();
    assertEquals(Arrival.ARRIVED, check(DUE.minusSeconds(1)).arrival());
    assertEquals(RowCount.SATISFIED, checkCount(5).rowCount());
    assertEquals(RowCount.BELOW_MINIMUM, checkCount(6).rowCount());
    assertThrows(IllegalArgumentException.class, () -> checkCount(-1));
  }

  @Test
  void testDeleteFilesMakeLiveCountUnknown() {
    table.newAppend().appendFile(file("data", DAY, 5)).commit();
    DeleteFile deletes =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofPositionDeletes()
            .withPath("deletes.parquet")
            .withPartitionPath("dt=" + DAY)
            .withFileSizeInBytes(12)
            .withRecordCount(1)
            .build();
    table.newRowDelta().addDeletes(deletes).commit();
    IcebergPartitionCheck.Result result = checkCount(5);
    assertEquals(Arrival.ARRIVED, result.arrival());
    assertEquals(RowCount.UNKNOWN, result.rowCount());
  }

  @Test
  void testDayTransform() {
    table = createTable("events", PartitionSpec.builderFor(SCHEMA).day("ts").build());
    table
        .newAppend()
        .appendFile(
            DataFiles.builder(table.spec())
                .withPath("event.parquet")
                .withPartitionPath("ts_day=" + DAY)
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .build())
        .commit();
    assertEquals(
        Arrival.ARRIVED,
        IcebergPartitionCheck.check(
                () -> table,
                "ts",
                DAY,
                DEADLINE,
                OptionalLong.empty(),
                Clock.fixed(DUE, ZoneOffset.UTC))
            .arrival());
    assertEquals(
        Arrival.MISSED_DEADLINE,
        IcebergPartitionCheck.check(
                () -> table,
                "ts",
                DAY.minusDays(1),
                DEADLINE,
                OptionalLong.empty(),
                Clock.fixed(DUE, ZoneOffset.UTC))
            .arrival());
  }

  @Test
  void testPartitionEvolutionPreservesOnlyCertainEvidence() {
    table = createTable("evolved", PartitionSpec.unpartitioned());
    DataFile old =
        DataFiles.builder(table.spec())
            .withPath("old.parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(100)
            .build();
    table.newAppend().appendFile(old).commit();
    table.updateSpec().addField("dt").commit();
    assertEquals(Arrival.UNKNOWN, check(DUE).arrival());
    table.newAppend().appendFile(file("daily", DAY, 2)).commit();
    assertEquals(Arrival.ARRIVED, check(DUE).arrival());
    assertEquals(Arrival.ARRIVED, checkCount(5).arrival());
    assertEquals(RowCount.UNKNOWN, checkCount(5).rowCount());
  }

  @Test
  void testUnavailableEvidence() {
    IcebergPartitionCheck.Result failed =
        IcebergPartitionCheck.check(
            () -> {
              throw new IllegalStateException("catalog unavailable");
            },
            "dt",
            DAY,
            DEADLINE,
            OptionalLong.of(1),
            Clock.fixed(DUE, ZoneOffset.UTC));
    assertEquals(Arrival.UNKNOWN, failed.arrival());
    assertEquals(RowCount.UNKNOWN, failed.rowCount());
    table = createTable("unpartitioned", PartitionSpec.unpartitioned());
    assertEquals(Arrival.UNKNOWN, check(DUE).arrival());
  }

  private Table createTable(String name, PartitionSpec spec) {
    return catalog.createTable(
        TableIdentifier.of("db", name),
        SCHEMA,
        spec,
        Collections.singletonMap("format-version", "2"));
  }

  private DataFile file(String name, LocalDate day, long rows) {
    return DataFiles.builder(table.spec())
        .withPath(name + ".parquet")
        .withPartitionPath("dt=" + day)
        .withRecordCount(rows)
        .withFileSizeInBytes(10)
        .build();
  }

  private IcebergPartitionCheck.Result check(Instant now) {
    return IcebergPartitionCheck.check(
        () -> table, "dt", DAY, DEADLINE, OptionalLong.empty(), Clock.fixed(now, ZoneOffset.UTC));
  }

  private IcebergPartitionCheck.Result checkCount(long minimum) {
    return IcebergPartitionCheck.check(
        () -> table,
        "dt",
        DAY,
        DEADLINE,
        OptionalLong.of(minimum),
        Clock.fixed(DUE, ZoneOffset.UTC));
  }
}
