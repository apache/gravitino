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

import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.util.OptionalLong;
import java.util.function.Supplier;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An on-demand check for one Iceberg day partition. The partition day uses Iceberg's calendar
 * semantics. The owner specifies the deadline independently in their time zone. A current file
 * proves arrival, not when it arrived or whether ingestion finished.
 */
public final class IcebergPartitionCheck {
  private static final Logger LOG = LoggerFactory.getLogger(IcebergPartitionCheck.class);

  private IcebergPartitionCheck() {}

  /** Whether the requested partition has data files at observation time. */
  public enum Arrival {
    /** At least one current data file belongs to the expected partition. */
    ARRIVED,
    /** The expected partition has no data files and the deadline is ahead. */
    PENDING,
    /** The expected partition has no data files at or after the deadline. */
    MISSED_DEADLINE,
    /** The lookup failed or could not establish whether data files exist. */
    UNKNOWN
  }

  /** Outcome of the independent minimum live row count check. */
  public enum RowCount {
    /** No minimum was supplied. */
    NOT_REQUESTED,
    /** The live count meets the minimum. */
    SATISFIED,
    /** The live count falls short of the minimum. */
    BELOW_MINIMUM,
    /** The current snapshot does not provide a reliable live count. */
    UNKNOWN
  }

  /** Evidence from one snapshot, observed at the start of the check. */
  public static final class Result {
    private final Instant observedAt;
    private final Arrival arrival;
    private final RowCount rowCount;

    private Result(Instant observedAt, Arrival arrival, RowCount rowCount) {
      this.observedAt = observedAt;
      this.arrival = arrival;
      this.rowCount = rowCount;
    }

    /** Returns the check time, independent of snapshot creation or compaction time. */
    public Instant observedAt() {
      return observedAt;
    }

    /** Returns the arrival status for the requested day. */
    public Arrival arrival() {
      return arrival;
    }

    /** Returns the minimum row count outcome, independent of arrival. */
    public RowCount rowCount() {
      return rowCount;
    }
  }

  /**
   * Checks the current snapshot without reading data rows or requiring an ingestion service.
   *
   * @param loadTable loads the requested Iceberg table
   * @param sourceColumn source of an identity DATE or day partition transform
   * @param day expected partition day
   * @param deadline time by which data files must be present
   * @param minimumRows optional minimum number of live rows
   * @param clock clock used for the observation time
   * @return the observation, with unknown status when evidence cannot be obtained
   * @throws IllegalArgumentException if the minimum row count is negative
   */
  public static Result check(
      Supplier<Table> loadTable,
      String sourceColumn,
      LocalDate day,
      ZonedDateTime deadline,
      OptionalLong minimumRows,
      Clock clock) {
    if (minimumRows.orElse(0) < 0) {
      throw new IllegalArgumentException("Minimum row count must be non-negative");
    }
    Instant now = clock.instant();
    RowCount noCount = minimumRows.isPresent() ? RowCount.UNKNOWN : RowCount.NOT_REQUESTED;
    Result unknown = new Result(now, Arrival.UNKNOWN, noCount);
    Result absent =
        new Result(
            now,
            now.isBefore(deadline.toInstant()) ? Arrival.PENDING : Arrival.MISSED_DEADLINE,
            noCount);
    try {
      Table table = loadTable.get();
      table.refresh();
      Types.NestedField source = table.schema().findField(sourceColumn);
      if (source == null || !hasDailyField(table.spec(), source)) {
        return unknown;
      }
      Snapshot snapshot = table.currentSnapshot();
      if (snapshot == null) {
        return absent;
      }
      int epochDay = Math.toIntExact(day.toEpochDay());
      Expression filter =
          source.type().equals(Types.DateType.get())
              ? Expressions.equal(sourceColumn, epochDay)
              : Expressions.equal(Expressions.day(sourceColumn), epochDay);
      boolean found = false;
      boolean ambiguous = false;
      long rows = 0;
      try (CloseableIterable<FileScanTask> tasks =
          table.newScan().useSnapshot(snapshot.snapshotId()).filter(filter).planFiles()) {
        for (FileScanTask task : tasks) {
          // A file under an older, coarser spec may only partially match the requested day.
          if (!hasDailyField(task.spec(), source)) {
            ambiguous = true;
            continue;
          }
          found = true;
          if (!minimumRows.isPresent() || !task.deletes().isEmpty()) {
            return new Result(now, Arrival.ARRIVED, noCount);
          }
          rows = Math.addExact(rows, task.file().recordCount());
        }
      }
      if (!found) {
        return ambiguous ? unknown : absent;
      }
      if (ambiguous) {
        return new Result(now, Arrival.ARRIVED, noCount);
      }
      return new Result(
          now,
          Arrival.ARRIVED,
          rows >= minimumRows.getAsLong() ? RowCount.SATISFIED : RowCount.BELOW_MINIMUM);
    } catch (IOException | RuntimeException e) {
      LOG.warn("Failed to check Iceberg partition for {} on {}", sourceColumn, day, e);
      return unknown;
    }
  }

  private static boolean hasDailyField(PartitionSpec spec, Types.NestedField source) {
    for (PartitionField field : spec.fields()) {
      if (field.sourceId() == source.fieldId()
          && (field.transform().toString().equals("day")
              || (field.transform().isIdentity() && source.type().equals(Types.DateType.get())))) {
        return true;
      }
    }
    return false;
  }
}
