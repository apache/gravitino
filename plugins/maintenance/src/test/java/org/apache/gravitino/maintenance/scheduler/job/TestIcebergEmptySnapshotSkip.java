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
package org.apache.gravitino.maintenance.scheduler.job;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec.Task;
import org.apache.gravitino.rel.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestIcebergEmptySnapshotSkip {

  private static final String UPDATER =
      "{\"gravitino_uri\":\"http://localhost:8090\",\"metalake\":\"ml\"}";

  @Test
  void testNeedsCurrentSnapshotOnlyForSnapshotDependentTypes() {
    Assertions.assertTrue(
        IcebergEmptySnapshotSkip.needsCurrentSnapshot("system_iceberg_compaction"));
    Assertions.assertTrue(
        IcebergEmptySnapshotSkip.needsCurrentSnapshot("system_iceberg_rewrite_manifests"));
    Assertions.assertTrue(
        IcebergEmptySnapshotSkip.needsCurrentSnapshot("system_iceberg_snapshot_expiration"));
    Assertions.assertFalse(
        IcebergEmptySnapshotSkip.needsCurrentSnapshot("system_iceberg_orphan_file_removal"));
  }

  @Test
  void testDropsSnapshotDependentTasksWhenLoadTableReportsNone() {
    TableDispatcher tables = dispatcher("none");
    MaintenanceJobSpec spec =
        spec(
            task(1L, 10L, "system_iceberg_compaction", "db.empty"),
            task(1L, 11L, "system_iceberg_orphan_file_removal", "db.empty"));

    MaintenanceJobSpec kept = IcebergEmptySnapshotSkip.dropEmptySnapshotTasks(spec, tables);

    Assertions.assertEquals(1, kept.getTasks().size());
    Assertions.assertEquals(
        "system_iceberg_orphan_file_removal", kept.getTasks().get(0).getPolicyType());
  }

  @Test
  void testKeepsTasksWhenTableHasASnapshot() {
    TableDispatcher tables = dispatcher("42");
    MaintenanceJobSpec spec = spec(task(1L, 10L, "system_iceberg_compaction", "db.t"));

    Assertions.assertSame(spec, IcebergEmptySnapshotSkip.dropEmptySnapshotTasks(spec, tables));
  }

  @Test
  void testKeepsTasksWhenLoadTableFails() {
    TableDispatcher tables = mock(TableDispatcher.class);
    when(tables.loadTable(any(NameIdentifier.class)))
        .thenThrow(new NoSuchTableException("missing"));
    MaintenanceJobSpec spec = spec(task(1L, 10L, "system_iceberg_compaction", "db.t"));

    Assertions.assertSame(spec, IcebergEmptySnapshotSkip.dropEmptySnapshotTasks(spec, tables));
  }

  @Test
  void testDropsOnlyEmptyTablesInABatch() {
    TableDispatcher tables = mock(TableDispatcher.class);
    Table empty = table("none");
    Table written = table("7");
    when(tables.loadTable(NameIdentifier.of("ml", "iceberg", "db", "empty"))).thenReturn(empty);
    when(tables.loadTable(NameIdentifier.of("ml", "iceberg", "db", "written"))).thenReturn(written);
    MaintenanceJobSpec spec =
        spec(
            task(1L, 10L, "system_iceberg_snapshot_expiration", "db.empty"),
            task(2L, 10L, "system_iceberg_snapshot_expiration", "db.written"));

    MaintenanceJobSpec kept = IcebergEmptySnapshotSkip.dropEmptySnapshotTasks(spec, tables);

    Assertions.assertEquals(1, kept.getTasks().size());
    Assertions.assertEquals(2L, kept.getTasks().get(0).getTableId());
  }

  private static TableDispatcher dispatcher(String snapshotId) {
    TableDispatcher tables = mock(TableDispatcher.class);
    Table loaded = table(snapshotId);
    when(tables.loadTable(any(NameIdentifier.class))).thenReturn(loaded);
    return tables;
  }

  private static Table table(String snapshotId) {
    Table table = mock(Table.class);
    when(table.properties())
        .thenReturn(Map.of(IcebergEmptySnapshotSkip.CURRENT_SNAPSHOT_ID, snapshotId));
    return table;
  }

  private static MaintenanceJobSpec spec(Task... tasks) {
    return new MaintenanceJobSpec(List.of(tasks), UPDATER, "{}");
  }

  private static Task task(long tableId, long policyId, String policyType, String identifier) {
    Map<String, String> params =
        new LinkedHashMap<>(Map.of("catalog_name", "iceberg", "table_identifier", identifier));
    return new Task(tableId, policyId, policyType, null, params);
  }
}
