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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec.Task;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.rel.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Drops compaction, manifest-rewrite, and snapshot-expiry tasks whose Iceberg table has never been
 * written.
 *
 * <p>Submit still starts Spark for remaining tasks. A table that is written after this check, or
 * whose {@code current-snapshot-id} is missing, is left for the Spark job. Load failures keep the
 * task so a missing table still surfaces as a job error.
 */
public final class IcebergEmptySnapshotSkip {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergEmptySnapshotSkip.class);

  /** Iceberg table property projected by {@code loadTable} when HEAD is empty. */
  static final String CURRENT_SNAPSHOT_ID = "current-snapshot-id";

  /** Value of {@link #CURRENT_SNAPSHOT_ID} when the table has no current snapshot. */
  static final String NO_SNAPSHOT = "none";

  private IcebergEmptySnapshotSkip() {}

  /**
   * Whether {@code policyType} has nothing to do on a table with no current snapshot.
   *
   * @param policyType {@link Policy.BuiltInType#policyType()}
   * @return true for compaction, rewrite manifests, and snapshot expiration
   */
  public static boolean needsCurrentSnapshot(String policyType) {
    return Policy.BuiltInType.ICEBERG_COMPACTION.policyType().equals(policyType)
        || Policy.BuiltInType.ICEBERG_REWRITE_MANIFESTS.policyType().equals(policyType)
        || Policy.BuiltInType.ICEBERG_SNAPSHOT_EXPIRATION.policyType().equals(policyType);
  }

  /**
   * Returns {@code spec} without snapshot-dependent tasks whose table reports {@code
   * current-snapshot-id=none}.
   *
   * @param spec schedule-time payload
   * @param tables catalog table dispatcher used for {@code loadTable}
   * @return the original spec when nothing is dropped, otherwise a copy with remaining tasks
   */
  public static MaintenanceJobSpec dropEmptySnapshotTasks(
      MaintenanceJobSpec spec, TableDispatcher tables) {
    String metalake = spec.metalake();
    Map<String, Boolean> emptyByTable = new HashMap<>();
    List<Task> kept = new ArrayList<>(spec.getTasks().size());
    for (Task task : spec.getTasks()) {
      if (needsCurrentSnapshot(task.getPolicyType())
          && hasNoCurrentSnapshot(tables, metalake, task, emptyByTable)) {
        LOG.info(
            "Skipping TMS {} for table {} policy {}: no current snapshot (nothing to do)",
            task.getPolicyType(),
            task.getTableId(),
            task.getPolicyId());
        continue;
      }
      kept.add(task);
    }
    if (kept.size() == spec.getTasks().size()) {
      return spec;
    }
    return new MaintenanceJobSpec(kept, spec.getUpdaterOptions(), spec.getSparkConf());
  }

  private static boolean hasNoCurrentSnapshot(
      TableDispatcher tables, String metalake, Task task, Map<String, Boolean> emptyByTable) {
    String catalogName = task.catalogName();
    String tableIdentifier = task.tableIdentifier();
    if (metalake == null || catalogName == null || tableIdentifier == null) {
      return false;
    }
    String cacheKey = catalogName + "." + tableIdentifier;
    Boolean cached = emptyByTable.get(cacheKey);
    if (cached != null) {
      return cached;
    }
    boolean empty = loadReportsNoSnapshot(tables, metalake, catalogName, tableIdentifier);
    emptyByTable.put(cacheKey, empty);
    return empty;
  }

  private static boolean loadReportsNoSnapshot(
      TableDispatcher tables, String metalake, String catalogName, String tableIdentifier) {
    try {
      Table table = tables.loadTable(tableIdent(metalake, catalogName, tableIdentifier));
      Map<String, String> properties = table == null ? null : table.properties();
      return properties != null && NO_SNAPSHOT.equals(properties.get(CURRENT_SNAPSHOT_ID));
    } catch (RuntimeException e) {
      LOG.warn(
          "Could not load {}.{} to check current snapshot; keeping the maintenance task: {}",
          catalogName,
          tableIdentifier,
          e.toString());
      return false;
    }
  }

  private static NameIdentifier tableIdent(
      String metalake, String catalogName, String tableIdentifier) {
    String[] tableParts = tableIdentifier.split("\\.", -1);
    String[] names = new String[2 + tableParts.length];
    names[0] = metalake;
    names[1] = catalogName;
    System.arraycopy(tableParts, 0, names, 2, tableParts.length);
    return NameIdentifier.of(names);
  }
}
