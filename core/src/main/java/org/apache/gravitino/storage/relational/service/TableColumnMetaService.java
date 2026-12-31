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
package org.apache.gravitino.storage.relational.service;

import static org.apache.gravitino.metrics.source.MetricsSource.GRAVITINO_RELATIONAL_STORE_METRIC_NAME;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.metrics.Monitored;
import org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TableColumnMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetadataObjectRelMapper;
import org.apache.gravitino.storage.relational.po.ColumnPO;
import org.apache.gravitino.storage.relational.po.ColumnRetentionCandidatePO;
import org.apache.gravitino.storage.relational.po.ColumnRetentionLinePO;
import org.apache.gravitino.storage.relational.po.OwnerRelForDeletion;
import org.apache.gravitino.storage.relational.po.TablePO;
import org.apache.gravitino.storage.relational.utils.POConverters;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TableColumnMetaService {

  private static final Logger LOG = LoggerFactory.getLogger(TableColumnMetaService.class);

  private static final int COLUMN_INSERT_BATCH_SIZE = 1000;
  private static final TableColumnMetaService INSTANCE = new TableColumnMetaService();

  private TableColumnMetaService() {}

  public static TableColumnMetaService getInstance() {
    return INSTANCE;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getColumnsByTableIdAndVersion")
  List<ColumnPO> getColumnsByTableIdAndVersion(Long tableId, Long version) {
    List<ColumnPO> columnPOs =
        SessionUtils.getWithoutCommit(
            TableColumnMapper.class,
            mapper -> mapper.listColumnPOsByTableIdAndVersion(tableId, version));

    // Filter out the deleted columns
    return columnPOs.stream()
        .filter(c -> c.getColumnOpType() != ColumnPO.ColumnOpType.DELETE.value())
        .collect(Collectors.toList());
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getColumnIdByTableIdAndName")
  public Long getColumnIdByTableIdAndName(Long tableId, String columnName) {
    Long columnId =
        SessionUtils.getWithoutCommit(
            TableColumnMapper.class,
            mapper -> mapper.selectColumnIdByTableIdAndName(tableId, columnName));

    if (columnId == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.COLUMN.name().toLowerCase(Locale.ROOT),
          columnName);
    }

    return columnId;
  }

  /** Returns active column IDs by name using batched reads of one table. */
  public Map<String, Long> getColumnIdsByTableIdAndNames(Long tableId, List<String> columnNames) {
    if (columnNames.isEmpty()) {
      return new HashMap<>();
    }
    Map<String, Long> ids = new HashMap<>();
    for (List<String> batch : Lists.partition(columnNames, 500)) {
      List<ColumnPO> rows =
          SessionUtils.getWithoutCommit(
              TableColumnMapper.class,
              mapper -> mapper.selectColumnIdsByTableIdAndNames(tableId, batch));
      rows.forEach(row -> ids.put(row.getColumnName(), row.getColumnId()));
    }
    for (String name : columnNames) {
      if (!ids.containsKey(name)) {
        throw new NoSuchEntityException(
            NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
            Entity.EntityType.COLUMN.name().toLowerCase(Locale.ROOT),
            name);
      }
    }
    return ids;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getColumnPOById")
  ColumnPO getColumnPOById(Long columnId) {
    ColumnPO columnPO =
        SessionUtils.getWithoutCommit(
            TableColumnMapper.class, mapper -> mapper.selectColumnPOById(columnId));

    if (columnPO == null || columnPO.getColumnOpType() == ColumnPO.ColumnOpType.DELETE.value()) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.COLUMN.name().toLowerCase(Locale.ROOT),
          columnId.toString());
    }

    return columnPO;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "insertColumnPOs")
  void insertColumnPOs(TablePO tablePO, List<ColumnEntity> columnEntities) {
    List<ColumnPO> columnPOs =
        POConverters.initializeColumnPOs(tablePO, columnEntities, ColumnPO.ColumnOpType.CREATE);

    insertColumnPOsInBatches(columnPOs);
  }

  /**
   * Gives each column the id of the stored live column with the same name, if there is one, and
   * removes the non-glossary relations of the stored columns that are gone, returning those removed
   * columns in {@code deletedColumnsOut} so the caller can retire glossary bindings after all
   * table/column locks are held.
   *
   * <p>Tags, owners and privileges are attached to a column by id, so a table that is written again
   * as a whole, e.g. re-imported, must keep the ids of the columns it still has. Columns with no
   * stored counterpart keep the id they were given, and a stored id is never given to a second
   * column. Names are matched exactly, as the catalog reports them. A stored column whose id is not
   * kept is dropped, so its relations are removed in the same transaction, as for a column dropped
   * by an alter.
   *
   * @param tablePO the stored table whose column identities are reused
   * @param columns the columns to write
   * @param deletedColumnsOut receives the IDs and names of dropped stored columns
   * @return the columns, with the stored ids where the names match
   */
  List<ColumnEntity> reuseStoredColumnIds(
      TablePO tablePO, List<ColumnEntity> columns, Map<Long, String> deletedColumnsOut) {
    List<ColumnPO> storedColumns =
        getColumnsByTableIdAndVersion(tablePO.getTableId(), tablePO.getCurrentVersion());
    if (storedColumns.isEmpty()) {
      return columns;
    }

    // A stored id that one of the columns already carries stays with that column, so it is never
    // handed to a second column.
    Set<Long> carriedIds = columns.stream().map(ColumnEntity::id).collect(Collectors.toSet());
    Map<String, Long> reusableIdsByName = new HashMap<>();
    // Legacy data may hold two live columns with one name. Visit the most recently written one
    // first, so the same id is reused whatever order the database returns the rows in.
    List<ColumnPO> newestFirst = Lists.newArrayList(storedColumns);
    newestFirst.sort(
        Comparator.comparing(ColumnPO::getTableVersion)
            .thenComparing(ColumnPO::getColumnId)
            .reversed());
    for (ColumnPO storedColumn : newestFirst) {
      if (!carriedIds.contains(storedColumn.getColumnId())) {
        reusableIdsByName.putIfAbsent(storedColumn.getColumnName(), storedColumn.getColumnId());
      }
    }

    List<ColumnEntity> result = Lists.newArrayListWithCapacity(columns.size());
    for (ColumnEntity column : columns) {
      Long storedId = reusableIdsByName.remove(column.name());
      result.add(storedId == null ? column : withId(column, storedId));
    }

    Set<Long> keptIds = result.stream().map(ColumnEntity::id).collect(Collectors.toSet());
    Map<Long, String> deletedColumns = new LinkedHashMap<>();
    for (ColumnPO storedColumn : storedColumns) {
      if (!keptIds.contains(storedColumn.getColumnId())) {
        deletedColumns.putIfAbsent(storedColumn.getColumnId(), storedColumn.getColumnName());
      }
    }
    deleteColumnRelations(Lists.newArrayList(deletedColumns.keySet()));
    if (!deletedColumns.isEmpty()) {
      deletedColumnsOut.putAll(deletedColumns);
    }
    return result;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteColumnsByTableId")
  boolean deleteColumnsByTableId(Long tableId) {
    // deleteColumns will be done in deleteTable transaction, so we don't do commit here.
    Integer result =
        SessionUtils.getWithoutCommit(
            TableColumnMapper.class, mapper -> mapper.softDeleteColumnsByTableId(tableId));
    return result > 0;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteColumnsByLegacyTimeline")
  public int deleteColumnsByLegacyTimeline(Long legacyTimeline, int limit) {
    return SessionUtils.doWithCommitAndFetchResult(
        TableColumnMapper.class,
        mapper -> mapper.deleteColumnPOsByLegacyTimeline(legacyTimeline, limit));
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteColumnVersionsByRetentionCount")
  public int deleteColumnVersionsByRetentionCount(Long versionRetentionCount, int limit) {
    Preconditions.checkArgument(limit > 0, "The deletion limit must be positive: %s", limit);
    Preconditions.checkArgument(
        versionRetentionCount != null && versionRetentionCount > 0,
        "The version retention count must be positive: %s",
        versionRetentionCount);

    int totalDeletedCount = 0;
    int retiredColumnCount = 0;
    Long lastTableId = null;
    while (true) {
      // Walk the tables one bounded page at a time, so the sweep never holds more than one page of
      // table ids and one page of columns in memory, and no lookup has to aggregate the whole
      // table.
      Long cursor = lastTableId;
      List<Long> tableIds =
          SessionUtils.getWithoutCommit(
              TableColumnMapper.class, mapper -> mapper.selectTableIdsAfter(cursor, limit));
      if (tableIds.isEmpty()) {
        break;
      }

      for (Long tableId : tableIds) {
        while (true) {
          // A column leaves the candidate set once its live rows are down to the retention count,
          // so re-running the lookup walks this table's backlog without an offset.
          List<ColumnRetentionCandidatePO> candidates =
              SessionUtils.getWithoutCommit(
                  TableColumnMapper.class,
                  mapper ->
                      mapper.selectColumnsByRetentionCount(tableId, versionRetentionCount, limit));
          if (candidates.isEmpty()) {
            break;
          }

          List<ColumnRetentionLinePO> lines = Lists.newArrayListWithCapacity(candidates.size());
          for (ColumnRetentionCandidatePO candidate : candidates) {
            // The candidate lookup already carries MAX(table_version), which is the retention line
            // itself at the default retention count of 1. A larger count needs the N-th newest
            // row, which needs ranking, and MySQL 5.7 has no window functions, so it falls back
            // to a per-column lookup.
            Long versionRetentionLine =
                versionRetentionCount == 1
                    ? candidate.getMaxTableVersion()
                    : SessionUtils.getWithoutCommit(
                        TableColumnMapper.class,
                        mapper ->
                            mapper.selectColumnRetentionLine(
                                tableId, candidate.getColumnId(), versionRetentionCount));
            if (versionRetentionLine != null) {
              lines.add(
                  new ColumnRetentionLinePO(
                      tableId, candidate.getColumnId(), versionRetentionLine));
            }
          }
          if (lines.isEmpty()) {
            break;
          }

          int deletedCount;
          do {
            deletedCount =
                SessionUtils.doWithCommitAndFetchResult(
                    TableColumnMapper.class,
                    mapper -> mapper.softDeleteColumnsByRetentionLines(lines, limit));
            totalDeletedCount += deletedCount;
          } while (deletedCount >= limit);
          retiredColumnCount += lines.size();
        }
      }
      lastTableId = tableIds.get(tableIds.size() - 1);
    }

    if (totalDeletedCount > 0) {
      LOG.info(
          "Soft delete column version rows count: {} for {} columns exceeding the version"
              + " retention count: {}.",
          totalDeletedCount,
          retiredColumnCount,
          versionRetentionCount);
    }
    return totalDeletedCount;
  }

  boolean isColumnUpdated(TableEntity oldTable, TableEntity newTable) {
    Map<Long, ColumnEntity> oldColumns =
        oldTable.columns() == null
            ? Collections.emptyMap()
            : oldTable.columns().stream()
                .collect(Collectors.toMap(ColumnEntity::id, Function.identity()));

    Map<Long, ColumnEntity> newColumns =
        newTable.columns() == null
            ? Collections.emptyMap()
            : newTable.columns().stream()
                .collect(Collectors.toMap(ColumnEntity::id, Function.identity()));

    return oldColumns.size() != newColumns.size() || !oldColumns.equals(newColumns);
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "updateColumnPOsFromTableDiff")
  void updateColumnPOsFromTableDiff(
      TableEntity oldTable, TableEntity newTable, TablePO newTablePO) {
    Map<Long, ColumnEntity> oldColumns =
        oldTable.columns() == null
            ? Collections.emptyMap()
            : oldTable.columns().stream()
                .collect(Collectors.toMap(ColumnEntity::id, Function.identity()));
    Map<Long, ColumnEntity> newColumns =
        newTable.columns() == null
            ? Collections.emptyMap()
            : newTable.columns().stream()
                .collect(Collectors.toMap(ColumnEntity::id, Function.identity()));

    List<ColumnPO> columnPOsToInsert = Lists.newArrayList();
    for (ColumnEntity newColumn : newColumns.values()) {
      ColumnEntity oldColumn = oldColumns.get(newColumn.id());
      // If the column is not existed in old columns, or if the column is updated, mark it as UPDATE
      if (oldColumn == null || !oldColumn.equals(newColumn)) {
        columnPOsToInsert.add(
            POConverters.initializeColumnPO(newTablePO, newColumn, ColumnPO.ColumnOpType.UPDATE));
      }
    }

    // Mark the columns to DELETE if they are not existed in new columns.
    Map<Long, String> deletedColumnNamesById = new LinkedHashMap<>();
    for (ColumnEntity oldColumn : oldColumns.values()) {
      if (!newColumns.containsKey(oldColumn.id())) {
        columnPOsToInsert.add(
            POConverters.initializeColumnPO(newTablePO, oldColumn, ColumnPO.ColumnOpType.DELETE));
        deletedColumnNamesById.put(oldColumn.id(), oldColumn.name());
      }
    }

    // If the table moved to another schema, move all of its existing column rows as well, whether
    // or not any column changed. Only the changed columns get new rows below, so otherwise the
    // unchanged ones would stay under the old schema and be dropped with it.
    if (!newTable.namespace().equals(oldTable.namespace())) {
      SessionUtils.doWithoutCommit(
          TableColumnMapper.class,
          mapper ->
              mapper.updateSchemaIdByTableId(newTablePO.getTableId(), newTablePO.getSchemaId()));
    }

    // If there is no change, directly return
    if (columnPOsToInsert.isEmpty()) {
      return;
    }

    insertColumnPOsInBatches(columnPOsToInsert);
    deleteColumnRelations(Lists.newArrayList(deletedColumnNamesById.keySet()));
    if (!deletedColumnNamesById.isEmpty()) {
      GlossaryTermBindingService.getInstance()
          .cleanupColumnBindings(
              newTablePO.getMetalakeId(),
              newTablePO.getTableId(),
              newTablePO.getTableName(),
              deletedColumnNamesById,
              "ALTER_TABLE");
    }
  }

  private void deleteColumnRelations(List<Long> columnIds) {
    // A dropped column keeps its rows, so nothing else removes the relations that reference it.
    // This runs in the table update transaction, so the relations go away with the column. A wide
    // table can drop many columns at once, so the ids are deleted in batches. Tags are the main
    // relation on columns; the owner API does not reject columns either, so owner rows are removed
    // too. Policies cannot be attached to columns, so there are no policy relations to remove.
    String columnType = MetadataObject.Type.COLUMN.name();
    Lists.partition(columnIds, COLUMN_INSERT_BATCH_SIZE)
        .forEach(
            batch -> {
              SessionUtils.doWithoutCommit(
                  TagMetadataObjectRelMapper.class,
                  mapper ->
                      mapper.softDeleteTagMetadataObjectRelsByMetadataObjects(batch, columnType));
              SessionUtils.doWithoutCommit(
                  OwnerMetaMapper.class,
                  mapper ->
                      mapper.batchSoftDeleteOwnerRelByMetadataObjects(
                          batch.stream()
                              .map(id -> new OwnerRelForDeletion(id, columnType))
                              .collect(Collectors.toList())));
            });
  }

  private static ColumnEntity withId(ColumnEntity column, Long id) {
    return ColumnEntity.builder()
        .withId(id)
        .withName(column.name())
        .withPosition(column.position())
        .withDataType(column.dataType())
        .withComment(column.comment())
        .withNullable(column.nullable())
        .withAutoIncrement(column.autoIncrement())
        .withDefaultValue(column.defaultValue())
        .withAuditInfo((AuditInfo) column.auditInfo())
        .build();
  }

  private void insertColumnPOsInBatches(List<ColumnPO> columnPOs) {
    // Column inserts run inside the table transaction, so no batch commits independently.
    Lists.partition(columnPOs, COLUMN_INSERT_BATCH_SIZE)
        .forEach(
            batch ->
                SessionUtils.doWithoutCommit(
                    TableColumnMapper.class, mapper -> mapper.insertColumnPOs(batch)));
  }
}
