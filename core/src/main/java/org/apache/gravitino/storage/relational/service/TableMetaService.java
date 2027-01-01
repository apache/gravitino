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
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.HasIdentifier;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.NamespacedEntityId;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.metrics.Monitored;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SecurableObjectMapper;
import org.apache.gravitino.storage.relational.mapper.StatisticMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TableMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TableVersionMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetadataObjectRelMapper;
import org.apache.gravitino.storage.relational.po.ColumnPO;
import org.apache.gravitino.storage.relational.po.GlossaryTermBindingPO;
import org.apache.gravitino.storage.relational.po.MetalakePO;
import org.apache.gravitino.storage.relational.po.TablePO;
import org.apache.gravitino.storage.relational.service.GlossaryTermBindingService.LostBinding;
import org.apache.gravitino.storage.relational.utils.ExceptionUtils;
import org.apache.gravitino.storage.relational.utils.POConverters;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The service class for table metadata. It provides the basic database operations for table. */
public class TableMetaService {

  private static final Logger LOG = LoggerFactory.getLogger(TableMetaService.class);
  private static final TableMetaService INSTANCE = new TableMetaService();
  // A batch read repeats the table row once per column, so the number of rows a statement returns
  // grows with the width of the tables. Bound it; each chunk is still a consistent snapshot.
  private static final int BATCH_READ_TABLE_CHUNK_SIZE = 200;
  private BasePOStorageOps<TablePO, TableMetaMapper> ops;
  private final BasePOStorageOps<TablePO, TableMetaMapper> snapshotOps =
      new HierarchicalConversionPOStorageOps<>(new TablePOStorageOps(true));

  public static TableMetaService getInstance() {
    return INSTANCE;
  }

  private TableMetaService() {
    this.ops = new HierarchicalConversionPOStorageOps<>(new TablePOStorageOps());
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getTableIdBySchemaIdAndName")
  public Long getTableIdBySchemaIdAndName(Long schemaId, String tableName) {
    TablePO tablePO =
        SessionUtils.getWithoutCommit(
            TableMetaMapper.class, mapper -> ops.getPO(mapper, schemaId, tableName));

    if (tablePO == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.TABLE.name().toLowerCase(),
          tableName);
    }
    return tablePO.getTableId();
  }

  /**
   * Returns the metalake name that owns an active table id.
   *
   * <p>Used when callers have a table entity id but not a metalake name (for example TMS occupancy
   * reclaim looking up a bound job without depending on the current policy still existing).
   *
   * @param tableId table entity id
   * @return the metalake name, or {@code null} when the table or metalake is not active
   */
  @Nullable
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getMetalakeNameByTableId")
  public String getMetalakeNameByTableId(long tableId) {
    List<TablePO> tables =
        SessionUtils.getWithoutCommit(
            TableMetaMapper.class,
            mapper -> mapper.listTablePOsByTableIds(Collections.singletonList(tableId)));
    if (tables == null || tables.isEmpty()) {
      return null;
    }
    Long metalakeId = tables.get(0).getMetalakeId();
    if (metalakeId == null) {
      return null;
    }
    MetalakePO metalake =
        SessionUtils.getWithoutCommit(
            MetalakeMetaMapper.class, mapper -> mapper.selectMetalakeMetaById(metalakeId));
    return metalake == null ? null : metalake.getMetalakeName();
  }

  /**
   * Resolve a table ID without reading its column snapshot.
   *
   * @param identifier the full table identifier
   * @return the ID of the active table
   * @throws NoSuchEntityException if the table or its namespace does not exist
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getTableIdByIdentifier")
  public long getTableIdByIdentifier(NameIdentifier identifier) {
    return getTablePOByIdentifier(identifier).getTableId();
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getTableByIdentifier")
  public TableEntity getTableByIdentifier(NameIdentifier identifier) {
    TablePO tablePO = getTablePOByIdentifier(identifier, snapshotOps);
    return POConverters.fromTableAndColumnPOs(
        tablePO, tablePO.requireColumnPOs(), identifier.namespace());
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listTablesByNamespace")
  public List<TableEntity> listTablesByNamespace(Namespace namespace) {
    NamespaceUtil.checkTable(namespace);

    List<TablePO> tablePOs = listTablePOs(namespace);
    return POConverters.fromTablePOs(tablePOs, namespace);
  }

  @Monitored(metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME, baseMetricName = "insertTable")
  public void insertTable(TableEntity tableEntity, boolean overwrite) throws IOException {
    try {
      NameIdentifierUtil.checkTable(tableEntity.nameIdentifier());

      TablePO.Builder builder = TablePO.builder();
      fillTablePOBuilderParentEntityId(builder, tableEntity.namespace());

      TablePO po = POConverters.initializeTablePOWithVersion(tableEntity, builder);
      AtomicReference<TablePO> persistedPO = new AtomicReference<>(po);
      List<GlossaryTermBindingPO> pendingBindings = new ArrayList<>();
      Map<String, LostBinding> pendingBindingMetadata = new LinkedHashMap<>();
      AtomicReference<Boolean> hasStaleBindings = new AtomicReference<>(false);
      AtomicReference<Boolean> hasDroppedColumnBindings = new AtomicReference<>(false);
      // The schema lock, table row, version row, and columns share one transaction. If any later
      // step fails, the earlier inserts are rolled back as well.
      SchemaMetaService.getInstance()
          .doWithSchemaWriteLock(
              tableEntity.nameIdentifier(),
              po.getSchemaId(),
              po.getCatalogId(),
              po.getMetalakeId(),
              () -> {
                if (overwrite) {
                  deleteStaleTableWithSameName(
                      tableEntity.nameIdentifier(),
                      po,
                      pendingBindings,
                      pendingBindingMetadata,
                      hasStaleBindings);
                }
              },
              () ->
                  SessionUtils.doWithoutCommit(
                      TableMetaMapper.class,
                      mapper -> {
                        ops.insertPO(mapper, po, overwrite);
                        if (overwrite) {
                          // The upsert may update the existing row with the same table ID. Read the
                          // stored identity and database-generated version while the row is locked.
                          TablePO storedPO =
                              mapper.selectTableMetaBySchemaIdAndName(
                                  po.getSchemaId(), po.getTableName());
                          Preconditions.checkState(
                              storedPO != null,
                              "The overwritten table %s in schema %s does not exist",
                              po.getTableName(),
                              po.getSchemaId());
                          persistedPO.set(tablePOWithPersistedIdentityAndVersions(po, storedPO));
                        }
                      }),
              () ->
                  SessionUtils.doWithoutCommit(
                      TableVersionMapper.class,
                      mapper -> {
                        if (overwrite) {
                          TablePO storedPO = persistedPO.get();
                          // An existing table advances from N to N + 1 during the upsert, so retire
                          // N before recording the new current version. A new table has no N row.
                          if (storedPO.getCurrentVersion() > POConverters.INIT_VERSION) {
                            mapper.softDeleteTableVersionByTableIdAndVersion(
                                storedPO.getTableId(), storedPO.getCurrentVersion() - 1);
                          }
                          mapper.insertTableVersionOnDuplicateKeyUpdate(storedPO);
                        } else {
                          mapper.insertTableVersion(po);
                        }
                      }),
              () -> {
                List<ColumnEntity> columns = tableEntity.columns();
                // We need to delete the columns first if we want to overwrite the table.
                if (overwrite) {
                  TablePO storedPO = persistedPO.get();
                  // Reuse stored column IDs when overwriting the same table, for example after an
                  // out-of-band rename. This preserves their tags, owners, and privileges, and
                  // cleans up relations for any dropped columns (including when overwritten with no
                  // columns). If the upsert resolves to another table's row, its column IDs are not
                  // inherited.
                  if (po.getTableId().equals(storedPO.getTableId())
                      && storedPO.getCurrentVersion() > POConverters.INIT_VERSION) {
                    Map<Long, String> deletedColumns = new LinkedHashMap<>();
                    List<ColumnEntity> reconciledColumns =
                        TableColumnMetaService.getInstance()
                            .reuseStoredColumnIds(
                                storedPO, columns == null ? List.of() : columns, deletedColumns);
                    if (columns != null) {
                      columns = reconciledColumns;
                    }
                    if (!deletedColumns.isEmpty()) {
                      GlossaryTermBindingService bindingService =
                          GlossaryTermBindingService.getInstance();
                      List<GlossaryTermBindingPO> droppedColBindings =
                          bindingService.collectColumnBindings(
                              storedPO.getMetalakeId(),
                              storedPO.getTableId(),
                              deletedColumns.keySet(),
                              "RECONCILE_TABLE_COLUMNS");
                      if (!droppedColBindings.isEmpty()) {
                        pendingBindings.addAll(droppedColBindings);
                        pendingBindingMetadata.putAll(
                            bindingService.columnBindingMetadata(
                                storedPO.getTableId(), storedPO.getTableName(), deletedColumns));
                        hasDroppedColumnBindings.set(true);
                      }
                    }
                  }
                  TableColumnMetaService.getInstance()
                      .deleteColumnsByTableId(storedPO.getTableId());
                }

                if (columns != null && !columns.isEmpty()) {
                  TableColumnMetaService.getInstance().insertColumnPOs(persistedPO.get(), columns);
                }
              },
              () -> {
                // Retire stale-table and dropped-column bindings in one ascending-term-ID pass
                // after all table_meta and table_column_version_info locks are held.
                if (!pendingBindings.isEmpty()) {
                  String operation;
                  if (hasStaleBindings.get() && hasDroppedColumnBindings.get()) {
                    operation = "OVERWRITE_TABLE";
                  } else if (hasStaleBindings.get()) {
                    operation = "DROP_TABLE";
                  } else {
                    operation = "RECONCILE_TABLE_COLUMNS";
                  }
                  GlossaryTermBindingService.getInstance()
                      .retireCollectedBindings(
                          po.getMetalakeId(), pendingBindings, pendingBindingMetadata, operation);
                }
              });

    } catch (RuntimeException re) {
      ExceptionUtils.checkSQLException(
          re, Entity.EntityType.TABLE, tableEntity.nameIdentifier().toString());
      throw re;
    }
  }

  @Monitored(metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME, baseMetricName = "updateTable")
  public <E extends Entity & HasIdentifier> TableEntity updateTable(
      NameIdentifier identifier, Function<E, E> updater) throws IOException {
    TablePO oldTablePO = getTablePOByIdentifier(identifier, snapshotOps);
    List<ColumnPO> oldTableColumns = oldTablePO.requireColumnPOs();
    TableEntity oldTableEntity =
        POConverters.fromTableAndColumnPOs(oldTablePO, oldTableColumns, identifier.namespace());

    TableEntity newTableEntity = (TableEntity) updater.apply((E) oldTableEntity);
    Preconditions.checkArgument(
        Objects.equals(oldTableEntity.id(), newTableEntity.id()),
        "The updated table entity id: %s should be same with the table entity id before: %s",
        newTableEntity.id(),
        oldTableEntity.id());

    boolean isSchemaChanged = !newTableEntity.namespace().equals(oldTableEntity.namespace());
    Long newSchemaId =
        isSchemaChanged
            ? EntityIdService.getEntityId(
                NameIdentifier.of(newTableEntity.namespace().levels()), Entity.EntityType.SCHEMA)
            : oldTablePO.getSchemaId();

    TablePO newTablePO =
        POConverters.updateTablePOWithVersionAndSchemaId(oldTablePO, newTableEntity, newSchemaId);

    try {
      if (isSchemaChanged) {
        // A cross-schema move touches two schemas. Lock the catalog first so a cascade
        // schema-delete (which also locks the catalog exclusively) cannot slip between the
        // two schema locks and cause a deadlock.
        SessionUtils.doMultipleWithCommit(
            () ->
                SchemaMetaService.getInstance()
                    .lockCatalogForEntityWrite(
                        oldTableEntity.nameIdentifier(),
                        oldTablePO.getCatalogId(),
                        oldTablePO.getMetalakeId()),
            () ->
                SchemaMetaService.getInstance()
                    .lockSchemaForEntityWrite(
                        oldTableEntity.nameIdentifier(),
                        oldTablePO.getSchemaId(),
                        oldTablePO.getCatalogId(),
                        oldTablePO.getMetalakeId()),
            () ->
                SchemaMetaService.getInstance()
                    .lockSchemaForEntityWrite(
                        newTableEntity.nameIdentifier(),
                        newSchemaId,
                        oldTablePO.getCatalogId(),
                        oldTablePO.getMetalakeId()),
            () -> {
              int updated =
                  SessionUtils.getWithoutCommit(
                      TableMetaMapper.class,
                      mapper -> ops.updatePO(mapper, newTablePO, oldTablePO));
              if (updated == 0) {
                throw tableWriteFailure(identifier, oldTablePO);
              }
            },
            () ->
                SessionUtils.doWithoutCommit(
                    TableVersionMapper.class,
                    mapper -> {
                      mapper.softDeleteTableVersionByTableIdAndVersion(
                          oldTablePO.getTableId(), oldTablePO.getCurrentVersion());
                      mapper.insertTableVersionOnDuplicateKeyUpdate(newTablePO);
                    }),
            () ->
                TableColumnMetaService.getInstance()
                    .updateColumnPOsFromTableDiff(oldTableEntity, newTableEntity, newTablePO));
      } else {
        SchemaMetaService.getInstance()
            .doWithSchemaWriteLock(
                newTableEntity.nameIdentifier(),
                newSchemaId,
                oldTablePO.getCatalogId(),
                oldTablePO.getMetalakeId(),
                () -> {
                  int updated =
                      SessionUtils.getWithoutCommit(
                          TableMetaMapper.class,
                          mapper -> ops.updatePO(mapper, newTablePO, oldTablePO));
                  if (updated == 0) {
                    throw tableWriteFailure(identifier, oldTablePO);
                  }
                },
                () ->
                    SessionUtils.doWithoutCommit(
                        TableVersionMapper.class,
                        mapper -> {
                          mapper.softDeleteTableVersionByTableIdAndVersion(
                              oldTablePO.getTableId(), oldTablePO.getCurrentVersion());
                          mapper.insertTableVersionOnDuplicateKeyUpdate(newTablePO);
                        }),
                () ->
                    TableColumnMetaService.getInstance()
                        .updateColumnPOsFromTableDiff(oldTableEntity, newTableEntity, newTablePO));
      }

    } catch (RuntimeException re) {
      ExceptionUtils.checkSQLException(
          re, Entity.EntityType.TABLE, newTableEntity.nameIdentifier().toString());
      throw re;
    }

    return newTableEntity;
  }

  @Monitored(metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME, baseMetricName = "deleteTable")
  public boolean deleteTable(NameIdentifier identifier) {
    return deleteTable(identifier, null);
  }

  /**
   * Deletes a registration using the same ID and version for the row check and dependent cleanup.
   *
   * @param identifier the table identifier
   * @param matches registration check, or null for an unconditional delete
   * @return false if the name now belongs to another table
   * @throws NoSuchEntityException if the registration no longer exists
   */
  public boolean deleteTable(NameIdentifier identifier, @Nullable Predicate<TableEntity> matches) {
    TablePO tablePO = getTablePOByIdentifier(identifier, matches == null ? ops : snapshotOps);
    if (matches != null
        && !matches.test(
            POConverters.fromTableAndColumnPOs(
                tablePO, tablePO.requireColumnPOs(), identifier.namespace()))) {
      return false;
    }

    // Hold a shared lock on the parent schema so concurrent cascade schema/catalog drops serialize
    // on schema_meta before touching table_meta, preventing MySQL primary-key vs secondary-index
    // lock-inversion deadlocks. Delete the table row first and only if it still has the version we
    // read so a stale drop stops before removing columns, tags, policies, or other dependents.
    SchemaMetaService.getInstance()
        .doWithSchemaWriteLock(
            identifier,
            tablePO.getSchemaId(),
            tablePO.getCatalogId(),
            tablePO.getMetalakeId(),
            () -> deleteTableWithVersion(identifier, tablePO),
            () -> deleteTableDependents(tablePO));

    return true;
  }

  /**
   * Deletes the table root row only when it still has the version observed by the caller.
   *
   * <p>This method deliberately does not start or commit a transaction. Its caller must include it
   * in the same transaction as dependent-row cleanup, so a later cleanup failure restores the root
   * row too. Package-private access also lets concurrency tests submit a deliberately stale
   * snapshot without copying the production CAS logic.
   */
  void deleteTableWithVersion(NameIdentifier identifier, TablePO observedTablePO) {
    OccWriteSupport.deleteWithVersion(
        () ->
            SessionUtils.getWithoutCommit(
                TableMetaMapper.class,
                mapper ->
                    mapper.softDeleteTableMetasByTableId(
                        observedTablePO.getTableId(),
                        observedTablePO.getCurrentVersion(),
                        observedTablePO.getCatalogId(),
                        observedTablePO.getSchemaId(),
                        observedTablePO.getTableName())),
        () -> tableWriteFailure(identifier, observedTablePO));
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteTableMetasByLegacyTimeline")
  public int deleteTableMetasByLegacyTimeline(Long legacyTimeline, int limit) {
    return SessionUtils.doWithCommitAndFetchResult(
            TableMetaMapper.class,
            mapper -> mapper.deleteTableMetasByLegacyTimeline(legacyTimeline, limit))
        + deleteTableVersionByLegacyTimeline(legacyTimeline, limit);
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteTableVersionByLegacyTimeline")
  public int deleteTableVersionByLegacyTimeline(Long legacyTimeline, int limit) {
    return SessionUtils.doWithCommitAndFetchResult(
        TableVersionMapper.class,
        mapper -> mapper.deleteTableVersionByLegacyTimeline(legacyTimeline, limit));
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "batchGetTableByIdentifier")
  public List<TableEntity> batchGetTableByIdentifier(List<NameIdentifier> identifiers) {
    NameIdentifier firstIdent = identifiers.get(0);
    NameIdentifier schemaIdent = NameIdentifierUtil.getSchemaIdentifier(firstIdent);
    List<String> tableNames = new ArrayList<>(identifiers.size());
    tableNames.add(identifiers.get(0).name());
    for (int i = 1; i < identifiers.size(); i++) {
      NameIdentifier ident = identifiers.get(i);
      Preconditions.checkArgument(
          Objects.equals(schemaIdent, NameIdentifierUtil.getSchemaIdentifier(ident)));
      tableNames.add(ident.name());
    }
    return SessionUtils.doWithCommitAndFetchResult(
        TableMetaMapper.class,
        mapper -> {
          // RelationalEntityStore#batchGet caches what this returns, so every row has to be the
          // complete entity a point read would produce. Loading the columns in the same statement
          // keeps that true: two statements could straddle an overwrite, which retires the previous
          // column rows, and the cache would then hold a TableEntity with no columns.
          List<TableEntity> tableEntities = new ArrayList<>(tableNames.size());
          for (List<String> chunk : Lists.partition(tableNames, BATCH_READ_TABLE_CHUNK_SIZE)) {
            for (TablePO tablePO :
                ops.listPOsWithAggregates(mapper, firstIdent.namespace(), chunk)) {
              tableEntities.add(
                  POConverters.fromTableAndColumnPOs(
                      tablePO, tablePO.requireColumnPOs(), firstIdent.namespace()));
            }
          }
          return tableEntities;
        });
  }

  public BasePOStorageOps<TablePO, TableMetaMapper> ops() {
    return ops;
  }

  private TablePO getTablePOByIdentifier(NameIdentifier identifier) {
    return getTablePOByIdentifier(identifier, ops);
  }

  private TablePO getTablePOByIdentifier(
      NameIdentifier identifier, BasePOStorageOps<TablePO, TableMetaMapper> readOps) {
    NameIdentifierUtil.checkTable(identifier);
    TablePO tablePO =
        SessionUtils.getWithoutCommit(
            TableMetaMapper.class,
            mapper ->
                POStorageReadRouting.getPO(mapper, identifier, readOps, Entity.EntityType.TABLE));
    if (tablePO == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.TABLE.name().toLowerCase(),
          identifier.name());
    }

    return tablePO;
  }

  private List<TablePO> listTablePOs(Namespace namespace) {
    return SessionUtils.getWithoutCommit(
        TableMetaMapper.class,
        mapper -> POStorageReadRouting.listPOs(mapper, namespace, ops, Entity.EntityType.TABLE));
  }

  private void fillTablePOBuilderParentEntityId(TablePO.Builder builder, Namespace namespace) {
    NamespaceUtil.checkTable(namespace);
    NamespacedEntityId namespacedEntityId =
        EntityIdService.getEntityIds(
            NameIdentifier.of(namespace.levels()), Entity.EntityType.SCHEMA);
    builder.withMetalakeId(namespacedEntityId.namespaceIds()[0]);
    builder.withCatalogId(namespacedEntityId.namespaceIds()[1]);
    builder.withSchemaId(namespacedEntityId.entityId());
  }

  /**
   * Deletes the table stored under the same name as {@code po} when it has a different ID.
   *
   * <p>Such a row is a stale registration, for example a table dropped outside Gravitino and then
   * created again. Upserting over it would keep the stale ID on MySQL and H2, so the new table
   * would inherit the old table's tags, owner, privileges and statistics, and would fail on the
   * name's unique key on PostgreSQL. The caller must hold the schema write lock and run this in the
   * same transaction as the insert.
   */
  private void deleteStaleTableWithSameName(
      NameIdentifier identifier,
      TablePO po,
      List<GlossaryTermBindingPO> pendingBindings,
      Map<String, LostBinding> pendingBindingMetadata,
      AtomicReference<Boolean> hasStaleBindings) {
    TablePO storedPO =
        SessionUtils.getWithoutCommit(
            TableMetaMapper.class,
            mapper -> mapper.selectTableMetaBySchemaIdAndName(po.getSchemaId(), po.getTableName()));
    if (storedPO == null || storedPO.getTableId().equals(po.getTableId())) {
      return;
    }

    LOG.warn(
        "Replacing stale registration of table {} with ID {} by the table with ID {}",
        identifier,
        storedPO.getTableId(),
        po.getTableId());
    deleteTableWithVersion(identifier, storedPO);
    // Collect bindings before soft-deleting columns without locking glossary_term_meta yet;
    // retirement runs after the incoming table upsert so table_meta locks precede term locks.
    GlossaryTermBindingService bindingService = GlossaryTermBindingService.getInstance();
    List<GlossaryTermBindingPO> staleBindings =
        bindingService.collectTableBindings(
            storedPO.getMetalakeId(), storedPO.getTableId(), "DROP_TABLE");
    if (!staleBindings.isEmpty()) {
      pendingBindings.addAll(staleBindings);
      pendingBindingMetadata.putAll(
          bindingService.tableBindingMetadata(
              storedPO.getTableId(), storedPO.getTableName(), staleBindings));
      hasStaleBindings.set(true);
    }
    deleteTableNonGlossaryDependents(storedPO);
  }

  private TablePO tablePOWithPersistedIdentityAndVersions(TablePO incomingPO, TablePO persistedPO) {
    // The upsert derives the version inside the database, so its dependent rows must carry the
    // versions the database ended up with.
    return TablePO.builder(incomingPO)
        .withTableId(persistedPO.getTableId())
        .withCurrentVersion(persistedPO.getCurrentVersion())
        .withLastVersion(persistedPO.getLastVersion())
        .build();
  }

  private void deleteTableDependents(TablePO tablePO) {
    // The table row has already passed its version check. Collect bindings before soft-deleting
    // columns, delete all non-glossary dependents, then lock and retire glossary term bindings last
    // to preserve the global endpoint -> term lock order.
    GlossaryTermBindingService bindingService = GlossaryTermBindingService.getInstance();
    List<GlossaryTermBindingPO> liveBindings =
        bindingService.collectTableBindings(
            tablePO.getMetalakeId(), tablePO.getTableId(), "DROP_TABLE");
    deleteTableNonGlossaryDependents(tablePO);
    if (!liveBindings.isEmpty()) {
      bindingService.retireCollectedBindings(
          tablePO.getMetalakeId(),
          liveBindings,
          bindingService.tableBindingMetadata(
              tablePO.getTableId(), tablePO.getTableName(), liveBindings),
          "DROP_TABLE");
    }
  }

  private void deleteTableNonGlossaryDependents(TablePO tablePO) {
    SessionUtils.doWithoutCommit(
        OwnerMetaMapper.class,
        mapper ->
            mapper.softDeleteOwnerRelByMetadataObjectIdAndType(
                tablePO.getTableId(), MetadataObject.Type.TABLE.name()));
    TableColumnMetaService.getInstance().deleteColumnsByTableId(tablePO.getTableId());
    SessionUtils.doWithoutCommit(
        SecurableObjectMapper.class,
        mapper ->
            mapper.softDeleteObjectRelsByMetadataObject(
                tablePO.getTableId(), MetadataObject.Type.TABLE.name()));
    SessionUtils.doWithoutCommit(
        TagMetadataObjectRelMapper.class,
        mapper ->
            mapper.softDeleteTagMetadataObjectRelsByMetadataObject(
                tablePO.getTableId(), MetadataObject.Type.TABLE.name()));
    SessionUtils.doWithoutCommit(
        TagMetadataObjectRelMapper.class,
        mapper -> mapper.softDeleteTagMetadataObjectRelsByTableId(tablePO.getTableId()));
    SessionUtils.doWithoutCommit(
        StatisticMetaMapper.class,
        mapper -> mapper.softDeleteStatisticsByEntityId(tablePO.getTableId()));
    SessionUtils.doWithoutCommit(
        TableVersionMapper.class,
        mapper ->
            mapper.softDeleteTableVersionByTableIdAndVersion(
                tablePO.getTableId(), tablePO.getCurrentVersion()));
  }

  private RuntimeException tableWriteFailure(NameIdentifier identifier, TablePO observedTablePO) {
    return OccWriteSupport.writeFailure(
        identifier,
        Entity.EntityType.TABLE,
        () ->
            SessionUtils.getWithoutCommit(
                TableMetaMapper.class,
                mapper -> mapper.selectTableMetaByIdForUpdate(observedTablePO.getTableId())),
        null,
        current ->
            Objects.equals(current.getTableName(), observedTablePO.getTableName())
                && Objects.equals(current.getSchemaId(), observedTablePO.getSchemaId())
                && Objects.equals(current.getCatalogId(), observedTablePO.getCatalogId())
                && Objects.equals(current.getMetalakeId(), observedTablePO.getMetalakeId()));
  }
}
