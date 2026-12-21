/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */
package org.apache.gravitino.iceberg.service.dispatcher;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.CapabilityHelpers;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.iceberg.common.utils.IcebergIdentifierUtils;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.lock.TreeLockUtils;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.FetchScanTasksRequest;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.FetchPlanningResultResponse;
import org.apache.iceberg.rest.responses.FetchScanTasksResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.PlanTableScanResponse;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IcebergTableHookDispatcher implements IcebergTableOperationDispatcher {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergTableHookDispatcher.class);

  private final IcebergTableOperationDispatcher dispatcher;
  private final IcebergNamespaceOperationDispatcher namespaceDispatcher;
  private final String metalake;
  private final boolean registeredTablesOnly;

  public IcebergTableHookDispatcher(
      IcebergTableOperationDispatcher dispatcher,
      IcebergNamespaceOperationDispatcher namespaceDispatcher) {
    this(dispatcher, namespaceDispatcher, false);
  }

  /**
   * Creates the table hooks for a Gravitino-backed Iceberg REST catalog.
   *
   * @param dispatcher underlying Iceberg operations
   * @param namespaceDispatcher namespace operations for orphan cleanup
   * @param registeredTablesOnly when authorization is disabled, synchronize schema changes and
   *     drops for existing registrations without importing new tables or assigning ownership
   */
  public IcebergTableHookDispatcher(
      IcebergTableOperationDispatcher dispatcher,
      IcebergNamespaceOperationDispatcher namespaceDispatcher,
      boolean registeredTablesOnly) {
    this.registeredTablesOnly = registeredTablesOnly;
    this.dispatcher = dispatcher;
    this.namespaceDispatcher = namespaceDispatcher;
    this.metalake = IcebergRESTServerContext.getInstance().metalakeName();
  }

  @Override
  public LoadTableResponse createTable(
      IcebergRequestContext context, Namespace namespace, CreateTableRequest createTableRequest) {
    if (registeredTablesOnly) {
      return dispatcher.createTable(context, namespace, createTableRequest);
    }
    // Hold the namespace's tree lock in read mode, as dropNamespace holds it in write mode, so a
    // create and a drop of the same namespace on this server do not both succeed.
    LoadTableResponse response =
        TreeLockUtils.doWithTreeLock(
            NameIdentifier.of(metalake, context.catalogName(), namespace.level(0)),
            LockType.READ,
            () -> dispatcher.createTable(context, namespace, createTableRequest));
    // Skip import and ownership for staged creates (credential vending).
    // The table will be imported when the staged table is committed via updateTable.
    if (!createTableRequest.stageCreate()) {
      importTableAndSetOwner(context, namespace, createTableRequest.name());
    }

    return response;
  }

  @Override
  public LoadTableResponse updateTable(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      UpdateTableRequest updateTableRequest) {
    // Import the table and set ownership only when committing a staged table create.
    // A staged create commit is identified by the AssertTableDoesNotExist requirement,
    // which is set by UpdateRequirements.forCreateTable().
    boolean isStagedCreateCommit =
        updateTableRequest.requirements().stream()
            .anyMatch(UpdateRequirement.AssertTableDoesNotExist.class::isInstance);
    if (!isStagedCreateCommit && changesSchema(updateTableRequest)) {
      return commitSchemaChange(context, tableIdentifier, updateTableRequest);
    }
    if (!isStagedCreateCommit || registeredTablesOnly) {
      return dispatcher.updateTable(context, tableIdentifier, updateTableRequest);
    }

    LoadTableResponse response =
        TreeLockUtils.doWithTreeLock(
            NameIdentifier.of(
                metalake, context.catalogName(), tableIdentifier.namespace().level(0)),
            LockType.READ,
            () -> dispatcher.updateTable(context, tableIdentifier, updateTableRequest));
    importTableAndSetOwner(context, tableIdentifier.namespace(), tableIdentifier.name());
    return response;
  }

  @Override
  public void dropTable(
      IcebergRequestContext context, TableIdentifier tableIdentifier, boolean purgeRequested) {
    if (registeredTablesOnly) {
      NameIdentifier ident = normalizedTable(requestedTable(context, tableIdentifier));
      TreeLockUtils.doWithTreeLock(
          ident,
          LockType.WRITE,
          () -> {
            dropWithoutAuthorization(context, tableIdentifier, purgeRequested, ident);
            return null;
          });
      return;
    }

    dispatcher.dropTable(context, tableIdentifier, purgeRequested);
    // Reconcile against Iceberg backend state — without a distributed TreeLock,
    // another node may recreate the same table between the drop above and the
    // EntityStore delete, leaving a stale Gravitino entity if we blindly delete.
    bestEffortReconcileTableEntity(context, tableIdentifier);
    IcebergOrphanSchemaCleanup.bestEffortCleanUp(
        metalake, namespaceDispatcher, context, tableIdentifier.namespace());
  }

  @Override
  public LoadTableResponse loadTable(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    return dispatcher.loadTable(context, tableIdentifier);
  }

  @Override
  public ListTablesResponse listTable(IcebergRequestContext context, Namespace namespace) {
    return dispatcher.listTable(context, namespace);
  }

  @Override
  public boolean tableExists(IcebergRequestContext context, TableIdentifier tableIdentifier) {
    return dispatcher.tableExists(context, tableIdentifier);
  }

  @Override
  public void renameTable(IcebergRequestContext context, RenameTableRequest renameTableRequest) {
    dispatcher.renameTable(context, renameTableRequest);
    if (registeredTablesOnly) {
      return;
    }
    String separator = HierarchicalSchemaUtil.schemaSeparator();
    NameIdentifier tableSource =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(
            metalake, context.catalogName(), renameTableRequest.source(), separator);
    NameIdentifier tableDest =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(
            metalake, context.catalogName(), renameTableRequest.destination(), separator);
    EntityStore store = GravitinoEnv.getInstance().entityStore();
    try {
      if (store != null) {
        // Update the entity for the destination table.
        store.update(
            tableSource,
            TableEntity.class,
            Entity.EntityType.TABLE,
            tableEntity ->
                TableEntity.builder()
                    .withId(tableEntity.id())
                    .withName(tableDest.name())
                    .withNamespace(tableDest.namespace())
                    .withColumns(tableEntity.columns())
                    .withAuditInfo(
                        AuditInfo.builder()
                            .withCreator(tableEntity.auditInfo().creator())
                            .withCreateTime(tableEntity.auditInfo().createTime())
                            .withLastModifier(PrincipalUtils.getCurrentPrincipal().getName())
                            .withLastModifiedTime(Instant.now())
                            .build())
                    .build());
      }
    } catch (NoSuchEntityException ignore) {
      // Ignore if the source table entity does not exist.
    } catch (IOException ioe) {
      throw new RuntimeException("io exception when renaming table entity", ioe);
    }

    // IRC rename can race with another node's drop/create on either name.
    // Reconcile both ends against the Iceberg backend so we don't leave a
    // stale entity on the source or miss importing a re-created destination.
    bestEffortReconcileTableEntity(context, renameTableRequest.source());
    bestEffortReconcileTableEntity(context, renameTableRequest.destination());
  }

  @Override
  public LoadCredentialsResponse getTableCredentials(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    return dispatcher.getTableCredentials(context, tableIdentifier);
  }

  /**
   * Plan table scan and return scan tasks.
   *
   * <p>This method performs server-side scan planning to optimize query performance by reducing
   * client-side metadata loading and enabling parallel task execution.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @param scanRequest The scan request parameters including filters, projections, snapshot-id,
   *     etc.
   * @return A PlanTableScanResponse containing the scan plan with plan-id and tasks. The response
   *     format follows Iceberg REST API specification.
   */
  @Override
  public PlanTableScanResponse planTableScan(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      PlanTableScanRequest scanRequest) {
    return dispatcher.planTableScan(context, tableIdentifier, scanRequest);
  }

  /**
   * Fetch the scan tasks for a {@code plan-task} returned by a prior scan plan. Read-only, so no
   * hooks are needed and the call is passed straight through.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @param request The request carrying the {@code plan-task}.
   * @return A FetchScanTasksResponse containing the scan tasks for that plan task.
   */
  @Override
  public FetchScanTasksResponse fetchScanTasks(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      FetchScanTasksRequest request) {
    return dispatcher.fetchScanTasks(context, tableIdentifier, request);
  }

  @Override
  public FetchPlanningResultResponse fetchPlanningResult(
      IcebergRequestContext context, TableIdentifier tableIdentifier, String planId) {
    return dispatcher.fetchPlanningResult(context, tableIdentifier, planId);
  }

  @Override
  public void cancelPlanning(
      IcebergRequestContext context, TableIdentifier tableIdentifier, String planId) {
    dispatcher.cancelPlanning(context, tableIdentifier, planId);
  }

  @Override
  public Optional<String> getTableMetadataLocation(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    return dispatcher.getTableMetadataLocation(context, tableIdentifier);
  }

  @VisibleForTesting
  static boolean changesSchema(UpdateTableRequest updateTableRequest) {
    return updateTableRequest.updates().stream()
        .anyMatch(
            update ->
                update instanceof MetadataUpdate.AddSchema
                    || update instanceof MetadataUpdate.SetCurrentSchema);
  }

  private NameIdentifier requestedTable(IcebergRequestContext context, TableIdentifier table) {
    // The dynamic provider resolves an explicit default alias when opening the Iceberg catalog.
    // Gravitino must look up the same catalog before applying its case rules.
    String catalog = context.catalogName();
    if (IcebergConstants.ICEBERG_REST_DEFAULT_CATALOG.equals(catalog)) {
      catalog = IcebergRESTServerContext.getInstance().defaultCatalogName();
    }
    return IcebergIdentifierUtils.toGravitinoTableIdentifier(
        metalake, catalog, table, HierarchicalSchemaUtil.schemaSeparator());
  }

  private static NameIdentifier normalizedTable(NameIdentifier requested) {
    GravitinoEnv env = GravitinoEnv.getInstance();
    return CapabilityHelpers.normalizeMetadataIdentifier(
        requested, Capability.Scope.TABLE, env.catalogManager(), env::entityStore);
  }

  private LoadTableResponse commitSchemaChange(
      IcebergRequestContext context, TableIdentifier table, UpdateTableRequest request) {
    GravitinoEnv env = GravitinoEnv.getInstance();
    TableDispatcher tables = env.internalTableDispatcher();
    if (tables == null) {
      return dispatcher.updateTable(context, table, request);
    }

    NameIdentifier requested = requestedTable(context, table);
    NameIdentifier ident = normalizedTable(requested);
    // Capture the registered column IDs under the same local lock as the commit and import.
    LoadTableResponse result =
        TreeLockUtils.doWithTreeLock(
            ident,
            LockType.WRITE,
            () -> {
              TableEntity stored;
              try {
                stored = env.entityStore().get(ident, Entity.EntityType.TABLE, TableEntity.class);
              } catch (NoSuchEntityException e) {
                return null;
              } catch (IOException e) {
                throw new RuntimeException("Failed to check table registration for " + ident, e);
              }
              CommitSchema base = new CommitSchema(stored.columns());
              List<UpdateRequirement> requirements = new ArrayList<>(request.requirements());
              requirements.add(base);
              UpdateTableRequest tracked =
                  request.identifier() == null
                      ? new UpdateTableRequest(requirements, request.updates())
                      : UpdateTableRequest.create(
                          request.identifier(), requirements, request.updates());
              LoadTableResponse response = dispatcher.updateTable(context, table, tracked);
              // Import as the committing user, only once Iceberg has accepted the new schema.
              tables.importTable(
                  requested, AuditInfo.EMPTY, base.columnIdChanges(response.tableMetadata()));
              return response;
            });
    if (result != null) {
      return result;
    }

    // A cold import may acquire its parent schema's write lock. Do it outside the table lock.
    LoadTableResponse response = dispatcher.updateTable(context, table, request);
    if (!registeredTablesOnly) {
      tables.importTable(requested, AuditInfo.EMPTY);
    }
    return response;
  }

  // Iceberg evaluates requirements against the actual base on every commit attempt. A separate
  // load before the commit could observe a stale schema, especially after a retry.
  private static final class CommitSchema implements UpdateRequirement {
    private final List<ColumnEntity> storedColumns;
    @Nullable private Schema schema;

    private CommitSchema(List<ColumnEntity> storedColumns) {
      this.storedColumns = storedColumns;
    }

    /** {@inheritDoc} */
    @Override
    public void validate(TableMetadata base) {
      schema = base.schema();
    }

    private Map<Long, Integer> columnIdChanges(TableMetadata committed) {
      if (schema == null
          || schema.schemaId() == committed.currentSchemaId()
          || storedColumns.size() != schema.columns().size()) {
        return Map.of();
      }
      StructType current = committed.schema().asStruct();
      Map<Long, Integer> changes = new HashMap<>();
      for (ColumnEntity column : storedColumns) {
        // Only bind a field to a Gravitino ID when the stored layout matches the commit base.
        if (column.position() < 0 || column.position() >= storedColumns.size()) {
          return Map.of();
        }
        NestedField field = schema.columns().get(column.position());
        if (!field.name().equals(column.name())) {
          return Map.of();
        }
        NestedField updated = current.field(field.fieldId());
        if (updated == null || !field.name().equals(updated.name())) {
          // Resolve renames by field ID when the catalog is loaded for import. The name in
          // this response may already belong to another field by then.
          changes.put(column.id(), updated == null ? null : field.fieldId());
        }
      }
      return changes;
    }
  }

  private void importTableAndSetOwner(
      IcebergRequestContext context, Namespace namespace, String tableName) {
    // Validate request metadata before the backend operation. An unexpected import failure must
    // propagate without deleting a table that another client may already have updated or recreated.
    importTableEntity(
        context.catalogName(),
        namespace,
        tableName,
        AuditInfo.builder().withCreator(context.userName()).withCreateTime(Instant.now()).build());
    IcebergOwnershipUtils.setTableOwner(
        metalake,
        context.catalogName(),
        namespace,
        tableName,
        context.userName(),
        GravitinoEnv.getInstance().internalOwnerDispatcher());
  }

  private void importTableEntity(String catalogName, Namespace namespace, String tableName) {
    importTableEntity(catalogName, namespace, tableName, AuditInfo.EMPTY);
  }

  private void importTableEntity(
      String catalogName, Namespace namespace, String tableName, AuditInfo auditInfo) {
    TableDispatcher tableDispatcher = GravitinoEnv.getInstance().internalTableDispatcher();
    if (tableDispatcher != null) {
      tableDispatcher.importTable(
          IcebergIdentifierUtils.toGravitinoTableIdentifier(
              metalake,
              catalogName,
              TableIdentifier.of(namespace, tableName),
              HierarchicalSchemaUtil.schemaSeparator()),
          auditInfo);
    }
  }

  private void dropWithoutAuthorization(
      IcebergRequestContext context,
      TableIdentifier table,
      boolean purgeRequested,
      NameIdentifier ident) {
    // Another replica can recreate the table at any point after the drop. Capture the registration
    // before calling Iceberg, since checking tableExists afterwards cannot identify the old table.
    EntityStore store = GravitinoEnv.getInstance().entityStore();
    Long expectedId;
    try {
      expectedId = store.getTableIdForDrop(ident);
    } catch (NoSuchEntityException missing) {
      expectedId = null;
    } catch (IOException e) {
      throw new RuntimeException("Failed to check table registration for " + ident, e);
    }

    dispatcher.dropTable(context, table, purgeRequested);
    if (expectedId == null) {
      // No registration to retire. A later import may already belong to a replacement.
      return;
    }
    try {
      store.deleteTableIfIdMatches(ident, expectedId);
    } catch (IOException | RuntimeException e) {
      // The backend drop succeeded. Retrying it by name could drop a replacement.
      LOG.warn(
          "Failed to retire registration {} for dropped Iceberg table {}", expectedId, ident, e);
    }
  }

  private void reconcileTableEntity(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    // IRC requests can be served by different Gravitino nodes. Without a distributed TreeLock,
    // another node may drop or recreate the same Iceberg table between the backend operation and
    // this hook's EntityStore mutation. Reconcile the local Gravitino entity with the Iceberg
    // backend state to avoid leaving stale/orphan table metadata in multi-node deployments.
    if (dispatcher.tableExists(context, tableIdentifier)) {
      importTableEntity(context.catalogName(), tableIdentifier.namespace(), tableIdentifier.name());
      return;
    }

    deleteTableEntity(requestedTable(context, tableIdentifier));

    if (dispatcher.tableExists(context, tableIdentifier)) {
      importTableEntity(context.catalogName(), tableIdentifier.namespace(), tableIdentifier.name());
    }
  }

  private void bestEffortReconcileTableEntity(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    try {
      reconcileTableEntity(context, tableIdentifier);
    } catch (RuntimeException e) {
      LOG.warn(
          "Failed to reconcile Gravitino table entity after the Iceberg backend operation "
              + "succeeded. catalog={}, table={}",
          context.catalogName(),
          tableIdentifier,
          e);
    }
  }

  private void deleteTableEntity(NameIdentifier ident) {
    EntityStore store = GravitinoEnv.getInstance().entityStore();
    try {
      if (store != null) {
        store.delete(ident, Entity.EntityType.TABLE);
      }
    } catch (NoSuchEntityException ignore) {
      // Ignore if the table entity does not exist.
    } catch (IOException ioe) {
      throw new RuntimeException("io exception when deleting table entity", ioe);
    }
  }
}
