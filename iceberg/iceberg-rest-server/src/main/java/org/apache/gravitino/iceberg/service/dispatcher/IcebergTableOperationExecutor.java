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

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.auth.AuthConstants;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.credential.CredentialPrivilege;
import org.apache.gravitino.iceberg.common.utils.IcebergIdentifierUtils;
import org.apache.gravitino.iceberg.service.CatalogWrapperForREST;
import org.apache.gravitino.iceberg.service.IcebergCatalogWrapperManager;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.iceberg.service.cleanup.IcebergCleanupJob;
import org.apache.gravitino.iceberg.service.cleanup.IcebergCleanupManager;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IcebergTableOperationExecutor implements IcebergTableOperationDispatcher {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergTableOperationExecutor.class);

  private final IcebergCatalogWrapperManager icebergCatalogWrapperManager;
  private final Optional<IcebergCleanupManager> cleanupManager;

  private final Optional<IcebergNamespaceFence> namespaceFence;

  public IcebergTableOperationExecutor(
      IcebergCatalogWrapperManager icebergCatalogWrapperManager,
      Optional<IcebergCleanupManager> cleanupManager) {
    this(icebergCatalogWrapperManager, cleanupManager, Optional.empty());
  }

  /** Creates an executor with a namespace fence when a shared Gravitino store is available. */
  public IcebergTableOperationExecutor(
      IcebergCatalogWrapperManager icebergCatalogWrapperManager,
      Optional<IcebergCleanupManager> cleanupManager,
      Optional<IcebergNamespaceFence> namespaceFence) {
    this.namespaceFence = namespaceFence;
    this.icebergCatalogWrapperManager = icebergCatalogWrapperManager;
    this.cleanupManager = cleanupManager;
  }

  @Override
  public LoadTableResponse createTable(
      IcebergRequestContext context, Namespace namespace, CreateTableRequest createTableRequest) {
    TableEntity.NAME.validate(createTableRequest.name(), Entity.EntityType.TABLE);
    IcebergColumnFieldValidator.validateSchema(createTableRequest.schema());
    IcebergCleanupHelper.rejectIfBeingPurged(
        cleanupManager, context.catalogName(), namespace, createTableRequest.name());

    String authenticatedUser = context.userName();
    if (!AuthConstants.ANONYMOUS_USER.equals(authenticatedUser)) {
      String existingOwner = createTableRequest.properties().get(IcebergConstants.OWNER);

      // Override the owner as the authenticated user if different from authenticated user
      if (!authenticatedUser.equals(existingOwner)) {
        Map<String, String> properties = new HashMap<>(createTableRequest.properties());
        properties.put(IcebergConstants.OWNER, authenticatedUser);
        LOG.debug(
            "Overriding table owner from '{}' to authenticated user: '{}'",
            existingOwner,
            authenticatedUser);

        // CreateTableRequest is immutable, so we need to rebuild it with modified properties
        CreateTableRequest.Builder builder =
            CreateTableRequest.builder()
                .withName(createTableRequest.name())
                .withSchema(createTableRequest.schema())
                .withPartitionSpec(createTableRequest.spec())
                .withWriteOrder(createTableRequest.writeOrder())
                .withLocation(createTableRequest.location())
                .setProperties(properties);

        // Preserve the stageCreate flag when rebuilding the request
        if (createTableRequest.stageCreate()) {
          builder.stageCreate();
        }

        createTableRequest = builder.build();
      }
    }

    CatalogWrapperForREST wrapper =
        icebergCatalogWrapperManager.getCatalogWrapper(context.catalogName());
    CreateTableRequest request = createTableRequest;
    Supplier<LoadTableResponse> create =
        () -> wrapper.createTable(namespace, request, context.requestCredentialVending());
    return request.stageCreate() ? create.get() : publishTable(wrapper, namespace, create);
  }

  @Override
  public LoadTableResponse updateTable(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      UpdateTableRequest updateTableRequest) {
    boolean stagedCommit =
        updateTableRequest.requirements().stream()
            .anyMatch(UpdateRequirement.AssertTableDoesNotExist.class::isInstance);
    if (stagedCommit) {
      TableEntity.NAME.validate(tableIdentifier.name(), Entity.EntityType.TABLE);
    }
    IcebergColumnFieldValidator.validateUpdate(updateTableRequest);
    CatalogWrapperForREST wrapper =
        icebergCatalogWrapperManager.getCatalogWrapper(context.catalogName());
    Supplier<LoadTableResponse> update =
        () ->
            wrapper.updateTable(
                tableIdentifier,
                IcebergOwnerPropertyGuard.protect(updateTableRequest, context.userName()));
    return stagedCommit ? publishTable(wrapper, tableIdentifier.namespace(), update) : update.get();
  }

  @Override
  public void dropTable(
      IcebergRequestContext context, TableIdentifier tableIdentifier, boolean purgeRequested) {
    CatalogWrapperForREST wrapper =
        icebergCatalogWrapperManager.getCatalogWrapper(context.catalogName());
    if (!purgeRequested) {
      wrapper.dropTable(tableIdentifier);
      return;
    }

    // Async cleanup is opt-in per request and only wired in auxiliary mode; otherwise purge inline.
    if (!context.asyncPurge() || !wrapper.supportsAsyncPurge()) {
      wrapper.purgeTable(tableIdentifier);
      return;
    }

    // Async purge needs the cleanup manager, which only exists in auxiliary mode. A request may
    // still ask for async purge in standalone mode (empty manager); there is no async engine to
    // enqueue into, so we fall back to synchronous purge rather than fail the request.
    cleanupManager.ifPresentOrElse(
        manager -> {
          // Read the metadata location before dropping the catalog entry, then enqueue the job. The
          // job deletes only files reachable from this old metadata, so a table recreated at the
          // same name (with fresh metadata) is never touched.
          TableMetadata metadata = wrapper.loadTableMetadata(tableIdentifier);
          wrapper.dropTable(tableIdentifier);
          manager.addJob(
              new IcebergCleanupJob(
                  0L,
                  IcebergCleanupHelper.catalogId(context.catalogName()),
                  tableIdentifier.namespace().toString(),
                  tableIdentifier.name(),
                  metadata.metadataFileLocation(),
                  wrapper.fileIOImpl(),
                  wrapper.fileIOProperties(),
                  context.userName()));
        },
        () -> wrapper.purgeTable(tableIdentifier));
  }

  @Override
  public LoadTableResponse loadTable(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    CredentialPrivilege privilege = CredentialPrivilege.READ;
    if (context.requestCredentialVending()) {
      privilege = getCredentialPrivilege(context, tableIdentifier);
    }

    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .loadTable(tableIdentifier, context.requestCredentialVending(), privilege);
  }

  @Override
  public ListTablesResponse listTable(IcebergRequestContext context, Namespace namespace) {
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .listTable(namespace);
  }

  @Override
  public boolean tableExists(IcebergRequestContext context, TableIdentifier tableIdentifier) {
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .tableExists(tableIdentifier);
  }

  @Override
  public void renameTable(IcebergRequestContext context, RenameTableRequest renameTableRequest) {
    TableEntity.NAME.validate(renameTableRequest.destination().name(), Entity.EntityType.TABLE);
    icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .renameTable(renameTableRequest);
  }

  @Override
  public LoadCredentialsResponse getTableCredentials(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    CredentialPrivilege privilege = getCredentialPrivilege(context, tableIdentifier);
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .getTableCredentials(tableIdentifier, privilege);
  }

  private static CredentialPrivilege getCredentialPrivilege(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    String metalake = IcebergRESTServerContext.getInstance().metalakeName();
    String separator = HierarchicalSchemaUtil.schemaSeparator();
    NameIdentifier identifier =
        IcebergIdentifierUtils.toGravitinoTableIdentifier(
            metalake, context.catalogName(), tableIdentifier, separator);
    boolean writable =
        MetadataAuthzHelper.checkAccess(
            identifier,
            Entity.EntityType.TABLE,
            AuthorizationExpressionConstants.FILTER_MODIFY_TABLE_AUTHORIZATION_EXPRESSION);

    return writable ? CredentialPrivilege.WRITE : CredentialPrivilege.READ;
  }

  @Override
  public PlanTableScanResponse planTableScan(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      PlanTableScanRequest scanRequest) {
    CredentialPrivilege privilege = CredentialPrivilege.READ;
    if (context.requestCredentialVending()) {
      privilege = getCredentialPrivilege(context, tableIdentifier);
    }
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .planTableScan(tableIdentifier, scanRequest, context.requestCredentialVending(), privilege);
  }

  @Override
  public FetchPlanningResultResponse fetchPlanningResult(
      IcebergRequestContext context, TableIdentifier tableIdentifier, String planId) {
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .fetchPlanningResult(tableIdentifier, planId);
  }

  @Override
  public void cancelPlanning(
      IcebergRequestContext context, TableIdentifier tableIdentifier, String planId) {
    icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .cancelPlanning(tableIdentifier, planId);
  }

  @Override
  public FetchScanTasksResponse fetchScanTasks(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      FetchScanTasksRequest request) {
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .fetchScanTasks(tableIdentifier, request);
  }

  @Override
  public Optional<String> getTableMetadataLocation(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    return icebergCatalogWrapperManager
        .getCatalogWrapper(context.catalogName())
        .getTableMetadataLocation(tableIdentifier);
  }

  private LoadTableResponse publishTable(
      CatalogWrapperForREST wrapper, Namespace namespace, Supplier<LoadTableResponse> publish) {
    if (namespaceFence.isEmpty()
        || wrapper.isRESTCatalog()
        || !(wrapper.getCatalog() instanceof SupportsNamespaces)) {
      return publish.get();
    }
    return namespaceFence
        .get()
        .publish(
            () -> {
              if (!wrapper.namespaceExists(namespace)) {
                throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
              }
              return publish.get();
            });
  }
}
