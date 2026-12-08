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

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.iceberg.service.IcebergRESTUtils;
import org.apache.gravitino.listener.EventBus;
import org.apache.gravitino.listener.api.event.BaseEvent;
import org.apache.gravitino.listener.api.event.IcebergCancelPlanningEvent;
import org.apache.gravitino.listener.api.event.IcebergCancelPlanningFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergCancelPlanningPreEvent;
import org.apache.gravitino.listener.api.event.IcebergCreateTableEvent;
import org.apache.gravitino.listener.api.event.IcebergCreateTableFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergCreateTablePreEvent;
import org.apache.gravitino.listener.api.event.IcebergDropTableEvent;
import org.apache.gravitino.listener.api.event.IcebergDropTableFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergDropTablePreEvent;
import org.apache.gravitino.listener.api.event.IcebergFetchPlanningResultEvent;
import org.apache.gravitino.listener.api.event.IcebergFetchPlanningResultFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergFetchPlanningResultPreEvent;
import org.apache.gravitino.listener.api.event.IcebergFetchScanTasksEvent;
import org.apache.gravitino.listener.api.event.IcebergFetchScanTasksFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergFetchScanTasksPreEvent;
import org.apache.gravitino.listener.api.event.IcebergListTableEvent;
import org.apache.gravitino.listener.api.event.IcebergListTableFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergListTablePreEvent;
import org.apache.gravitino.listener.api.event.IcebergLoadTableCredentialEvent;
import org.apache.gravitino.listener.api.event.IcebergLoadTableCredentialFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergLoadTableCredentialPreEvent;
import org.apache.gravitino.listener.api.event.IcebergLoadTableEvent;
import org.apache.gravitino.listener.api.event.IcebergLoadTableFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergLoadTablePreEvent;
import org.apache.gravitino.listener.api.event.IcebergPlanTableScanEvent;
import org.apache.gravitino.listener.api.event.IcebergPlanTableScanFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergPlanTableScanPreEvent;
import org.apache.gravitino.listener.api.event.IcebergRenameTableEvent;
import org.apache.gravitino.listener.api.event.IcebergRenameTableFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergRenameTablePreEvent;
import org.apache.gravitino.listener.api.event.IcebergReportTableMetricsEvent;
import org.apache.gravitino.listener.api.event.IcebergReportTableMetricsFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergReportTableMetricsPreEvent;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.gravitino.listener.api.event.IcebergTableExistsEvent;
import org.apache.gravitino.listener.api.event.IcebergTableExistsFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergTableExistsPreEvent;
import org.apache.gravitino.listener.api.event.IcebergUpdateTableEvent;
import org.apache.gravitino.listener.api.event.IcebergUpdateTableFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergUpdateTablePreEvent;
import org.apache.gravitino.utils.RequestContext;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.metrics.MetricsReport;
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

/**
 * {@code IcebergTableEventDispatcher} is a decorator for {@link IcebergTableOperationExecutor} that
 * not only delegates table operations to the underlying dispatcher but also dispatches
 * corresponding events to an {@link org.apache.gravitino.listener.EventBus}.
 *
 * <p>Create, update, and load attach optional extras stashed on {@link RequestContext} so an inner
 * dispatcher can contribute {@code customInfo} to the terminal Iceberg event without publishing a
 * sibling event that consumers would have to correlate.
 */
public class IcebergTableEventDispatcher implements IcebergTableOperationDispatcher {

  private IcebergTableOperationDispatcher icebergTableOperationDispatcher;
  private EventBus eventBus;
  private String metalakeName;

  public IcebergTableEventDispatcher(
      IcebergTableOperationDispatcher icebergTableOperationDispatcher,
      EventBus eventBus,
      String metalakeName) {
    this.icebergTableOperationDispatcher = icebergTableOperationDispatcher;
    this.eventBus = eventBus;
    this.metalakeName = metalakeName;
  }

  @Override
  public LoadTableResponse createTable(
      IcebergRequestContext context, Namespace namespace, CreateTableRequest createTableRequest) {
    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, createTableRequest.name());
    NameIdentifier nameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), tableIdentifier);
    Optional<BaseEvent> transformedEvent =
        eventBus.dispatchEvent(
            new IcebergCreateTablePreEvent(context, nameIdentifier, createTableRequest));
    IcebergCreateTablePreEvent transformedCreateEvent =
        (IcebergCreateTablePreEvent) transformedEvent.get();
    LoadTableResponse loadTableResponse;
    try {
      loadTableResponse =
          icebergTableOperationDispatcher.createTable(
              context, namespace, transformedCreateEvent.createTableRequest());
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergCreateTableFailureEvent(
              contextWithAuditExtras(context),
              nameIdentifier,
              transformedCreateEvent.createTableRequest(),
              e));
      throw e;
    }
    eventBus.dispatchEvent(
        new IcebergCreateTableEvent(
            contextWithAuditExtras(context),
            nameIdentifier,
            transformedCreateEvent.createTableRequest(),
            loadTableResponse));
    return loadTableResponse;
  }

  @Override
  public LoadTableResponse updateTable(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      UpdateTableRequest updateTableRequest) {
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), tableIdentifier);
    Optional<BaseEvent> transformedEvent =
        eventBus.dispatchEvent(
            new IcebergUpdateTablePreEvent(context, gravitinoNameIdentifier, updateTableRequest));
    IcebergUpdateTablePreEvent transformedUpdateEvent =
        (IcebergUpdateTablePreEvent) transformedEvent.get();
    LoadTableResponse loadTableResponse;
    try {
      loadTableResponse =
          icebergTableOperationDispatcher.updateTable(
              context, tableIdentifier, transformedUpdateEvent.updateTableRequest());
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergUpdateTableFailureEvent(
              contextWithAuditExtras(context),
              gravitinoNameIdentifier,
              transformedUpdateEvent.updateTableRequest(),
              e));
      throw e;
    }
    eventBus.dispatchEvent(
        new IcebergUpdateTableEvent(
            contextWithAuditExtras(context),
            gravitinoNameIdentifier,
            transformedUpdateEvent.updateTableRequest(),
            loadTableResponse));
    return loadTableResponse;
  }

  @Override
  public void dropTable(
      IcebergRequestContext context, TableIdentifier tableIdentifier, boolean purgeRequested) {
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), tableIdentifier);
    eventBus.dispatchEvent(
        new IcebergDropTablePreEvent(context, gravitinoNameIdentifier, purgeRequested));
    try {
      icebergTableOperationDispatcher.dropTable(context, tableIdentifier, purgeRequested);
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergDropTableFailureEvent(context, gravitinoNameIdentifier, purgeRequested, e));
      throw e;
    }
    eventBus.dispatchEvent(
        new IcebergDropTableEvent(context, gravitinoNameIdentifier, purgeRequested));
  }

  @Override
  public LoadTableResponse loadTable(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), tableIdentifier);
    eventBus.dispatchEvent(new IcebergLoadTablePreEvent(context, gravitinoNameIdentifier));
    LoadTableResponse loadTableResponse;
    try {
      loadTableResponse = icebergTableOperationDispatcher.loadTable(context, tableIdentifier);
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergLoadTableFailureEvent(
              contextWithAuditExtras(context), gravitinoNameIdentifier, e));
      throw e;
    }
    eventBus.dispatchEvent(
        new IcebergLoadTableEvent(
            contextWithAuditExtras(context), gravitinoNameIdentifier, loadTableResponse));
    return loadTableResponse;
  }

  @Override
  public ListTablesResponse listTable(IcebergRequestContext context, Namespace namespace) {
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(metalakeName, context.catalogName(), namespace);
    eventBus.dispatchEvent(new IcebergListTablePreEvent(context, gravitinoNameIdentifier));
    try {
      ListTablesResponse listTablesResponse =
          icebergTableOperationDispatcher.listTable(context, namespace);
      List<TableIdentifier> identifiers = listTablesResponse.identifiers();
      eventBus.dispatchEvent(
          new IcebergListTableEvent(
              context, gravitinoNameIdentifier, identifiers != null ? identifiers.size() : -1));
      return listTablesResponse;
    } catch (Exception e) {
      eventBus.dispatchEvent(new IcebergListTableFailureEvent(context, gravitinoNameIdentifier, e));
      throw e;
    }
  }

  @Override
  public boolean tableExists(IcebergRequestContext context, TableIdentifier tableIdentifier) {
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), tableIdentifier);
    eventBus.dispatchEvent(new IcebergTableExistsPreEvent(context, gravitinoNameIdentifier));
    boolean isExists;
    try {
      isExists = icebergTableOperationDispatcher.tableExists(context, tableIdentifier);
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergTableExistsFailureEvent(context, gravitinoNameIdentifier, e));
      throw e;
    }
    eventBus.dispatchEvent(new IcebergTableExistsEvent(context, gravitinoNameIdentifier, isExists));
    return isExists;
  }

  @Override
  public void checkTableMetricsReport(
      IcebergRequestContext context, TableIdentifier tableIdentifier, MetricsReport report) {
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), tableIdentifier);
    eventBus.dispatchEvent(new IcebergReportTableMetricsPreEvent(context, gravitinoNameIdentifier));
    try {
      // The delegate checks existence without a table-exists event of its own: the client
      // reported metrics, it did not ask whether the table exists.
      icebergTableOperationDispatcher.checkTableMetricsReport(context, tableIdentifier, report);
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergReportTableMetricsFailureEvent(context, gravitinoNameIdentifier, e));
      throw e;
    }
    eventBus.dispatchEvent(new IcebergReportTableMetricsEvent(context, gravitinoNameIdentifier));
  }

  @Override
  public void renameTable(IcebergRequestContext context, RenameTableRequest renameTableRequest) {
    TableIdentifier sourceTable = renameTableRequest.source();
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), sourceTable);
    eventBus.dispatchEvent(
        new IcebergRenameTablePreEvent(context, gravitinoNameIdentifier, renameTableRequest));
    try {
      icebergTableOperationDispatcher.renameTable(context, renameTableRequest);
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergRenameTableFailureEvent(
              context, gravitinoNameIdentifier, renameTableRequest, e));
      throw e;
    }
    eventBus.dispatchEvent(
        new IcebergRenameTableEvent(context, gravitinoNameIdentifier, renameTableRequest));
  }

  /**
   * Get credentials for an Iceberg table.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @return A {@link org.apache.iceberg.rest.responses.LoadCredentialsResponse} object containing
   *     the credentials.
   */
  @Override
  public LoadCredentialsResponse getTableCredentials(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), tableIdentifier);
    eventBus.dispatchEvent(
        new IcebergLoadTableCredentialPreEvent(context, gravitinoNameIdentifier));
    LoadCredentialsResponse loadCredentialsResponse;
    try {
      loadCredentialsResponse =
          icebergTableOperationDispatcher.getTableCredentials(context, tableIdentifier);
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergLoadTableCredentialFailureEvent(context, gravitinoNameIdentifier, e));
      throw e;
    }
    eventBus.dispatchEvent(new IcebergLoadTableCredentialEvent(context, gravitinoNameIdentifier));
    return loadCredentialsResponse;
  }

  /**
   * Plan table scan and return scan tasks.
   *
   * <p>Dispatches pre/post events for table scan planning operation.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @param scanRequest The scan request parameters
   * @return A PlanTableScanResponse containing the scan plan with plan-id and tasks
   */
  @Override
  public PlanTableScanResponse planTableScan(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      PlanTableScanRequest scanRequest) {
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), tableIdentifier);
    eventBus.dispatchEvent(new IcebergPlanTableScanPreEvent(context, gravitinoNameIdentifier));
    PlanTableScanResponse planTableScanResponse;
    try {
      planTableScanResponse =
          icebergTableOperationDispatcher.planTableScan(context, tableIdentifier, scanRequest);
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergPlanTableScanFailureEvent(context, gravitinoNameIdentifier, e));
      throw e;
    }
    eventBus.dispatchEvent(new IcebergPlanTableScanEvent(context, gravitinoNameIdentifier));
    return planTableScanResponse;
  }

  /**
   * Fetch the scan tasks for a {@code plan-task} returned by a prior scan plan.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @param request The request carrying the {@code plan-task}.
   * @return A FetchScanTasksResponse containing the scan tasks for that plan task
   */
  @Override
  public FetchScanTasksResponse fetchScanTasks(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      FetchScanTasksRequest request) {
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), tableIdentifier);
    eventBus.dispatchEvent(new IcebergFetchScanTasksPreEvent(context, gravitinoNameIdentifier));
    FetchScanTasksResponse fetchScanTasksResponse;
    try {
      fetchScanTasksResponse =
          icebergTableOperationDispatcher.fetchScanTasks(context, tableIdentifier, request);
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergFetchScanTasksFailureEvent(context, gravitinoNameIdentifier, e));
      throw e;
    }
    eventBus.dispatchEvent(new IcebergFetchScanTasksEvent(context, gravitinoNameIdentifier));
    return fetchScanTasksResponse;
  }

  @Override
  public FetchPlanningResultResponse fetchPlanningResult(
      IcebergRequestContext context, TableIdentifier tableIdentifier, String planId) {
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), tableIdentifier);
    eventBus.dispatchEvent(
        new IcebergFetchPlanningResultPreEvent(context, gravitinoNameIdentifier));
    FetchPlanningResultResponse response;
    try {
      response =
          icebergTableOperationDispatcher.fetchPlanningResult(context, tableIdentifier, planId);
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergFetchPlanningResultFailureEvent(context, gravitinoNameIdentifier, e));
      throw e;
    }
    eventBus.dispatchEvent(new IcebergFetchPlanningResultEvent(context, gravitinoNameIdentifier));
    return response;
  }

  @Override
  public void cancelPlanning(
      IcebergRequestContext context, TableIdentifier tableIdentifier, String planId) {
    NameIdentifier gravitinoNameIdentifier =
        IcebergRESTUtils.getGravitinoNameIdentifier(
            metalakeName, context.catalogName(), tableIdentifier);
    eventBus.dispatchEvent(new IcebergCancelPlanningPreEvent(context, gravitinoNameIdentifier));
    try {
      icebergTableOperationDispatcher.cancelPlanning(context, tableIdentifier, planId);
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new IcebergCancelPlanningFailureEvent(context, gravitinoNameIdentifier, e));
      throw e;
    }
    eventBus.dispatchEvent(new IcebergCancelPlanningEvent(context, gravitinoNameIdentifier));
  }

  @Override
  public Optional<String> getTableMetadataLocation(
      IcebergRequestContext context, TableIdentifier tableIdentifier) {
    return icebergTableOperationDispatcher.getTableMetadataLocation(context, tableIdentifier);
  }

  /**
   * Takes extras stashed on {@link RequestContext} and returns a context that carries them. The
   * take is destructive so a later operation on the same thread cannot see this request's extras.
   */
  private static IcebergRequestContext contextWithAuditExtras(IcebergRequestContext context) {
    Map<String, String> extras = RequestContext.takeAuditExtras();
    return extras.isEmpty() ? context : context.withAuditExtras(extras);
  }
}
