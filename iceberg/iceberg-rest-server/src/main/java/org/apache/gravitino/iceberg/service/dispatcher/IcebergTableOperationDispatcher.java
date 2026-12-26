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

import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.metrics.CommitReport;
import org.apache.iceberg.metrics.MetricsReport;
import org.apache.iceberg.metrics.ScanReport;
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
 * The {@code IcebergTableOperationDispatcher} interface defines the public API for managing Iceberg
 * tables.
 */
public interface IcebergTableOperationDispatcher {

  /**
   * Reads the current table UUID for registration cleanup.
   *
   * @param context the request context
   * @param table the Iceberg identifier
   * @return the table UUID, or null for legacy metadata without a UUID
   */
  @Nullable
  default String tableUuid(IcebergRequestContext context, TableIdentifier table) {
    return loadTable(context, table).tableMetadata().uuid();
  }

  /**
   * Creates a new Iceberg table.
   *
   * @param context Iceberg REST request context information.
   * @param namespace The namespace within which the table should be created.
   * @param createTableRequest The request object containing the details for creating the table.
   * @return A {@link LoadTableResponse} object containing the result of the operation.
   */
  LoadTableResponse createTable(
      IcebergRequestContext context, Namespace namespace, CreateTableRequest createTableRequest);

  /**
   * Updates an Iceberg table.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @param updateTableRequest The request object containing the details for updating the table.
   * @return A {@link LoadTableResponse} object containing the result of the operation.
   */
  LoadTableResponse updateTable(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      UpdateTableRequest updateTableRequest);

  /**
   * Drops an Iceberg table.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @param purgeRequested Whether to purge the table.
   */
  void dropTable(
      IcebergRequestContext context, TableIdentifier tableIdentifier, boolean purgeRequested);

  /**
   * Loads an Iceberg table.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @return A {@link LoadTableResponse} object containing the result of the operation.
   */
  LoadTableResponse loadTable(IcebergRequestContext context, TableIdentifier tableIdentifier);

  /**
   * Lists Iceberg tables.
   *
   * @param context Iceberg REST request context information.
   * @param namespace The Iceberg namespace.
   * @return A {@link ListTablesResponse} object containing the list of table identifiers.
   */
  ListTablesResponse listTable(IcebergRequestContext context, Namespace namespace);

  /**
   * Check whether an Iceberg table exists.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @return Whether table exists.
   */
  boolean tableExists(IcebergRequestContext context, TableIdentifier tableIdentifier);

  /**
   * Checks that a metrics report can be recorded for an Iceberg table: the table must exist and the
   * report must name it.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier from the request path.
   * @param report The metrics report sent by the client.
   * @throws NoSuchTableException if the table does not exist.
   * @throws IllegalArgumentException if the report is of an unsupported type or names another
   *     table.
   */
  default void checkTableMetricsReport(
      IcebergRequestContext context, TableIdentifier tableIdentifier, MetricsReport report) {
    if (!tableExists(context, tableIdentifier)) {
      throw new NoSuchTableException("Table %s not found", tableIdentifier);
    }
    String reportedTableName;
    if (report instanceof CommitReport) {
      reportedTableName = ((CommitReport) report).tableName();
    } else if (report instanceof ScanReport) {
      reportedTableName = ((ScanReport) report).tableName();
    } else {
      throw new IllegalArgumentException("Unsupported metrics report type");
    }
    String tableName = tableIdentifier.name();
    String qualifiedTableName = tableIdentifier.toString();
    if (reportedTableName == null
        || (!tableName.equals(reportedTableName)
            && !qualifiedTableName.equals(reportedTableName)
            && !reportedTableName.endsWith("." + qualifiedTableName))) {
      throw new IllegalArgumentException(
          "Metrics report table name does not match the requested table");
    }
  }

  /**
   * Rename an Iceberg table.
   *
   * @param context Iceberg REST request context information.
   * @param renameTableRequest Rename table request information.
   */
  void renameTable(IcebergRequestContext context, RenameTableRequest renameTableRequest);

  /**
   * Get credentials for an Iceberg table.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @return A {@link LoadCredentialsResponse} object containing the credentials.
   */
  LoadCredentialsResponse getTableCredentials(
      IcebergRequestContext context, TableIdentifier tableIdentifier);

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
  PlanTableScanResponse planTableScan(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      PlanTableScanRequest scanRequest);

  /**
   * Fetch the result of a previously submitted async scan plan.
   *
   * <p>When {@link #planTableScan} returns a {@code SUBMITTED} status with a plan ID, clients use
   * this method to poll for the result.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @param planId The plan identifier returned by a prior {@link #planTableScan} call.
   * @return A {@link FetchPlanningResultResponse} containing the current plan status and, when
   *     complete, the scan tasks.
   * @throws org.apache.iceberg.exceptions.NoSuchPlanIdException if the plan ID is unknown.
   */
  FetchPlanningResultResponse fetchPlanningResult(
      IcebergRequestContext context, TableIdentifier tableIdentifier, String planId);

  /**
   * Cancel a previously submitted async scan plan.
   *
   * <p>When {@link #planTableScan} returns a {@code SUBMITTED} status with a plan ID, clients use
   * this method to cancel the in-progress plan.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @param planId The plan identifier returned by a prior {@link #planTableScan} call.
   * @throws org.apache.iceberg.exceptions.NoSuchPlanIdException if the plan ID is unknown.
   */
  void cancelPlanning(
      IcebergRequestContext context, TableIdentifier tableIdentifier, String planId);

  /**
   * Fetch the scan tasks for a {@code plan-task} returned by a prior {@link #planTableScan} call,
   * completing the second step of the Iceberg REST two-step scan planning protocol.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @param request The request carrying the {@code plan-task}.
   * @return A {@link FetchScanTasksResponse} containing the scan tasks for that plan task.
   */
  FetchScanTasksResponse fetchScanTasks(
      IcebergRequestContext context,
      TableIdentifier tableIdentifier,
      FetchScanTasksRequest request);

  /**
   * Retrieves the metadata file location for a table without loading full table metadata. This is
   * an optional fast path for catalogs that support cheap metadata location retrieval.
   *
   * @param context Iceberg REST request context information.
   * @param tableIdentifier The Iceberg table identifier.
   * @return an Optional containing the metadata file location, or empty if the catalog doesn't
   *     support this operation
   */
  Optional<String> getTableMetadataLocation(
      IcebergRequestContext context, TableIdentifier tableIdentifier);
}
