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

package org.apache.gravitino.iceberg.service.rest;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.client.Entity;
import javax.ws.rs.client.Invocation;
import javax.ws.rs.core.Application;
import javax.ws.rs.core.EntityTag;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status;
import javax.ws.rs.core.UriInfo;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.exceptions.IllegalNameIdentifierException;
import org.apache.gravitino.iceberg.service.IcebergRESTUtils;
import org.apache.gravitino.iceberg.service.dispatcher.IcebergTableOperationDispatcher;
import org.apache.gravitino.iceberg.service.extension.DummyCredentialProvider;
import org.apache.gravitino.iceberg.service.idempotency.IcebergIdempotencyManager;
import org.apache.gravitino.iceberg.service.metrics.IcebergMetricsManager;
import org.apache.gravitino.iceberg.service.restriction.IcebergReadRestrictionLoader;
import org.apache.gravitino.listener.api.event.Event;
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
import org.apache.gravitino.listener.api.event.IcebergFetchScanTasksFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergFetchScanTasksPreEvent;
import org.apache.gravitino.listener.api.event.IcebergListTableEvent;
import org.apache.gravitino.listener.api.event.IcebergListTableFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergListTablePreEvent;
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
import org.apache.gravitino.listener.api.event.IcebergTableExistsPreEvent;
import org.apache.gravitino.listener.api.event.IcebergUpdateTableEvent;
import org.apache.gravitino.listener.api.event.IcebergUpdateTableFailureEvent;
import org.apache.gravitino.listener.api.event.IcebergUpdateTablePreEvent;
import org.apache.gravitino.listener.api.event.OperationType;
import org.apache.gravitino.server.ServerConfig;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.iceberg.GenericBlobMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.UpdateRequirements;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.metrics.CommitReport;
import org.apache.iceberg.metrics.ImmutableCommitMetricsResult;
import org.apache.iceberg.metrics.ImmutableCommitReport;
import org.apache.iceberg.rest.PlanStatus;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.FetchScanTasksRequest;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.ReportMetricsRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.BooleanType;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StringType;
import org.apache.iceberg.util.JsonUtil;
import org.glassfish.jersey.internal.inject.AbstractBinder;
import org.glassfish.jersey.server.ResourceConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;
import org.opentest4j.AssertionFailedError;

@SuppressWarnings("deprecation")
public class TestIcebergTableOperations extends IcebergNamespaceTestBase {

  private static final Schema tableSchema =
      new Schema(NestedField.of(1, false, "foo_string", StringType.get()));

  // Optional: IRC schema checks reject a new required field without an initial default even when
  // the table has no snapshots (#14429).
  private static final Schema newTableSchema =
      new Schema(NestedField.of(2, true, "foo_string1", StringType.get()));

  private DummyEventListener dummyEventListener;

  @Override
  protected Application configure() {
    this.dummyEventListener = new DummyEventListener();
    ResourceConfig resourceConfig =
        IcebergRestTestUtil.getIcebergResourceConfig(
            MockIcebergTableOperations.class, true, Arrays.asList(dummyEventListener));
    // create namespace before each table test
    resourceConfig.register(MockIcebergNamespaceOperations.class);
    resourceConfig.register(MockIcebergTableRenameOperations.class);

    // register a mock HttpServletRequest with user info
    resourceConfig.register(
        new AbstractBinder() {
          @Override
          protected void configure() {
            HttpServletRequest mockRequest = Mockito.mock(HttpServletRequest.class);
            Mockito.when(mockRequest.getUserPrincipal()).thenReturn(() -> "test-user");
            bind(mockRequest).to(HttpServletRequest.class);
          }
        });

    GravitinoAuthorizerProvider provider = GravitinoAuthorizerProvider.getInstance();
    provider.initialize(new ServerConfig());

    return resourceConfig;
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testCreateTable(Namespace namespace) {
    verifyCreateTableFail(namespace, "create_foo1", 404);
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergCreateTablePreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergCreateTableFailureEvent);

    verifyCreateNamespaceSucc(namespace);

    verifyCreateTableSucc(namespace, "create_foo1");
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergCreateTablePreEvent);
    Assertions.assertTrue(dummyEventListener.popPostEvent() instanceof IcebergCreateTableEvent);

    verifyCreateTableFail(namespace, "create_foo1", 409);
    verifyCreateTableFail(namespace, "", 400);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testLoadTable(Namespace namespace) {
    verifyLoadTableFail(namespace, "load_foo1", 404);
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergLoadTablePreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergLoadTableFailureEvent);

    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "load_foo1");

    dummyEventListener.clearEvent();
    verifyLoadTableSucc(namespace, "load_foo1");
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergLoadTablePreEvent);
    Assertions.assertTrue(dummyEventListener.popPostEvent() instanceof IcebergLoadTableEvent);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testPlanTableScan(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "plan_scan_table", true);

    dummyEventListener.clearEvent();
    TableMetadata metadata = getTableMeta(namespace, "plan_scan_table");
    Long snapshotId =
        metadata.currentSnapshot() == null ? null : metadata.currentSnapshot().snapshotId();
    JsonNode planResponse = verifyPlanTableScanSucc(namespace, "plan_scan_table", snapshotId);

    Assertions.assertEquals(PlanStatus.COMPLETED.status(), planResponse.get("status").asText());
    Assertions.assertTrue(planResponse.has("file-scan-tasks"));
    Assertions.assertTrue(planResponse.get("file-scan-tasks").isArray());
    Assertions.assertTrue(planResponse.get("file-scan-tasks").size() > 0);
    Assertions.assertFalse(
        planResponse.has("plan-tasks"),
        "Iceberg 1.11+ plan scan must not emit legacy plan-tasks JSON");

    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergPlanTableScanPreEvent);
    Assertions.assertTrue(dummyEventListener.popPostEvent() instanceof IcebergPlanTableScanEvent);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testPlanTableScanTableNotFound(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    dummyEventListener.clearEvent();

    verifyPlanTableScanFail(namespace, "missing_table", 404);

    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergPlanTableScanPreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergPlanTableScanFailureEvent);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testPlanTableScanWithIncrementalAppendScanValidRange(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "incremental_scan_valid_table", true);

    dummyEventListener.clearEvent();
    TableMetadata metadata = getTableMeta(namespace, "incremental_scan_valid_table");

    // generatePlanData=true creates two snapshots: one from table creation, one from
    // appendSampleData
    List<Snapshot> snapshots = metadata.snapshots();
    Assertions.assertNotNull(snapshots, "Snapshots should not be null");
    Assertions.assertTrue(snapshots.size() >= 2, "Should have at least 2 snapshots");

    Snapshot endSnapshot = snapshots.get(snapshots.size() - 1);
    Long endSnapshotId = endSnapshot.snapshotId();
    Long startSnapshotId = endSnapshot.parentId();
    Assertions.assertNotNull(
        startSnapshotId, "End snapshot should have a parent snapshot for incremental scan");

    JsonNode planResponse =
        verifyPlanTableScanSuccWithRange(
            namespace, "incremental_scan_valid_table", startSnapshotId, endSnapshotId);
    Assertions.assertEquals(PlanStatus.COMPLETED.status(), planResponse.get("status").asText());
    Assertions.assertTrue(planResponse.has("file-scan-tasks"));
    Assertions.assertTrue(planResponse.get("file-scan-tasks").isArray());
    Assertions.assertFalse(
        planResponse.has("plan-tasks"),
        "Iceberg 1.11+ plan scan must not emit legacy plan-tasks JSON");

    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergPlanTableScanPreEvent);
    Assertions.assertTrue(dummyEventListener.popPostEvent() instanceof IcebergPlanTableScanEvent);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testFetchScanTasksUnknownPlanTask(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "fetch_tasks_table", true);

    dummyEventListener.clearEvent();

    // Scan planning hands out no plan tasks yet, so every plan task presented here is one this
    // server never issued, reported as 404 per the Iceberg REST spec.
    Response response =
        doFetchScanTasks(
            namespace, "fetch_tasks_table", new FetchScanTasksRequest("not-a-plan-task"));
    Assertions.assertEquals(Status.NOT_FOUND.getStatusCode(), response.getStatus());

    // Assert on the error payload, not just the status: an unregistered route would also yield
    // 404, which would let this test pass without the endpoint existing.
    ErrorResponse error = response.readEntity(ErrorResponse.class);
    Assertions.assertEquals("NoSuchPlanTaskException", error.type());
    Assertions.assertTrue(
        error.message().contains("not-a-plan-task"),
        "Error message should name the rejected plan task, but was: " + error.message());

    Assertions.assertTrue(
        dummyEventListener.popPreEvent() instanceof IcebergFetchScanTasksPreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergFetchScanTasksFailureEvent);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testFetchScanTasksTableNotFound(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    dummyEventListener.clearEvent();

    // A missing table is reported as a missing table, not masked as an unknown plan task.
    Response response =
        doFetchScanTasks(namespace, "missing_table", new FetchScanTasksRequest("any-plan-task"));
    Assertions.assertEquals(Status.NOT_FOUND.getStatusCode(), response.getStatus());

    ErrorResponse error = response.readEntity(ErrorResponse.class);
    Assertions.assertEquals("NoSuchTableException", error.type());

    Assertions.assertTrue(
        dummyEventListener.popPreEvent() instanceof IcebergFetchScanTasksPreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergFetchScanTasksFailureEvent);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testScanPlanningEndpointsRejectMissingRequestBody(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "empty_body_table", true);

    // Jersey hands the resource method a null entity when the body is absent. Both scan planning
    // endpoints must report that as a 400 rather than letting a downstream NPE become a 500.
    for (String endpoint : new String[] {"plan", "tasks"}) {
      Response response =
          getTableClientBuilder(namespace, Optional.of("empty_body_table/" + endpoint))
              .post(Entity.entity("", MediaType.APPLICATION_JSON_TYPE));
      Assertions.assertEquals(
          Status.BAD_REQUEST.getStatusCode(),
          response.getStatus(),
          "Empty body on /" + endpoint + " should be a 400, not a 500");
    }
    // No events are asserted here: the request is rejected at the REST boundary before it reaches
    // the dispatcher chain, so no operation event is dispatched.
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testDropTable(Namespace namespace) {
    verifyDropTableFail(namespace, "drop_foo1", 404);
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergDropTablePreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergDropTableFailureEvent);

    verifyCreateNamespaceSucc(namespace);
    verifyDropTableFail(namespace, "drop_foo1", 404);

    verifyCreateTableSucc(namespace, "drop_foo1");

    dummyEventListener.clearEvent();
    verifyDropTableSucc(namespace, "drop_foo1");
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergDropTablePreEvent);
    Assertions.assertTrue(dummyEventListener.popPostEvent() instanceof IcebergDropTableEvent);

    verifyLoadTableFail(namespace, "drop_foo1", 404);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testUpdateTable(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "update_foo1");
    TableMetadata metadata = getTableMeta(namespace, "update_foo1");

    dummyEventListener.clearEvent();
    verifyUpdateSucc(namespace, "update_foo1", metadata);
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergUpdateTablePreEvent);
    Assertions.assertTrue(dummyEventListener.popPostEvent() instanceof IcebergUpdateTableEvent);

    verifyDropTableSucc(namespace, "update_foo1");

    dummyEventListener.clearEvent();
    verifyUpdateTableFail(namespace, "update_foo1", 404, metadata);
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergUpdateTablePreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergUpdateTableFailureEvent);

    verifyDropNamespaceSucc(namespace);
    verifyUpdateTableFail(namespace, "update_foo1", 404, metadata);
  }

  @ParameterizedTest
  @MethodSource(
      "org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testPrefixesAndNamespaces")
  void testListTables(String prefix, Namespace namespace) {
    setUrlPathWithPrefix(prefix);
    verifyListTableFail(namespace, 404);
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergListTablePreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergListTableFailureEvent);

    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "list_foo1");
    verifyCreateTableSucc(namespace, "list_foo2");

    dummyEventListener.clearEvent();
    verifyListTableSucc(namespace, ImmutableSet.of("list_foo1", "list_foo2"));
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergListTablePreEvent);
    Event listTablePostEvent = dummyEventListener.popPostEvent();
    Assertions.assertTrue(listTablePostEvent instanceof IcebergListTableEvent);
    Assertions.assertEquals(2, ((IcebergListTableEvent) listTablePostEvent).resultCount());
  }

  @ParameterizedTest
  @MethodSource(
      "org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testPrefixesAndNamespaces")
  void testListTablesWithPagination(String prefix, Namespace namespace) {
    setUrlPathWithPrefix(prefix);
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "page_t1");
    verifyCreateTableSucc(namespace, "page_t2");
    verifyCreateTableSucc(namespace, "page_t3");

    dummyEventListener.clearEvent();

    String tablePath =
        IcebergRestTestUtil.NAMESPACE_PATH
            + "/"
            + RESTUtil.encodeNamespace(
                namespace, IcebergRESTUtils.NAMESPACE_SEPARATOR_URLENCODED_UTF_8)
            + "/tables";
    // pageSize alone must not truncate the list.
    try (Response response =
        getIcebergClientBuilder(tablePath, Optional.of(ImmutableMap.of("pageSize", "2"))).get()) {
      Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
      ListTablesResponse all = response.readEntity(ListTablesResponse.class);
      Assertions.assertEquals(3, all.identifiers().size());
      Assertions.assertNull(all.nextPageToken());
    }

    // An empty pageToken starts paging.
    Response firstPageResponse =
        getIcebergClientBuilder(
                tablePath, Optional.of(ImmutableMap.of("pageToken", "", "pageSize", "2")))
            .get();
    Assertions.assertEquals(Status.OK.getStatusCode(), firstPageResponse.getStatus());
    ListTablesResponse firstPage = firstPageResponse.readEntity(ListTablesResponse.class);
    Assertions.assertEquals(2, firstPage.identifiers().size());
    Assertions.assertNotNull(firstPage.nextPageToken());

    // Second page using nextPageToken
    Response secondPageResponse =
        getIcebergClientBuilder(
                tablePath,
                Optional.of(
                    ImmutableMap.of("pageToken", firstPage.nextPageToken(), "pageSize", "2")))
            .get();
    Assertions.assertEquals(Status.OK.getStatusCode(), secondPageResponse.getStatus());
    ListTablesResponse secondPage = secondPageResponse.readEntity(ListTablesResponse.class);
    Assertions.assertEquals(1, secondPage.identifiers().size());
    Assertions.assertNull(secondPage.nextPageToken());

    // Verify combined results
    Set<String> paginatedNames =
        java.util.stream.Stream.concat(
                firstPage.identifiers().stream(), secondPage.identifiers().stream())
            .map(id -> id.name())
            .collect(Collectors.toSet());
    Assertions.assertEquals(ImmutableSet.of("page_t1", "page_t2", "page_t3"), paginatedNames);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testTableExits(Namespace namespace) {
    verifyTableExistsStatusCode(namespace, "exists_foo2", 404);
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergTableExistsPreEvent);
    Event postEvent = dummyEventListener.popPostEvent();
    Assertions.assertTrue(postEvent instanceof IcebergTableExistsEvent);
    Assertions.assertEquals(false, ((IcebergTableExistsEvent) postEvent).isExists());

    verifyCreateNamespaceSucc(namespace);
    verifyTableExistsStatusCode(namespace, "exists_foo2", 404);

    verifyCreateTableSucc(namespace, "exists_foo1");
    dummyEventListener.clearEvent();
    verifyTableExistsStatusCode(namespace, "exists_foo1", 204);
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergTableExistsPreEvent);
    postEvent = dummyEventListener.popPostEvent();
    Assertions.assertTrue(postEvent instanceof IcebergTableExistsEvent);
    Assertions.assertEquals(true, ((IcebergTableExistsEvent) postEvent).isExists());

    verifyLoadTableSucc(namespace, "exists_foo1");
  }

  @ParameterizedTest
  @MethodSource(
      "org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testPrefixesAndNamespaces")
  void testRenameTable(String prefix, Namespace namespace) {
    setUrlPathWithPrefix(prefix);
    // namespace not exits
    verifyRenameTableFail(namespace, "rename_foo1", "rename_foo3", 404);
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergRenameTablePreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergRenameTableFailureEvent);

    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "rename_foo1");

    dummyEventListener.clearEvent();
    // rename
    verifyRenameTableSucc(namespace, "rename_foo1", "rename_foo2");
    Assertions.assertTrue(dummyEventListener.popPreEvent() instanceof IcebergRenameTablePreEvent);
    Assertions.assertTrue(dummyEventListener.popPostEvent() instanceof IcebergRenameTableEvent);

    verifyLoadTableFail(namespace, "rename_foo1", 404);
    verifyLoadTableSucc(namespace, "rename_foo2");

    // source table not exists
    verifyRenameTableFail(namespace, "rename_foo1", "rename_foo3", 404);

    // dest table exists
    verifyCreateTableSucc(namespace, "rename_foo3");
    verifyRenameTableFail(namespace, "rename_foo2", "rename_foo3", 409);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testReportTableMetrics(Namespace namespace) {

    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "metrics_foo1");

    ImmutableCommitMetricsResult commitMetrics = ImmutableCommitMetricsResult.builder().build();
    CommitReport commitReport =
        ImmutableCommitReport.builder()
            .tableName("metrics_foo1")
            .snapshotId(-1)
            .sequenceNumber(-1)
            .operation("append")
            .commitMetrics(commitMetrics)
            .build();
    ReportMetricsRequest request = ReportMetricsRequest.of(commitReport);
    dummyEventListener.clearEvent();
    Response response =
        getReportMetricsClientBuilder("metrics_foo1", namespace)
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Status.NO_CONTENT.getStatusCode(), response.getStatus());
    // The report is recorded as its own operation, with no table-exists event for the check.
    Assertions.assertInstanceOf(
        IcebergReportTableMetricsPreEvent.class, dummyEventListener.popPreEvent());
    Assertions.assertInstanceOf(
        IcebergReportTableMetricsEvent.class, dummyEventListener.popPostEvent());
    Assertions.assertThrows(AssertionFailedError.class, dummyEventListener::popPostEvent);
    Assertions.assertThrows(AssertionFailedError.class, dummyEventListener::popPreEvent);

    ReportMetricsRequest qualifiedRequest =
        ReportMetricsRequest.of(
            ImmutableCommitReport.builder()
                .tableName("client_catalog." + namespace + ".metrics_foo1")
                .snapshotId(-1)
                .sequenceNumber(-1)
                .operation("append")
                .commitMetrics(commitMetrics)
                .build());
    Response qualifiedResponse =
        getReportMetricsClientBuilder("metrics_foo1", namespace)
            .post(Entity.entity(qualifiedRequest, MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(Status.NO_CONTENT.getStatusCode(), qualifiedResponse.getStatus());

    dummyEventListener.clearEvent();
    Response missingTableResponse =
        getReportMetricsClientBuilder("missing_metrics_table", namespace)
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(Status.NOT_FOUND.getStatusCode(), missingTableResponse.getStatus());
    Event failure = dummyEventListener.popPostEvent();
    Assertions.assertInstanceOf(IcebergReportTableMetricsFailureEvent.class, failure);
    Assertions.assertEquals(OperationType.REPORT_TABLE_METRICS, failure.operationType());

    ReportMetricsRequest mismatchedRequest =
        ReportMetricsRequest.of(
            ImmutableCommitReport.builder()
                .tableName("another_table")
                .snapshotId(-1)
                .sequenceNumber(-1)
                .operation("append")
                .commitMetrics(commitMetrics)
                .build());
    Response mismatchedTableResponse =
        getReportMetricsClientBuilder("metrics_foo1", namespace)
            .post(Entity.entity(mismatchedRequest, MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(
        Status.BAD_REQUEST.getStatusCode(), mismatchedTableResponse.getStatus());

    ReportMetricsRequest mismatchedNamespaceRequest =
        ReportMetricsRequest.of(
            ImmutableCommitReport.builder()
                .tableName("client_catalog.other_namespace.metrics_foo1")
                .snapshotId(-1)
                .sequenceNumber(-1)
                .operation("append")
                .commitMetrics(commitMetrics)
                .build());
    Response mismatchedNamespaceResponse =
        getReportMetricsClientBuilder("metrics_foo1", namespace)
            .post(Entity.entity(mismatchedNamespaceRequest, MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(
        Status.BAD_REQUEST.getStatusCode(), mismatchedNamespaceResponse.getStatus());
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testCreateTableWithCredentialVending(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);

    // create the table without credential vending
    Response response = doCreateTable(namespace, "create_without_credential_vending");
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    LoadTableResponse loadTableResponse = response.readEntity(LoadTableResponse.class);
    Assertions.assertTrue(!loadTableResponse.config().containsKey(Credential.CREDENTIAL_TYPE));

    // create the table with credential vending
    String tableName = "create_with_credential_vending";
    String localLocation = "file:///tmp/" + tableName;
    response = doCreateTableWithCredentialVending(namespace, tableName, localLocation);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    loadTableResponse = response.readEntity(LoadTableResponse.class);
    Assertions.assertTrue(!loadTableResponse.config().containsKey(Credential.CREDENTIAL_TYPE));

    String s3TableName = "create_with_credential_vending_s3";
    String s3Location = "s3://dummy-bucket/" + s3TableName;
    response = doCreateTableWithCredentialVending(namespace, s3TableName, s3Location);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    LoadTableResponse s3LoadTableResponse = response.readEntity(LoadTableResponse.class);
    Assertions.assertEquals(
        DummyCredentialProvider.DUMMY_CREDENTIAL_TYPE,
        s3LoadTableResponse.config().get(Credential.CREDENTIAL_TYPE));

    // load the table without credential vending
    response = doLoadTable(namespace, tableName);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    loadTableResponse = response.readEntity(LoadTableResponse.class);
    Assertions.assertTrue(!loadTableResponse.config().containsKey(Credential.CREDENTIAL_TYPE));

    // load the table with credential vending
    response = doLoadTableWithCredentialVending(namespace, tableName);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    loadTableResponse = response.readEntity(LoadTableResponse.class);
    Assertions.assertTrue(!loadTableResponse.config().containsKey(Credential.CREDENTIAL_TYPE));

    response = doLoadTableWithCredentialVending(namespace, s3TableName);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    loadTableResponse = response.readEntity(LoadTableResponse.class);
    Assertions.assertEquals(
        DummyCredentialProvider.DUMMY_CREDENTIAL_TYPE,
        loadTableResponse.config().get(Credential.CREDENTIAL_TYPE));
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testInvalidRequestBodiesReturnBadRequest(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "bad_body_tbl");

    // Malformed JSON must get an Iceberg ErrorModel, not Jackson's text/plain message.
    assertBadRequest(
        getTableClientBuilder(namespace, Optional.empty())
            .post(Entity.entity("{\"name\": \"t\", ", MediaType.APPLICATION_JSON_TYPE)),
        "malformed JSON");
    // An empty object is valid JSON but not a valid CreateTableRequest.
    assertBadRequest(
        getTableClientBuilder(namespace, Optional.empty())
            .post(Entity.entity("{}", MediaType.APPLICATION_JSON_TYPE)),
        null);
    // An update action the server does not know is a client error, with Iceberg's own message.
    assertBadRequest(
        getTableClientBuilder(namespace, Optional.of("bad_body_tbl"))
            .post(
                Entity.entity(
                    "{\"requirements\": [], \"updates\": [{\"action\": \"no-such-action\"}]}",
                    MediaType.APPLICATION_JSON_TYPE)),
        "no-such-action");
    // A transform the column type does not support: day() on a string column.
    assertBadRequest(
        getTableClientBuilder(namespace, Optional.empty())
            .post(
                Entity.entity(
                    "{\"name\": \"bad_transform_tbl\", \"schema\": {\"type\": \"struct\","
                        + " \"schema-id\": 0, \"fields\": [{\"id\": 1, \"name\": \"s\","
                        + " \"required\": true, \"type\": \"string\"}]}, \"partition-spec\":"
                        + " {\"spec-id\": 0, \"fields\": [{\"name\": \"s_day\", \"transform\":"
                        + " \"day\", \"source-id\": 1, \"field-id\": 1000}]}}",
                    MediaType.APPLICATION_JSON_TYPE)),
        null);
    // A format version that is not a number, or not one the table spec defines.
    for (String version : new String[] {"abc", "0", "4"}) {
      CreateTableRequest request =
          CreateTableRequest.builder()
              .withName("bad_version_tbl")
              .withSchema(tableSchema)
              .setProperties(ImmutableMap.of("format-version", version))
              .build();
      assertBadRequest(
          getTableClientBuilder(namespace, Optional.empty())
              .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE)),
          version);
    }
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testSetDefaultToUnknownSpecOrSortOrderReturnsBadRequest(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "bad_default_tbl");

    for (MetadataUpdate update :
        new MetadataUpdate[] {
          new MetadataUpdate.SetDefaultPartitionSpec(42), new MetadataUpdate.SetDefaultSortOrder(42)
        }) {
      UpdateTableRequest request =
          new UpdateTableRequest(ImmutableList.of(), ImmutableList.of(update));
      assertBadRequest(
          getTableClientBuilder(namespace, Optional.of("bad_default_tbl"))
              .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE)),
          "42");
    }
    // The table must still load: the rejected updates were not committed.
    Assertions.assertEquals(
        Status.OK.getStatusCode(),
        getTableClientBuilder(namespace, Optional.of("bad_default_tbl")).get().getStatus());
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testAddV3ColumnToV2TableReturnsBadRequest(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    String tableName = "v2_add_v3_col";
    CreateTableRequest create =
        CreateTableRequest.builder()
            .withName(tableName)
            .withSchema(tableSchema)
            .setProperties(ImmutableMap.of("format-version", "2"))
            .build();
    try (Response createResponse =
        getTableClientBuilder(namespace, Optional.empty())
            .post(Entity.entity(create, MediaType.APPLICATION_JSON_TYPE))) {
      Assertions.assertEquals(Status.OK.getStatusCode(), createResponse.getStatus());
    }

    Schema evolved =
        new Schema(
            NestedField.of(1, false, "foo_string", StringType.get()),
            NestedField.optional(2, "payload", Types.VariantType.get()));
    UpdateTableRequest request =
        new UpdateTableRequest(
            ImmutableList.of(),
            ImmutableList.of(
                new MetadataUpdate.AddSchema(evolved), new MetadataUpdate.SetCurrentSchema(-1)));
    assertBadRequest(
        getTableClientBuilder(namespace, Optional.of(tableName))
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE)),
        "variant is not supported until v3");
    Assertions.assertEquals(
        Status.OK.getStatusCode(),
        getTableClientBuilder(namespace, Optional.of(tableName)).get().getStatus());
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testCreateWithV3TypeAndDefaultFormatVersionReturnsBadRequest(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    Schema variantSchema = new Schema(NestedField.optional(1, "payload", Types.VariantType.get()));
    CreateTableRequest request =
        CreateTableRequest.builder()
            .withName("create_variant_default_v2")
            .withSchema(variantSchema)
            .build();
    assertBadRequest(
        getTableClientBuilder(namespace, Optional.empty())
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE)),
        "variant is not supported until v3");
    verifyLoadTableFail(namespace, "create_variant_default_v2", 404);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testCreateWithInvalidTruncateReturnsBadRequest(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    for (boolean staged : new boolean[] {false, true}) {
      for (String version : new String[] {null, "2", "3"}) {
        for (String definition :
            new String[] {
              "\"partition-spec\": {\"spec-id\": 0, \"fields\": [{\"source-id\": 1,"
                  + " \"field-id\": 1000, \"name\": \"p\", \"transform\": \"truncate[4]\"}]}",
              "\"write-order\": {\"order-id\": 1, \"fields\": [{\"source-id\": 1,"
                  + " \"transform\": \"truncate[4]\", \"direction\": \"asc\","
                  + " \"null-order\": \"nulls-first\"}]}"
            }) {
          String request =
              String.format(
                  "{\"name\": \"bad_truncate_tbl\", \"schema\": {\"type\": \"struct\","
                      + " \"schema-id\": 0, \"fields\": [{\"id\": 1, \"name\": \"b\","
                      + " \"required\": false, \"type\": \"boolean\"}]}, %s,"
                      + " \"stage-create\": %b, \"properties\": %s}",
                  definition,
                  staged,
                  version == null ? "{}" : "{\"format-version\": \"" + version + "\"}");
          try (Response response =
              getTableClientBuilder(namespace, Optional.empty())
                  .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE))) {
            assertBadRequest(response, "Cannot truncate type: boolean");
          }
          verifyLoadTableFail(namespace, "bad_truncate_tbl", 404);
        }
      }
    }
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testInvalidTruncateAndUnknownCommitTypesDoNotChangeMetadata(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    String tableName = "bad_commit_tbl";
    CreateTableRequest create =
        CreateTableRequest.builder()
            .withName(tableName)
            .withSchema(new Schema(NestedField.optional(1, "b", BooleanType.get())))
            .build();
    try (Response response =
        getTableClientBuilder(namespace, Optional.empty())
            .post(Entity.entity(create, MediaType.APPLICATION_JSON_TYPE))) {
      Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    }
    String metadataLocation = getTableMeta(namespace, tableName).metadataFileLocation();
    Assertions.assertNotNull(metadataLocation);
    for (String request :
        new String[] {
          "{\"requirements\": [], \"updates\": [{\"action\": \"add-spec\", \"spec\":"
              + " {\"spec-id\": 0, \"fields\": [{\"source-id\": 1, \"field-id\": 1000,"
              + " \"name\": \"p\", \"transform\": \"truncate[4]\"}]}}]}",
          "{\"requirements\": [], \"updates\": [{\"action\": \"add-sort-order\", \"sort-order\":"
              + " {\"order-id\": 1, \"fields\": [{\"source-id\": 1, \"transform\": \"truncate[4]\","
              + " \"direction\": \"asc\", \"null-order\": \"nulls-first\"}]}}]}",
          "{\"requirements\": [], \"updates\": [{\"action\": \"frob\"}]}",
          "{\"requirements\": [{\"type\": \"assert-frob\"}], \"updates\": []}"
        }) {
      try (Response response =
          getTableClientBuilder(namespace, Optional.of(tableName))
              .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE))) {
        assertBadRequest(response, null);
      }
      Assertions.assertEquals(
          metadataLocation, getTableMeta(namespace, tableName).metadataFileLocation());
    }
  }

  private static void assertBadRequest(Response response, String expectedInMessage) {
    Assertions.assertTrue(
        response.getMediaType().isCompatible(MediaType.APPLICATION_JSON_TYPE),
        "Expected a JSON error body, got " + response.getMediaType());
    ErrorResponse error = response.readEntity(ErrorResponse.class);
    Assertions.assertEquals(
        Status.BAD_REQUEST.getStatusCode(),
        response.getStatus(),
        () -> error.type() + ": " + error.message() + "\n" + String.join("\n", error.stack()));
    Assertions.assertEquals(400, error.code());
    Assertions.assertTrue(
        ImmutableSet.of("BadRequestException", "IllegalArgumentException").contains(error.type()),
        "Unexpected error type " + error.type());
    if (expectedInMessage != null) {
      Assertions.assertTrue(
          error.message().contains(expectedInMessage),
          "Expected '" + expectedInMessage + "' in: " + error.message());
    }
  }

  private Response doCreateTableWithCredentialVending(Namespace ns, String name, String location) {
    CreateTableRequest createTableRequest =
        CreateTableRequest.builder()
            .withName(name)
            .withSchema(tableSchema)
            .withLocation(location)
            .build();
    return getTableClientBuilder(ns, Optional.empty())
        .header(IcebergTableOperations.X_ICEBERG_ACCESS_DELEGATION, "vended-credentials")
        .post(Entity.entity(createTableRequest, MediaType.APPLICATION_JSON_TYPE));
  }

  private Response doCreateTable(Namespace ns, String name) {
    return doCreateTable(ns, name, false);
  }

  private Response doCreateTable(Namespace ns, String name, boolean generatePlanData) {
    CreateTableRequest.Builder builder =
        CreateTableRequest.builder().withName(name).withSchema(tableSchema);
    if (generatePlanData) {
      builder =
          builder.setProperties(
              ImmutableMap.of(
                  CatalogWrapperForTest.GENERATE_PLAN_TASKS_DATA_PROP, Boolean.TRUE.toString()));
    }
    CreateTableRequest createTableRequest = builder.build();
    return getTableClientBuilder(ns, Optional.empty())
        .post(Entity.entity(createTableRequest, MediaType.APPLICATION_JSON_TYPE));
  }

  private Response doRenameTable(Namespace ns, String source, String dest) {
    RenameTableRequest renameTableRequest =
        RenameTableRequest.builder()
            .withSource(TableIdentifier.of(ns, source))
            .withDestination(TableIdentifier.of(ns, dest))
            .build();
    return getRenameTableClientBuilder()
        .post(Entity.entity(renameTableRequest, MediaType.APPLICATION_JSON_TYPE));
  }

  private Response doListTable(Namespace ns) {
    return getTableClientBuilder(ns, Optional.empty()).get();
  }

  private Response doDropTable(Namespace ns, String name) {
    return getTableClientBuilder(ns, Optional.of(name)).delete();
  }

  private Response doTableExists(Namespace ns, String name) {
    return getTableClientBuilder(ns, Optional.of(name)).head();
  }

  private Response doLoadTableWithCredentialVending(Namespace ns, String name) {
    return getTableClientBuilder(ns, Optional.of(name))
        .header(IcebergTableOperations.X_ICEBERG_ACCESS_DELEGATION, "vended-credentials")
        .get();
  }

  private Response doLoadTable(Namespace ns, String name) {
    return getTableClientBuilder(ns, Optional.of(name)).get();
  }

  private Response doLoadTableWithSnapshots(Namespace ns, String name, String snapshots) {
    return doLoadTableWithSnapshots(ns, name, snapshots, false);
  }

  private Response doLoadTableWithSnapshots(
      Namespace ns, String name, String snapshots, boolean credentialVending) {
    String path =
        IcebergRestTestUtil.NAMESPACE_PATH
            + "/"
            + RESTUtil.encodeNamespace(ns, IcebergRESTUtils.NAMESPACE_SEPARATOR_URLENCODED_UTF_8)
            + "/tables/"
            + name;
    Map<String, String> queryParams = ImmutableMap.of("snapshots", snapshots);
    Invocation.Builder builder = getIcebergClientBuilder(path, Optional.of(queryParams));
    if (credentialVending) {
      builder =
          builder.header(IcebergTableOperations.X_ICEBERG_ACCESS_DELEGATION, "vended-credentials");
    }
    return builder.get();
  }

  private Response doPlanTableScan(Namespace ns, String tableName, PlanTableScanRequest request) {
    Invocation.Builder builder = getTableClientBuilder(ns, Optional.of(tableName + "/plan"));
    return builder.post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));
  }

  private Response doFetchScanTasks(Namespace ns, String tableName, FetchScanTasksRequest request) {
    Invocation.Builder builder = getTableClientBuilder(ns, Optional.of(tableName + "/tasks"));
    return builder.post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));
  }

  private Response doUpdateTable(Namespace ns, String name, TableMetadata base) {
    TableMetadata newMetadata = base.updateSchema(newTableSchema);
    List<MetadataUpdate> metadataUpdates = newMetadata.changes();
    List<UpdateRequirement> requirements = UpdateRequirements.forUpdateTable(base, metadataUpdates);
    UpdateTableRequest updateTableRequest = new UpdateTableRequest(requirements, metadataUpdates);
    return getTableClientBuilder(ns, Optional.of(name))
        .post(Entity.entity(updateTableRequest, MediaType.APPLICATION_JSON_TYPE));
  }

  private TableMetadata getTableMeta(Namespace ns, String tableName) {
    Response response = doLoadTable(ns, tableName);
    LoadTableResponse loadTableResponse = response.readEntity(LoadTableResponse.class);
    return loadTableResponse.tableMetadata();
  }

  private Response doUpdateTable(
      Namespace ns, String name, TableMetadata base, List<MetadataUpdate> metadataUpdates) {
    List<UpdateRequirement> requirements = UpdateRequirements.forUpdateTable(base, metadataUpdates);
    UpdateTableRequest updateTableRequest = new UpdateTableRequest(requirements, metadataUpdates);
    return getTableClientBuilder(ns, Optional.of(name))
        .post(Entity.entity(updateTableRequest, MediaType.APPLICATION_JSON_TYPE));
  }

  private void verifyUpdateTableFail(Namespace ns, String name, int status, TableMetadata base) {
    Response response = doUpdateTable(ns, name, base);
    Assertions.assertEquals(status, response.getStatus());
  }

  private void verifyUpdateSucc(Namespace ns, String name, TableMetadata base) {
    Response response = doUpdateTable(ns, name, base);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    LoadTableResponse loadTableResponse = response.readEntity(LoadTableResponse.class);
    Assertions.assertEquals(
        newTableSchema.columns(), loadTableResponse.tableMetadata().schema().columns());
  }

  private void verifyLoadTableFail(Namespace ns, String name, int status) {
    Response response = doLoadTable(ns, name);
    Assertions.assertEquals(status, response.getStatus());
  }

  private void verifyLoadTableSucc(Namespace ns, String name) {
    Response response = doLoadTable(ns, name);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());

    LoadTableResponse loadTableResponse = response.readEntity(LoadTableResponse.class);
    Assertions.assertEquals(
        tableSchema.columns(), loadTableResponse.tableMetadata().schema().columns());
  }

  private void verifyDropTableSucc(Namespace ns, String name) {
    Response response = doDropTable(ns, name);
    Assertions.assertEquals(Status.NO_CONTENT.getStatusCode(), response.getStatus());
  }

  private void verifyTableExistsStatusCode(Namespace ns, String name, int status) {
    Response response = doTableExists(ns, name);
    Assertions.assertEquals(status, response.getStatus());
  }

  private void verifyPlanTableScanFail(Namespace ns, String tableName, int status) {
    Response response = doPlanTableScan(ns, tableName, buildPlanTableScanRequest(null));
    Assertions.assertEquals(status, response.getStatus());
  }

  private JsonNode verifyPlanTableScanSucc(Namespace ns, String tableName, Long snapshotId) {
    Response response = doPlanTableScan(ns, tableName, buildPlanTableScanRequest(snapshotId));
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    String responseBody = response.readEntity(String.class);
    try {
      return JsonUtil.mapper().readTree(responseBody);
    } catch (Exception e) {
      throw new RuntimeException("Failed to parse plan table scan response", e);
    }
  }

  private JsonNode verifyPlanTableScanSuccWithRange(
      Namespace ns, String tableName, Long startSnapshotId, Long endSnapshotId) {
    Response response =
        doPlanTableScan(
            ns, tableName, buildPlanTableScanRequestWithRange(startSnapshotId, endSnapshotId));
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    String responseBody = response.readEntity(String.class);
    try {
      return JsonUtil.mapper().readTree(responseBody);
    } catch (Exception e) {
      throw new RuntimeException("Failed to parse plan table scan response", e);
    }
  }

  private PlanTableScanRequest buildPlanTableScanRequest(Long snapshotId) {
    PlanTableScanRequest.Builder builder = PlanTableScanRequest.builder();
    if (snapshotId != null) {
      builder = builder.withSnapshotId(snapshotId);
    } else {
      builder = builder.withSnapshotId(0L);
    }
    return builder.build();
  }

  private PlanTableScanRequest buildPlanTableScanRequestWithRange(
      Long startSnapshotId, Long endSnapshotId) {
    PlanTableScanRequest.Builder builder = PlanTableScanRequest.builder();
    if (startSnapshotId != null) {
      builder = builder.withStartSnapshotId(startSnapshotId);
    }
    if (endSnapshotId != null) {
      builder = builder.withEndSnapshotId(endSnapshotId);
    }
    return builder.build();
  }

  private void verifyDropTableFail(Namespace ns, String name, int status) {
    Response response = doDropTable(ns, name);
    Assertions.assertEquals(status, response.getStatus());
  }

  private void verifyCreateTableSucc(Namespace ns, String name) {
    verifyCreateTableSucc(ns, name, false);
  }

  private void verifyCreateTableSucc(Namespace ns, String name, boolean generatePlanData) {
    Response response = doCreateTable(ns, name, generatePlanData);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    LoadTableResponse loadTableResponse = response.readEntity(LoadTableResponse.class);
    Schema schema = loadTableResponse.tableMetadata().schema();
    Assertions.assertEquals(schema.columns(), tableSchema.columns());
  }

  private void verifyRenameTableSucc(Namespace ns, String source, String dest) {
    Response response = doRenameTable(ns, source, dest);
    System.out.println(response);
    System.out.flush();
    Assertions.assertEquals(Status.NO_CONTENT.getStatusCode(), response.getStatus());
  }

  private void verifyRenameTableFail(Namespace ns, String source, String dest, int status) {
    Response response = doRenameTable(ns, source, dest);
    Assertions.assertEquals(status, response.getStatus());
  }

  private void verifyListTableFail(Namespace ns, int status) {
    Response response = doListTable(ns);
    Assertions.assertEquals(status, response.getStatus());
  }

  private void verifyListTableSucc(Namespace ns, Set<String> expectedTableNames) {
    Response response = doListTable(ns);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    ListTablesResponse listTablesResponse = response.readEntity(ListTablesResponse.class);
    Set<String> tableNames =
        listTablesResponse.identifiers().stream()
            .map(identifier -> identifier.name())
            .collect(Collectors.toSet());
    Assertions.assertEquals(expectedTableNames, tableNames);
  }

  private void verifyCreateTableFail(Namespace ns, String name, int status) {
    Response response = doCreateTable(ns, name);
    Assertions.assertEquals(status, response.getStatus());
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  public void testGetTableCredentials(Namespace ns) {
    String tableName = "test_table_credentials";

    // First create the namespace
    verifyCreateNamespaceSucc(ns);

    // Then create a table
    doCreateTableWithCredentialVending(ns, tableName, "s3://abc");

    // Then test getting credentials
    Response response = doGetTableCredentials(ns, tableName);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());

    // Verify the response contains credentials (even if empty)
    String responseBody = response.readEntity(String.class);
    Assertions.assertNotNull(responseBody);
    Assertions.assertTrue(responseBody.contains("credentials"));
  }

  private Response doGetTableCredentials(Namespace ns, String tableName) {
    return getTableClientBuilder(ns, Optional.of(tableName + "/credentials")).get();
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testAccessDelegationListIsServed(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);

    // The header lists the mechanisms the client supports; the server serves the request with the
    // ones it offers, or none. remote-signing alone, a comma-separated list in either order, and an
    // unknown mechanism are all served.
    String[] headers = {
      "remote-signing",
      "vended-credentials,remote-signing",
      "remote-signing, vended-credentials",
      "invalid-value"
    };
    for (int i = 0; i < headers.length; i++) {
      CreateTableRequest createTableRequest =
          CreateTableRequest.builder()
              .withName("delegation_list_" + i)
              .withSchema(tableSchema)
              .build();
      Response create =
          getTableClientBuilder(namespace, Optional.empty())
              .header(IcebergTableOperations.X_ICEBERG_ACCESS_DELEGATION, headers[i])
              .post(Entity.entity(createTableRequest, MediaType.APPLICATION_JSON_TYPE));
      Assertions.assertEquals(Status.OK.getStatusCode(), create.getStatus(), headers[i]);

      Response load =
          getTableClientBuilder(namespace, Optional.of("delegation_list_" + i))
              .header(IcebergTableOperations.X_ICEBERG_ACCESS_DELEGATION, headers[i])
              .get();
      Assertions.assertEquals(Status.OK.getStatusCode(), load.getStatus(), headers[i]);
    }
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testTableOperationsWithEncodedName(Namespace namespace) {
    // Table names with special characters that require percent-encoding in URL paths.
    // RESTUtil.encodeString encodes them for the URL, and the server should decode
    // them back via RESTUtil.decodeString thanks to @Encoded on the path parameter.
    String[] specialNames = {"table.with.dots", "table@special"};

    verifyCreateNamespaceSucc(namespace);

    for (String originalName : specialNames) {
      String encodedName = RESTUtil.encodeString(originalName);

      // Create uses the original name in the request body, not in the URL path
      verifyCreateTableSucc(namespace, originalName);

      // Load, exists use the encoded name in the URL path
      verifyLoadTableSucc(namespace, encodedName);
      verifyTableExistsStatusCode(namespace, encodedName, 204);

      // Update: load metadata with encoded path, then update with encoded path
      TableMetadata metadata = getTableMeta(namespace, encodedName);
      verifyUpdateSucc(namespace, encodedName, metadata);
    }

    // Verify list returns the original (decoded) table names
    verifyListTableSucc(namespace, ImmutableSet.copyOf(specialNames));

    for (String originalName : specialNames) {
      verifyDropTableSucc(namespace, RESTUtil.encodeString(originalName));
    }
    verifyDropNamespaceSucc(namespace);
  }

  @Test
  void testIsCredentialVendingParsesTheMechanismList() {
    Assertions.assertFalse(IcebergTableOperations.isCredentialVending(null));
    Assertions.assertFalse(IcebergTableOperations.isCredentialVending(" "));
    Assertions.assertFalse(IcebergTableOperations.isCredentialVending("remote-signing"));
    Assertions.assertFalse(IcebergTableOperations.isCredentialVending("invalid-value"));
    Assertions.assertTrue(IcebergTableOperations.isCredentialVending("vended-credentials"));
    Assertions.assertTrue(IcebergTableOperations.isCredentialVending("VENDED-CREDENTIALS"));
    Assertions.assertTrue(
        IcebergTableOperations.isCredentialVending("vended-credentials,remote-signing"));
    Assertions.assertTrue(
        IcebergTableOperations.isCredentialVending("remote-signing , vended-credentials"));
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testCreateTableReturnsETag(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    Response response = doCreateTable(namespace, "create_etag_foo1");
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    String etag = response.getHeaderString("ETag");
    Assertions.assertNotNull(etag, "ETag header should be present in create table response");
    Assertions.assertFalse(etag.isEmpty(), "ETag header should not be empty");
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testCreateTableETagMatchesLoadTableETag(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    Response createResponse = doCreateTable(namespace, "create_load_etag_foo1");
    Assertions.assertEquals(Status.OK.getStatusCode(), createResponse.getStatus());
    String createEtag = createResponse.getHeaderString("ETag");
    Assertions.assertNotNull(createEtag, "ETag should be present in create response");

    // Load the same table with default snapshots — ETag should match
    Response loadResponse = doLoadTable(namespace, "create_load_etag_foo1");
    Assertions.assertEquals(Status.OK.getStatusCode(), loadResponse.getStatus());
    String loadEtag = loadResponse.getHeaderString("ETag");
    Assertions.assertNotNull(loadEtag, "ETag should be present in load response");

    Assertions.assertEquals(
        createEtag, loadEtag, "ETag from createTable should match ETag from default loadTable");

    // The create ETag should be reusable for If-None-Match on a subsequent loadTable
    Response conditionalResponse =
        getTableClientBuilder(namespace, Optional.of("create_load_etag_foo1"))
            .header(IcebergTableOperations.IF_NONE_MATCH, createEtag)
            .get();
    Assertions.assertEquals(
        Status.NOT_MODIFIED.getStatusCode(),
        conditionalResponse.getStatus(),
        "Create ETag should produce 304 on subsequent unchanged loadTable");
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testUpdateTableETagMatchesLoadTableETag(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "update_load_etag_foo1");
    TableMetadata metadata = getTableMeta(namespace, "update_load_etag_foo1");
    Response updateResponse = doUpdateTable(namespace, "update_load_etag_foo1", metadata);
    Assertions.assertEquals(Status.OK.getStatusCode(), updateResponse.getStatus());
    String updateEtag = updateResponse.getHeaderString("ETag");
    Assertions.assertNotNull(updateEtag, "ETag should be present in update response");

    // Load the same table — ETag should match
    Response loadResponse = doLoadTable(namespace, "update_load_etag_foo1");
    Assertions.assertEquals(Status.OK.getStatusCode(), loadResponse.getStatus());
    String loadEtag = loadResponse.getHeaderString("ETag");

    Assertions.assertEquals(
        updateEtag, loadEtag, "ETag from updateTable should match ETag from default loadTable");

    // The update ETag should be reusable for If-None-Match
    Response conditionalResponse =
        getTableClientBuilder(namespace, Optional.of("update_load_etag_foo1"))
            .header(IcebergTableOperations.IF_NONE_MATCH, updateEtag)
            .get();
    Assertions.assertEquals(
        Status.NOT_MODIFIED.getStatusCode(),
        conditionalResponse.getStatus(),
        "Update ETag should produce 304 on subsequent unchanged loadTable");
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testUpdateTableReturnsETag(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "update_etag_foo1");
    TableMetadata metadata = getTableMeta(namespace, "update_etag_foo1");
    Response response = doUpdateTable(namespace, "update_etag_foo1", metadata);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    String etag = response.getHeaderString("ETag");
    Assertions.assertNotNull(etag, "ETag header should be present in update table response");
    Assertions.assertFalse(etag.isEmpty(), "ETag header should not be empty");
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testLoadTableReturnsETag(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "etag_foo1");

    // Load the table and verify ETag header is present
    Response response = doLoadTable(namespace, "etag_foo1");
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());
    String etag = response.getHeaderString("ETag");
    Assertions.assertNotNull(etag, "ETag header should be present in load table response");
    Assertions.assertFalse(etag.isEmpty(), "ETag header should not be empty");
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testLoadTableReturns304WhenETagMatches(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "etag_304_foo1");

    // First, load the table to get the ETag
    Response firstResponse = doLoadTable(namespace, "etag_304_foo1");
    Assertions.assertEquals(Status.OK.getStatusCode(), firstResponse.getStatus());
    String etag = firstResponse.getHeaderString("ETag");
    Assertions.assertNotNull(etag, "ETag header should be present");

    // Second, load the table with If-None-Match header set to the ETag
    Response secondResponse =
        getTableClientBuilder(namespace, Optional.of("etag_304_foo1"))
            .header(IcebergTableOperations.IF_NONE_MATCH, etag)
            .get();
    Assertions.assertEquals(
        Status.NOT_MODIFIED.getStatusCode(),
        secondResponse.getStatus(),
        "Should return 304 when ETag matches");
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testLoadTableReturns200WhenETagDoesNotMatch(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "etag_mismatch_foo1");

    // Load with a non-matching If-None-Match header
    Response response =
        getTableClientBuilder(namespace, Optional.of("etag_mismatch_foo1"))
            .header(IcebergTableOperations.IF_NONE_MATCH, "\"non-matching-etag-value\"")
            .get();
    Assertions.assertEquals(
        Status.OK.getStatusCode(),
        response.getStatus(),
        "Should return 200 when ETag does not match");
    String etag = response.getHeaderString("ETag");
    Assertions.assertNotNull(etag, "ETag header should be present");
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testLoadTableETagChangesAfterUpdate(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "etag_update_foo1");

    // Load the table and get the initial ETag
    Response firstResponse = doLoadTable(namespace, "etag_update_foo1");
    Assertions.assertEquals(Status.OK.getStatusCode(), firstResponse.getStatus());
    String firstEtag = firstResponse.getHeaderString("ETag");
    Assertions.assertNotNull(firstEtag, "ETag header should be present");

    // Update the table
    TableMetadata metadata = getTableMeta(namespace, "etag_update_foo1");
    verifyUpdateSucc(namespace, "etag_update_foo1", metadata);

    // Load the table again and verify the ETag has changed
    Response secondResponse = doLoadTable(namespace, "etag_update_foo1");
    Assertions.assertEquals(Status.OK.getStatusCode(), secondResponse.getStatus());
    String secondEtag = secondResponse.getHeaderString("ETag");
    Assertions.assertNotNull(secondEtag, "ETag header should be present after update");
    Assertions.assertNotEquals(
        firstEtag, secondEtag, "ETag should change after table metadata is updated");

    // Verify old ETag no longer returns 304
    Response thirdResponse =
        getTableClientBuilder(namespace, Optional.of("etag_update_foo1"))
            .header(IcebergTableOperations.IF_NONE_MATCH, firstEtag)
            .get();
    Assertions.assertEquals(
        Status.OK.getStatusCode(),
        thirdResponse.getStatus(),
        "Old ETag should not return 304 after table update");
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testLoadTableETagConsistency(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "etag_consistent_foo1");

    // Load the table twice and verify the ETag is the same
    Response firstResponse = doLoadTable(namespace, "etag_consistent_foo1");
    String firstEtag = firstResponse.getHeaderString("ETag");

    Response secondResponse = doLoadTable(namespace, "etag_consistent_foo1");
    String secondEtag = secondResponse.getHeaderString("ETag");

    Assertions.assertEquals(
        firstEtag, secondEtag, "ETag should be consistent for the same table metadata");
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testLoadTableETagDiffersForSnapshotsParam(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "etag_snapshots_foo1");

    // Load with snapshots=all (default)
    Response allResponse = doLoadTableWithSnapshots(namespace, "etag_snapshots_foo1", "all");
    Assertions.assertEquals(Status.OK.getStatusCode(), allResponse.getStatus());
    String allEtag = allResponse.getHeaderString("ETag");
    Assertions.assertNotNull(allEtag, "ETag header should be present for snapshots=all");

    // Load with snapshots=refs
    Response refsResponse = doLoadTableWithSnapshots(namespace, "etag_snapshots_foo1", "refs");
    Assertions.assertEquals(Status.OK.getStatusCode(), refsResponse.getStatus());
    String refsEtag = refsResponse.getHeaderString("ETag");
    Assertions.assertNotNull(refsEtag, "ETag header should be present for snapshots=refs");

    // ETags should differ for different snapshots values
    Assertions.assertNotEquals(
        allEtag,
        refsEtag,
        "ETags should be distinct for different snapshots query parameter values");

    // Loading with the same snapshots value should produce the same ETag
    Response allResponse2 = doLoadTableWithSnapshots(namespace, "etag_snapshots_foo1", "all");
    String allEtag2 = allResponse2.getHeaderString("ETag");
    Assertions.assertEquals(
        allEtag, allEtag2, "ETag should be consistent for the same snapshots value");
  }

  @Test
  void testLoadTableETagIncludesReadRestrictionSeed() {
    Optional<EntityTag> unrestricted =
        IcebergTableOperations.generateETag("s3://bucket/metadata.json", "all", Optional.empty());
    Optional<EntityTag> firstRestriction =
        IcebergTableOperations.generateETag(
            "s3://bucket/metadata.json", "all", Optional.of("{\"row-filter\":\"first\"}"));
    Optional<EntityTag> secondRestriction =
        IcebergTableOperations.generateETag(
            "s3://bucket/metadata.json", "all", Optional.of("{\"row-filter\":\"second\"}"));

    Assertions.assertTrue(unrestricted.isPresent());
    Assertions.assertTrue(firstRestriction.isPresent());
    Assertions.assertTrue(secondRestriction.isPresent());
    Assertions.assertEquals(
        IcebergTableOperations.generateETag("s3://bucket/metadata.json", "all"), unrestricted);
    Assertions.assertNotEquals(unrestricted, firstRestriction);
    Assertions.assertNotEquals(firstRestriction, secondRestriction);
  }

  @Test
  void testLoadTableConditionalRequestResolvesRestrictionsBeforeETag() throws Exception {
    IcebergTableOperationDispatcher dispatcher =
        Mockito.mock(IcebergTableOperationDispatcher.class);
    IcebergReadRestrictionLoader loader = Mockito.mock(IcebergReadRestrictionLoader.class);
    Mockito.when(loader.enabled()).thenReturn(true);
    Namespace namespace = IcebergRestTestUtil.TEST_NAMESPACE_NAME;
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "conditional_restrictions");
    TableMetadata metadata = getTableMeta(namespace, "conditional_restrictions");
    LoadTableResponse tableResponse =
        LoadTableResponse.builder().withTableMetadata(metadata).build();
    Mockito.when(dispatcher.loadTable(Mockito.any(), Mockito.any())).thenReturn(tableResponse);
    Mockito.when(loader.load(Mockito.any(), Mockito.any(), Mockito.eq(tableResponse)))
        .thenReturn(
            IcebergReadRestrictionLoader.Result.of(tableResponse, Optional.of("first")),
            IcebergReadRestrictionLoader.Result.of(tableResponse, Optional.of("second")),
            IcebergReadRestrictionLoader.Result.of(tableResponse, Optional.of("second")))
        .thenThrow(new IllegalStateException("policy resolution failed"))
        .thenThrow(new IllegalNameIdentifierException("Dotted names are unsupported"));

    IcebergTableOperations operations =
        new IcebergTableOperations(
            Mockito.mock(IcebergMetricsManager.class),
            dispatcher,
            Mockito.mock(IcebergIdempotencyManager.class),
            loader);
    HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    Mockito.when(request.getRemoteAddr()).thenReturn("127.0.0.1");
    Mockito.when(request.getHeaderNames()).thenReturn(Collections.emptyEnumeration());
    FieldUtils.writeField(operations, "httpRequest", request, true);

    Response first = operations.loadTable("", "schema", "table", "all", null, null);
    Assertions.assertEquals(Status.OK.getStatusCode(), first.getStatus());
    String firstETag = first.getHeaderString("ETag");
    Assertions.assertNotNull(firstETag);

    Response changed = operations.loadTable("", "schema", "table", "all", null, firstETag);
    Assertions.assertEquals(Status.OK.getStatusCode(), changed.getStatus());
    String changedETag = changed.getHeaderString("ETag");
    Assertions.assertNotEquals(firstETag, changedETag);

    Response unchanged = operations.loadTable("", "schema", "table", "all", null, changedETag);
    Assertions.assertEquals(Status.NOT_MODIFIED.getStatusCode(), unchanged.getStatus());

    Response failed = operations.loadTable("", "schema", "table", "all", null, changedETag);
    Assertions.assertEquals(Status.INTERNAL_SERVER_ERROR.getStatusCode(), failed.getStatus());

    Response unsupported = operations.loadTable("", "schema", "table", "all", null, changedETag);
    Assertions.assertEquals(Status.BAD_REQUEST.getStatusCode(), unsupported.getStatus());
    Mockito.verify(dispatcher, Mockito.never())
        .getTableMetadataLocation(Mockito.any(), Mockito.any());
    Mockito.verify(dispatcher, Mockito.times(5)).loadTable(Mockito.any(), Mockito.any());
  }

  @Test
  void testDataEndpointsRejectReadersThatLoadTableRejects() throws Exception {
    IcebergTableOperationDispatcher dispatcher =
        Mockito.mock(IcebergTableOperationDispatcher.class);
    IcebergReadRestrictionLoader loader = Mockito.mock(IcebergReadRestrictionLoader.class);
    Mockito.when(loader.enabled()).thenReturn(true);
    Mockito.when(loader.load(Mockito.any(), Mockito.any(), Mockito.any()))
        .thenThrow(new ForbiddenException("Reader is not trusted"));

    IcebergTableOperations operations =
        new IcebergTableOperations(
            Mockito.mock(IcebergMetricsManager.class),
            dispatcher,
            Mockito.mock(IcebergIdempotencyManager.class),
            loader);
    HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    Mockito.when(request.getRemoteAddr()).thenReturn("127.0.0.1");
    Mockito.when(request.getHeaderNames()).thenReturn(Collections.emptyEnumeration());
    FieldUtils.writeField(operations, "httpRequest", request, true);

    for (Response response :
        new Response[] {
          operations.getTableCredentials("", "schema", "table"),
          operations.planTableScan(
              "", "schema", "table", PlanTableScanRequest.builder().build(), null),
          operations.fetchScanTasks("", "schema", "table", new FetchScanTasksRequest("task")),
          operations.fetchPlanningResult("", "schema", "table", "plan")
        }) {
      Assertions.assertEquals(Status.FORBIDDEN.getStatusCode(), response.getStatus());
    }
    // Only the table load needed to resolve restrictions reaches the catalog.
    Mockito.verify(dispatcher, Mockito.times(4)).loadTable(Mockito.any(), Mockito.any());
    Mockito.verifyNoMoreInteractions(dispatcher);
  }

  @Test
  void testCommitChecksReadRestrictionsBeforeWriting() throws Exception {
    IcebergTableOperationDispatcher dispatcher =
        Mockito.mock(IcebergTableOperationDispatcher.class);
    IcebergReadRestrictionLoader loader = Mockito.mock(IcebergReadRestrictionLoader.class);
    Mockito.when(loader.enabled()).thenReturn(true);
    Mockito.when(loader.load(Mockito.any(), Mockito.any(), Mockito.any()))
        .thenThrow(new ForbiddenException("Reader is not trusted"));
    IcebergIdempotencyManager idempotencyManager = Mockito.mock(IcebergIdempotencyManager.class);
    Mockito.when(idempotencyManager.replayOrExecute(Mockito.any(), Mockito.any(), Mockito.any()))
        .thenAnswer(invocation -> invocation.<Supplier<Response>>getArgument(2).get());

    IcebergTableOperations operations =
        new IcebergTableOperations(
            Mockito.mock(IcebergMetricsManager.class), dispatcher, idempotencyManager, loader);
    HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    Mockito.when(request.getRemoteAddr()).thenReturn("127.0.0.1");
    Mockito.when(request.getHeaderNames()).thenReturn(Collections.emptyEnumeration());
    FieldUtils.writeField(operations, "httpRequest", request, true);
    UpdateTableRequest commit = new UpdateTableRequest(List.of(), List.of());
    UriInfo uriInfo = Mockito.mock(UriInfo.class);
    Mockito.when(uriInfo.getRequestUri()).thenReturn(URI.create("http://localhost/v1/t"));

    Response rejected = operations.updateTable("", "schema", "table", commit, null, uriInfo);
    Assertions.assertEquals(Status.FORBIDDEN.getStatusCode(), rejected.getStatus());
    Mockito.verify(dispatcher, Mockito.never())
        .updateTable(Mockito.any(), Mockito.any(), Mockito.any());

    // A staged create commits a table that does not exist yet, so there is nothing to restrict.
    Mockito.when(dispatcher.loadTable(Mockito.any(), Mockito.any()))
        .thenThrow(new NoSuchTableException("no table"));
    operations.updateTable("", "schema", "table", commit, null, uriInfo);
    Mockito.verify(dispatcher).updateTable(Mockito.any(), Mockito.any(), Mockito.any());
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testLoadTableSnapshotsRefsFiltering(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    // Create table with data; generatePlanData=true produces two snapshots (create + append),
    // but only the latest snapshot is referenced by the "main" branch.
    verifyCreateTableSucc(namespace, "snapshots_refs_foo1", true);

    // Load with snapshots=all: should return all snapshots
    Response allResponse = doLoadTableWithSnapshots(namespace, "snapshots_refs_foo1", "all");
    Assertions.assertEquals(Status.OK.getStatusCode(), allResponse.getStatus());
    LoadTableResponse allTableResponse = allResponse.readEntity(LoadTableResponse.class);
    List<Snapshot> allSnapshots = allTableResponse.tableMetadata().snapshots();
    Assertions.assertTrue(
        allSnapshots.size() >= 2,
        "Table with data should have at least 2 snapshots, got " + allSnapshots.size());

    // Collect snapshot IDs referenced by refs
    Map<String, SnapshotRef> refs = allTableResponse.tableMetadata().refs();
    Set<Long> referencedSnapshotIds =
        refs.values().stream().map(SnapshotRef::snapshotId).collect(Collectors.toSet());

    // Load with snapshots=refs: should return only ref-referenced snapshots
    Response refsResponse = doLoadTableWithSnapshots(namespace, "snapshots_refs_foo1", "refs");
    Assertions.assertEquals(Status.OK.getStatusCode(), refsResponse.getStatus());
    LoadTableResponse refsTableResponse = refsResponse.readEntity(LoadTableResponse.class);
    List<Snapshot> refsSnapshots = refsTableResponse.tableMetadata().snapshots();

    // The returned snapshots should be exactly the ref-referenced snapshots
    Assertions.assertEquals(
        referencedSnapshotIds,
        refsSnapshots.stream().map(Snapshot::snapshotId).collect(Collectors.toSet()),
        "snapshots=refs should return exactly the ref-referenced snapshots");

    // Refs should be preserved in the filtered response
    Assertions.assertEquals(
        refs.keySet(),
        refsTableResponse.tableMetadata().refs().keySet(),
        "Refs should be preserved in filtered response");

    // Filtering must not alter anything other than the snapshot list
    Assertions.assertNotNull(allTableResponse.metadataLocation());
    Assertions.assertEquals(
        allTableResponse.metadataLocation(),
        refsTableResponse.metadataLocation(),
        "snapshots=refs must keep metadata-location in the response");
    Assertions.assertEquals(
        allTableResponse.tableMetadata().lastUpdatedMillis(),
        refsTableResponse.tableMetadata().lastUpdatedMillis(),
        "snapshots=refs must not change last-updated-ms");
    Assertions.assertEquals(
        allTableResponse.tableMetadata().previousFiles(),
        refsTableResponse.tableMetadata().previousFiles(),
        "snapshots=refs must not add a metadata-log entry");
    Assertions.assertEquals(
        allTableResponse.tableMetadata().snapshotLog(),
        refsTableResponse.tableMetadata().snapshotLog(),
        "snapshots=refs must keep the full snapshot-log for lazy loading");
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testLoadTableSnapshotsRefsKeepsCredentials(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    String tableName = "snapshots_refs_creds";
    CreateTableRequest createTableRequest =
        CreateTableRequest.builder()
            .withName(tableName)
            .withSchema(tableSchema)
            .withLocation("s3://bucket/" + tableName)
            .setProperties(
                ImmutableMap.of(
                    CatalogWrapperForTest.GENERATE_PLAN_TASKS_DATA_PROP, Boolean.TRUE.toString()))
            .build();
    Response createResponse =
        getTableClientBuilder(namespace, Optional.empty())
            .header(IcebergTableOperations.X_ICEBERG_ACCESS_DELEGATION, "vended-credentials")
            .post(Entity.entity(createTableRequest, MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(Status.OK.getStatusCode(), createResponse.getStatus());

    Response refsResponse = doLoadTableWithSnapshots(namespace, tableName, "refs", true);
    Assertions.assertEquals(Status.OK.getStatusCode(), refsResponse.getStatus());
    LoadTableResponse refsTableResponse = refsResponse.readEntity(LoadTableResponse.class);

    Assertions.assertTrue(
        refsTableResponse.tableMetadata().snapshots().size() >= 1,
        "Filtered response should keep at least the current ref snapshot");
    Assertions.assertEquals(
        DummyCredentialProvider.DUMMY_CREDENTIAL_TYPE,
        refsTableResponse.config().get(Credential.CREDENTIAL_TYPE),
        "snapshots=refs must keep vended credentials after filtering");
    Assertions.assertFalse(
        refsTableResponse.credentials().isEmpty(),
        "snapshots=refs must keep storage-credentials after filtering");
  }

  @Test
  void testFilterSnapshotsByRefsKeepsCredentials() {
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            tableSchema, PartitionSpec.unpartitioned(), "s3://bucket/db/tbl", ImmutableMap.of());
    org.apache.iceberg.rest.credentials.Credential credential =
        IcebergRESTUtils.toRESTCredential(
            "s3://bucket/db/tbl/",
            ImmutableMap.of(
                "s3.session-token",
                "token",
                "client.refresh-credentials-endpoint",
                "v1/c/ns/t/credentials"));
    LoadTableResponse original =
        LoadTableResponse.builder()
            .withTableMetadata(metadata)
            .addAllConfig(ImmutableMap.of("io-impl", "org.apache.iceberg.aws.s3.S3FileIO"))
            .addCredential(credential)
            .build();

    LoadTableResponse filtered = IcebergTableOperations.filterSnapshotsByRefs(original);

    Assertions.assertEquals(1, filtered.credentials().size());
    Assertions.assertEquals(
        "token", filtered.credentials().get(0).config().get("s3.session-token"));
    Assertions.assertEquals("org.apache.iceberg.aws.s3.S3FileIO", filtered.config().get("io-impl"));
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testLoadTableSnapshotsRefsWithStatisticsOnHistoricalSnapshot(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    String tableName = "snapshots_refs_stats_foo1";
    verifyCreateTableSucc(namespace, tableName, true);

    LoadTableResponse before =
        doLoadTableWithSnapshots(namespace, tableName, "all").readEntity(LoadTableResponse.class);
    TableMetadata base = before.tableMetadata();
    Set<Long> referencedSnapshotIds =
        base.refs().values().stream().map(SnapshotRef::snapshotId).collect(Collectors.toSet());
    long historicalSnapshotId =
        base.snapshots().stream()
            .map(Snapshot::snapshotId)
            .filter(id -> !referencedSnapshotIds.contains(id))
            .findFirst()
            .orElseThrow(() -> new AssertionError("expected an unreferenced snapshot"));
    long currentSnapshotId = base.currentSnapshot().snapshotId();

    // Attach statistics and partition statistics to the historical snapshot, and statistics to the
    // current one so we can check that only the suppressed snapshot's files are dropped.
    Response updateResponse =
        doUpdateTable(
            namespace,
            tableName,
            base,
            ImmutableList.of(
                new MetadataUpdate.SetStatistics(statisticsFile(historicalSnapshotId)),
                new MetadataUpdate.SetPartitionStatistics(
                    ImmutableGenericPartitionStatisticsFile.builder()
                        .snapshotId(historicalSnapshotId)
                        .path("s3://bucket/db/tbl/metadata/partition-stats-historical.parquet")
                        .fileSizeInBytes(10L)
                        .build()),
                new MetadataUpdate.SetStatistics(statisticsFile(currentSnapshotId))));
    Assertions.assertEquals(Status.OK.getStatusCode(), updateResponse.getStatus());

    Response allResponse = doLoadTableWithSnapshots(namespace, tableName, "all");
    Assertions.assertEquals(Status.OK.getStatusCode(), allResponse.getStatus());
    TableMetadata all = allResponse.readEntity(LoadTableResponse.class).tableMetadata();
    Assertions.assertEquals(2, all.statisticsFiles().size());
    Assertions.assertEquals(1, all.partitionStatisticsFiles().size());

    Response refsResponse = doLoadTableWithSnapshots(namespace, tableName, "refs");
    Assertions.assertEquals(
        Status.OK.getStatusCode(),
        refsResponse.getStatus(),
        "snapshots=refs must not fail when a suppressed snapshot has statistics");
    TableMetadata refs = refsResponse.readEntity(LoadTableResponse.class).tableMetadata();

    Assertions.assertEquals(
        referencedSnapshotIds,
        refs.snapshots().stream().map(Snapshot::snapshotId).collect(Collectors.toSet()));
    Assertions.assertEquals(
        ImmutableSet.of(currentSnapshotId),
        refs.statisticsFiles().stream().map(StatisticsFile::snapshotId).collect(Collectors.toSet()),
        "statistics of suppressed snapshots are dropped, statistics of kept snapshots remain");
    Assertions.assertTrue(
        refs.partitionStatisticsFiles().isEmpty(),
        "partition statistics of the suppressed snapshot must be dropped");
    Assertions.assertEquals(all.metadataFileLocation(), refs.metadataFileLocation());
    Assertions.assertEquals(all.lastUpdatedMillis(), refs.lastUpdatedMillis());
  }

  @Test
  void testFilterSnapshotsByRefsPreservesMetadataLocationAndHistory() {
    TableMetadata base =
        TableMetadata.newTableMetadata(
            tableSchema, PartitionSpec.unpartitioned(), "s3://bucket/db/tbl", ImmutableMap.of());
    Snapshot first = snapshot(1L, null, 1000L);
    Snapshot second = snapshot(2L, 1L, 2000L);
    TableMetadata withHistory =
        TableMetadata.buildFrom(
                TableMetadata.buildFrom(base).setBranchSnapshot(first, "main").build())
            .setBranchSnapshot(second, "main")
            .build();
    String metadataLocation = "s3://bucket/db/tbl/metadata/00002-abc.metadata.json";
    // Round-trip through the parser so the metadata looks like one loaded from a metadata file:
    // no pending changes and a known metadata location, exactly what loadTable hands over.
    TableMetadata metadata =
        TableMetadataParser.fromJson(metadataLocation, TableMetadataParser.toJson(withHistory));
    Assertions.assertEquals(2, metadata.snapshots().size());
    LoadTableResponse original = LoadTableResponse.builder().withTableMetadata(metadata).build();

    LoadTableResponse filtered = IcebergTableOperations.filterSnapshotsByRefs(original);

    Assertions.assertEquals(
        ImmutableSet.of(2L),
        filtered.tableMetadata().snapshots().stream()
            .map(Snapshot::snapshotId)
            .collect(Collectors.toSet()),
        "only the ref-referenced snapshot should remain");
    Assertions.assertEquals(
        metadataLocation, filtered.metadataLocation(), "metadata-location must be preserved");
    Assertions.assertEquals(
        metadata.lastUpdatedMillis(),
        filtered.tableMetadata().lastUpdatedMillis(),
        "last-updated-ms must not be bumped by filtering");
    Assertions.assertEquals(
        metadata.previousFiles(),
        filtered.tableMetadata().previousFiles(),
        "filtering must not append a metadata-log entry");
    Assertions.assertEquals(
        metadata.snapshotLog(),
        filtered.tableMetadata().snapshotLog(),
        "snapshot-log must be kept intact for lazy snapshot loading");
  }

  @Test
  void testFilterSnapshotsByRefsDiscardsStatisticsRemovalChanges() {
    TableMetadata base =
        TableMetadata.newTableMetadata(
            tableSchema, PartitionSpec.unpartitioned(), "s3://bucket/db/tbl", ImmutableMap.of());
    Snapshot first = snapshot(1L, null, 1000L);
    Snapshot second = snapshot(2L, 1L, 2000L);
    TableMetadata withHistory =
        TableMetadata.buildFrom(
                TableMetadata.buildFrom(base).setBranchSnapshot(first, "main").build())
            .setBranchSnapshot(second, "main")
            // statistics on the historical snapshot are what suppressHistoricalSnapshots() removes
            .setStatistics(statisticsFile(1L))
            .setPartitionStatistics(
                ImmutableGenericPartitionStatisticsFile.builder()
                    .snapshotId(1L)
                    .path("s3://bucket/db/tbl/metadata/partition-stats-1.parquet")
                    .fileSizeInBytes(10L)
                    .build())
            .setStatistics(statisticsFile(2L))
            .build();
    String metadataLocation = "s3://bucket/db/tbl/metadata/00003-abc.metadata.json";
    TableMetadata metadata =
        TableMetadataParser.fromJson(metadataLocation, TableMetadataParser.toJson(withHistory));
    Assertions.assertEquals(2, metadata.statisticsFiles().size());
    Assertions.assertEquals(1, metadata.partitionStatisticsFiles().size());
    LoadTableResponse original = LoadTableResponse.builder().withTableMetadata(metadata).build();

    // Before the fix this threw IllegalArgumentException:
    // "Cannot set metadata location with changes to table metadata: 2 changes"
    LoadTableResponse filtered =
        Assertions.assertDoesNotThrow(() -> IcebergTableOperations.filterSnapshotsByRefs(original));

    Assertions.assertEquals(
        ImmutableSet.of(2L),
        filtered.tableMetadata().snapshots().stream()
            .map(Snapshot::snapshotId)
            .collect(Collectors.toSet()));
    Assertions.assertEquals(
        ImmutableSet.of(2L),
        filtered.tableMetadata().statisticsFiles().stream()
            .map(StatisticsFile::snapshotId)
            .collect(Collectors.toSet()),
        "only the suppressed snapshot's statistics are dropped");
    Assertions.assertTrue(filtered.tableMetadata().partitionStatisticsFiles().isEmpty());
    Assertions.assertTrue(
        filtered.tableMetadata().changes().isEmpty(),
        "a load response must not carry pending metadata updates");
    Assertions.assertEquals(metadataLocation, filtered.metadataLocation());
    Assertions.assertEquals(
        metadata.lastUpdatedMillis(), filtered.tableMetadata().lastUpdatedMillis());
    Assertions.assertEquals(metadata.previousFiles(), filtered.tableMetadata().previousFiles());
    Assertions.assertEquals(metadata.snapshotLog(), filtered.tableMetadata().snapshotLog());
  }

  private static StatisticsFile statisticsFile(long snapshotId) {
    return new GenericStatisticsFile(
        snapshotId,
        String.format("s3://bucket/db/tbl/metadata/stats-%d.puffin", snapshotId),
        100L,
        42L,
        ImmutableList.of(
            new GenericBlobMetadata(
                "apache-datasketches-theta-v1",
                snapshotId,
                1L,
                ImmutableList.of(1),
                ImmutableMap.of())));
  }

  private static Snapshot snapshot(long snapshotId, Long parentId, long timestampMs) {
    String json =
        String.format(
            "{\"snapshot-id\":%d,%s\"timestamp-ms\":%d,\"sequence-number\":%d,"
                + "\"summary\":{\"operation\":\"append\"},"
                + "\"manifest-list\":\"s3://bucket/db/tbl/metadata/snap-%d.avro\",\"schema-id\":0}",
            snapshotId,
            parentId == null ? "" : String.format("\"parent-snapshot-id\":%d,", parentId),
            timestampMs,
            snapshotId,
            snapshotId);
    return SnapshotParser.fromJson(json);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testLoadTableSnapshotsAllReturnsAllSnapshots(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "snapshots_all_foo1", true);

    // Load with default snapshots=all
    Response defaultResponse = doLoadTable(namespace, "snapshots_all_foo1");
    Assertions.assertEquals(Status.OK.getStatusCode(), defaultResponse.getStatus());
    LoadTableResponse defaultTableResponse = defaultResponse.readEntity(LoadTableResponse.class);

    // Load with explicit snapshots=all
    Response allResponse = doLoadTableWithSnapshots(namespace, "snapshots_all_foo1", "all");
    Assertions.assertEquals(Status.OK.getStatusCode(), allResponse.getStatus());
    LoadTableResponse allTableResponse = allResponse.readEntity(LoadTableResponse.class);

    // Both should return the same number of snapshots
    Assertions.assertEquals(
        defaultTableResponse.tableMetadata().snapshots().size(),
        allTableResponse.tableMetadata().snapshots().size(),
        "Default load and snapshots=all should return the same number of snapshots");
  }

  @Test
  @SuppressWarnings("deprecation")
  void testIcebergListTableEventDeprecatedConstructorReturnsNegativeCount() {
    IcebergListTableEvent event =
        new IcebergListTableEvent(
            Mockito.mock(IcebergRequestContext.class),
            NameIdentifier.of("metalake", "catalog", "schema"));
    Assertions.assertEquals(-1, event.resultCount());
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testPlanTableScanWithCredentialVending(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    PlanTableScanRequest emptyRequest = PlanTableScanRequest.builder().build();

    // scan without credential vending -- no storage-credentials in response
    String tableName = "scan_cred_no_header";
    verifyCreateTableSucc(namespace, tableName);
    Response noCredResponse = doPlanTableScan(namespace, tableName, emptyRequest);
    Assertions.assertEquals(Status.OK.getStatusCode(), noCredResponse.getStatus());
    try {
      JsonNode noCredJson = JsonUtil.mapper().readTree(noCredResponse.readEntity(String.class));
      Assertions.assertFalse(
          noCredJson.has("storage-credentials"),
          "Response should not have storage-credentials without header");
    } catch (Exception e) {
      throw new RuntimeException(e);
    }

    // scan with credential vending on local table -- no storage-credentials
    String localTableName = "scan_cred_local";
    Response localCreateResponse =
        doCreateTableWithCredentialVending(
            namespace, localTableName, "file:///tmp/" + localTableName);
    Assertions.assertEquals(Status.OK.getStatusCode(), localCreateResponse.getStatus());
    Response localScanResponse =
        doPlanTableScanWithCredentialVending(namespace, localTableName, emptyRequest);
    Assertions.assertEquals(Status.OK.getStatusCode(), localScanResponse.getStatus());
    try {
      JsonNode localScanJson =
          JsonUtil.mapper().readTree(localScanResponse.readEntity(String.class));
      Assertions.assertFalse(
          localScanJson.has("storage-credentials"),
          "Local table should not have storage-credentials");
    } catch (Exception e) {
      throw new RuntimeException(e);
    }

    // scan with credential vending on S3 table -- should have storage-credentials
    String s3TableName = "scan_cred_s3";
    String s3Location = "s3://dummy-bucket/" + s3TableName;
    Response s3CreateResponse =
        doCreateTableWithCredentialVending(namespace, s3TableName, s3Location);
    Assertions.assertEquals(Status.OK.getStatusCode(), s3CreateResponse.getStatus());
    Response s3ScanResponse =
        doPlanTableScanWithCredentialVending(namespace, s3TableName, emptyRequest);
    Assertions.assertEquals(Status.OK.getStatusCode(), s3ScanResponse.getStatus());
    try {
      JsonNode s3ScanJson = JsonUtil.mapper().readTree(s3ScanResponse.readEntity(String.class));
      Assertions.assertTrue(
          s3ScanJson.has("storage-credentials"), "S3 table should have storage-credentials");
      JsonNode credentials = s3ScanJson.get("storage-credentials");
      Assertions.assertTrue(credentials.isArray() && credentials.size() > 0);
      JsonNode firstCred = credentials.get(0);
      Assertions.assertTrue(firstCred.has("config"));
      Assertions.assertEquals(
          DummyCredentialProvider.DUMMY_CREDENTIAL_TYPE,
          firstCred.get("config").get(Credential.CREDENTIAL_TYPE).asText());
      Assertions.assertTrue(firstCred.has("prefix"), "Credential should have a prefix field");
      Assertions.assertEquals(
          s3Location,
          firstCred.get("prefix").asText(),
          "Credential prefix should match the table location");
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testPlanTableScanWithOtherAccessDelegationIsServed(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "scan_remote_signing");
    PlanTableScanRequest request = PlanTableScanRequest.builder().build();
    for (String header : new String[] {"remote-signing", "invalid-value"}) {
      Response response =
          getTableClientBuilder(namespace, Optional.of("scan_remote_signing/plan"))
              .header(IcebergTableOperations.X_ICEBERG_ACCESS_DELEGATION, header)
              .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));
      Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus(), header);
    }
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testFetchPlanningResultNotFound(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "fetch_plan_table");

    dummyEventListener.clearEvent();

    // An unknown plan id should return 404
    Response response = doFetchPlanningResult(namespace, "fetch_plan_table", "nonexistent-plan-id");
    Assertions.assertEquals(404, response.getStatus());

    Assertions.assertTrue(
        dummyEventListener.popPreEvent() instanceof IcebergFetchPlanningResultPreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergFetchPlanningResultFailureEvent);
  }

  private Response doPlanTableScanWithCredentialVending(
      Namespace ns, String tableName, PlanTableScanRequest request) {
    return getTableClientBuilder(ns, Optional.of(tableName + "/plan"))
        .header(IcebergTableOperations.X_ICEBERG_ACCESS_DELEGATION, "vended-credentials")
        .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testCancelPlanningNotFound(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "cancel_plan_table");

    dummyEventListener.clearEvent();

    // An unknown plan id should return 404
    Response response = doCancelPlanning(namespace, "cancel_plan_table", "nonexistent-plan-id");
    Assertions.assertEquals(404, response.getStatus());

    Assertions.assertTrue(
        dummyEventListener.popPreEvent() instanceof IcebergCancelPlanningPreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergCancelPlanningFailureEvent);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testFetchPlanningResultTableNotFound(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    dummyEventListener.clearEvent();

    // Table does not exist — should return 404 (NoSuchTableException), same as planTableScan
    Response response = doFetchPlanningResult(namespace, "missing_table", "nonexistent-plan-id");
    Assertions.assertEquals(404, response.getStatus());

    Assertions.assertTrue(
        dummyEventListener.popPreEvent() instanceof IcebergFetchPlanningResultPreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergFetchPlanningResultFailureEvent);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testCancelPlanningTableNotFound(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    dummyEventListener.clearEvent();

    // Table does not exist — should return 404 (NoSuchTableException), same as planTableScan
    Response response = doCancelPlanning(namespace, "missing_table", "nonexistent-plan-id");
    Assertions.assertEquals(404, response.getStatus());

    Assertions.assertTrue(
        dummyEventListener.popPreEvent() instanceof IcebergCancelPlanningPreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergCancelPlanningFailureEvent);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testFetchPlanningResultSuccess(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "fetch_plan_success", true);

    String planId = planAndGetPlanId(namespace, "fetch_plan_success");

    dummyEventListener.clearEvent();
    Response response = doFetchPlanningResult(namespace, "fetch_plan_success", planId);
    Assertions.assertEquals(Status.OK.getStatusCode(), response.getStatus());

    JsonNode fetchResponse;
    try {
      fetchResponse = JsonUtil.mapper().readTree(response.readEntity(String.class));
    } catch (Exception e) {
      throw new RuntimeException("Failed to parse fetch planning result response", e);
    }
    Assertions.assertEquals(PlanStatus.COMPLETED.status(), fetchResponse.get("status").asText());
    Assertions.assertTrue(fetchResponse.has("file-scan-tasks"));
    Assertions.assertTrue(fetchResponse.get("file-scan-tasks").isArray());

    Assertions.assertTrue(
        dummyEventListener.popPreEvent() instanceof IcebergFetchPlanningResultPreEvent);
    Assertions.assertTrue(
        dummyEventListener.popPostEvent() instanceof IcebergFetchPlanningResultEvent);
  }

  @ParameterizedTest
  @MethodSource("org.apache.gravitino.iceberg.service.rest.IcebergRestTestUtil#testNamespaces")
  void testCancelPlanningSuccess(Namespace namespace) {
    verifyCreateNamespaceSucc(namespace);
    verifyCreateTableSucc(namespace, "cancel_plan_success", true);

    String planId = planAndGetPlanId(namespace, "cancel_plan_success");

    dummyEventListener.clearEvent();
    Response cancelResponse = doCancelPlanning(namespace, "cancel_plan_success", planId);
    Assertions.assertEquals(Status.NO_CONTENT.getStatusCode(), cancelResponse.getStatus());

    Assertions.assertTrue(
        dummyEventListener.popPreEvent() instanceof IcebergCancelPlanningPreEvent);
    Assertions.assertTrue(dummyEventListener.popPostEvent() instanceof IcebergCancelPlanningEvent);

    // After cancellation the plan id is no longer retrievable.
    Response fetchResponse = doFetchPlanningResult(namespace, "cancel_plan_success", planId);
    Assertions.assertEquals(404, fetchResponse.getStatus());
  }

  private String planAndGetPlanId(Namespace ns, String tableName) {
    TableMetadata metadata = getTableMeta(ns, tableName);
    Long snapshotId =
        metadata.currentSnapshot() == null ? null : metadata.currentSnapshot().snapshotId();
    JsonNode planResponse = verifyPlanTableScanSucc(ns, tableName, snapshotId);
    Assertions.assertTrue(
        planResponse.has("plan-id"), "Plan scan response should include a plan-id");
    return planResponse.get("plan-id").asText();
  }

  private Response doFetchPlanningResult(Namespace ns, String tableName, String planId) {
    return getTableClientBuilder(ns, Optional.of(tableName + "/plan/" + planId)).get();
  }

  private Response doCancelPlanning(Namespace ns, String tableName, String planId) {
    return getTableClientBuilder(ns, Optional.of(tableName + "/plan/" + planId)).delete();
  }
}
