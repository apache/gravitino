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
package org.apache.gravitino.maintenance.listener;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import javax.servlet.http.HttpServletRequest;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.listener.api.event.Event;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.gravitino.listener.api.event.IcebergUpdateTableEvent;
import org.apache.gravitino.listener.api.event.OperationStatus;
import org.apache.gravitino.listener.api.event.OperationType;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestPostCommitMaintenanceListener {

  private static final NameIdentifier TABLE = NameIdentifier.of("ml", "c", "s", "t");

  @Test
  void testExpectedEventClassNameConstant() {
    Assertions.assertEquals(
        "org.apache.gravitino.listener.api.event.IcebergUpdateTableEvent",
        PostCommitMaintenanceListener.ICEBERG_UPDATE_TABLE_EVENT);
    Assertions.assertEquals(
        "iceberg.request", PostCommitMaintenanceListener.ICEBERG_REQUEST_INFO_KEY);
  }

  @Test
  void testParsesGenericRequestJsonWithoutIcebergTypes() {
    String requestJson =
        "{\"updates\":[{\"action\":\"add-snapshot\",\"snapshot\":{"
            + "\"operation\":\"append\",\"summary\":{\"added-data-files\":\"1\"}}}]}";
    Assertions.assertTrue(
        PostCommitMaintenanceListener.isDataChangingCommit(new RequestJsonEvent(requestJson)));
    Assertions.assertFalse(
        PostCommitMaintenanceListener.isDataChangingCommit(
            new RequestJsonEvent(
                "{\"updates\":[{\"action\":\"set-properties\",\"updated\":{\"k\":\"v\"}}]}")));
  }

  @Test
  void testIgnoresUnrelatedEventsWhenNotStarted() {
    PostCommitMaintenanceListener listener = new PostCommitMaintenanceListener();
    Assertions.assertDoesNotThrow(
        () -> listener.onPostEvent(new OtherEvent("u", NameIdentifier.of("ml", "c", "s", "t"))));
  }

  @Test
  void testAppendWithAddedFilesMatches() {
    Assertions.assertTrue(
        PostCommitMaintenanceListener.isDataChangingCommit(
            event(addSnapshot("append", "\"added-data-files\": \"1\", \"added-records\": \"3\""))));
  }

  @Test
  void testOverwriteAndDeleteMatch() {
    Assertions.assertTrue(
        PostCommitMaintenanceListener.isDataChangingCommit(
            event(addSnapshot("overwrite", "\"deleted-data-files\": \"2\""))));
    Assertions.assertTrue(
        PostCommitMaintenanceListener.isDataChangingCommit(
            event(addSnapshot("delete", "\"added-delete-files\": \"1\""))));
  }

  @Test
  void testReplaceDoesNotMatch() {
    Assertions.assertFalse(
        PostCommitMaintenanceListener.isDataChangingCommit(
            event(
                addSnapshot(
                    "replace", "\"added-data-files\": \"1\", \"deleted-data-files\": \"4\""))));
  }

  @Test
  void testPropertyChangeDoesNotMatch() {
    Assertions.assertFalse(
        PostCommitMaintenanceListener.isDataChangingCommit(
            event(new MetadataUpdate.SetProperties(ImmutableMap.of("onwrite.test", "1")))));
  }

  @Test
  void testEmptyAppendDoesNotMatch() {
    Assertions.assertFalse(
        PostCommitMaintenanceListener.isDataChangingCommit(
            event(addSnapshot("append", "\"total-data-files\": \"1\", \"total-records\": \"3\""))));
  }

  @Test
  void testRemoveSnapshotsDoesNotMatch() {
    Assertions.assertFalse(
        PostCommitMaintenanceListener.isDataChangingCommit(
            event(new MetadataUpdate.RemoveSnapshots(1L))));
  }

  @Test
  void testEmptyUpdatesDoNotMatch() {
    Assertions.assertFalse(PostCommitMaintenanceListener.isDataChangingCommit(event()));
  }

  private static IcebergUpdateTableEvent event(MetadataUpdate... updates) {
    HttpServletRequest request = mock(HttpServletRequest.class);
    Enumeration<String> headerNames = Collections.enumeration(Collections.emptyList());
    when(request.getRemoteHost()).thenReturn("localhost");
    when(request.getHeaderNames()).thenReturn(headerNames);

    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            schema,
            PartitionSpec.unpartitioned(),
            "file:///tmp/tms-commit-filter",
            ImmutableMap.of());
    return new IcebergUpdateTableEvent(
        new IcebergRequestContext(request, TABLE.namespace().level(1)),
        TABLE,
        new UpdateTableRequest(Collections.emptyList(), List.of(updates)),
        LoadTableResponse.builder().withTableMetadata(metadata).build());
  }

  private static MetadataUpdate addSnapshot(String operation, String summaryFields) {
    String json =
        "{\"snapshot-id\": 11, \"sequence-number\": 1, \"timestamp-ms\": 1, "
            + "\"manifest-list\": \"file:///tmp/snap-11.avro\", \"schema-id\": 0, "
            + "\"summary\": {\"operation\": \""
            + operation
            + "\", "
            + summaryFields
            + "}}";
    return new MetadataUpdate.AddSnapshot(SnapshotParser.fromJson(json));
  }

  private static final class OtherEvent extends Event {
    OtherEvent(String user, NameIdentifier identifier) {
      super(user, identifier);
    }

    @Override
    public OperationType operationType() {
      return OperationType.CREATE_TABLE;
    }

    @Override
    public OperationStatus operationStatus() {
      return OperationStatus.SUCCESS;
    }
  }

  private static final class RequestJsonEvent extends Event {
    private final String requestJson;

    RequestJsonEvent(String requestJson) {
      super("u", TABLE);
      this.requestJson = requestJson;
    }

    @Override
    protected Map<String, String> ownCustomInfo() {
      return ImmutableMap.of(PostCommitMaintenanceListener.ICEBERG_REQUEST_INFO_KEY, requestJson);
    }

    @Override
    public OperationType operationType() {
      return OperationType.ALTER_TABLE;
    }

    @Override
    public OperationStatus operationStatus() {
      return OperationStatus.SUCCESS;
    }
  }
}
