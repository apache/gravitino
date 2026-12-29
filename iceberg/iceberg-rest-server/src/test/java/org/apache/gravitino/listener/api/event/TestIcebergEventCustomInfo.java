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

package org.apache.gravitino.listener.api.event;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import javax.servlet.http.HttpServletRequest;
import org.apache.gravitino.NameIdentifier;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestIcebergEventCustomInfo {

  private static final NameIdentifier TABLE = NameIdentifier.of("ml", "cat", "ns", "t");
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

  @Test
  void testLoadEventsCarryGenericContextWithoutRequest() {
    IcebergRequestContext context = requestContext();
    IcebergLoadTableEvent success = new IcebergLoadTableEvent(context, TABLE, loadTableResponse());
    IcebergLoadTablePreEvent pre = new IcebergLoadTablePreEvent(context, TABLE);
    IcebergLoadTableFailureEvent failure =
        new IcebergLoadTableFailureEvent(context, TABLE, new RuntimeException("boom"));

    assertGenericContext(success.customInfo(), context);
    assertGenericContext(pre.customInfo(), context);
    assertGenericContext(failure.customInfo(), context);
    Assertions.assertFalse(success.customInfo().containsKey(IcebergEventCustomInfo.REQUEST));
    Assertions.assertFalse(pre.customInfo().containsKey(IcebergEventCustomInfo.REQUEST));
    Assertions.assertFalse(failure.customInfo().containsKey(IcebergEventCustomInfo.REQUEST));
  }

  @Test
  void testCreateEventsSerializeTheRawRequest() {
    IcebergRequestContext context = requestContext();
    CreateTableRequest request =
        CreateTableRequest.builder().withName("t").withSchema(SCHEMA).build();
    IcebergCreateTableEvent success =
        new IcebergCreateTableEvent(context, TABLE, request, loadTableResponse());
    IcebergCreateTablePreEvent pre = new IcebergCreateTablePreEvent(context, TABLE, request);

    assertGenericContext(success.customInfo(), context);
    assertGenericContext(pre.customInfo(), context);
    Assertions.assertTrue(
        success.customInfo().get(IcebergEventCustomInfo.REQUEST).contains("\"name\""));
    Assertions.assertTrue(
        pre.customInfo().get(IcebergEventCustomInfo.REQUEST).contains("\"name\""));
  }

  @Test
  void testUpdateEventSerializesRawRequestJsonForTheListener() {
    IcebergRequestContext context = requestContext();
    String snapshotJson =
        "{\"snapshot-id\": 11, \"sequence-number\": 1, \"timestamp-ms\": 1, "
            + "\"manifest-list\": \"file:///tmp/snap-11.avro\", \"schema-id\": 0, "
            + "\"summary\": {\"operation\": \"append\", \"added-data-files\": \"1\"}}";
    UpdateTableRequest request =
        new UpdateTableRequest(
            Collections.emptyList(),
            List.of(new MetadataUpdate.AddSnapshot(SnapshotParser.fromJson(snapshotJson))));
    IcebergUpdateTableEvent event =
        new IcebergUpdateTableEvent(context, TABLE, request, loadTableResponse());

    assertGenericContext(event.customInfo(), context);
    String requestJson = event.customInfo().get(IcebergEventCustomInfo.REQUEST);
    Assertions.assertNotNull(requestJson);
    Assertions.assertTrue(
        requestJson.contains("\"action\":\"add-snapshot\"")
            || requestJson.contains("\"action\": \"add-snapshot\""));
    Assertions.assertTrue(requestJson.contains("added-data-files"));
  }

  private static void assertGenericContext(
      Map<String, String> customInfo, IcebergRequestContext context) {
    Assertions.assertEquals("req-1", customInfo.get("X-Request-Id"));
    Assertions.assertEquals(context.catalogName(), customInfo.get(IcebergEventCustomInfo.CATALOG));
    Assertions.assertEquals(
        Boolean.toString(context.requestCredentialVending()),
        customInfo.get(IcebergEventCustomInfo.CREDENTIAL_VENDING));
  }

  private static IcebergRequestContext requestContext() {
    return new IcebergRequestContext(requestWithHeader("X-Request-Id", "req-1"), "cat");
  }

  private static LoadTableResponse loadTableResponse() {
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            "file:///tmp/iceberg-custom-info",
            ImmutableMap.of());
    return LoadTableResponse.builder().withTableMetadata(metadata).build();
  }

  private static HttpServletRequest requestWithHeader(String name, String value) {
    HttpServletRequest request = mock(HttpServletRequest.class);
    Enumeration<String> headerNames = Collections.enumeration(Collections.singleton(name));
    when(request.getRemoteAddr()).thenReturn("127.0.0.1");
    when(request.getHeaderNames()).thenReturn(headerNames);
    when(request.getHeader(name)).thenReturn(value);
    return request;
  }
}
