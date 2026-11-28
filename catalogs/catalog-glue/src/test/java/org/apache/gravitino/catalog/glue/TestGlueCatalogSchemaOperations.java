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
package org.apache.gravitino.catalog.glue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.ServiceUnavailableException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.AlreadyExistsException;
import software.amazon.awssdk.services.glue.model.CreateDatabaseRequest;
import software.amazon.awssdk.services.glue.model.Database;
import software.amazon.awssdk.services.glue.model.DatabaseIdentifier;
import software.amazon.awssdk.services.glue.model.DatabaseInput;
import software.amazon.awssdk.services.glue.model.DeleteDatabaseRequest;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.GetDatabaseRequest;
import software.amazon.awssdk.services.glue.model.GetDatabaseResponse;
import software.amazon.awssdk.services.glue.model.GetDatabasesRequest;
import software.amazon.awssdk.services.glue.model.GetDatabasesResponse;
import software.amazon.awssdk.services.glue.model.GetTablesRequest;
import software.amazon.awssdk.services.glue.model.GetTablesResponse;
import software.amazon.awssdk.services.glue.model.GlueException;
import software.amazon.awssdk.services.glue.model.InternalServiceException;
import software.amazon.awssdk.services.glue.model.Table;
import software.amazon.awssdk.services.glue.model.ThrottlingException;
import software.amazon.awssdk.services.glue.model.UpdateDatabaseRequest;
import software.amazon.awssdk.services.glue.model.UpdateDatabaseResponse;
import software.amazon.awssdk.services.glue.model.ValidationException;

class TestGlueCatalogSchemaOperations {

  private GlueCatalogOperations ops;
  private GlueClient mockClient;

  @BeforeEach
  void setup() {
    mockClient = mock(GlueClient.class);
    ops = new GlueCatalogOperations();
    ops.glueClient = mockClient;
    // catalogId is null by default (caller's AWS account)
  }

  @Test
  void testConnectionMapsSdkClientException() {
    SdkClientException cause = SdkClientException.create("connection refused");
    when(mockClient.getDatabases(any(GetDatabasesRequest.class))).thenThrow(cause);

    ConnectionFailedException exception =
        assertThrows(
            ConnectionFailedException.class,
            () -> ops.testConnection(NameIdentifier.of("metalake", "catalog")));

    assertEquals(cause, exception.getCause());
    assertTrue(exception.getMessage().contains("connection refused"));
  }

  @Test
  void testConnectionMapsMissingCredentialsToActionableMessage() {
    SdkClientException cause =
        SdkClientException.create("Unable to load credentials from any of the providers");
    when(mockClient.getDatabases(any(GetDatabasesRequest.class))).thenThrow(cause);

    ConnectionFailedException exception =
        assertThrows(
            ConnectionFailedException.class,
            () -> ops.testConnection(NameIdentifier.of("metalake", "catalog")));

    assertEquals(cause, exception.getCause());
    assertTrue(exception.getMessage().contains(GlueConstants.AWS_ACCESS_KEY_ID));
    assertTrue(exception.getMessage().contains(GlueConstants.AWS_SECRET_ACCESS_KEY));
  }

  @Test
  void testConnectionMapsRejectedCredentialsToActionableMessage() {
    GlueException cause = invalidCredentialsException();
    when(mockClient.getDatabases(any(GetDatabasesRequest.class))).thenThrow(cause);

    ConnectionFailedException exception =
        assertThrows(
            ConnectionFailedException.class,
            () -> ops.testConnection(NameIdentifier.of("metalake", "catalog")));

    assertEquals(cause, exception.getCause());
    assertTrue(exception.getMessage().contains(GlueConstants.AWS_ACCESS_KEY_ID));
    assertTrue(exception.getMessage().contains(GlueConstants.AWS_SECRET_ACCESS_KEY));
    assertTrue(exception.getMessage().contains("UnrecognizedClientException"));
  }

  // -------------------------------------------------------------------------
  // listSchemas
  // -------------------------------------------------------------------------

  @Test
  void testListSchemasPaginated() {
    Namespace ns = Namespace.of("metalake", "catalog");
    Database db1 = Database.builder().name("db1").build();
    Database db2 = Database.builder().name("db2").build();
    Database db3 = Database.builder().name("db3").build();
    Database db4 = Database.builder().name("db4").build();

    when(mockClient.getDatabases(any(GetDatabasesRequest.class)))
        .thenReturn(
            GetDatabasesResponse.builder().databaseList(db1, db2).nextToken("token1").build())
        .thenReturn(GetDatabasesResponse.builder().databaseList(db3, db4).nextToken(null).build());

    NameIdentifier[] result = ops.listSchemas(ns);

    assertEquals(4, result.length);
    assertEquals("db1", result[0].name());
    assertEquals("db4", result[3].name());
  }

  @Test
  void testListSchemasEmpty() {
    Namespace ns = Namespace.of("metalake", "catalog");
    when(mockClient.getDatabases(any(GetDatabasesRequest.class)))
        .thenReturn(
            GetDatabasesResponse.builder()
                .databaseList(Collections.emptyList())
                .nextToken(null)
                .build());

    NameIdentifier[] result = ops.listSchemas(ns);

    assertEquals(0, result.length);
  }

  @Test
  void testListSchemasMapsCredentialFailureToActionableMessage() {
    Namespace ns = Namespace.of("metalake", "catalog");
    SdkClientException cause =
        SdkClientException.create("Unable to load credentials from any of the providers");
    when(mockClient.getDatabases(any(GetDatabasesRequest.class))).thenThrow(cause);

    RuntimeException ex = assertThrows(RuntimeException.class, () -> ops.listSchemas(ns));

    assertEquals(cause, ex.getCause());
    assertTrue(ex.getMessage().contains("aws-access-key-id"));
    assertTrue(ex.getMessage().contains("aws-secret-access-key"));
  }

  @Test
  void testListSchemasMapsRejectedCredentialsToActionableMessage() {
    Namespace ns = Namespace.of("metalake", "catalog");
    GlueException cause = invalidCredentialsException();
    when(mockClient.getDatabases(any(GetDatabasesRequest.class))).thenThrow(cause);

    ForbiddenException ex = assertThrows(ForbiddenException.class, () -> ops.listSchemas(ns));

    assertEquals(cause, ex.getCause());
    assertTrue(ex.getMessage().contains(GlueConstants.AWS_ACCESS_KEY_ID));
    assertTrue(ex.getMessage().contains(GlueConstants.AWS_SECRET_ACCESS_KEY));
    assertTrue(ex.getMessage().contains("UnrecognizedClientException"));
  }

  @Test
  void testListSchemasMapsUnreachableEndpointToConnectionFailure() {
    Namespace ns = Namespace.of("metalake", "catalog");
    SdkClientException cause = SdkClientException.create("connection refused");
    when(mockClient.getDatabases(any(GetDatabasesRequest.class))).thenThrow(cause);

    ConnectionFailedException ex =
        assertThrows(ConnectionFailedException.class, () -> ops.listSchemas(ns));

    assertEquals(cause, ex.getCause());
    assertTrue(ex.getMessage().contains("connection refused"), ex.getMessage());
    assertTrue(ex.getMessage().contains("Failed to reach AWS Glue"), ex.getMessage());
  }

  @Test
  void testListSchemasMapsTimeoutToConnectionFailure() {
    Namespace ns = Namespace.of("metalake", "catalog");
    when(mockClient.getDatabases(any(GetDatabasesRequest.class)))
        .thenThrow(ApiCallTimeoutException.create(30_000L));

    ConnectionFailedException ex =
        assertThrows(ConnectionFailedException.class, () -> ops.listSchemas(ns));

    assertTrue(ex.getMessage().contains("timed out"), ex.getMessage());
  }

  @Test
  void testListSchemasMapsRegionMismatchToIllegalArgument() {
    Namespace ns = Namespace.of("metalake", "catalog");
    GlueException cause =
        glueException(
            "InvalidSignatureException", "Credential should be scoped to a valid region.");
    when(mockClient.getDatabases(any(GetDatabasesRequest.class))).thenThrow(cause);

    IllegalArgumentException ex =
        assertThrows(IllegalArgumentException.class, () -> ops.listSchemas(ns));

    assertTrue(ex.getMessage().contains(GlueConstants.AWS_REGION), ex.getMessage());
    assertTrue(ex.getMessage().contains(GlueConstants.AWS_GLUE_ENDPOINT), ex.getMessage());
    assertFalse(ex.getMessage().contains(GlueConstants.AWS_SECRET_ACCESS_KEY), ex.getMessage());
  }

  @Test
  void testLoadSchemaMapsThrottlingToServiceUnavailable() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "db");
    when(mockClient.getDatabase(any(GetDatabaseRequest.class)))
        .thenThrow(
            ThrottlingException.builder()
                .message("Rate exceeded")
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("ThrottlingException")
                        .errorMessage("Rate exceeded")
                        .build())
                .build());

    ServiceUnavailableException ex =
        assertThrows(ServiceUnavailableException.class, () -> ops.loadSchema(ident));

    assertTrue(ex.getMessage().contains("can be retried"), ex.getMessage());
  }

  @Test
  void testLoadSchemaMapsTransientGlueFailureToServiceUnavailable() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "db");
    when(mockClient.getDatabase(any(GetDatabaseRequest.class)))
        .thenThrow(InternalServiceException.builder().message("Internal service error").build());

    ServiceUnavailableException ex =
        assertThrows(ServiceUnavailableException.class, () -> ops.loadSchema(ident));

    assertTrue(ex.getMessage().contains("can be retried"), ex.getMessage());
  }

  @Test
  void testCreateSchemaMapsValidationExceptionToIllegalArgumentWithShortMessage() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "db");
    String longValue = StringUtils.repeat('v', 600_000);
    String awsMessage =
        "1 validation error detected: Value '{k="
            + longValue
            + "}' at 'database.parameters' failed to satisfy constraint: Map value must satisfy"
            + " constraint";
    when(mockClient.createDatabase(any(CreateDatabaseRequest.class)))
        .thenThrow(
            ValidationException.builder()
                .message(awsMessage)
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("ValidationException")
                        .errorMessage(awsMessage)
                        .build())
                .build());

    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () -> ops.createSchema(ident, null, Collections.emptyMap()));

    assertTrue(ex.getMessage().length() < 2_000, "message length " + ex.getMessage().length());
    assertTrue(ex.getMessage().contains("failed to satisfy constraint"), ex.getMessage());
  }

  // -------------------------------------------------------------------------
  // createSchema
  // -------------------------------------------------------------------------

  @Test
  void testCreateSchemaSuccess() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "mydb");
    Map<String, String> props = Map.of("k", "v");

    GlueSchema schema = ops.createSchema(ident, "my comment", props);

    verify(mockClient).createDatabase(any(CreateDatabaseRequest.class));
    assertEquals("mydb", schema.name());
    assertEquals("my comment", schema.comment());
    assertEquals(props, schema.properties());
  }

  @Test
  void testCreateSchemaAlreadyExists() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "mydb");
    when(mockClient.createDatabase(any(CreateDatabaseRequest.class)))
        .thenThrow(AlreadyExistsException.builder().message("exists").build());

    assertThrows(
        SchemaAlreadyExistsException.class,
        () -> ops.createSchema(ident, null, Collections.emptyMap()));
  }

  // -------------------------------------------------------------------------
  // loadSchema
  // -------------------------------------------------------------------------

  @Test
  void testLoadSchemaSuccess() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "mydb");
    Database db =
        Database.builder()
            .name("mydb")
            .description("desc")
            .parameters(Map.of("k", "v"))
            .createTime(Instant.now())
            .build();
    when(mockClient.getDatabase(any(GetDatabaseRequest.class)))
        .thenReturn(GetDatabaseResponse.builder().database(db).build());

    GlueSchema schema = ops.loadSchema(ident);

    assertEquals("mydb", schema.name());
    assertEquals("desc", schema.comment());
    assertEquals(Map.of("k", "v"), schema.properties());
  }

  @Test
  void testLoadSchemaNotFound() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "missing");
    when(mockClient.getDatabase(any(GetDatabaseRequest.class)))
        .thenThrow(EntityNotFoundException.builder().message("not found").build());

    assertThrows(NoSuchSchemaException.class, () -> ops.loadSchema(ident));
  }

  // -------------------------------------------------------------------------
  // alterSchema
  // -------------------------------------------------------------------------

  @Test
  void testAlterSchemaSetProperty() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "mydb");
    Database db =
        Database.builder()
            .name("mydb")
            .parameters(Map.of("existing", "val"))
            .createTime(Instant.now())
            .build();
    useFakeGlueDatabase(db);

    ArgumentCaptor<UpdateDatabaseRequest> captor =
        ArgumentCaptor.forClass(UpdateDatabaseRequest.class);

    GlueSchema result = ops.alterSchema(ident, SchemaChange.setProperty("newKey", "newVal"));

    verify(mockClient).updateDatabase(captor.capture());
    Map<String, String> sentParams = captor.getValue().databaseInput().parameters();
    assertEquals("val", sentParams.get("existing"));
    assertEquals("newVal", sentParams.get("newKey"));
    assertEquals("newVal", result.properties().get("newKey"));
  }

  @Test
  void testAlterSchemaRemoveProperty() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "mydb");
    Database db =
        Database.builder()
            .name("mydb")
            .parameters(Map.of("toRemove", "v"))
            .createTime(Instant.now())
            .build();
    when(mockClient.getDatabase(any(GetDatabaseRequest.class)))
        .thenReturn(GetDatabaseResponse.builder().database(db).build());
    when(mockClient.updateDatabase(any(UpdateDatabaseRequest.class)))
        .thenReturn(UpdateDatabaseResponse.builder().build());

    ArgumentCaptor<UpdateDatabaseRequest> captor =
        ArgumentCaptor.forClass(UpdateDatabaseRequest.class);

    ops.alterSchema(ident, SchemaChange.removeProperty("toRemove"));

    verify(mockClient).updateDatabase(captor.capture());
    assertFalse(captor.getValue().databaseInput().parameters().containsKey("toRemove"));
  }

  @Test
  void testAlterSchemaUnsupportedChange() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "mydb");
    Database db =
        Database.builder().name("mydb").parameters(Map.of()).createTime(Instant.now()).build();
    when(mockClient.getDatabase(any(GetDatabaseRequest.class)))
        .thenReturn(GetDatabaseResponse.builder().database(db).build());

    SchemaChange unsupported = mock(SchemaChange.class);

    assertThrows(IllegalArgumentException.class, () -> ops.alterSchema(ident, unsupported));
  }

  @Test
  void testAlterSchemaNotFound() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "missing");
    when(mockClient.getDatabase(any(GetDatabaseRequest.class)))
        .thenThrow(EntityNotFoundException.builder().message("not found").build());

    assertThrows(
        NoSuchSchemaException.class,
        () -> ops.alterSchema(ident, SchemaChange.setProperty("k", "v")));
  }

  // -------------------------------------------------------------------------
  // dropSchema
  // -------------------------------------------------------------------------

  @Test
  void testDropSchemaCascadeFalseEmpty() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "mydb");
    when(mockClient.getTables(any(GetTablesRequest.class)))
        .thenReturn(GetTablesResponse.builder().tableList(List.of()).build());

    boolean dropped = ops.dropSchema(ident, false);

    verify(mockClient).deleteDatabase(any(DeleteDatabaseRequest.class));
    assertTrue(dropped);
  }

  @Test
  void testDropSchemaCascadeFalseNonEmpty() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "mydb");
    Table t = Table.builder().name("t1").build();
    when(mockClient.getTables(any(GetTablesRequest.class)))
        .thenReturn(GetTablesResponse.builder().tableList(t).build());

    assertThrows(NonEmptySchemaException.class, () -> ops.dropSchema(ident, false));
    verify(mockClient, never()).deleteDatabase(any(DeleteDatabaseRequest.class));
  }

  @Test
  void testDropSchemaCascadeTrue() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "mydb");

    boolean dropped = ops.dropSchema(ident, true);

    verify(mockClient, never()).getTables(any(GetTablesRequest.class));
    verify(mockClient).deleteDatabase(any(DeleteDatabaseRequest.class));
    assertTrue(dropped);
  }

  @Test
  void testDropSchemaNotFound() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "missing");
    when(mockClient.deleteDatabase(any(DeleteDatabaseRequest.class)))
        .thenThrow(EntityNotFoundException.builder().message("not found").build());

    boolean dropped = ops.dropSchema(ident, true);

    assertFalse(dropped);
  }

  @Test
  void testDropSchemaNotFoundWithoutCascadeReturnsFalse() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "missing_db");
    when(mockClient.getTables(any(GetTablesRequest.class)))
        .thenThrow(EntityNotFoundException.builder().message("Database not found").build());

    assertFalse(ops.dropSchema(ident, false));
    verify(mockClient, never()).deleteDatabase(any(DeleteDatabaseRequest.class));
  }

  @Test
  void testDropSchemaWithCatalogId() {
    ops.catalogId = "123456789012";
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "mydb");
    when(mockClient.getTables(any(GetTablesRequest.class)))
        .thenReturn(GetTablesResponse.builder().tableList(List.of()).build());

    ArgumentCaptor<DeleteDatabaseRequest> captor =
        ArgumentCaptor.forClass(DeleteDatabaseRequest.class);

    ops.dropSchema(ident, false);

    verify(mockClient).deleteDatabase(captor.capture());
    assertEquals("123456789012", captor.getValue().catalogId());
  }

  @Test
  void testLoadSchemaReportsLocationUri() {
    useFakeGlueDatabase(
        Database.builder()
            .name("mydb")
            .locationUri("s3://bucket/native_db")
            .parameters(Map.of("location", "s3://bucket/stale"))
            .build());

    GlueSchema schema = ops.loadSchema(NameIdentifier.of("metalake", "catalog", "mydb"));

    assertEquals("s3://bucket/native_db", schema.properties().get(GlueConstants.LOCATION));
  }

  @Test
  void testCreateSchemaStoresLocationOnlyAsLocationUri() {
    ArgumentCaptor<CreateDatabaseRequest> captor =
        ArgumentCaptor.forClass(CreateDatabaseRequest.class);

    GlueSchema created =
        ops.createSchema(
            NameIdentifier.of("metalake", "catalog", "mydb"),
            null,
            Map.of(GlueConstants.LOCATION, "s3://bucket/mydb", "k", "v"));
    assertEquals("s3://bucket/mydb", created.properties().get(GlueConstants.LOCATION));

    verify(mockClient).createDatabase(captor.capture());
    DatabaseInput input = captor.getValue().databaseInput();
    assertEquals("s3://bucket/mydb", input.locationUri());
    assertFalse(input.parameters().containsKey(GlueConstants.LOCATION));
    assertEquals("v", input.parameters().get("k"));
  }

  @Test
  void testAlterSchemaKeepsLocationUriAndUnmodeledFields() {
    useFakeGlueDatabase(
        Database.builder()
            .name("mydb")
            .description("native")
            .locationUri("s3://bucket/native_db")
            .parameters(Map.of("k", "v"))
            .targetDatabase(DatabaseIdentifier.builder().databaseName("shared").build())
            .build());
    ArgumentCaptor<UpdateDatabaseRequest> captor =
        ArgumentCaptor.forClass(UpdateDatabaseRequest.class);

    GlueSchema result =
        ops.alterSchema(
            NameIdentifier.of("metalake", "catalog", "mydb"), SchemaChange.setProperty("k2", "v2"));

    verify(mockClient).updateDatabase(captor.capture());
    DatabaseInput input = captor.getValue().databaseInput();
    assertEquals("s3://bucket/native_db", input.locationUri());
    assertEquals("native", input.description());
    assertEquals("shared", input.targetDatabase().databaseName());
    assertEquals("s3://bucket/native_db", result.properties().get(GlueConstants.LOCATION));
  }

  @Test
  void testAlterSchemaReturnsSubmittedDefinitionWhenReadBackFails() {
    Database database =
        Database.builder().name("mydb").locationUri("s3://bucket/native_db").build();
    when(mockClient.getDatabase(any(GetDatabaseRequest.class)))
        .thenReturn(GetDatabaseResponse.builder().database(database).build())
        .thenThrow(ThrottlingException.builder().message("slow down").build());

    GlueSchema result =
        ops.alterSchema(
            NameIdentifier.of("metalake", "catalog", "mydb"), SchemaChange.setProperty("k", "v"));

    verify(mockClient).updateDatabase(any(UpdateDatabaseRequest.class));
    assertEquals("v", result.properties().get("k"));
    assertEquals("s3://bucket/native_db", result.properties().get(GlueConstants.LOCATION));
  }

  @Test
  void testAlterSchemaLocationChangesLocationUri() {
    NameIdentifier ident = NameIdentifier.of("metalake", "catalog", "mydb");
    useFakeGlueDatabase(Database.builder().name("mydb").locationUri("s3://bucket/old").build());

    ops.alterSchema(ident, SchemaChange.setProperty(GlueConstants.LOCATION, "s3://bucket/new"));
    assertEquals("s3://bucket/new", ops.loadSchema(ident).properties().get(GlueConstants.LOCATION));

    ops.alterSchema(ident, SchemaChange.removeProperty(GlueConstants.LOCATION));
    assertFalse(ops.loadSchema(ident).properties().containsKey(GlueConstants.LOCATION));
  }

  /** Makes the mock behave like Glue for one database: updates are visible to later reads. */
  private void useFakeGlueDatabase(Database initial) {
    AtomicReference<Database> stored = new AtomicReference<>(initial);
    when(mockClient.getDatabase(any(GetDatabaseRequest.class)))
        .thenAnswer(inv -> GetDatabaseResponse.builder().database(stored.get()).build());
    when(mockClient.updateDatabase(any(UpdateDatabaseRequest.class)))
        .thenAnswer(
            inv -> {
              DatabaseInput in = ((UpdateDatabaseRequest) inv.getArgument(0)).databaseInput();
              stored.set(
                  stored.get().toBuilder()
                      .description(in.description())
                      .locationUri(in.locationUri())
                      .parameters(in.parameters())
                      .build());
              return UpdateDatabaseResponse.builder().build();
            });
  }

  private static GlueException glueException(String code, String message) {
    return (GlueException)
        GlueException.builder()
            .message(message)
            .awsErrorDetails(
                AwsErrorDetails.builder().errorCode(code).errorMessage(message).build())
            .build();
  }

  private static GlueException invalidCredentialsException() {
    return (GlueException)
        GlueException.builder()
            .message("The security token included in the request is invalid")
            .awsErrorDetails(
                AwsErrorDetails.builder()
                    .errorCode("UnrecognizedClientException")
                    .errorMessage("The security token included in the request is invalid")
                    .build())
            .build();
  }
}
